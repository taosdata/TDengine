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

from new_test_framework.utils import tdLog, tdSql


class TestFunScaMysqlString:

    DB = "mysql_string_db"
    # Fixed epoch milliseconds; every expectation below is derived from it.
    BASE_TS = 1750046400000
    MAX_PAYLOAD = 65517

    def setup_class(cls):
        cls.replicaVar = 1
        tdLog.debug(f"start to execute {__file__}")

    # ------------------------------------------------------------------
    # Helpers
    # ------------------------------------------------------------------

    def _prepare(self):
        tdSql.execute(f"DROP DATABASE IF EXISTS {self.DB}")
        tdSql.execute(f"CREATE DATABASE {self.DB}")
        tdSql.execute(f"USE {self.DB}")
        tdSql.execute(
            "CREATE STABLE st (ts TIMESTAMP, vc VARCHAR(64), nc NCHAR(32), iv INT) TAGS (loc VARCHAR(32))"
        )
        tdSql.execute("CREATE TABLE ct1 USING st TAGS ('California.SanFrancisco')")
        tdSql.execute("CREATE TABLE ct2 USING st TAGS ('California.LosAngeles')")
        tdSql.execute("CREATE TABLE nt (ts TIMESTAMP, vc VARCHAR(64), nc NCHAR(32), iv INT)")

        b = self.BASE_TS
        tdSql.execute(
            f"INSERT INTO ct1 VALUES "
            f"({b}, 'abc', 'abc', 1) "
            f"({b + 1000}, 'foobarbar', '太平洋', 2) "
            f"({b + 2000}, '', '', 0) "
            f"({b + 3000}, NULL, NULL, NULL)"
        )
        tdLog.info("test environment is ready")

    def _check_error(self, sqls):
        for sql in sqls:
            tdSql.error(sql)

    # ------------------------------------------------------------------
    # Implementation
    # ------------------------------------------------------------------

    def do_space(self):
        tdSql.query("SELECT CONCAT('[', SPACE(3), ']')")
        tdSql.checkData(0, 0, "[   ]")

        tdSql.query("SELECT LENGTH(SPACE(0)), LENGTH(SPACE(-1))")
        tdSql.checkData(0, 0, 0)
        tdSql.checkData(0, 1, 0)

        tdSql.query("SELECT SPACE(NULL)")
        tdSql.checkData(0, 0, None)

        tdSql.query(f"SELECT LENGTH(SPACE({self.MAX_PAYLOAD}))")
        tdSql.checkData(0, 0, self.MAX_PAYLOAD)

        # every integer type is accepted
        tdSql.query(
            "SELECT LENGTH(SPACE(CAST(3 AS TINYINT))), LENGTH(SPACE(CAST(3 AS SMALLINT))), "
            "LENGTH(SPACE(CAST(3 AS INT))), LENGTH(SPACE(CAST(3 AS BIGINT)))"
        )
        for col in range(4):
            tdSql.checkData(0, col, 3)

        # result length limit and invalid arguments
        self._check_error(
            [
                f"SELECT SPACE({self.MAX_PAYLOAD + 1})",
                "SELECT SPACE(9223372036854775807)",
                "SELECT SPACE('abc')",
                "SELECT SPACE(1.5)",
                "SELECT SPACE()",
                "SELECT SPACE(1, 2)",
            ]
        )

        tdSql.query("SELECT LENGTH(SPACE(CAST(iv AS INT))) FROM nt")
        tdSql.checkRows(0)
        tdSql.query("SELECT LENGTH(SPACE(CAST(iv AS INT))) l FROM ct1 WHERE iv IS NOT NULL")
        tdSql.checkRows(3)
        tdSql.checkData(0, 0, 1)
        tdSql.checkData(1, 0, 2)
        tdSql.checkData(2, 0, 0)

        print("space ............................. [ passed ]")

    def do_reverse(self):
        tdSql.query(
            "SELECT REVERSE('abc'), REVERSE('太平洋'), REVERSE(''), "
            "REVERSE(CAST('a山b' AS NCHAR(32))), REVERSE(NULL)"
        )
        tdSql.checkData(0, 0, "cba")
        tdSql.checkData(0, 1, "洋平太")
        tdSql.checkData(0, 2, "")
        tdSql.checkData(0, 3, "b山a")
        tdSql.checkData(0, 4, None)

        # An invalid encoding sequence is rejected on the character boundary path,
        # consistent with LEFT/RIGHT/LOCATE.
        self._check_error(["SELECT REVERSE(CONCAT('a', CHAR(128)))"])

        tdSql.query("SELECT REVERSE(vc), REVERSE(nc) FROM ct1 WHERE vc IS NOT NULL")
        tdSql.checkRows(3)
        tdSql.checkData(0, 0, "cba")

        print("reverse ........................... [ passed ]")

    def do_quote(self):
        tdSql.query("SELECT QUOTE('abc'), QUOTE('天山'), QUOTE(''), QUOTE(NULL)")
        tdSql.checkData(0, 0, "'abc'")
        tdSql.checkData(0, 1, "'天山'")
        tdSql.checkData(0, 2, "''")
        tdSql.checkData(0, 3, "NULL")

        # single quote, backslash, ASCII NUL and Control+Z
        tdSql.query("SELECT QUOTE('it\\'s'), QUOTE('a\\\\b'), QUOTE(CHAR(0)), QUOTE(CHAR(26))")
        tdSql.checkData(0, 0, "'it\\'s'")
        tdSql.checkData(0, 1, "'a\\\\b'")
        tdSql.checkData(0, 2, "'\\0'")
        tdSql.checkData(0, 3, "'\\Z'")

        tdSql.query("SELECT LENGTH(QUOTE(REPEAT(CHAR(92), 10)))")
        tdSql.checkData(0, 0, 22)

        # the escaped result no longer fits into the maximum field length
        self._check_error(["SELECT QUOTE(REPEAT(CHAR(92), 40000))"])

        print("quote ............................. [ passed ]")

    def do_mid(self):
        tdSql.query(
            "SELECT MID('Quadratically', 5, 6), MID('Quadratically', -3, 2), "
            "MID('Quadratically', -2, 2), MID('abc', 5, 2), MID('abc', 2, 100), "
            "MID('abc', 1, NULL), MID('Quadratically', 5)"
        )
        tdSql.checkData(0, 0, "ratica")
        tdSql.checkData(0, 1, "ll")
        tdSql.checkData(0, 2, "ly")
        tdSql.checkData(0, 3, "")
        tdSql.checkData(0, 4, "bc")
        tdSql.checkData(0, 5, None)
        tdSql.checkData(0, 6, "ratically")

        # MID is a synonym of SUBSTRING
        tdSql.query("SELECT MID(vc, 1, 3) = SUBSTR(vc, 1, 3) FROM ct1 WHERE vc IS NOT NULL")
        tdSql.checkRows(3)
        for row in range(3):
            tdSql.checkData(row, 0, True)

        self._check_error(["SELECT MID('abc')"])

        print("mid ............................... [ passed ]")

    def do_pad(self):
        tdSql.query(
            "SELECT RPAD('hi', 5, '?'), LPAD('hi', 5, '?'), RPAD('hello', 2, '?'), "
            "LPAD('hello', 2, '?'), LPAD('hi', 5, ''), LPAD('hello', 3, ''), "
            "LPAD('hi', 0, '?'), LPAD('hi', -1, '?'), LPAD('天山', 5, '川'), "
            "RPAD('天山', 5, '川')"
        )
        tdSql.checkData(0, 0, "hi???")
        tdSql.checkData(0, 1, "???hi")
        tdSql.checkData(0, 2, "he")
        tdSql.checkData(0, 3, "he")
        # empty padstr with padding required: MySQL 9.7.4 returns str unchanged
        # (8.0.46 returns the empty string, 8.0.0/8.0.11 returned NULL)
        tdSql.checkData(0, 4, "hi")
        tdSql.checkData(0, 5, "hel")
        tdSql.checkData(0, 6, "")
        tdSql.checkData(0, 7, None)
        tdSql.checkData(0, 8, "川川川天山")
        tdSql.checkData(0, 9, "天山川川川")

        # multi-byte truncation keeps whole characters
        tdSql.query("SELECT RPAD('太平洋', 2, 'x'), LPAD('太平洋', 3, 'x')")
        tdSql.checkData(0, 0, "太平")
        tdSql.checkData(0, 1, "太平洋")

        # an NCHAR padstr promotes the result to NCHAR; all-VARCHAR stays VARCHAR
        tdSql.query(
            "SELECT RPAD('ab', 5, CAST('天' AS NCHAR(4))), LPAD('ab', 5, CAST('天' AS NCHAR(4))), "
            "RPAD('ab', 5, 'x'), LPAD('ab', 5, 'x')"
        )
        assert tdSql.checkDataType(0, 0, "NCHAR")
        assert tdSql.checkDataType(0, 1, "NCHAR")
        assert tdSql.checkDataType(0, 2, "VARCHAR")
        assert tdSql.checkDataType(0, 3, "VARCHAR")
        tdSql.checkData(0, 0, "ab天天天")
        tdSql.checkData(0, 1, "天天天ab")

        # every NULL argument returns NULL
        tdSql.query(
            "SELECT RPAD(NULL, 5, '?'), LPAD(NULL, 5, '?'), RPAD('a', NULL, '?'), "
            "LPAD('a', 5, NULL)"
        )
        for col in range(4):
            tdSql.checkData(0, col, None)

        self._check_error(
            [
                f"SELECT RPAD('a', {self.MAX_PAYLOAD + 1}, 'b')",
                f"SELECT LPAD('a', {self.MAX_PAYLOAD + 1}, 'b')",
            ]
        )

        tdSql.query("SELECT RPAD(loc, 30, '.'), LPAD(CAST(iv AS VARCHAR(8)), 3, '0') FROM ct1 "
                    "WHERE iv IS NOT NULL")
        tdSql.checkRows(3)
        tdSql.checkData(0, 0, "California.SanFrancisco" + "." * 7)
        tdSql.checkData(0, 1, "001")
        tdSql.checkData(1, 1, "002")
        tdSql.checkData(2, 1, "000")

        print("rpad/lpad ......................... [ passed ]")

    def do_locate(self):
        tdSql.query(
            "SELECT LOCATE('bar', 'foobarbar'), LOCATE('bar', 'foobarbar', 5), "
            "LOCATE('xbar', 'foobar'), LOCATE('', 'abc', 3), LOCATE('', 'abc', 4), "
            "LOCATE('', 'abc', 5), LOCATE('a', 'abc', 0), LOCATE('洋', '太平洋'), "
            "LOCATE(NULL, 'abc')"
        )
        tdSql.checkData(0, 0, 4)
        tdSql.checkData(0, 1, 7)
        tdSql.checkData(0, 2, 0)
        tdSql.checkData(0, 3, 3)
        # empty needle at pos == char_count + 1 returns pos
        tdSql.checkData(0, 4, 4)
        # empty needle at pos beyond char_count + 1 returns 0
        tdSql.checkData(0, 5, 0)
        # pos < 1 returns 0
        tdSql.checkData(0, 6, 0)
        tdSql.checkData(0, 7, 3)
        tdSql.checkData(0, 8, None)

        # without pos, and with pos = 1, LOCATE agrees with POSITION
        tdSql.query(
            "SELECT LOCATE('bar', vc) = POSITION('bar' IN vc) FROM ct1 WHERE vc IS NOT NULL"
        )
        tdSql.checkRows(3)
        for row in range(3):
            tdSql.checkData(row, 0, True)

        # VARCHAR / NCHAR mixed arguments use character positions
        tdSql.query(
            "SELECT LOCATE(CAST('洋' AS NCHAR(8)), '太平洋'), "
            "LOCATE('洋', CAST('太平洋' AS NCHAR(32)))"
        )
        tdSql.checkData(0, 0, 3)
        tdSql.checkData(0, 1, 3)

        print("locate ............................ [ passed ]")

    def do_left_right(self):
        tdSql.query(
            "SELECT LEFT('foobarbar', 5), RIGHT('foobarbar', 4), LEFT('abc', 0), "
            "LEFT('abc', -1), RIGHT('abc', 100), LEFT('太平洋', 2), "
            "RIGHT(CAST('太平洋' AS NCHAR(32)), 2), LEFT(NULL, 2), RIGHT('', 3)"
        )
        tdSql.checkData(0, 0, "fooba")
        tdSql.checkData(0, 1, "rbar")
        tdSql.checkData(0, 2, "")
        tdSql.checkData(0, 3, "")
        tdSql.checkData(0, 4, "abc")
        tdSql.checkData(0, 5, "太平")
        tdSql.checkData(0, 6, "平洋")
        tdSql.checkData(0, 7, None)
        tdSql.checkData(0, 8, "")

        tdSql.query("SELECT LEFT(vc, 3), RIGHT(vc, 2) FROM ct1 WHERE vc IS NOT NULL")
        tdSql.checkRows(3)
        tdSql.checkData(0, 0, "abc")
        tdSql.checkData(1, 0, "foo")
        tdSql.checkData(1, 1, "ar")

        print("left/right ........................ [ passed ]")

    def do_ucase_lcase(self):
        tdSql.query("SELECT UCASE('Hello'), LCASE('Hello'), UCASE(CAST('abc' AS NCHAR(32))), LCASE(NULL)")
        tdSql.checkData(0, 0, "HELLO")
        tdSql.checkData(0, 1, "hello")
        tdSql.checkData(0, 2, "ABC")
        tdSql.checkData(0, 3, None)

        # synonyms must agree with UPPER and LOWER
        tdSql.query("SELECT UCASE(vc) = UPPER(vc), LCASE(vc) = LOWER(vc) FROM ct1 WHERE vc IS NOT NULL")
        tdSql.checkRows(3)
        for row in range(3):
            tdSql.checkData(row, 0, True)
            tdSql.checkData(row, 1, True)

        print("ucase/lcase ....................... [ passed ]")

    def do_instr(self):
        tdSql.query(
            "SELECT INSTR('foobarbar', 'bar'), INSTR('abc', 'x'), INSTR('abc', ''), "
            "INSTR('', ''), INSTR('太平洋', '洋'), INSTR('ABC', 'b'), INSTR(NULL, 'a')"
        )
        tdSql.checkData(0, 0, 4)
        tdSql.checkData(0, 1, 0)
        tdSql.checkData(0, 2, 1)
        tdSql.checkData(0, 3, 1)
        tdSql.checkData(0, 4, 3)
        tdSql.checkData(0, 5, 0)
        tdSql.checkData(0, 6, None)

        # INSTR(str, substr) is POSITION(substr IN str)
        tdSql.query(
            "SELECT INSTR(vc, 'bar') = POSITION('bar' IN vc) FROM ct1 WHERE vc IS NOT NULL"
        )
        tdSql.checkRows(3)
        for row in range(3):
            tdSql.checkData(row, 0, True)

        # VARCHAR / NCHAR mixed arguments: substr is converted to the type of str
        tdSql.query(
            "SELECT INSTR(CAST('太平洋' AS NCHAR(32)), '洋'), "
            "INSTR('太平洋', CAST('洋' AS NCHAR(8))), "
            "INSTR('太平洋', CAST('海' AS NCHAR(8)))"
        )
        tdSql.checkData(0, 0, 3)
        tdSql.checkData(0, 1, 3)
        tdSql.checkData(0, 2, 0)

        print("instr ............................. [ passed ]")

    def do_insert(self):
        tdSql.query(
            "SELECT INSERT('Quadratic', 3, 4, 'What'), INSERT('Quadratic', -1, 4, 'What'), "
            "INSERT('Quadratic', 3, 100, 'What'), INSERT('Quadratic', 3, 0, 'XX'), "
            "INSERT('太平洋', 2, 2, 'ab'), INSERT('abc', 2, 1, NULL)"
        )
        tdSql.checkData(0, 0, "QuWhattic")
        tdSql.checkData(0, 1, "Quadratic")
        tdSql.checkData(0, 2, "QuWhat")
        tdSql.checkData(0, 3, "QuXXadratic")
        tdSql.checkData(0, 4, "太ab")
        tdSql.checkData(0, 5, None)

        # len shorter than the remaining characters keeps the tail
        tdSql.query("SELECT INSERT('太平洋', 2, 1, 'ab')")
        tdSql.checkData(0, 0, "太ab洋")

        # an NCHAR newstr promotes the result to NCHAR; all-VARCHAR stays VARCHAR
        tdSql.query(
            "SELECT INSERT('abc', 2, 1, CAST('天' AS NCHAR(4))), INSERT('abc', 2, 1, 'x')"
        )
        assert tdSql.checkDataType(0, 0, "NCHAR")
        assert tdSql.checkDataType(0, 1, "VARCHAR")
        tdSql.checkData(0, 0, "a天c")
        tdSql.checkData(0, 1, "axc")

        tdSql.query("SELECT INSERT(loc, 1, 0, 'X') FROM ct1 LIMIT 1")
        tdSql.checkData(0, 0, "XCalifornia.SanFrancisco")

        # the inserted result exceeds the maximum result length
        self._check_error([f"SELECT INSERT('a', 1, 0, REPEAT('b', {self.MAX_PAYLOAD}))"])

        print("insert ............................ [ passed ]")

    def do_field(self):
        tdSql.query(
            "SELECT FIELD('Bb', 'Aa', 'Bb', 'Cc', 'Dd', 'Ff'), FIELD('Gg', 'Aa', 'Bb', 'Cc'), "
            "FIELD(NULL, 'a', 'b'), FIELD('b', 'a', NULL, 'b', 'b'), FIELD(2, 1, 2, 3), "
            "FIELD('2', 1, 2, 3)"
        )
        tdSql.checkData(0, 0, 2)
        tdSql.checkData(0, 1, 0)
        tdSql.checkData(0, 2, 0)
        tdSql.checkData(0, 3, 3)
        tdSql.checkData(0, 4, 2)
        tdSql.checkData(0, 5, 2)

        tdSql.query(
            "SELECT FIELD(loc, 'California.LosAngeles', 'California.SanFrancisco') FROM ct1 LIMIT 1"
        )
        tdSql.checkData(0, 0, 2)

        # more than 8 string arguments are supported (10 args: needle at position 10)
        args10 = ", ".join([f"'s{i}'" for i in range(9)] + ["'needle'"])
        tdSql.query(f"SELECT FIELD('needle', {args10})")
        tdSql.checkData(0, 0, 10)

        # the largest supported parameter count: 64 params = needle + 63 strings (needle at position 63)
        args63 = ", ".join([f"'s{i}'" for i in range(62)] + ["'needle'"])
        tdSql.query(f"SELECT FIELD('needle', {args63})")
        tdSql.checkData(0, 0, 63)

        # beyond the limit: 65 params must fail with a parameter-count error
        args64 = ", ".join([f"'s{i}'" for i in range(63)] + ["'needle'"])
        self._check_error([f"SELECT FIELD('needle', {args64})"])

        # signed and unsigned integers are compared exactly: a negative value never equals an unsigned one
        tdSql.query(
            "SELECT FIELD(CAST(-1 AS BIGINT), CAST(18446744073709551615 AS BIGINT UNSIGNED)), "
            "FIELD(CAST(5 AS BIGINT UNSIGNED), CAST(-5 AS BIGINT), CAST(5 AS BIGINT))"
        )
        tdSql.checkData(0, 0, 0)
        tdSql.checkData(0, 1, 2)

        # integers above 2^53 must not lose precision (no conversion through double)
        tdSql.query(
            "SELECT FIELD(CAST(9007199254740993 AS BIGINT UNSIGNED), "
            "CAST(9007199254740992 AS BIGINT), CAST(9007199254740993 AS BIGINT))"
        )
        tdSql.checkData(0, 0, 2)

        # string/number mixed comparison goes through DOUBLE: 2^53+1 rounds to 2^53 and matches
        tdSql.query("SELECT FIELD('9007199254740993', CAST(9007199254740992 AS BIGINT))")
        tdSql.checkData(0, 0, 1)

        # DECIMAL mixed with integers is compared as an exact DECIMAL
        tdSql.query(
            "SELECT FIELD(CAST(2 AS DECIMAL(10,2)), 1, 2), "
            "FIELD(CAST(1.5 AS DECIMAL(10,1)), 1, 2, CAST(1.5 AS DECIMAL(20,2))), "
            "FIELD(CAST(3 AS DECIMAL(10,2)), 1, 2)"
        )
        tdSql.checkData(0, 0, 2)
        tdSql.checkData(0, 1, 3)
        tdSql.checkData(0, 2, 0)

        # DECIMAL(38,0) holds every BIGINT exactly: the two largest BIGINT values must stay distinct
        tdSql.query(
            "SELECT FIELD(CAST(9223372036854775807 AS DECIMAL(38,0)), "
            "CAST(9223372036854775806 AS BIGINT), CAST(9223372036854775807 AS BIGINT))"
        )
        tdSql.checkData(0, 0, 2)

        # high-scale DECIMAL against integers (scale alignment must not overflow or mis-match)
        tdSql.query(
            "SELECT FIELD(CAST(1 AS DECIMAL(38,30)), 2, 1), "
            "FIELD(CAST(1.5 AS DECIMAL(38,30)), CAST(9223372036854775807 AS BIGINT), 1)"
        )
        tdSql.checkData(0, 0, 2)
        tdSql.checkData(0, 1, 0)

        # DECIMAL mixed with FLOAT/DOUBLE is compared as double
        tdSql.query(
            "SELECT FIELD(CAST(2 AS DECIMAL(10,2)), CAST(1 AS DOUBLE), CAST(2 AS DOUBLE)), "
            "FIELD(CAST(1.5 AS DECIMAL(10,1)), CAST(1.5 AS FLOAT))"
        )
        tdSql.checkData(0, 0, 2)
        tdSql.checkData(0, 1, 1)

        self._check_error(["SELECT FIELD('a')"])

        print("field ............................. [ passed ]")

    def do_elt(self):
        tdSql.query(
            "SELECT ELT(1, 'Aa', 'Bb', 'Cc'), ELT(4, 'Aa', 'Bb', 'Cc'), ELT(0, 'Aa', 'Bb'), "
            "ELT(-1, 'Aa', 'Bb'), ELT(2, 'a', NULL, 'c'), ELT(NULL, 'a', 'b'), "
            "ELT(2, 'abc', CAST('天山' AS NCHAR(32)))"
        )
        tdSql.checkData(0, 0, "Aa")
        tdSql.checkData(0, 1, None)
        tdSql.checkData(0, 2, None)
        tdSql.checkData(0, 3, None)
        tdSql.checkData(0, 4, None)
        tdSql.checkData(0, 5, None)
        tdSql.checkData(0, 6, "天山")

        # A wide VARCHAR mixed with a narrow NCHAR makes the result NCHAR.  The selected VARCHAR is
        # converted to UCS-4 (4 bytes per character), so the declared width must cover the converted
        # value: 64 characters -> at least 256 payload bytes.
        tdSql.query("SELECT ELT(1, REPEAT('a', 64), CAST('x' AS NCHAR(4)))")
        assert tdSql.checkDataType(0, 0, "NCHAR")
        tdSql.checkData(0, 0, "a" * 64)
        size = tdSql.cursor.description[0][2]
        assert size is None or size >= 64 * 4, f"ELT NCHAR declared width {size} < 256"

        # the narrow NCHAR branch of the same expression still works
        tdSql.query("SELECT ELT(2, REPEAT('a', 64), CAST('x' AS NCHAR(4)))")
        tdSql.checkData(0, 0, "x")

        # per row selection; the index expression is an integer type after the explicit cast
        tdSql.query(
            "SELECT ELT(CAST(CAST(iv AS INT) % 2 + 1 AS INT), 'even', 'odd') FROM ct1 "
            "WHERE iv IS NOT NULL"
        )
        tdSql.checkRows(3)
        tdSql.checkData(0, 0, "odd")
        tdSql.checkData(1, 0, "even")
        tdSql.checkData(2, 0, "even")

        self._check_error(["SELECT ELT('1', 'a', 'b')"])

        # more than 8 string arguments are supported (10 args: pick position 10)
        args10 = ", ".join([f"'{chr(ord('a') + i)}'" for i in range(10)])
        tdSql.query(f"SELECT ELT(10, {args10})")
        tdSql.checkData(0, 0, "j")

        # the largest supported parameter count: 64 params = N + 63 strings
        args63 = ", ".join([f"'s{i}'" for i in range(63)])
        tdSql.query(f"SELECT ELT(63, {args63})")
        tdSql.checkData(0, 0, "s62")

        # beyond the limit: 65 params must fail with a parameter-count error
        args64 = ", ".join([f"'s{i}'" for i in range(64)])
        self._check_error([f"SELECT ELT(1, {args64})"])

        print("elt ............................... [ passed ]")

    def do_clause_context(self):
        # WHERE: at least one predicate per function
        tdSql.query("SELECT vc FROM ct1 WHERE LEFT(vc, 3) = 'foo'")
        tdSql.checkRows(1)
        tdSql.checkData(0, 0, "foobarbar")

        where_cases = [
            ("LENGTH(SPACE(LENGTH(vc))) = LENGTH(vc)", 3),
            ("REVERSE(vc) = 'cba'", 1),
            ("LENGTH(QUOTE(vc)) = LENGTH(vc) + 2", 3),
            ("MID(vc, 1, 3) = 'foo'", 1),
            ("LENGTH(RPAD(vc, 6, '.')) = 6", 3),
            ("LENGTH(LPAD(vc, 6, '.')) = 6", 3),
            ("LOCATE('bar', vc) = 4", 1),
            ("RIGHT(vc, 2) = 'ar'", 1),
            ("UCASE(vc) = 'ABC'", 1),
            ("LCASE(vc) = 'abc'", 1),
            ("INSTR(vc, 'bar') = 4", 1),
            ("INSERT(vc, 1, 0, 'X') = 'Xabc'", 1),
            ("FIELD(vc, 'abc', 'foobarbar') = 2", 1),
            ("ELT(FIELD(vc, 'abc', 'foobarbar', ''), 'x', 'y', 'z') = 'y'", 1),
        ]
        for predicate, rows in where_cases:
            tdSql.query(f"SELECT COUNT(*) FROM ct1 WHERE vc IS NOT NULL AND {predicate}")
            tdSql.checkData(0, 0, rows)

        # GROUP BY on an expression, super table and tag
        tdSql.query(
            "SELECT LEFT(vc, 1), COUNT(*) FROM st WHERE vc IS NOT NULL GROUP BY LEFT(vc, 1)"
        )
        tdSql.checkRows(3)
        tdSql.query("SELECT LEFT(loc, 10), COUNT(*) FROM st GROUP BY LEFT(loc, 10)")
        tdSql.checkRows(1)
        tdSql.checkData(0, 0, "California")
        tdSql.query(
            "SELECT UCASE(LEFT(vc, 1)), COUNT(*) FROM st WHERE vc IS NOT NULL "
            "GROUP BY UCASE(LEFT(vc, 1))"
        )
        tdSql.checkRows(3)
        tdSql.query(
            "SELECT MID(vc, 1, 1), COUNT(*) FROM st WHERE vc IS NOT NULL GROUP BY MID(vc, 1, 1)"
        )
        tdSql.checkRows(3)
        tdSql.query(
            "SELECT RPAD(LEFT(vc, 2), 3, '.'), COUNT(*) FROM st WHERE vc IS NOT NULL "
            "GROUP BY RPAD(LEFT(vc, 2), 3, '.')"
        )
        tdSql.checkRows(3)

        # ORDER BY on an expression
        tdSql.query("SELECT vc FROM ct1 WHERE vc IS NOT NULL ORDER BY RIGHT(vc, 2)")
        tdSql.checkRows(3)
        tdSql.query("SELECT vc FROM ct1 WHERE vc IS NOT NULL ORDER BY LOCATE('a', vc)")
        tdSql.checkRows(3)
        tdSql.checkData(0, 0, "")
        tdSql.query("SELECT vc FROM ct1 WHERE vc IS NOT NULL ORDER BY LPAD(vc, 10, '.')")
        tdSql.checkRows(3)
        tdSql.checkData(0, 0, "")
        tdSql.query("SELECT vc FROM ct1 WHERE vc IS NOT NULL ORDER BY REVERSE(vc)")
        tdSql.checkRows(3)
        tdSql.checkData(0, 0, "")

        # sub query
        tdSql.query("SELECT MAX(LENGTH(SPACE(3))) FROM (SELECT SPACE(3) AS s FROM ct1)")
        tdSql.checkData(0, 0, 3)
        tdSql.query("SELECT COUNT(*) FROM (SELECT INSERT(vc, 1, 0, 'X') AS s FROM ct1 "
                    "WHERE vc IS NOT NULL)")
        tdSql.checkData(0, 0, 3)
        tdSql.query("SELECT MAX(f) FROM (SELECT FIELD(vc, 'abc') AS f FROM ct1)")
        tdSql.checkData(0, 0, 1)
        tdSql.query("SELECT MAX(LENGTH(ELT(2, 'a', 'bb'))) FROM "
                    "(SELECT ELT(2, 'a', 'bb') AS e FROM ct1)")
        tdSql.checkData(0, 0, 2)

        print("clause context .................... [ passed ]")

    def do_keyword_regression(self):
        # LEFT / RIGHT / INSERT stay usable as keywords next to the new function calls
        tdSql.execute(
            "CREATE TABLE j1 (ts TIMESTAMP, v INT)"
        )
        tdSql.execute("CREATE TABLE j2 (ts TIMESTAMP, v INT)")
        b = self.BASE_TS
        tdSql.execute(f"INSERT INTO j1 VALUES ({b}, 1) ({b + 1000}, 2)")
        tdSql.execute(f"INSERT INTO j2 VALUES ({b}, 10)")

        tdSql.query("SELECT j1.v, j2.v FROM j1 LEFT JOIN j2 ON j1.ts = j2.ts")
        tdSql.checkRows(2)
        tdSql.checkData(0, 1, 10)
        tdSql.checkData(1, 1, None)

        tdSql.query(
            "SELECT LEFT(CAST(j1.v AS VARCHAR(8)), 1) FROM j1 RIGHT JOIN j2 ON j1.ts = j2.ts"
        )
        tdSql.checkRows(1)
        tdSql.checkData(0, 0, "1")

        # INSERT INTO still parses and INSERT() works next to it
        tdSql.execute(f"INSERT INTO nt VALUES ({b}, 'abc', 'abc', 1)")
        tdSql.query("SELECT COUNT(*) FROM nt")
        tdSql.checkData(0, 0, 1)
        tdSql.query("SELECT INSERT('abc', 1, 1, 'X')")
        tdSql.checkData(0, 0, "Xbc")

        print("keyword regression ................ [ passed ]")

    # ------------------------------------------------------------------
    # Main
    # ------------------------------------------------------------------

    def test_fun_sca_mysql_string(self):
        """Function: MySQL compatible string functions

        1. SPACE: constant and column lengths, zero, negative, NULL and the result length limit
        2. REVERSE, QUOTE, MID: character based reversal, escaping, SUBSTRING synonym
        3. RPAD, LPAD, LOCATE, LEFT, RIGHT, UCASE, LCASE, INSTR: padding, searching, case synonyms
        4. INSERT, FIELD, ELT: replacement, variadic lookup by value and by index
        5. SELECT, WHERE, GROUP BY, ORDER BY, sub query, normal table, super table and tag arguments
        6. LEFT/RIGHT JOIN and INSERT INTO keep parsing next to the new function names

        Catalog:
            - Function

        Since: v3.5.0.0

        Labels: common,ci

        Jira: None

        History:
            - 2026-12-01 kailixu Created
            - 2026-12-09 kailixu Removed STRCMP cases (implemented on another branch)
        """
        self._prepare()
        self.do_space()
        self.do_reverse()
        self.do_quote()
        self.do_mid()
        self.do_pad()
        self.do_locate()
        self.do_left_right()
        self.do_ucase_lcase()
        self.do_instr()
        self.do_insert()
        self.do_field()
        self.do_elt()
        self.do_clause_context()
        self.do_keyword_regression()

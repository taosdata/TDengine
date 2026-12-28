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

from new_test_framework.utils import tdLog, tdSql

ERR_PARA_NUM = 0x80002801
ERR_PARA_TYPE = 0x80002802
ERR_PARA_VALUE = 0x80002803
ERR_REGEX = 0x80002681
ERR_BUFFER = 0x8000070B


class TestFunScalarMysqlRegexp:
    """RLIKE / NOT RLIKE and REGEXP_LIKE / REGEXP_SUBSTR / REGEXP_INSTR / REGEXP_REPLACE coverage."""

    def setup_class(cls):
        cls.replicaVar = 1
        tdLog.debug(f"start to execute {__file__}")

    def _prepare(self, db):
        tdSql.execute(f"drop database if exists {db}")
        tdSql.execute(f"create database {db} keep 36500")
        tdSql.execute(f"use {db}")

    def _check(self, sql, expected):
        """Run a constant select and compare the single cell. None means SQL NULL."""
        tdSql.query(sql)
        tdSql.checkRows(1)
        tdSql.checkData(0, 0, expected)

    def _checks(self, cases):
        for sql, expected in cases:
            self._check(sql, expected)

    # ------------------------------------------------------------------ operators

    def test_rlike_operator(self):
        """Scalar: RLIKE / NOT RLIKE operators

        1. Match, no match and NULL three-valued logic.
        2. Same result as REGEXP and MATCH.
        3. Use in WHERE, projection, HAVING, CASE WHEN and on tbname / tags.
        4. Precedence with parentheses and illegal patterns.

        Catalog:
            - Function:Scalar

        Since: v3.5.0.0

        Labels: common,ci,integration,functional

        Jira: 7172587672

        History:
            - 2026-12-20 Added RLIKE operator coverage from FS.

        """
        self._prepare("rlike_op")
        self._checks([
            ("select 'abc123' rlike '[0-9]+'", True),
            ("select 'abc' rlike '[0-9]+'", False),
            ("select 'abc' not rlike '[0-9]+'", True),
            ("select 'abc123' not rlike '[0-9]+'", False),
            # a bare NULL literal as the left operand is rejected by MATCH as well, so type it
            ("select cast(null as binary(8)) rlike 'a'", None),
            ("select 'abc' rlike null", None),
            ("select 'abc' not rlike null", None),
            ("select cast(null as binary(8)) not rlike 'a'", None),
            # same implementation as REGEXP / MATCH
            ("select 'abc' regexp 'b'", True),
            ("select 'abc' match 'b'", True),
            ("select 'abc' nmatch 'b'", False),
            ("select 'abc' not regexp 'x'", True),
            # empty pattern keeps the MATCH behaviour: no match
            ("select 'abc' rlike ''", False),
            ("select 'abc' not rlike ''", True),
            # case-insensitive keyword, parentheses
            ("select 'abc' RLIKE 'b'", True),
            ("select ('abc' rlike 'b') and ('abc' rlike 'c')", True),
            ("select ('abc' rlike 'x') or ('abc' not rlike 'y')", True),
            ("select not ('abc' rlike 'b')", False),
        ])

        tdSql.execute("create stable meters (ts timestamp, voltage int) tags (location binary(64), groupid int)")
        tdSql.execute("create table d1001 using meters tags ('California.SanFrancisco', 2)")
        tdSql.execute("create table d1002 using meters tags ('California.LosAngeles', 2)")
        tdSql.execute("create table d1003 using meters tags ('Texas.Houston', 3)")
        tdSql.execute("create table test01 using meters tags ('test.local', 4)")
        tdSql.execute("insert into d1001 values (1700000000000, 220) (1700000001000, 221)")
        tdSql.execute("insert into d1002 values (1700000000000, 230)")
        tdSql.execute("insert into d1003 values (1700000000000, 240)")
        tdSql.execute("insert into test01 values (1700000000000, 1)")

        tdSql.query("select tbname from meters where location rlike '^California[.]' group by tbname order by tbname")
        tdSql.checkRows(2)
        tdSql.checkData(0, 0, "d1001")
        tdSql.checkData(1, 0, "d1002")

        tdSql.query("select tbname from meters where location not rlike '^test' group by tbname order by tbname")
        tdSql.checkRows(3)

        tdSql.query("select count(distinct tbname) from meters where tbname not rlike '^d[0-9]+$'")
        tdSql.checkData(0, 0, 1)

        tdSql.query("select tbname from meters where tbname rlike '^d100[0-9]$' group by tbname order by tbname")
        tdSql.checkRows(3)

        # projection
        tdSql.query("select voltage, location rlike 'Francisco|Jose' from d1001 order by ts")
        tdSql.checkRows(2)
        tdSql.checkData(0, 1, True)
        tdSql.query("select location rlike 'Francisco' from d1003")
        tdSql.checkData(0, 0, False)

        # HAVING and CASE WHEN
        tdSql.query("select location, count(*) c from meters group by location having location rlike '^California[.]' order by location")
        tdSql.checkRows(2)
        tdSql.query("select case when location rlike '^Texas' then 'tx' else 'other' end from d1003")
        tdSql.checkData(0, 0, "tx")
        tdSql.query("select case when location rlike '^Texas' then 'tx' else 'other' end from d1001 limit 1")
        tdSql.checkData(0, 0, "other")

        # NULL column
        tdSql.execute("create table t_null (ts timestamp, s binary(32))")
        tdSql.execute("insert into t_null values (1700000000000, null) (1700000001000, 'abc')")
        tdSql.query("select s rlike 'a' from t_null order by ts")
        tdSql.checkData(0, 0, None)
        tdSql.checkData(1, 0, True)

        # JOIN ON
        tdSql.query(
            "select a.ts from d1001 a join d1002 b on a.ts = b.ts where a.tbname rlike '^d1001$'"
        )
        tdSql.checkRows(1)

        # illegal pattern is rejected before execution
        tdSql.error("select 'a' rlike '('", expectedErrno=ERR_REGEX)
        tdSql.error("select 'a' not rlike '[a'", expectedErrno=ERR_REGEX)

    def test_rlike_keyword(self):
        """Scalar: rlike as identifier and alias

        1. rlike usable as database, table, column and tag name without quoting.
        2. AS rlike and backquoted alias work.
        3. A bare alias named rlike is a syntax error.
        4. REGEXP_REPLACE tag expression syntax is unchanged.

        Catalog:
            - Function:Scalar

        Since: v3.5.0.0

        Labels: common,ci,integration,functional

        Jira: 7172587672

        History:
            - 2026-12-20 Added RLIKE keyword compatibility coverage from FS.

        """
        tdSql.execute("drop database if exists rlike")
        tdSql.execute("create database rlike keep 36500")
        tdSql.execute("use rlike")
        tdSql.execute("create table rlike (ts timestamp, rlike int)")
        # INSERT needs the quotes for fallback keywords such as mod and div as well
        tdSql.execute("insert into `rlike` values (1700000000000, 7)")
        tdSql.query("select rlike from rlike")
        tdSql.checkData(0, 0, 7)
        tdSql.execute("create stable rl_st (ts timestamp, v int) tags (rlike int)")
        tdSql.execute("create table rl_c using rl_st tags (3)")
        tdSql.query("select rlike from rl_st")
        tdSql.checkRows(0)
        tdSql.query("select rlike as x from rlike")
        tdSql.checkData(0, 0, 7)
        tdSql.query("select rlike as rlike from rlike")
        tdSql.checkData(0, 0, 7)
        tdSql.query("select rlike `rlike` from rlike")
        tdSql.checkData(0, 0, 7)

        # bare alias is parsed as the operator and fails
        tdSql.error("select rlike rlike from rlike")
        tdSql.error("select ts rlike from rlike")

        # existing tag expression syntax keeps working
        tdSql.execute("create stable tg_st (ts timestamp, v int) tags (t1 binary(32), t2 int)")
        tdSql.execute("create table tg_c using tg_st tags ('aaa-bbb', 1)")
        tdSql.execute("insert into tg_c values (1700000000000, 1)")
        tdSql.execute("alter table using tg_st set tag t1=REGEXP_REPLACE(t1, '-', '_') where t2 = 1")
        tdSql.query("select t1 from tg_c")
        tdSql.checkData(0, 0, "aaa_bbb")
        tdSql.execute("drop database rlike")

    # ------------------------------------------------------------------ REGEXP_LIKE

    def test_regexp_like(self):
        """Scalar: REGEXP_LIKE and match_type

        1. Default is case sensitive, i makes it insensitive, rightmost of c and i wins.
        2. m / n / u are accepted, empty match_type equals none.
        3. NULL in any argument gives NULL.
        4. Non-constant pattern is allowed, match_type must be a constant.
        5. Illegal match_type characters including upper case fail.

        Catalog:
            - Function:Scalar

        Since: v3.5.0.0

        Labels: common,ci,integration,functional

        Jira: 7172587672

        History:
            - 2026-12-20 Added REGEXP_LIKE coverage from FS.

        """
        self._prepare("rlike_like")
        self._checks([
            ("select regexp_like('Hello', 'hello')", False),
            ("select regexp_like('Hello', 'hello', 'i')", True),
            ("select regexp_like('Hello', 'hello', 'c')", False),
            ("select regexp_like('Hello', 'hello', 'ci')", True),
            ("select regexp_like('Hello', 'hello', 'ic')", False),
            ("select regexp_like('Hello', 'hello', '')", False),
            ("select regexp_like('Hello', 'ell')", True),
            ("select regexp_like('Hello', '^ell$')", False),
            ("select regexp_like('a', 'a', 'u')", True),
            ("select regexp_like('ab', '^b', 'm')", False),
            ("select regexp_like('a\nb', '^b', 'm')", True),
            ("select regexp_like(NULL, 'a')", None),
            ("select regexp_like('a', NULL)", None),
            ("select regexp_like('a', 'a', NULL)", None),
            ("select regexp_like(NULL, NULL)", None),
            # empty pattern behaves like MATCH
            ("select regexp_like('abc', '')", False),
            # NCHAR / VARCHAR mix
            ("select regexp_like(cast('Hello' as nchar(10)), 'hello', 'i')", True),
            ("select regexp_like('你好abc', '^你好')", True),
            ("select regexp_like('你好abc', '^.{2}abc$')", True),
        ])

        tdSql.execute("create table t (ts timestamp, s binary(32), p binary(32))")
        tdSql.execute("insert into t values (1700000000000, 'abc123', '[0-9]+') (1700000001000, 'abc', '[0-9]+') (1700000002000, 'abc', 'b')")
        tdSql.query("select regexp_like(s, p) from t order by ts")
        tdSql.checkData(0, 0, True)
        tdSql.checkData(1, 0, False)
        tdSql.checkData(2, 0, True)
        tdSql.query("select count(*) from t where regexp_like(s, '^abc')")
        tdSql.checkData(0, 0, 3)
        # a column pattern that is not a regex fails at runtime
        tdSql.execute("insert into t values (1700000003000, 'abc', '(')")
        tdSql.error("select regexp_like(s, p) from t", expectedErrno=ERR_REGEX)

        # errors
        tdSql.error("select regexp_like('a')", expectedErrno=ERR_PARA_NUM)
        tdSql.error("select regexp_like('a', 'a', 'i', 'i')", expectedErrno=ERR_PARA_NUM)
        tdSql.error("select regexp_like(1, 'a')", expectedErrno=ERR_PARA_TYPE)
        tdSql.error("select regexp_like('a', 1)", expectedErrno=ERR_PARA_TYPE)
        tdSql.error("select regexp_like('a', 'a', 'x')", expectedErrno=ERR_PARA_VALUE)
        tdSql.error("select regexp_like('a', 'a', 'I')", expectedErrno=ERR_PARA_VALUE)
        tdSql.error("select regexp_like('a', 'a', 'C')", expectedErrno=ERR_PARA_VALUE)
        tdSql.error("select regexp_like('a', 'a', 'ix')", expectedErrno=ERR_PARA_VALUE)
        tdSql.error("select regexp_like(s, 'a', s) from t")
        tdSql.error("select regexp_like('a', '(')", expectedErrno=ERR_REGEX)
        tdSql.error("select regexp_like('a', '[z-a]')", expectedErrno=ERR_REGEX)

    # ------------------------------------------------------------------ REGEXP_SUBSTR

    def test_regexp_substr(self):
        """Scalar: REGEXP_SUBSTR

        1. Default pos and occurrence, pos, occurrence and match_type.
        2. pos boundary: chars, chars + 1, beyond.
        3. Empty string expr, zero-width matches, multi-line start.
        4. Multi-byte characters, NCHAR, NULL and illegal values.

        Catalog:
            - Function:Scalar

        Since: v3.5.0.0

        Labels: common,ci,integration,functional

        Jira: 7172587672

        History:
            - 2026-12-20 Added REGEXP_SUBSTR coverage from FS.

        """
        self._prepare("rlike_substr")
        self._checks([
            ("select regexp_substr('abc123def456', '[0-9]+')", "123"),
            ("select regexp_substr('abc123def456', '[0-9]+', 1, 2)", "456"),
            ("select regexp_substr('abc123def456', '[0-9]+', 5)", "23"),
            ("select regexp_substr('abc123def456', '[0-9]+', 1, 3)", None),
            ("select regexp_substr('abc', '[0-9]+')", None),
            ("select regexp_substr('ABC', 'b', 1, 1, 'i')", "B"),
            ("select regexp_substr('abc', 'x*', 3)", ""),
            ("select regexp_substr('abc', 'x*', 4)", ""),
            ("select regexp_substr('abc', 'x*', 5)", None),
            ("select regexp_substr('', 'x*')", ""),
            ("select regexp_substr('', 'a')", None),
            ("select regexp_substr('', 'x*', 2)", None),
            ("select regexp_substr('abc', '')", ""),
            ("select regexp_substr('a\nb', '^b', 3, 1, 'm')", "b"),
            ("select regexp_substr('a\nb', '^b', 3)", None),
            ("select regexp_substr('ab', '^b', 2, 1, 'm')", None),
            ("select regexp_substr('你好abc', 'abc')", "abc"),
            ("select regexp_substr('你好abc', '.', 2)", "好"),
            ("select regexp_substr('你好abc', '[^a]+')", "你好"),
            ("select regexp_substr(cast('abc123' as nchar(20)), '[0-9]+')", "123"),
            ("select regexp_substr(NULL, 'a')", None),
            ("select regexp_substr('a', NULL)", None),
            ("select regexp_substr('a', 'a', NULL)", None),
            ("select regexp_substr('a', 'a', 1, NULL)", None),
            ("select regexp_substr('a', 'a', 1, 1, NULL)", None),
            # NULL wins over an out-of-range argument
            ("select regexp_substr(NULL, 'a', 0)", None),
        ])

        # return type follows expr
        tdSql.query("select regexp_substr('abc', 'b')")
        tdSql.checkData(0, 0, "b")

        tdSql.error("select regexp_substr('a')", expectedErrno=ERR_PARA_NUM)
        tdSql.error("select regexp_substr('a','a',1,1,'i',1)", expectedErrno=ERR_PARA_NUM)
        tdSql.error("select regexp_substr('a', 'a', 0)", expectedErrno=ERR_PARA_VALUE)
        tdSql.error("select regexp_substr('a', 'a', -1)", expectedErrno=ERR_PARA_VALUE)
        tdSql.error("select regexp_substr('a', 'a', 1, 0)", expectedErrno=ERR_PARA_VALUE)
        tdSql.error("select regexp_substr('a', 'a', 1, -2)", expectedErrno=ERR_PARA_VALUE)
        tdSql.error("select regexp_substr('a', 'a', 1.5)", expectedErrno=ERR_PARA_TYPE)
        tdSql.error("select regexp_substr('a', 'a', 1.0)", expectedErrno=ERR_PARA_TYPE)
        tdSql.error("select regexp_substr('a', 'a', '1')", expectedErrno=ERR_PARA_TYPE)
        tdSql.error("select regexp_substr('a', 'a', 1, 1, 'z')", expectedErrno=ERR_PARA_VALUE)
        tdSql.error("select regexp_substr(1, 'a')", expectedErrno=ERR_PARA_TYPE)
        tdSql.error("select regexp_substr('a', '(')", expectedErrno=ERR_REGEX)

        # pattern must be a constant
        tdSql.execute("create table t (ts timestamp, s binary(32), p binary(8), n int, o int)")
        tdSql.execute("insert into t values (1700000000000, 'abc123def456', '[0-9]+', 1, 2)")
        tdSql.error("select regexp_substr(s, p) from t")
        # pos / occurrence may be columns
        tdSql.query("select regexp_substr(s, '[0-9]+', n, o) from t")
        tdSql.checkData(0, 0, "456")
        # row-level out of range with a column value
        tdSql.execute("insert into t values (1700000001000, 'abc', '', 0, 1)")
        tdSql.error("select regexp_substr(s, 'a', n) from t", expectedErrno=ERR_PARA_VALUE)

    # ------------------------------------------------------------------ REGEXP_INSTR

    def test_regexp_instr(self):
        """Scalar: REGEXP_INSTR

        1. Start and end positions, occurrence and pos.
        2. return_option values 0 / 1 / illegal.
        3. Boundary pos, empty string expr, zero-width and multi-byte.
        4. NULL and type errors.

        Catalog:
            - Function:Scalar

        Since: v3.5.0.0

        Labels: common,ci,integration,functional

        Jira: 7172587672

        History:
            - 2026-12-20 Added REGEXP_INSTR coverage from FS.

        """
        self._prepare("rlike_instr")
        self._checks([
            ("select regexp_instr('abc123def456', '[0-9]+')", 4),
            ("select regexp_instr('abc123def456', '[0-9]+', 1, 1, 1)", 7),
            ("select regexp_instr('abc123def456', '[0-9]+', 1, 2)", 10),
            ("select regexp_instr('abc123def456', '[0-9]+', 1, 2, 1)", 13),
            ("select regexp_instr('abc123def456', '[0-9]+', 5)", 5),
            ("select regexp_instr('abc123def456', '[0-9]+', 1, 3)", 0),
            ("select regexp_instr('abc', '[0-9]+')", 0),
            ("select regexp_instr('你好abc', 'abc')", 3),
            ("select regexp_instr('你好abc', 'abc', 1, 1, 1)", 6),
            ("select regexp_instr('ABC', 'b', 1, 1, 0, 'i')", 2),
            ("select regexp_instr('abc', 'x*', 3)", 3),
            ("select regexp_instr('abc', 'x*', 4)", 4),
            ("select regexp_instr('abc', 'x*', 5)", 0),
            ("select regexp_instr('', 'x*')", 1),
            ("select regexp_instr('', 'x*', 1, 1, 1)", 1),
            ("select regexp_instr('', 'x*', 2)", 0),
            ("select regexp_instr('abc', '')", 1),
            ("select regexp_instr(NULL, 'a')", None),
            ("select regexp_instr('a', NULL)", None),
            ("select regexp_instr('a', 'a', NULL)", None),
            ("select regexp_instr('a', 'a', 1, NULL)", None),
            ("select regexp_instr('a', 'a', 1, 1, NULL)", None),
            ("select regexp_instr('a', 'a', 1, 1, 0, NULL)", None),
            # NULL wins over an out-of-range return_option
            ("select regexp_instr(NULL, 'a', 1, 1, 5)", None),
        ])
        tdSql.query("select regexp_instr('abc', 'b')")
        tdSql.checkDataType(0, 0, "BIGINT")

        tdSql.error("select regexp_instr('a')", expectedErrno=ERR_PARA_NUM)
        tdSql.error("select regexp_instr('a','a',1,1,0,'i',1)", expectedErrno=ERR_PARA_NUM)
        tdSql.error("select regexp_instr('a', 'a', 1, 1, 2)", expectedErrno=ERR_PARA_VALUE)
        tdSql.error("select regexp_instr('a', 'a', 1, 1, -1)", expectedErrno=ERR_PARA_VALUE)
        tdSql.error("select regexp_instr('a', 'a', 0)", expectedErrno=ERR_PARA_VALUE)
        tdSql.error("select regexp_instr('a', 'a', 1, 0)", expectedErrno=ERR_PARA_VALUE)
        tdSql.error("select regexp_instr('a', 'a', 1, 1, 0.0)", expectedErrno=ERR_PARA_TYPE)
        tdSql.error("select regexp_instr('a', 'a', 1.5)", expectedErrno=ERR_PARA_TYPE)
        tdSql.error("select regexp_instr('a', 'a', 1, 1, 0, 'Z')", expectedErrno=ERR_PARA_VALUE)
        tdSql.error("select regexp_instr(1, 'a')", expectedErrno=ERR_PARA_TYPE)
        tdSql.error("select regexp_instr('a', '(')", expectedErrno=ERR_REGEX)

    # ------------------------------------------------------------------ REGEXP_REPLACE

    def test_regexp_replace(self):
        """Scalar: REGEXP_REPLACE

        1. Hive three-argument form replaces all matches.
        2. pos, occurrence (0 = all), match_type.
        3. Back references, escapes and the $ edge cases.
        4. Zero-width matches, empty string expr and multi-line.
        5. NCHAR result, result too long, illegal arguments.

        Catalog:
            - Function:Scalar

        Since: v3.5.0.0

        Labels: common,ci,integration,functional

        Jira: 7172587672

        History:
            - 2026-12-20 Added REGEXP_REPLACE coverage from FS.

        """
        self._prepare("rlike_replace")
        self._checks([
            ("select regexp_replace('abc123def456', '[0-9]+', '#')", "abc#def#"),
            ("select regexp_replace('abc123def456', '[0-9]+', '#', 1, 1)", "abc#def456"),
            ("select regexp_replace('abc123def456', '[0-9]+', '#', 1, 2)", "abc123def#"),
            ("select regexp_replace('abc123def456', '[0-9]+', '#', 1, 3)", "abc123def456"),
            ("select regexp_replace('abc123def456', '[0-9]+', '#', 5)", "abc1#def#"),
            ("select regexp_replace('2026-12-18', '([0-9]+)-([0-9]+)-([0-9]+)', '$3/$2/$1')", "18/12/2026"),
            ("select regexp_replace('Hello', 'L+', '_', 1, 0, 'i')", "He_o"),
            ("select regexp_replace('Hello', 'L+', '_')", "Hello"),
            ("select regexp_replace('abc', 'x', 'y')", "abc"),
            ("select regexp_replace('abc', 'b', '')", "ac"),
            ("select regexp_replace('abc', 'b', '$0$0')", "abbc"),
            # $ and \ edge cases
            ("select regexp_replace('abc', 'b', '$x')", "a$xc"),
            ("select regexp_replace('abc', 'b', 'x$')", "ax$c"),
            ("select regexp_replace('abc', '(b)', '$10')", "ab0c"),
            ("select regexp_replace('abc', 'b', '\\\\$0')", "a$0c"),
            ("select regexp_replace('abc', 'b', '\\\\\\\\')", "a\\c"),
            ("select regexp_replace('abc', 'b', 'q\\\\a')", "aqac"),
            # capture group that did not take part
            ("select regexp_replace('ac', 'a(x)?c', '[$1]')", "[]"),
            # zero-width matches
            ("select regexp_replace('abc', 'x*', '-')", "-a-b-c-"),
            ("select regexp_replace('abc', 'x*', '-', 4)", "abc-"),
            ("select regexp_replace('abc', 'x*', '-', 5)", "abc"),
            ("select regexp_replace('', 'x*', '-')", "-"),
            ("select regexp_replace('', 'x*', '-', 2)", ""),
            ("select regexp_replace('abc', '', '-')", "-a-b-c-"),
            ("select regexp_replace('a\nb\nc', '^', '>', 1, 0, 'm')", ">a\n>b\n>c"),
            ("select regexp_replace('你好abc', '好', '坏')", "你坏abc"),
            ("select regexp_replace('你好abc', '.', '-', 2, 1)", "你-abc"),
            ("select regexp_replace(cast('abc123' as nchar(20)), '[0-9]', '#')", "abc###"),
            ("select regexp_replace('abc123', '[0-9]', cast('#' as nchar(2)))", "abc###"),
            # parentheses inside a POSIX class are plain characters, so the pattern has no capture group
            ("select regexp_replace('1', '[[:digit:]()]', '$0')", "1"),
            ("select regexp_replace('a(1)', '[[:digit:]()]', '')", "a"),
            ("select regexp_replace('ab', '(a)(b)', '$2$1')", "ba"),
            # NCHAR result longer than 4094 characters is legal (65516 bytes is the limit, not characters)
            ("select length(regexp_replace(cast(repeat('a', 5000) as nchar(6000)), 'z', 'x'))", 20000),
            ("select regexp_replace(NULL, 'a', 'b')", None),
            ("select regexp_replace('a', NULL, 'b')", None),
            ("select regexp_replace('a', 'a', NULL)", None),
            ("select regexp_replace('a', 'a', 'b', NULL)", None),
            ("select regexp_replace('a', 'a', 'b', 1, NULL)", None),
            ("select regexp_replace('a', 'a', 'b', 1, 0, NULL)", None),
            # NULL wins over an out-of-range or bad capture reference
            ("select regexp_replace(NULL, 'a', '$5', 0)", None),
            ("select regexp_replace('a', 'a', NULL, 0)", None),
        ])
        tdSql.query("select regexp_replace('abc', 'b', 'x')")
        tdSql.checkData(0, 0, "axc")
        tdSql.query("select regexp_replace(cast('abc' as nchar(8)), 'b', 'x')")
        tdSql.checkData(0, 0, "axc")

        # errors
        tdSql.error("select regexp_replace('a', 'a')", expectedErrno=ERR_PARA_NUM)
        tdSql.error("select regexp_replace('a','a','b',1,0,'i',1)", expectedErrno=ERR_PARA_NUM)
        tdSql.error("select regexp_replace('abc', 'b', '$2')", expectedErrno=ERR_PARA_VALUE)
        tdSql.error("select regexp_replace('abc', '(b)', '$2')", expectedErrno=ERR_PARA_VALUE)
        tdSql.error("select regexp_replace('1', '[[:digit:]()]', '$1')", expectedErrno=ERR_PARA_VALUE)
        tdSql.error("select regexp_replace('abc', 'b', 'x', 0)", expectedErrno=ERR_PARA_VALUE)
        tdSql.error("select regexp_replace('abc', 'b', 'x', 1, -1)", expectedErrno=ERR_PARA_VALUE)
        tdSql.error("select regexp_replace('abc', 'b', 'x', 1.5)", expectedErrno=ERR_PARA_TYPE)
        tdSql.error("select regexp_replace('abc', 'b', 'x', 1, 1.0)", expectedErrno=ERR_PARA_TYPE)
        tdSql.error("select regexp_replace('abc', 'b', 'x', 1, 0, 'z')", expectedErrno=ERR_PARA_VALUE)
        tdSql.error("select regexp_replace(1, 'a', 'b')", expectedErrno=ERR_PARA_TYPE)
        tdSql.error("select regexp_replace('a', 'a', 1)", expectedErrno=ERR_PARA_TYPE)
        tdSql.error("select regexp_replace('a', '(', 'b')", expectedErrno=ERR_REGEX)

        # replacement may be a column, the pattern may not
        tdSql.execute("create table t (ts timestamp, s binary(32), r binary(8), p binary(8))")
        tdSql.execute("insert into t values (1700000000000, 'abc', 'X', 'b') (1700000001000, 'abc', 'YY', 'b')")
        tdSql.query("select regexp_replace(s, 'b', r) from t order by ts")
        tdSql.checkData(0, 0, "aXc")
        tdSql.checkData(1, 0, "aYYc")
        tdSql.error("select regexp_replace(s, p, 'x') from t")

        # the result is larger than the declared source length but still bounded by the column limit
        tdSql.query("select length(regexp_replace('aaaa', 'a', 'bbbbbbbbbb'))")
        tdSql.checkData(0, 0, 40)
        big = "x" * 40000
        tdSql.execute("create table big (ts timestamp, s varchar(60000))")
        tdSql.execute(f"insert into big values (1700000000000, '{big}')")
        tdSql.error("select regexp_replace(s, 'x', 'yy') from big", expectedErrno=ERR_BUFFER)

        # tag clean-up style usage
        tdSql.execute("create stable m (ts timestamp, v int) tags (loc binary(64))")
        tdSql.execute("create table m1 using m tags ('California.SanFrancisco')")
        tdSql.execute("create table m2 using m tags ('Texas.Houston')")
        tdSql.execute("insert into m1 values (1700000000000, 1)")
        tdSql.execute("insert into m2 values (1700000000000, 1)")
        tdSql.query("select distinct regexp_replace(loc, '^[A-Za-z]+[.]', '') c from m order by c")
        tdSql.checkRows(2)
        tdSql.checkData(0, 0, "Houston")
        tdSql.checkData(1, 0, "SanFrancisco")

    # ------------------------------------------------------------------ match_type / charset

    def test_regexp_match_type_and_charset(self):
        """Scalar: m / n / u combinations, multi-line search start and multi-byte characters

        1. Default and n let '.' cross a newline on Linux, m stops it and n cannot undo that.
        2. m anchors at every line start and end, also from a search start after a newline.
        3. Positions count characters, including 4-byte characters and NCHAR.
        4. u is accepted and changes nothing.

        Catalog:
            - Function:Scalar

        Since: v3.5.0.0

        Labels: common,ci,integration,functional

        Jira: 7172587672

        History:
            - 2026-12-20 Added match_type and charset coverage from FS 4.6 / 4.7.

        """
        import platform
        import sys

        self._prepare("rlike_mt")
        if platform.libc_ver()[0] == "glibc":
            # GNU word assertions need the character before the search offset.
            self._checks([
                (r"select regexp_replace('abab', '\\bab', 'X')", "Xab"),
                (r"select regexp_substr('abab', '\\bab', 3)", None),
                (r"select regexp_substr('abab', '\\Bab', 3)", "ab"),
                (r"select regexp_instr('abab ab', '\\<ab', 1, 2)", 6),
                (r"select regexp_instr('ab cd', '\\>', 3)", 3),
                (r"select regexp_replace('abab ab', '\\b(a)(b)', '$2$1')", "baab ba"),
            ])

        posix = sys.platform != "win32"
        if posix:
            # POSIX ERE: '.' matches a newline unless REG_NEWLINE (m) is set; n cannot override m.
            self._checks([
                ("select regexp_substr('a\nb', 'a.b')", "a\nb"),
                ("select regexp_substr('a\nb', 'a.b', 1, 1, 'n')", "a\nb"),
                ("select regexp_substr('a\nb', 'a.b', 1, 1, 'm')", None),
                ("select regexp_substr('a\nb', 'a.b', 1, 1, 'mn')", None),
            ])

        self._checks([
            ("select regexp_replace('a\nb\nc', '^.', 'X', 1, 0, 'm')", "X\nX\nX"),
            ("select regexp_replace('a\nb\nc', '^.', 'X', 1, 2, 'm')", "a\nX\nc"),
            ("select regexp_replace('a\nb\nc', '$', '!', 1, 0, 'm')", "a!\nb!\nc!"),
            ("select regexp_replace('a\nb\nc', '^.', 'X')", "X\nb\nc"),
            ("select regexp_instr('a\nb\nc', '^.', 1, 3, 0, 'm')", 5),
            ("select regexp_substr('a\nb', '^b', 3, 1, 'm')", "b"),
            ("select regexp_substr('a\nb', '^b', 3)", None),
            ("select regexp_substr('ab', '^b', 2, 1, 'm')", None),
            ("select regexp_like('a\nb', '^b$', 'm')", True),
            ("select regexp_like('a\nb', '^b$')", False),
            # u only restricts line terminators to \n, which is all the engine knows
            ("select regexp_substr('abc', 'b', 1, 1, 'u')", "b"),
            ("select regexp_replace('a\nb', '^b', 'X', 1, 0, 'mu')", "a\nX"),
        ])

        # multi-byte characters: positions are characters, not bytes
        self._checks([
            ("select regexp_instr('你好abc', 'abc')", 3),
            ("select regexp_substr('你好abc', '.', 2)", "好"),
            ("select regexp_replace('你好abc', '好', '坏')", "你坏abc"),
            ("select regexp_replace('a😀b', '😀', 'X')", "aXb"),
            ("select regexp_instr('a😀b', 'b')", 3),
            ("select regexp_substr('a😀b', '.', 2)", "😀"),
            ("select regexp_instr(cast('你好abc' as nchar(10)), 'abc')", 3),
            ("select regexp_substr(cast('你好abc' as nchar(10)), '好')", "好"),
            ("select regexp_instr(cast('a😀b' as nchar(10)), 'b')", 3),
            ("select regexp_replace(cast('a😀b' as nchar(10)), 'b', 'X')", "a😀X"),
            ("select regexp_like(cast('你' as nchar(4)), '^.$')", True),
            ("select regexp_like('你', '^.$')", True),
        ])

        # NCHAR and VARCHAR mixed in a call
        self._checks([
            ("select regexp_replace(cast('abc' as nchar(8)), 'b', '你')", "a你c"),
            ("select regexp_replace('abc', 'b', cast('你' as nchar(4)))", "a你c"),
        ])
        tdSql.query("select regexp_replace(cast('abc' as nchar(8)), 'b', 'x')")
        tdSql.checkDataType(0, 0, "NCHAR")
        tdSql.query("select regexp_replace('abc', 'b', 'x')")
        tdSql.checkDataType(0, 0, "VARCHAR")
        tdSql.query("select regexp_substr(cast('abc' as nchar(8)), 'b')")
        tdSql.checkDataType(0, 0, "NCHAR")

        # a non-ASCII constant pattern is validated by the executor; a bad one still fails the statement
        tdSql.error("select regexp_like('你好', '你(')", expectedErrno=ERR_REGEX)
        tdSql.error("select regexp_replace('你好', '[你', 'x')", expectedErrno=ERR_REGEX)

    def _ensure_gbk_locale(self):
        """Make a GBK locale visible to the regex engine, building a private one when the host has none.

        The engine matches in a locale of the connection charset and finds it through the system locale
        archive or LOCPATH. CI images only generate en_US.UTF-8, so compile zh_CN.GBK into a temp directory.
        Constant expressions are folded by the client library inside this process, so LOCPATH is set here.
        """
        import os
        import subprocess
        import tempfile

        if os.name == "nt" or os.environ.get("LOCPATH"):
            return
        listed = subprocess.run(["locale", "-a"], capture_output=True, text=True, timeout=10).stdout
        if any(n.lower().endswith((".gbk", ".cp936")) for n in listed.split()):
            return
        path = tempfile.mkdtemp(prefix="gbk_locale_")
        result = subprocess.run(["localedef", "-i", "zh_CN", "-c", "-f", "GBK", os.path.join(path, "zh_CN.GBK")],
                                capture_output=True, text=True, timeout=120)
        if os.path.isdir(os.path.join(path, "zh_CN.GBK")):
            os.environ["LOCPATH"] = path
        else:
            tdLog.info(f"cannot build a private GBK locale: {result.stderr.strip()[:200]}")

    def _gbk_rows(self, sql):
        """Run sql on a GBK connection. Returns None when the host has no GBK locale for the regex engine."""
        with closing(taos.connect(host=self.host, port=self.port, charset="GBK")) as conn:
            with closing(conn.cursor()) as cursor:
                try:
                    cursor.execute(sql)
                except Exception as e:
                    if "0x8000014B" in str(e) or "onversion" in str(e):
                        return None
                    raise
                return cursor.fetchall()

    def test_regexp_replace_gbk_tail_bytes(self):
        """Scalar: REGEXP_REPLACE on a GBK connection treats 0x5C / 0x24 trail bytes as part of a character

        1. A GBK character whose second byte is 0x5C is not an escape character in the replacement.
        2. A '$0' that follows such a character is still expanded exactly once.
        3. A real backslash before '$' still escapes it.
        4. Positions count GBK characters, not bytes.

        Catalog:
            - Function:Scalar

        Since: v3.5.0.0

        Labels: common,ci,integration,functional

        Jira: 7172587672

        History:
            - 2026-12-20 Added GBK trail byte regression for the replacement parser.

        """
        # char(129,92) is the GBK character 0x815C: its second byte equals '\'.
        gbk = "cast(char(129,92) as varchar(10))"
        self._ensure_gbk_locale()
        if self._gbk_rows("select regexp_like('abc', 'b')") is None:
            tdLog.info("no GBK locale on this host, skip the GBK trail byte checks")
            return

        def hexs(expr):
            rows = self._gbk_rows(f"select hex({expr})")
            return rows[0][0]

        # the trail byte 0x5C is not an escape: the character is copied whole
        assert hexs(f"regexp_replace('abc', 'b', {gbk})") == "61815C63"
        # '$0' after the character expands to the match, once
        assert hexs(f"regexp_replace('abc', 'b', cast(char(129,92,36,48) as varchar(10)))") == "61815C6263"
        # an ordinary digit after the character stays literal
        assert hexs(f"regexp_replace('abc', 'b', cast(char(129,92,49) as varchar(10)))") == "61815C3163"
        # a real backslash still escapes the dollar sign
        assert hexs("regexp_replace('abc', 'b', cast(char(92,36,48) as varchar(10)))") == "61243063"
        # positions are characters, not bytes
        rows = self._gbk_rows("select regexp_instr(cast(char(129,92,98) as varchar(10)), 'b')")
        assert rows[0][0] == 2
        assert hexs("regexp_substr(cast(char(129,92,98) as varchar(10)), '.', 2)") == "62"

    # ------------------------------------------------------------------ contexts

    def test_regexp_contexts(self):
        """Scalar: regexp functions in query contexts

        1. group by, order by, aggregate arguments, subquery and view.
        2. A repeated pattern with different match_type must not share compiled state.
        3. REGEXP_REPLACE tag expression syntax remains valid.

        Catalog:
            - Function:Scalar

        Since: v3.5.0.0

        Labels: common,ci,integration,functional

        Jira: 7172587672

        History:
            - 2026-12-20 Added regexp context coverage from FS.

        """
        self._prepare("rlike_ctx")
        tdSql.execute("create stable st (ts timestamp, name binary(32), n int) tags (t1 binary(32))")
        tdSql.execute("create table c1 using st tags ('aaa-bbb')")
        tdSql.execute("create table c2 using st tags ('ccc-ddd')")
        tdSql.execute(
            "insert into c1 values (1700000000000, 'Alpha1', 1) (1700000001000, 'beta22', 2) (1700000002000, 'ALPHA333', 3)"
        )
        tdSql.execute("insert into c2 values (1700000003000, 'gamma', 4)")

        # same pattern, different options in one statement
        tdSql.query(
            "select count(*), sum(case when regexp_like(name, 'alpha', 'i') then 1 else 0 end),"
            " sum(case when regexp_like(name, 'alpha') then 1 else 0 end) from st"
        )
        tdSql.checkData(0, 0, 4)
        tdSql.checkData(0, 1, 2)
        tdSql.checkData(0, 2, 0)

        tdSql.query(
            "select regexp_substr(name, '[0-9]+') d, count(*) from st group by regexp_substr(name, '[0-9]+') order by d"
        )
        tdSql.checkRows(4)

        tdSql.query("select max(cast(regexp_substr(name, '[0-9]+') as int)) from st")
        tdSql.checkData(0, 0, 333)

        tdSql.query("select name from st order by regexp_instr(name, '[0-9]+') desc, ts limit 1")
        tdSql.checkRows(1)

        tdSql.query("select count(*) from (select regexp_replace(name, '[0-9]+', '') x from st) where x rlike '^[A-Za-z]+$'")
        tdSql.checkData(0, 0, 4)

        tdSql.execute("create view v_re as select ts, regexp_replace(name, '[0-9]+', '#') as r from st")
        tdSql.query("select r from v_re order by ts limit 2")
        tdSql.checkData(0, 0, "Alpha#")
        tdSql.checkData(1, 0, "beta#")

        # the tag expression form of REGEXP_REPLACE still works
        tdSql.execute("alter table using st set tag t1=REGEXP_REPLACE(t1, '-', '_') where tbname = 'c1'")
        tdSql.query("select t1 from c1 limit 1")
        tdSql.checkData(0, 0, "aaa_bbb")
        # and the same name is now an ordinary function in a query
        tdSql.query("select regexp_replace(t1, '_', '-') from c1 limit 1")
        tdSql.checkData(0, 0, "aaa-bbb")

        # regression: MATCH / NMATCH / REGEXP_EXTRACT / REGEXP_IN_SET unchanged
        self._checks([
            ("select 'abc' match 'b'", True),
            ("select 'abc' nmatch 'b'", False),
            ("select regexp_extract('abc123', '([0-9]+)', 1)", "123"),
            ("select regexp_in_set('[0-9]+', 'abc,abc123,[A-Z]+')", 2),
            ("select regexp_in_set('abc', 'xyz,abc,def')", 2),
        ])

    def test_regexp_virtual_table(self):
        """RLIKE and the REGEXP_* functions on a virtual table

        1. Verify REGEXP_SUBSTR, REGEXP_REPLACE, REGEXP_INSTR, and RLIKE on a mapped column.
        2. Check row counts with RLIKE and NOT RLIKE filters on the virtual supertable.

        Catalog:
            - Function:Scalar

        Since: v3.5.0.0

        Labels: common,ci

        Jira: 7172587672

        History:
            - 2026-12-20 Added
        """
        self._prepare("db_re_vt")
        tdSql.execute("create table src (ts timestamp, s varchar(32))")
        tdSql.execute("insert into src values (now, 'abc123')")
        tdSql.execute(
            "create stable vst (ts timestamp, s varchar(32)) tags (g int) virtual 1"
        )
        tdSql.execute("create vtable v1 (s from db_re_vt.src.s) using vst tags (1)")

        tdSql.query("select regexp_substr(s, '[0-9]+') from v1")
        tdSql.checkData(0, 0, "123")
        tdSql.query("select regexp_replace(s, '[0-9]+', '#') from v1")
        tdSql.checkData(0, 0, "abc#")
        tdSql.query("select regexp_instr(s, '[0-9]+') from v1")
        tdSql.checkData(0, 0, 4)
        tdSql.query("select s rlike '^abc' from v1")
        tdSql.checkData(0, 0, True)
        tdSql.query("select count(*) from vst where s rlike '[0-9]+$'")
        tdSql.checkData(0, 0, 1)
        tdSql.query("select count(*) from vst where s not rlike '[0-9]+$'")
        tdSql.checkData(0, 0, 0)

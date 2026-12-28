# Copyright (c) 2026 TAOS Data, Inc. <jhtao@taosdata.com>
#
# SPDX-License-Identifier: AGPL-3.0-or-later
#
# This program is free software: you can use, redistribute, and/or modify
# it under the terms of the GNU Affero General Public License, version 3
# or later ("AGPL-3.0-or-later"), as published by the Free Software Foundation.
#
# This program is distributed in the hope that it will be useful, but WITHOUT
# ANY WARRANTY; without even the implied warranty of MERCHANTABILITY or FITNESS
# FOR A PARTICULAR PURPOSE. See the GNU Affero General Public License.
#
# You should have received a copy of the GNU Affero General Public License
# along with this program. If not, see <http://www.gnu.org/licenses/>.

import time

from new_test_framework.utils import tdLog, tdSql


class TestTagIndexOperators:
    DB = "idx_tag_ops"

    def setup_class(cls):
        tdLog.debug(f"start to execute {__file__}")
        tdSql.execute(f"drop database if exists {cls.DB}")
        tdSql.execute(f"create database {cls.DB} vgroups 1")
        tdSql.execute(f"use {cls.DB}")
        tdSql.execute(
            "create stable st (ts timestamp, v int) tags "
            "(t1 int, t2 int, t3 varchar(20), t4 bigint, t5 nchar(20), t6 double, t7 int)"
        )
        tdSql.execute("create index idx_t2 on st (t2)")
        tdSql.execute("create index idx_t3 on st (t3)")
        tdSql.execute("create index idx_t4 on st (t4)")
        tdSql.execute("create index idx_t5 on st (t5)")
        tdSql.execute("create index idx_t6 on st (t6)")
        # t7 intentionally has no tag index, to exercise the full tag-filter fallback.
        for i in range(8):
            tdSql.execute(
                f"create table ct{i} using st tags({i}, {i}, 'val{i}', {i * 100}, 'nch{i}', {i}.5, {i * 10})"
            )
            tdSql.execute(f"insert into ct{i} values(now, {i})")
        for i in range(8, 10):
            tdSql.execute(
                f"create table ct{i} using st tags({i}, null, null, {i * 100}, null, {i}.5, null)"
            )
            tdSql.execute(f"insert into ct{i} values(now, {i})")

    def teardown_class(cls):
        tdSql.execute(f"drop database if exists {cls.DB}")

    @staticmethod
    def _count(sql, expected):
        tdSql.query(sql)
        tdSql.checkRows(1)
        tdSql.checkData(0, 0, expected)

    @staticmethod
    def _count_value(sql):
        tdSql.query(sql)
        tdSql.checkRows(1)
        return int(tdSql.getData(0, 0))

    @staticmethod
    def _assert_tag_index(sql, expected=True, timeout=60.0):
        # Index metadata propagation to the planner is asynchronous after CREATE/DROP INDEX.
        deadline = time.time() + timeout
        while True:
            tdSql.query(f"explain verbose true {sql}")
            plan_text = "\n".join(str(tdSql.getData(i, 0)) for i in range(tdSql.queryRows))
            has_tag_index = "Tag Index Filter" in plan_text
            if has_tag_index == expected:
                return
            if time.time() >= deadline:
                raise AssertionError(
                    f"expected Tag Index Filter={expected} for query: {sql}\nplan:\n{plan_text}"
                )
            time.sleep(0.2)

    def test_in_operator(self):
        """Tag index pushdown for IN operator

        1. Verify IN on indexed integer, bigint, double, varchar, and nchar tag columns returns the right rows
        2. Verify IN with string literals converted to numeric tags and empty matches
        3. Verify mixed-type IN literals that share raw bytes (BIGINT/DOUBLE) keep separate probes
        4. Verify IN combined with AND/OR
        5. Verify EXPLAIN reports Tag Index Filter for IN conditions

        Catalog:
            - Index

        Since: v3.5.0.0

        Labels: common,ci,integration,functional

        Jira: None

        History:
            - 2026-12-16 Yihao Deng Add tag index operator pushdown coverage for Feishu feature 6554491996

        """
        tdSql.execute(f"use {self.DB}")
        self._count("select count(*) from st where t2 in (1,3,5)", 3)
        self._count("select count(*) from st where t4 in (100,300,500)", 3)
        self._count("select count(*) from st where t3 in ('val1','val3','val5')", 3)
        self._count("select count(*) from st where t5 in ('nch1','nch3','nch5')", 3)
        self._count("select count(*) from st where t6 in (1.5,3.5)", 2)
        self._count("select count(*) from st where t6 in ('1.5','3.5')", 2)
        self._count("select count(*) from st where t2 in ('1','3')", 2)
        self._count(
            "select count(*) from st where t6 in ('100000000000000000000000000000000000000000000000')", 0
        )

        # BIGINT 4611686018427387904 and DOUBLE 2.0 share the same raw 8 bytes; both probes must survive.
        tdSql.execute("create stable stdedup (ts timestamp, v int) tags (d double)")
        tdSql.execute(
            "create table dd0 using stdedup tags(2.0) "
            "dd1 using stdedup tags(4611686018427387904.0)"
        )
        tdSql.execute("insert into dd0 values(now, 0) dd1 values(now, 1)")
        # Invalid numeric text converts to 0 consistently with the scalar tag filter.
        self._count("select count(*) from st where t2 in ('abc')", 1)
        self._count("select count(*) from stdedup where d in (4611686018427387904, 2.0)", 2)
        self._count("select count(*) from stdedup where d in (2.0, 4611686018427387904)", 2)
        self._count("select count(*) from st where t2 in (1,3,9999)", 2)
        self._count("select count(*) from st where t2 in (100,200)", 0)
        self._count("select count(*) from st where t2 in (1,3,5) and t3 = 'val3'", 1)
        self._count("select count(*) from st where t2 in (1,3) or t2 in (6,7)", 4)
        self._count("select count(*) from st where t2 in (1,3,5) or t2 is null", 5)

        self._assert_tag_index("select count(*) from st where t2 in (1,3)")

    def test_logic_combinations(self):
        """Tag index pushdown for AND/OR combinations

        1. Verify paired range conditions (BETWEEN style) intersect candidates correctly
        2. Verify a supported conjunct alongside an unsupported conjunct returns exact rows
        3. Verify OR with an unsupported branch falls back without losing rows

        Catalog:
            - Index

        Since: v3.5.0.0

        Labels: common,ci,integration,functional

        Jira: None

        History:
            - 2026-12-16 Yihao Deng Add tag index operator pushdown coverage for Feishu feature 6554491996

        """
        tdSql.execute(f"use {self.DB}")
        self._count("select count(*) from st where t2 >= 2 and t2 <= 4", 3)
        self._count("select count(*) from st where t2 between 2 and 4", 3)
        self._count("select count(*) from st where t2 >= 2 and t2 <= 4 and t3 = 'val3'", 1)
        self._count("select count(*) from st where t2 >= 2 and t2 <= 4 or t2 = 7", 4)
        self._count("select count(*) from st where t2 = 1 and t2 = 2", 0)
        self._count("select count(*) from st where t2 = 1 or t2 = 2", 2)
        self._count("select count(*) from st where t2 > 0 and t3 like 'val1%'", 1)
        self._count("select count(*) from st where t2 in (1,3) and t3 like 'val%'", 2)
        self._count("select count(*) from st where t2 > 5 or t3 like 'val1%'", 3)
        self._count("select count(*) from st where t2 > 5 and not (t2 = 6)", 1)
        self._count("select count(*) from st where (t2 > 0 and t3 like 'val1%') or t2 = 7", 2)
        self._assert_tag_index("select count(*) from st where t2 >= 2 and t2 <= 4")
        self._assert_tag_index("select count(*) from st where t2 between 2 and 4")
        # Partial AND pushdown: EXPLAIN mirrors indexFilter (AND needs one indexable branch).
        self._assert_tag_index("select count(*) from st where t2 > 0 and t3 like 'val1%'")
        self._assert_tag_index("select count(*) from st where t2 in (1,3) and t3 like 'val%'")
        self._assert_tag_index("select count(*) from st where (t2 > 0 and t3 like 'val1%') or t2 = 7")
        # OR requires every branch indexable; NOT is never indexable.
        self._assert_tag_index("select count(*) from st where t2 > 5 or t3 like 'val1%'", expected=False)
        self._assert_tag_index("select count(*) from st where t2 > 5 or not (t2 = 6)", expected=False)
        self._assert_tag_index("select count(*) from st where not (t2 = 6)", expected=False)

    def test_and_intersection_hardening(self):
        """Tag index AND intersection edge cases and short-circuit behavior

        1. Verify multi-tag AND conditions intersect candidates instead of unioning them
        2. Verify an empty indexed branch in any AND position short-circuits to zero rows
        3. Verify unindexed AND branches before or after an empty indexed branch keep exact rows
        4. Verify unsorted and duplicated IN candidate lists still intersect correctly
        5. Verify OR/NOT semantics are unchanged and empty AND combined with tbname stays empty

        Catalog:
            - Index

        Since: v3.5.0.0

        Labels: common,ci,integration,functional

        Jira: None

        History:
            - 2026-12-28 Yihao Deng Add AND intersection edge coverage for Feishu defect 7254002953

        """
        tdSql.execute(f"use {self.DB}")
        # Multi-index AND must intersect, not union.
        self._count("select count(*) from st where t2 = 1 and t3 = 'val1'", 1)
        self._count("select count(*) from st where t2 = 1 and t3 = 'val2'", 0)
        self._count("select count(*) from st where t2 in (1,3) and t3 in ('val1','val3')", 2)

        # Empty indexed branch in any AND position short-circuits to zero rows.
        self._count("select count(*) from st where t2 = 99 and t3 = 'val1'", 0)
        self._count("select count(*) from st where t2 = 99 and t2 <= 4", 0)
        self._count("select count(*) from st where t2 in (1,3) and t2 = 99", 0)
        self._count("select count(*) from st where t2 in (1,3) and t3 = 'val3' and t2 = 99", 0)
        self._count("select count(*) from st where t2 <= 4 and t2 = 99 and t3 = 'val1'", 0)
        self._count("select count(*) from st where t2 = 99 and t3 like 'val%'", 0)

        # Unindexed AND branch before or after an empty indexed branch keeps exact rows.
        self._count("select count(*) from st where t7 = 10 and t2 = 99", 0)
        self._count("select count(*) from st where t2 = 99 and t7 = 10", 0)
        self._count("select count(*) from st where t7 = 10 and t2 = 1", 1)
        self._count("select count(*) from st where t7 = 10 and t2 = 3", 0)
        self._count("select count(*) from st where t7 is not null and t2 = 99", 0)

        # Unsorted and duplicated candidate lists still intersect correctly.
        self._count("select count(*) from st where t2 in (3,1,1) and t2 <= 5", 2)
        self._count(
            "select count(*) from st where t2 in (5,1,3,1) and "
            "t3 in ('val3','val1','val5','val1')",
            3,
        )
        self._count("select count(*) from st where t3 in ('val5','val1','val1') and t2 in (5,1,1)", 2)
        self._count("select count(*) from st where t2 in (3,3,3) and t2 in (1,3)", 1)

        # OR/NOT semantics are unchanged.
        self._count("select count(*) from st where t2 = 1 or t2 = 2", 2)
        self._count("select count(*) from st where t2 = 1 or t3 = 'val2'", 2)
        self._count("select count(*) from st where not (t2 = 1)", 7)
        self._count("select count(*) from st where t2 > 5 and not (t2 = 6)", 1)

        # Empty AND combined with tbname or IS NULL stays empty.
        self._count("select count(*) from st where t2 = 99 and tbname = 'ct1'", 0)
        self._count("select count(*) from st where tbname = 'ct1' and t2 = 99", 0)
        self._count("select count(*) from st where t2 = 99 and t2 in (1,99)", 0)
        self._count("select count(*) from st where t2 is null and t2 = 1", 0)

        self._assert_tag_index("select count(*) from st where t2 = 1 and t3 = 'val1'")
        self._assert_tag_index("select count(*) from st where t2 = 99 and t2 <= 4")
        self._assert_tag_index("select count(*) from st where t2 = 99 and t3 like 'val%'")
        self._assert_tag_index("select count(*) from st where t2 in (3,1,1) and t2 <= 5")
        self._assert_tag_index("select count(*) from st where not (t2 = 1)", expected=False)

    def test_literal_on_left_comparisons(self):
        """Tag index pushdown for comparisons with the literal on the left

        1. Verify literal-on-left comparison forms are normalized and return the right rows
        2. Verify both numeric and string tag columns support the mirrored form

        Catalog:
            - Index

        Since: v3.5.0.0

        Labels: common,ci,integration,functional

        Jira: None

        History:
            - 2026-12-16 Yihao Deng Add tag index operator pushdown coverage for Feishu feature 6554491996

        """
        tdSql.execute(f"use {self.DB}")
        self._count("select count(*) from st where 5 < t2", 2)
        self._count("select count(*) from st where 5 <= t2", 3)
        self._count("select count(*) from st where 5 > t2", 5)
        self._count("select count(*) from st where 5 >= t2", 6)
        self._count("select count(*) from st where 5 = t2", 1)
        self._count("select count(*) from st where 'val3' = t3", 1)
        self._count("select count(*) from st where 'val3' < t3", 4)
        self._assert_tag_index("select count(*) from st where 5 < t2")
        self._assert_tag_index("select count(*) from st where 5 = t2")
        self._assert_tag_index("select count(*) from st where 'val3' = t3")

    def test_null_operators(self):
        """Tag index pushdown for IS NULL and IS NOT NULL

        1. Verify IS NULL and IS NOT NULL on indexed tag columns with and without NULL rows
        2. Verify NULL operators combine with AND/OR and equality conditions

        Catalog:
            - Index

        Since: v3.5.0.0

        Labels: common,ci,integration,functional

        Jira: None

        History:
            - 2026-12-16 Yihao Deng Add tag index operator pushdown coverage for Feishu feature 6554491996

        """
        tdSql.execute(f"use {self.DB}")
        self._count("select count(*) from st where t2 is null", 2)
        self._count("select count(*) from st where t2 is not null", 8)
        self._count("select count(*) from st where t3 is null", 2)
        self._count("select count(*) from st where t3 is not null", 8)
        self._count("select count(*) from st where t5 is null", 2)
        self._count("select count(*) from st where t2 is null and t3 is null", 2)
        self._count("select count(*) from st where t2 is null or t2 is not null", 10)
        self._count("select count(*) from st where t2 is null and t2 = 5", 0)
        self._count("select count(*) from st where t2 is not null and t2 < 5", 5)
        self._count("select count(*) from st where t4 is null", 0)
        self._count("select count(*) from st where t4 is not null", 10)

        self._assert_tag_index("select count(*) from st where t2 is null")
        self._assert_tag_index("select count(*) from st where t2 is not null")
        self._assert_tag_index("select count(*) from st where t4 is null")

    def test_condition_traversal_completeness(self):
        """Tag condition traversal fallback and type/expression completeness

        1. Verify every supported operator and type combination uses the index with exact rows
        2. Verify unsupported expressions, type mismatches, subqueries, constants and column-to-column
           comparisons fall back safely by comparing indexed columns with unindexed mirror tags
        3. Verify EXPLAIN reports Tag Index Filter only when the traversal can index the condition

        Catalog:
            - Index

        Since: v3.5.0.0

        Labels: common,ci,integration,functional

        Jira: None

        History:
            - 2026-12-16 Yihao Deng Add deep traversal completeness and abnormal fallback coverage (6554491996)

        """
        tdSql.execute(f"use {self.DB}")
        tdSql.execute(
            "create stable stx (ts timestamp, v int) tags ("
            "a int, a_raw int, b int, b_raw int, s varchar(20), s_raw varchar(20), "
            "bo bool, bo_raw bool, d double, d_raw double, "
            "tt timestamp, tt_raw timestamp, nc nchar(20), nc_raw nchar(20))"
        )
        for col in ("b", "s", "bo", "d", "tt", "nc"):
            tdSql.execute(f"create index idx_stx_{col} on stx({col})")

        def lit(v):
            if v is None:
                return "null"
            if isinstance(v, bool):
                return "true" if v else "false"
            if isinstance(v, str):
                return f"'{v}'"
            return str(v)

        rows = [
            (0, 0, "x", "nx", True, 1.5, 1700000000000),
            (1, None, "y", None, False, 2.5, 1700000001000),
            (2, 2, "z", "nz", True, 3.5, 1700000002000),
            (None, 3, None, "nw", None, None, None),
        ]
        for i, (a, b, s, nc, bo, d, tt) in enumerate(rows):
            tags = [
                lit(a), lit(a), lit(b), lit(b), lit(s), lit(s), lit(bo), lit(bo),
                lit(d), lit(d), lit(tt), lit(tt), lit(nc), lit(nc),
            ]
            tdSql.execute(f"create table x{i} using stx tags({','.join(tags)})")
        tdSql.execute(
            "insert into x0 values(now, 0) x1 values(now, 1) "
            "x2 values(now, 2) x3 values(now, 3)"
        )
        # Ensure every created index is visible to the planner before checking plans.
        self._assert_tag_index("select count(*) from stx where a = 0")
        self._assert_tag_index("select count(*) from stx where b = 0")
        self._assert_tag_index("select count(*) from stx where s = 'x'")
        self._assert_tag_index("select count(*) from stx where bo = true")
        self._assert_tag_index("select count(*) from stx where d in (1.5)")
        self._assert_tag_index("select count(*) from stx where tt is null")
        self._assert_tag_index("select count(*) from stx where nc = 'nx'")

        cases = [
            ("int function", "abs(a) = 1", "abs(a_raw) = 1", False),
            ("int arithmetic", "a + 1 = 2", "a_raw + 1 = 2", False),
            ("int unary", "-a = -1", "-a_raw = -1", False),
            ("int multiply", "a * 2 = 4", "a_raw * 2 = 4", False),
            ("int cast column", "cast(a as bigint) = 1", "cast(a_raw as bigint) = 1", False),
            ("int cast literal left", "cast('1' as int) = a", "cast('1' as int) = a_raw", True),
            ("int string mismatch", "a = '1'", "a_raw = '1'", False),
            ("int double mismatch", "a = 1.0", "a_raw = 1.0", False),
            ("column to column equal", "a = b", "a_raw = b_raw", False),
            ("column to column greater", "a > b", "a_raw > b_raw", False),
            ("and unsupported branch", "a = 1 and abs(b) = 0", "a_raw = 1 and abs(b_raw) = 0", True),
            ("partial and arithmetic", "a >= 0 and a + 0 >= 0", "a_raw >= 0 and a_raw + 0 >= 0", True),
            ("or unsupported branch", "a = 1 or abs(a) = 0", "a_raw = 1 or abs(a_raw) = 0", False),
            ("not", "not (a = 1)", "not (a_raw = 1)", False),
            ("not equal", "a != 1", "a_raw != 1", False),
            ("not in", "a not in (1,2)", "a_raw not in (1,2)", False),
            ("in subquery", "a in (select 1)", "a_raw in (select 1)", False),
            ("equal subquery", "a = (select 1)", "a_raw = (select 1)", False),
            ("in mixed types", "a in (1,'2')", "a_raw in (1,'2')", True),
            ("in null element", "a in (1, null)", "a_raw in (1, null)", True),
            ("and constant branch", "a = 1 and (1 = 1)", "a_raw = 1 and (1 = 1)", True),
            ("constant only", "1 = 1", "1 = 1", False),
            ("between", "a between 1 and 2", "a_raw between 1 and 2", True),
            ("literal left comparison", "5 >= a", "5 >= a_raw", True),
            ("literal left not equal", "1 != a", "1 != a_raw", False),
            ("not between", "not (a between 1 and 2)", "not (a_raw between 1 and 2)", False),
            ("int is null", "a is null", "a_raw is null", True),
            ("int is not null", "a is not null", "a_raw is not null", True),
            ("duplicate or branch", "a = 1 or a = 1", "a_raw = 1 or a_raw = 1", True),
            ("overlapping or branch", "a in (1,2) or a = 2", "a_raw in (1,2) or a_raw = 2", True),
            ("not of and", "not (a = 1 and b = 2)", "not (a_raw = 1 and b_raw = 2)", False),
            ("and with not branch", "not (a = 1) and b = 2", "not (a_raw = 1) and b_raw = 2", True),
            ("or with not branch", "not (a = 1) or b = 2", "not (a_raw = 1) or b_raw = 2", False),
            ("is null and is not null", "a is null and b is not null",
             "a_raw is null and b_raw is not null", True),
            ("is null or is null", "a is null or b is null", "a_raw is null or b_raw is null", True),
            ("in or is null", "a in (1,2) or a is null", "a_raw in (1,2) or a_raw is null", True),
            ("case when", "case when a = 1 then 1 else 0 end = 1",
             "case when a_raw = 1 then 1 else 0 end = 1", False),
            ("coalesce", "coalesce(a, 9) = 2", "coalesce(a_raw, 9) = 2", False),
            ("like", "s like 'x%'", "s_raw like 'x%'", False),
            ("not like", "s not like 'x%'", "s_raw not like 'x%'", False),
            ("match", "s match 'x'", "s_raw match 'x'", False),
            ("not match", "s nmatch 'x'", "s_raw nmatch 'x'", False),
            ("and match partial", "a = 1 and s match 'x'", "a_raw = 1 and s_raw match 'x'", True),
            ("or match fallback", "a = 1 or s match 'x'", "a_raw = 1 or s_raw match 'x'", False),
            ("and like partial", "a = 1 and s like 'x%'", "a_raw = 1 and s_raw like 'x%'", True),
            ("string function", "lower(s) = 'x'", "lower(s_raw) = 'x'", False),
            ("string length", "length(s) = 1", "length(s_raw) = 1", False),
            ("string literal left", "'x' = s", "'x' = s_raw", True),
            ("string is null", "s is null", "s_raw is null", True),
            ("string is not null", "s is not null", "s_raw is not null", True),
            ("string cast", "s = cast('x' as nchar(4))", "s_raw = cast('x' as nchar(4))", False),
            ("nchar varchar probe", "nc = 'nx'", "nc_raw = 'nx'", True),
            ("nchar cast probe", "nc = cast('nx' as nchar(4))",
             "nc_raw = cast('nx' as nchar(4))", True),
            ("nchar literal left", "'nx' = nc", "'nx' = nc_raw", True),
            ("nchar is null", "nc is null", "nc_raw is null", True),
            ("nchar is not null", "nc is not null", "nc_raw is not null", True),
            ("bool equal", "bo = true", "bo_raw = true", True),
            ("bool literal left", "false = bo", "false = bo_raw", True),
            ("bool int mismatch", "bo = 1", "bo_raw = 1", False),
            ("bool string mismatch", "bo = 'true'", "bo_raw = 'true'", False),
            ("bool in", "bo in (true,false)", "bo_raw in (true,false)", True),
            ("bool is null", "bo is null", "bo_raw is null", True),
            ("bool is not null", "bo is not null", "bo_raw is not null", True),
            ("double equal fallback", "d = 1.5", "d_raw = 1.5", False),
            ("double range fallback", "d >= 1.5 and d <= 3.5", "d_raw >= 1.5 and d_raw <= 3.5", False),
            ("double in", "d in (1.5,3.5)", "d_raw in (1.5,3.5)", True),
            ("double literal left fallback", "1.5 = d", "1.5 = d_raw", False),
            ("double is null", "d is null", "d_raw is null", True),
            ("double is not null", "d is not null", "d_raw is not null", True),
            ("timestamp int mismatch", "tt = 1700000000000", "tt_raw = 1700000000000", False),
            ("timestamp range mismatch", "tt >= 1700000000000 and tt <= 1700000001000",
             "tt_raw >= 1700000000000 and tt_raw <= 1700000001000", False),
            ("timestamp cast probe", "tt = cast(1700000000000 as timestamp)",
             "tt_raw = cast(1700000000000 as timestamp)", True),
            ("timestamp cast range", "tt >= cast(1700000000000 as timestamp) and tt <= cast(1700000001000 as timestamp)",
             "tt_raw >= cast(1700000000000 as timestamp) and tt_raw <= cast(1700000001000 as timestamp)", True),
            ("timestamp in fallback", "tt in (1700000000000, 1700000002000)",
             "tt_raw in (1700000000000, 1700000002000)", False),
            ("timestamp is null", "tt is null", "tt_raw is null", True),
            ("timestamp is not null", "tt is not null", "tt_raw is not null", True),
        ]
        for name, indexed_cond, raw_cond, expected_plan in cases:
            indexed_sql = f"select count(*) from stx where {indexed_cond}"
            raw_sql = f"select count(*) from stx where {raw_cond}"
            expected = self._count_value(raw_sql)
            got = self._count_value(indexed_sql)
            assert got == expected, (
                f"{name}: indexed result {got} != raw result {expected}\n"
                f"indexed: {indexed_cond}\nraw: {raw_cond}"
            )
            self._assert_tag_index(indexed_sql, expected=expected_plan)
            self._assert_tag_index(raw_sql, expected=False)

        # Mixed indexed/unindexed tag branches in one expression must keep exact results.
        mixed_cases = [
            ("or unindexed branch", "a = 1 or b_raw = 2", "a_raw = 1 or b_raw = 2", False),
            ("and unindexed branch", "a = 1 and b_raw = 2", "a_raw = 1 and b_raw = 2", True),
            ("or unindexed is null", "a is null or s_raw is null",
             "a_raw is null or s_raw is null", False),
        ]
        for name, indexed_cond, raw_cond, expected_plan in mixed_cases:
            indexed_sql = f"select count(*) from stx where {indexed_cond}"
            raw_sql = f"select count(*) from stx where {raw_cond}"
            expected = self._count_value(raw_sql)
            got = self._count_value(indexed_sql)
            assert got == expected, (
                f"{name}: indexed result {got} != raw result {expected}\n"
                f"indexed: {indexed_cond}\nraw: {raw_cond}"
            )
            self._assert_tag_index(indexed_sql, expected=expected_plan)
            self._assert_tag_index(raw_sql, expected=False)

    def test_empty_stable_index_queries(self):
        """Tag index operator queries on a stable with no child tables

        1. Verify equality, IN, range and NULL queries return zero rows on an empty stable
        2. Verify EXPLAIN still reports the tag index path for these supported predicates

        Catalog:
            - Index

        Since: v3.5.0.0

        Labels: common,ci,integration,functional

        Jira: None

        History:
            - 2026-12-16 Yihao Deng Add empty-stable boundary coverage for tag index traversal (6554491996)

        """
        tdSql.execute(f"use {self.DB}")
        tdSql.execute("drop stable if exists stem")
        tdSql.execute("create stable stem (ts timestamp, v int) tags (a int, s varchar(20), bo bool)")
        tdSql.execute("create index idx_stem_s on stem(s)")
        self._assert_tag_index("select count(*) from stem where s = 'x'")
        self._assert_tag_index("select count(*) from stem where a is not null")
        self._assert_tag_index("select count(*) from stem where s is null")
        for cond in (
            "a = 1",
            "a in (1,2)",
            "a is null",
            "a is not null",
            "s = 'x'",
            "s in ('x','y')",
            "s is null",
            "s is not null",
            "bo = true",
        ):
            self._count(f"select count(*) from stem where {cond}", 0)

    def test_json_tag_index(self):
        """JSON tag index path with comparison and logic operators

        1. Verify equality and range predicates on a JSON tag use the live JSON tag index path
        2. Verify OR over two JSON tag equality predicates returns the union
        3. Verify partial AND, NULL, literal-left and long-key JSON paths fall back safely
        4. Verify JSON path IN / NOT IN falls back to full scan without exposing errors
        5. Verify EXPLAIN reports Tag Index Filter for JSON tag predicates

        Catalog:
            - Index

        Since: v3.5.0.0

        Labels: common,ci,integration,functional

        Jira: None

        History:
            - 2026-12-16 Yihao Deng Add regression for JSON tag index path activated by Feishu feature 6554491996

        """
        tdSql.execute(f"use {self.DB}")
        tdSql.execute("create stable stj (ts timestamp, v int) tags (j json)")
        tdSql.execute(
            "create table cj0 using stj tags('{\"a\":1,\"b\":\"x\"}') "
            "cj1 using stj tags('{\"a\":2}') "
            "cj2 using stj tags('{\"a\":null}') "
            "cj3 using stj tags('{}')"
        )
        tdSql.execute(
            "insert into cj0 values(now, 0) cj1 values(now, 1) "
            "cj2 values(now, 2) cj3 values(now, 3)"
        )
        self._count("select count(*) from stj where j->'a' = 1", 1)
        self._count("select count(*) from stj where j->'a' >= 2", 1)
        self._count("select count(*) from stj where j->'a' = 1 or j->'a' = 2", 2)
        self._count("select count(*) from stj where j->'a' = 1 and j->'b' = 'x'", 1)
        self._count("select count(*) from stj where j->'a' = 1 and cast(j->'a' as int) > 0", 1)
        self._count("select count(*) from stj where j->'a' = 1 or cast(j->'a' as int) > 0", 2)
        self._count("select count(*) from stj where j->'a' is null", 2)
        self._count("select count(*) from stj where j->'a' is not null", 2)
        self._count("select count(*) from stj where 1 = j->'a'", 1)
        self._count("select count(*) from stj where j->'b' = 'x'", 1)
        self._count("select count(*) from stj where j contains 'a'", 3)
        self._count("select count(*) from stj where j->'a' in (1,2)", 2)
        self._count("select count(*) from stj where j->'a' in (1)", 1)
        self._count("select count(*) from stj where j->'a' in (1,1,2)", 2)
        self._count("select count(*) from stj where j->'a' in (4,5)", 0)
        self._count("select count(*) from stj where j->'a' in (1,null)", 1)
        self._count("select count(*) from stj where j->'a' in (1,'2')", 1)
        self._count("select count(*) from stj where j->'a' in (4,5,6,7,8,9,10)", 0)
        self._count("select count(*) from stj where j->'a' not in (1)", 1)
        self._count("select count(*) from stj where j->'a' not in (1,2)", 0)
        self._count("select count(*) from stj where j->'a' not in (1,null)", 0)
        self._count("select count(*) from stj where not (j->'a' in (1,2))", 0)
        self._count("select count(*) from stj where j->'a' in (1,2) and v >= 0", 2)
        self._count("select count(*) from stj where j->'a' in (1,2) or v = 3", 3)
        self._count("select count(*) from stj where j->'a' in (1,2) and j->'b' in ('x')", 1)
        self._count("select count(*) from stj where j->'b' in ('x')", 1)
        self._count("select count(*) from stj where j->'missing' in (1,2)", 0)
        self._count("select count(*) from stj where j->'missing' not in (1,2)", 0)
        self._assert_tag_index("select count(*) from stj where j->'a' = 1")
        self._assert_tag_index("select count(*) from stj where j->'a' >= 2")
        self._assert_tag_index("select count(*) from stj where j->'a' = 1 and j->'b' = 'x'")
        self._assert_tag_index("select count(*) from stj where j->'a' = 1 and cast(j->'a' as int) > 0")
        self._assert_tag_index("select count(*) from stj where j->'a' = 1 or cast(j->'a' as int) > 0",
                               expected=False)
        self._assert_tag_index("select count(*) from stj where j->'a' is null", expected=False)
        self._assert_tag_index("select count(*) from stj where j->'a' is not null", expected=False)
        self._assert_tag_index("select count(*) from stj where 1 = j->'a'", expected=False)
        self._assert_tag_index("select count(*) from stj where j contains 'a'", expected=False)
        self._assert_tag_index("select count(*) from stj where j->'a' in (1,2)", expected=False)
        self._assert_tag_index("select count(*) from stj where j->'a' not in (1,2)", expected=False)
        self._assert_tag_index("select count(*) from stj where j->'a' in (1) or j->'b' = 'x'",
                               expected=False)
        long_key_sql = f"select count(*) from stj where j->'{'z' * 200}' = 1"
        self._count(long_key_sql, 0)
        self._assert_tag_index(long_key_sql, expected=False)

    def test_null_operators_multi_leaf(self):
        """IS NULL / IS NOT NULL across multiple tag index leaves

        1. Verify NULL and non-NULL tag-index scans stay correct on a large 200-child-table tag group
        2. Verify IN, range pair and equality still return exact rows on the large stable

        Catalog:
            - Index

        Since: v3.5.0.0

        Labels: common,ci,integration,functional

        Jira: None

        History:
            - 2026-12-16 Yihao Deng Add page-boundary coverage for tag index operator pushdown (6554491996)

        """
        tdSql.execute(f"use {self.DB}")
        tdSql.execute("create stable stm (ts timestamp, v int) tags (a int, b int)")
        tdSql.execute("create index idx_stm_b on stm (b)")
        total = 200
        for start in range(0, total, 50):
            tables = " ".join(
                f"m{i} using stm tags({i}, {i if i % 2 == 0 else 'null'})"
                for i in range(start, min(start + 50, total))
            )
            tdSql.execute(f"create table {tables}")
        for start in range(0, total, 50):
            rows = " ".join(
                f"m{i} values(now, {i})" for i in range(start, min(start + 50, total))
            )
            tdSql.execute(f"insert into {rows}")
        self._count("select count(*) from stm where b is null", 100)
        self._count("select count(*) from stm where b is not null", 100)
        self._count("select count(*) from stm where b in (0,2,4)", 3)
        self._count("select count(*) from stm where b >= 0 and b <= 198", 100)
        self._count("select count(*) from stm where b = 100", 1)

    def test_unsupported_operators_fallback(self):
        """Queries with non-indexable operators keep correct results

        1. Verify !=, NOT IN, LIKE, NOT LIKE, and NOT expressions still return correct rows
        2. Verify an unindexed tag column exercises the fallback path with correct results
        3. Verify EXPLAIN does not claim Tag Index Filter for a pure non-indexable operator

        Catalog:
            - Index

        Since: v3.5.0.0

        Labels: common,ci,integration,functional

        Jira: None

        History:
            - 2026-12-16 Yihao Deng Add tag index operator pushdown coverage for Feishu feature 6554491996

        """
        tdSql.execute(f"use {self.DB}")
        self._count("select count(*) from st where t2 != 5", 7)
        self._count("select count(*) from st where t2 not in (1,3)", 6)
        self._count("select count(*) from st where t3 like 'val%'", 8)
        self._count("select count(*) from st where t3 not like 'val%'", 0)
        self._count("select count(*) from st where t3 like 'val1%'", 1)
        self._count("select count(*) from st where t2 = 1 or not (t2 = 2)", 7)
        self._count("select count(*) from st where t2 != 1 and t3 = 'val1'", 0)
        self._count("select count(*) from st where t2 not in (1, null)", 0)

        # t7 has no tag index: every operator must still fall back correctly.
        self._count("select count(*) from st where t7 in (10,30)", 2)
        self._count("select count(*) from st where t7 is null", 2)
        self._count("select count(*) from st where t7 is not null", 8)
        self._count("select count(*) from st where t7 >= 20 and t7 <= 40", 3)
        self._assert_tag_index("select count(*) from st where t7 in (10,30)", expected=False)
        self._assert_tag_index("select count(*) from st where t2 != 5", expected=False)

    def test_exact_index_filter_accuracy(self):
        """Exact and coarse tag index filter results stay correct after skipping tag recheck

        1. Verify exact single-condition queries (equality, IN, range, string, nchar, bool, double
           IN, empty result, NULL tags) return the right rows when the index result is exact
        2. Verify mixed AND/OR/NOT, unindexed tag columns, LIKE/function fallbacks and tbname
           conditions stay correct when the index result is coarse or not indexable
        3. Verify out-of-range and mixed-type IN probes do not leak truncated candidates

        Catalog:
            - Index

        Since: v3.5.0.0

        Labels: common,ci,integration,functional

        Jira: None

        History:
            - 2026-12-28 Yihao Deng Add accurate/coarse tag index filter status regression (7256297029)

        """
        tdSql.execute(f"use {self.DB}")
        self._count("select count(*) from st where t1 = 1", 1)
        self._count("select count(*) from st where t1 = 99", 0)
        self._count("select count(*) from st where t1 in (1,3,5)", 3)
        self._count("select count(*) from st where t1 in (99,100)", 0)
        self._count("select count(*) from st where t1 >= 2 and t1 <= 4", 3)

        self._count("select count(*) from st where t3 = 'val3'", 1)
        self._count("select count(*) from st where t3 in ('val1','val3')", 2)
        self._count("select count(*) from st where t3 = 'missing'", 0)
        self._count("select count(*) from st where t5 in ('nch1','nch3')", 2)
        self._count("select count(*) from st where t6 in (1.5,3.5)", 2)
        self._count("select count(*) from st where t6 in ('1.5','3.5')", 2)
        self._count("select count(*) from st where t4 >= 200 and t4 <= 400", 3)
        self._count("select count(*) from st where t2 = 1 and t4 = 100", 1)
        self._count("select count(*) from st where t2 = 1 or t2 = 7", 2)
        self._count("select count(*) from st where t2 in (1,3) or t2 in (6,7)", 4)
        self._count("select count(*) from st where t2 in (1,3,5) and t3 = 'val3'", 1)

        # Out-of-range probes must not match truncated candidates, and mixed string probes
        # must keep scalar conversion semantics.
        self._count("select count(*) from st where t2 in (4294967297)", 0)
        self._count("select count(*) from st where t2 in (-4294967295)", 0)
        self._count("select count(*) from st where t2 in (3,4294967297)", 1)
        self._count("select count(*) from st where t2 in ('1','3')", 2)
        self._count("select count(*) from st where t2 in (1,'3')", 2)

        # Coarse or non-indexable branches must fall back to the exact tag filter.
        self._count("select count(*) from st where t2 = 1 and t7 = 10", 1)
        self._count("select count(*) from st where t2 = 1 and t7 = 999", 0)
        self._count("select count(*) from st where t2 = 1 and t3 like 'val%'", 1)
        self._count("select count(*) from st where t2 = 1 and abs(t7) >= 0", 1)
        self._count("select count(*) from st where not (t2 = 1)", 7)
        self._count("select count(*) from st where t2 = 1 or t3 like 'val%'", 8)
        self._count("select count(*) from st where t2 is null", 2)
        self._count("select count(*) from st where t2 is not null", 8)
        self._count("select count(*) from st where t2 is null or t2 in (1,3,5)", 5)
        self._count("select count(*) from st where t2 is null and t2 = 5", 0)
        self._count("select count(*) from st where t2 >= 2 and t2 <= 4 and t3 = 'val3'", 1)
        self._count("select count(*) from st where (t2 > 0 and t2 <= 2) or t2 = 7", 3)
        self._count("select count(*) from st where (t2 = 1 and t2 = 2) or t2 = 4", 1)
        self._count("select count(*) from st where t2 = 4 and (t3 like 'x%' or t7 = 999)", 0)
        self._count("select count(*) from st where t2 = 1 and (t2 = 2 or t7 = 999)", 0)
        self._count("select count(*) from st where t2 = 1 or not (t2 = 2)", 7)
        self._count("select count(*) from (select * from st where t2 = 1)", 1)

        # OR over an exact and a COARSE indexed branch must still narrow candidates.
        self._count("select count(*) from st where t2 in (1,3,5) or t2 is null", 5)
        self._count("select count(*) from st where t2 in (1,3) or t2 is not null", 8)
        self._count("select count(*) from st where (t2 = 999 and t2 is not null) or (t2 = 5 and t2 is null)", 0)

        # tbname predicates are not covered by the tag index result and must still be applied.
        self._count("select count(*) from st where t2 = 1 and tbname = 'ct1'", 1)
        self._count("select count(*) from st where t2 = 1 and tbname = 'ct2'", 0)
        self._count("select count(*) from st where t1 = 1 and tbname = 'ct1'", 1)

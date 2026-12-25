# Copyright (c) 2026 TAOS Data, Inc. <jhtao@taosdata.com>
#
# SPDX-License-Identifier: AGPL-3.0-or-later
#
# This program is free software: you can use, redistribute it, and/or modify
# it under the terms of the GNU Affero General Public License, version 3
# or later ("AGPL"), as published by the Free Software Foundation.
#
# This program is distributed in the hope that it will be useful, but WITHOUT
# ANY WARRANTY; without even the implied warranty of MERCHANTABILITY or
# FITNESS FOR A PARTICULAR PURPOSE.  See the GNU Affero General Public License
# for more details.
#
# You should have received a copy of the GNU Affero General Public License
# along with this program.  If not, see <http://www.gnu.org/licenses/>.

from new_test_framework.utils import tdSql


class TestUnionLimitInt64:
    """A UNION with a 64-bit LIMIT must not lose rows to int32 truncation.

    doGroupResultSlimit kept its remaining-row budget in an int32_t, so a
    LIMIT at or above 2^32 wrapped modulo 2^32 and the emitted batch was
    trimmed to the wrapped count instead of the full result (issue #35810).
    """

    def setup_class(cls):
        cls.db = "union_limit_int64"
        tdSql.execute(f"drop database if exists {cls.db}")
        tdSql.execute(f"create database {cls.db}")
        tdSql.execute(f"use {cls.db}")
        tdSql.execute("create table sta (ts timestamp, f1 int) tags (t1 int)")
        tdSql.execute("create table tb1 using sta tags (1)")
        tdSql.execute("create table tb2 using sta tags (2)")
        # 5 distinct f1 values across the two child tables: 1, 11, 111, 2, 22
        tdSql.execute(
            "insert into tb1 values "
            "('2022-04-26 15:15:01', 1) ('2022-04-26 15:15:02', 11) "
            "('2022-04-26 15:15:03', 111)"
        )
        tdSql.execute(
            "insert into tb2 values "
            "('2022-04-26 15:15:01', 2) ('2022-04-26 15:15:02', 22)"
        )

    def union(self, distinct=True):
        op = "union" if distinct else "union all"
        return f"(select f1 from {self.db}.tb1) {op} (select f1 from {self.db}.tb2)"

    def test_union_limit_within_int32(self):
        """Distinct UNION LIMIT keeps its usual meaning below 2^31.

        1. LIMIT 0 returns no rows
        2. Smaller limits trim the 5 distinct values
        3. A LIMIT at or above the row count returns all 5 rows

        Since: v3.4.4.0

        Labels: common,ci,integration,functional
        """
        for limit, rows in ((0, 0), (3, 3), (5, 5), (100, 5)):
            tdSql.query(f"{self.union()} limit {limit}")
            tdSql.checkRows(rows)

    def test_union_limit_beyond_int32(self):
        """A distinct UNION LIMIT above INT32_MAX returns every row.

        1. LIMIT at 2^31 and 2^32-1, the int32 wrap boundaries
        2. LIMIT at 2^32..2^32+4, the range that used to wrap to a
           smaller-than-rowcount budget (2^32 wrapped to 0 and returned
           no rows at all)
        3. The largest accepted 64-bit LIMIT still returns all rows

        Since: v3.4.4.0

        Labels: common,ci,integration,functional
        """
        for limit in (2**31, 2**32 - 1, 2**32, 2**32 + 1, 2**32 + 2, 2**32 + 4):
            tdSql.query(f"{self.union()} limit {limit}")
            tdSql.checkRows(5)

        tdSql.query(f"{self.union()} limit 9223372036854775807")
        tdSql.checkRows(5)
        # The surviving rows are the real distinct set, not an arbitrary slice of it.
        assert sorted(row[0] for row in tdSql.queryResult) == [1, 2, 11, 22, 111]

    def test_union_limit_beyond_int32_other_paths(self):
        """The paths that were already correct stay correct with big LIMITs.

        1. UNION ALL with LIMIT 2^32+1 keeps all 5 rows
        2. An ordered distinct UNION with LIMIT 2^32+1 keeps all 5 rows

        Since: v3.4.4.0

        Labels: common,ci,integration,functional
        """
        tdSql.query(f"{self.union(distinct=False)} limit 4294967297")
        tdSql.checkRows(5)

        tdSql.query(f"{self.union()} order by f1 limit 4294967297")
        tdSql.checkRows(5)
        sorted_rows = [row[0] for row in tdSql.queryResult]
        assert sorted_rows == [1, 2, 11, 22, 111], sorted_rows

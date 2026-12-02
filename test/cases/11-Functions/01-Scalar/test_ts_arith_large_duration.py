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

from new_test_framework.utils import tdLog, tdSql


class TestTsArithmeticLargeDuration:
    def setup_class(cls):
        tdLog.debug(f"start to execute {__file__}")

    def _query_single_row(self, sql):
        tdSql.query(sql)
        tdSql.checkRows(1)
        return tdSql.queryResult[0]

    def test_timestamp_large_day_week_arithmetic(self):
        """summary: Timestamp arithmetic with large day and week counts.

        description: Day and week counts above 2^32 must not be narrowed
        modulo 2^32. In UTC, the results match the equivalent hour durations.

        Since: v3.4.4.2

        Labels: common,ci,integration,functional

        Jira: None

        Catalog:
            - Function:Scalar

        History:
            - 2026-12-02 Sanket Patel add regression coverage for issue 35809

        """
        tdSql.query("select timezone()")
        original_timezone = str(tdSql.getData(0, 0)).split(" ", 1)[0]
        base_sql = "cast('2020-01-01 00:00:00' as timestamp)"

        tdSql.execute("SET TIMEZONE 'UTC'")
        try:
            row = self._query_single_row(
                "select "
                f"cast({base_sql} as bigint), "
                f"cast({base_sql} + 1d as bigint), "
                f"cast({base_sql} + 2147483648d as bigint), "
                f"cast({base_sql} + 4294967296d as bigint), "
                f"cast({base_sql} + 4294967297d as bigint), "
                f"cast({base_sql} + 103079215128h as bigint)"
            )
            base = row[0]
            assert row[2] > base
            assert row[3] != base
            assert row[4] != row[1]
            assert row[4] == row[5]

            row = self._query_single_row(
                "select "
                f"cast({base_sql} + 1w as bigint), "
                f"cast({base_sql} + 4294967297w as bigint), "
                f"cast({base_sql} + 721554505896h as bigint)"
            )
            assert row[1] != row[0]
            assert row[1] == row[2]
        finally:
            tdSql.execute(f"SET TIMEZONE '{original_timezone}'")

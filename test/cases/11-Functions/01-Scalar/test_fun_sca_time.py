# Copyright (c) 2026 TAOS Data, Inc. <jhtao@taosdata.com>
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


class TestFunScaTime:
    """Scalar function TIME(expr) behavior coverage."""

    def setup_class(cls):
        tdLog.debug("start to execute %s" % __file__)

    def test_fun_sca_time(self):
        """TIME(expr) basic behavior

        1. Extract time part from datetime string/timestamp.
        2. Return NULL for NULL input.
        3. Keep fractional seconds (max 6 digits, trim trailing zeros).
        4. Return NULL for invalid string values.
        5. Reject unsupported argument types.

        Catalog:
            - Function:Scalar

        Since: v3.4.0.0

        Labels: common,ci

        Jira: None

        History:
            - 2026-12-23 created for TIME(expr)
            - 2026-12-25 SimonGuan keep integer inserts within tinyint column ranges
            - 2026-12-25 keep datetime-string microseconds and use a us-precision table

        """
        self.check_null_and_basic()
        self.check_fractional_seconds()
        self.check_integer_types()
        self.check_invalid_values_and_types()
        self.check_keyword_and_case()
        tdLog.success("%s successfully executed" % __file__)

    def check_null_and_basic(self):
        tdSql.execute("drop database if exists db_time")
        tdSql.execute("create database db_time")
        tdSql.execute("use db_time")
        tdSql.execute(
            "create table t(ts timestamp, c1 int, c2 bigint, c3 varchar(30), "
            "c4 tinyint, c5 smallint, c6 tinyint unsigned, c7 smallint unsigned, "
            "c8 int unsigned, c9 bigint unsigned)"
        )
        # c4/c6 are TINYINT / TINYINT UNSIGNED, so 1000 overflows those columns.
        tdSql.execute("insert into t values('2020-01-01 12:34:56', 1, 100, '2020-01-01 12:34:56', "
                      "100, 1000, 200, 1000, 1000, 1000)")

        tdSql.query("select time(null)")
        tdSql.checkData(0, 0, None)

        tdSql.query("select time('2020-01-01 12:34:56')")
        tdSql.checkData(0, 0, "12:34:56")

        tdSql.query("select time(cast('2020-01-01 12:34:56' as timestamp))")
        tdSql.checkData(0, 0, "12:34:56")

        tdSql.query("select time(ts) from t")
        tdSql.checkData(0, 0, "12:34:56")

        tdSql.query("select time(c2) from t")
        tdSql.checkRows(1)

        # Non-timestamp column input, plus a nested subquery to exercise plan
        # serialization/re-validation with a trailing runtime precision param.
        tdSql.query("select time(c3) from t")
        tdSql.checkData(0, 0, "12:34:56")

        tdSql.query("select time(v) from (select c3 as v from t) sub")
        tdSql.checkData(0, 0, "12:34:56")

    def check_integer_types(self):
        # FUNC_PARAM_SUPPORT_INTEGER_TYPE admits every integer width; make sure
        # runtime handles all of them rather than failing with a type error.
        tdSql.query("select time(c4), time(c5), time(c6), time(c7), time(c8), time(c9) from t")
        tdSql.checkRows(1)

    def check_fractional_seconds(self):
        tdSql.query("select time('2020-01-01 12:34:56.123000')")
        tdSql.checkData(0, 0, "12:34:56.123")

        tdSql.query("select time('2020-01-01 12:34:56.123456')")
        tdSql.checkData(0, 0, "12:34:56.123456")

        # TIMESTAMP precision is database-level; TIMESTAMP(6) is not valid syntax.
        tdSql.execute("drop database if exists db_time_us")
        tdSql.execute("create database db_time_us precision 'us'")
        tdSql.execute("use db_time_us")
        tdSql.execute("drop table if exists t_us")
        tdSql.execute("create table t_us(ts timestamp, v int)")
        tdSql.execute(
            "insert into t_us values('2020-01-01 12:34:56.123456', 1)"
        )
        tdSql.query("select time(ts) from t_us")
        tdSql.checkData(0, 0, "12:34:56.123456")
        tdSql.execute("use db_time")

    def check_invalid_values_and_types(self):
        tdSql.query("select time('abc')")
        tdSql.checkData(0, 0, None)

        tdSql.query("select time('2020-99-99 00:00:00')")
        tdSql.checkData(0, 0, None)

        tdSql.error("select time(1.23)")
        tdSql.error("select time(true)")

    def check_keyword_and_case(self):
        tdSql.query("SELECT TIME('2020-01-01 01:02:03')")
        tdSql.checkData(0, 0, "01:02:03")

        tdSql.query("select time('12:34:56')")
        tdSql.checkData(0, 0, "12:34:56")

        tdSql.query("select time('12:34:56.123456')")
        tdSql.checkData(0, 0, "12:34:56.123456")

        # Clock-time hours are limited to 00..23, matching the timestamp path.
        tdSql.query("select time('23:59:59.999999')")
        tdSql.checkData(0, 0, "23:59:59.999999")

        tdSql.query("select time('24:00:00')")
        tdSql.checkData(0, 0, None)

        tdSql.query("select time('838:59:59')")
        tdSql.checkData(0, 0, None)

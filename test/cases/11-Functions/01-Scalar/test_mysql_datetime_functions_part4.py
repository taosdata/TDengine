# Copyright (c) 2019 TAOS Data, Inc. <jhtao@taosdata.com>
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
# See the GNU Affero General Public License for more details.
#
# You should have received a copy of the GNU Affero General Public License
# along with this program. If not, see <http://www.gnu.org/licenses/>.

from new_test_framework.utils import tdLog, tdSql
from taos import new_bind_params


class TestMysqlDatetimeFunctionsPart4:
    def setup_class(cls):
        tdLog.debug(f"start to execute {__file__}")

    def prepare(self):
        tdSql.execute("drop database if exists mysql_dt_part4")
        tdSql.execute("create database mysql_dt_part4 precision 'us'")
        tdSql.execute("use mysql_dt_part4")
        tdSql.execute("SET TIMEZONE 'UTC'")
        tdSql.execute(
            "create table t (ts timestamp, v bigint, d double, dec decimal(20,7), s varchar(40), n nchar(40))"
        )
        tdSql.execute(
            "insert into t values "
            "('2024-02-29 12:34:56.123456', 2378, 2378.5, 2378.5000000, '2378', '2378') "
            "('2024-03-01 01:02:03.000001', NULL, -2378.5, NULL, NULL, NULL) "
            "('2024-03-01 01:02:03.000002', 3020400, 3020400.0, 3020400.0000000, 'abc', '-3020400')"
        )
        print("mysql datetime part4 setup ........... [ passed ]")

    def cleanup(self):
        tdSql.execute("SET TIMEZONE 'UTC'")
        tdSql.execute("use mysql_dt_part4")
        tdSql.execute("drop database if exists mysql_dt_part4")
        print("mysql datetime part4 cleanup ......... [ passed ]")

    def check(self, sql, expected):
        tdSql.query(f"select {sql}")
        tdSql.checkRows(1)
        tdSql.checkData(0, 0, expected)

    def do_sec_to_time_basics(self):
        # NULL, zero, positive, negative and beyond 24 hours.
        cases = (
            ("SEC_TO_TIME(NULL)", None),
            ("SEC_TO_TIME(CAST(NULL AS BIGINT))", None),
            ("SEC_TO_TIME(0)", "00:00:00"),
            ("SEC_TO_TIME(2378)", "00:39:38"),
            ("SEC_TO_TIME(-2378)", "-00:39:38"),
            ("SEC_TO_TIME(86400)", "24:00:00"),
            ("SEC_TO_TIME(90061)", "25:01:01"),
            ("SEC_TO_TIME(-86400)", "-24:00:00"),
            ("SEC_TO_TIME(360000)", "100:00:00"),
        )
        for sql, expected in cases:
            self.check(sql, expected)
        assert tdSql.checkDataType(0, 0, "VARCHAR")
        print("SEC_TO_TIME basics ................... [ passed ]")

    def do_sec_to_time_fractional(self):
        # Fractions round half away from zero to microseconds; carry may enter seconds, minutes or the boundary.
        cases = (
            ("SEC_TO_TIME(2378.5)", "00:39:38.500000"),
            ("SEC_TO_TIME(-2378.5)", "-00:39:38.500000"),
            ("SEC_TO_TIME(0.000001)", "00:00:00.000001"),
            ("SEC_TO_TIME(0.0000005)", "00:00:00.000001"),
            ("SEC_TO_TIME(-0.0000001)", "00:00:00"),
            ("SEC_TO_TIME(59.9999995)", "00:01:00"),
            ("SEC_TO_TIME(1.5)", "00:00:01.500000"),
            ("SEC_TO_TIME(CAST(2378.5000000 AS DECIMAL(20,7)))", "00:39:38.500000"),
            ("SEC_TO_TIME('2378.5')", "00:39:38.500000"),
            ("SEC_TO_TIME('-2378.5000005')", "-00:39:38.500001"),
            ("TIME_FORMAT(SEC_TO_TIME(2378.5), '%H:%i:%s.%f')", "00:39:38.500000"),
        )
        for sql, expected in cases:
            self.check(sql, expected)
        print("SEC_TO_TIME fractional seconds ....... [ passed ]")

    def do_sec_to_time_range(self):
        # TIME range is [-838:59:59, 838:59:59] = +-3020399 seconds; out-of-range clips to the same-sign boundary.
        cases = (
            ("SEC_TO_TIME(3020399)", "838:59:59"),
            ("SEC_TO_TIME(-3020399)", "-838:59:59"),
            # 838:59:59.999999 exceeds the TIME bound by 0.999999 s and clips with microseconds cleared.
            ("SEC_TO_TIME(3020399.999999)", "838:59:59"),
            ("SEC_TO_TIME(-3020399.999999)", "-838:59:59"),
            ("SEC_TO_TIME(3020399.9999995)", "838:59:59"),
            ("SEC_TO_TIME(-3020399.9999995)", "-838:59:59"),
            ("SEC_TO_TIME(3020400)", "838:59:59"),
            ("SEC_TO_TIME(-3020400)", "-838:59:59"),
            ("SEC_TO_TIME(999999999999)", "838:59:59"),
            ("SEC_TO_TIME(-999999999999)", "-838:59:59"),
            ("SEC_TO_TIME('3020400')", "838:59:59"),
            ("SEC_TO_TIME('-3020400')", "-838:59:59"),
            ("SEC_TO_TIME('99999999999999999999999999999999')", "838:59:59"),
        )
        for sql, expected in cases:
            self.check(sql, expected)
        print("SEC_TO_TIME TIME range ............... [ passed ]")

    def do_sec_to_time_text(self):
        # MySQL string-to-number prefix rules: leading whitespace/sign, trailing characters ignored, invalid -> NULL.
        cases = (
            ("SEC_TO_TIME(' 2378abc')", "00:39:38"),
            ("SEC_TO_TIME('+2378')", "00:39:38"),
            ("SEC_TO_TIME('  -2378.5  foo')", "-00:39:38.500000"),
            ("SEC_TO_TIME('.5')", "00:00:00.500000"),
            ("SEC_TO_TIME('59.9999995')", "00:01:00"),
            ("SEC_TO_TIME('abc')", None),
            ("SEC_TO_TIME('')", None),
            ("SEC_TO_TIME('   ')", None),
            ("SEC_TO_TIME('-')", None),
            ("SEC_TO_TIME('.')", None),
            ("SEC_TO_TIME(CAST('2378' AS NCHAR(20)))", "00:39:38"),
        )
        for sql, expected in cases:
            self.check(sql, expected)
        print("SEC_TO_TIME text parsing ............. [ passed ]")

    def do_sec_to_time_types_and_context(self):
        tdSql.query("select SEC_TO_TIME(v), SEC_TO_TIME(d), SEC_TO_TIME(dec), SEC_TO_TIME(s), SEC_TO_TIME(n) from t order by ts")
        tdSql.checkRows(3)
        tdSql.checkData(0, 0, "00:39:38")
        tdSql.checkData(0, 1, "00:39:38.500000")
        tdSql.checkData(0, 2, "00:39:38.500000")
        tdSql.checkData(0, 3, "00:39:38")
        tdSql.checkData(0, 4, "00:39:38")
        tdSql.checkData(1, 1, "-00:39:38.500000")
        for col in (0, 2, 3, 4):
            tdSql.checkData(1, col, None)
        tdSql.checkData(2, 0, "838:59:59")
        tdSql.checkData(2, 1, "838:59:59")
        tdSql.checkData(2, 2, "838:59:59")
        tdSql.checkData(2, 3, None)
        tdSql.checkData(2, 4, "-838:59:59")

        # Expression input, WHERE/GROUP BY/ORDER BY and subquery usage.
        self.check("SEC_TO_TIME(v + 2378) from t where ts = '2024-02-29 12:34:56.123456'", "01:19:16")
        tdSql.query("select v, SEC_TO_TIME(v) from t where SEC_TO_TIME(v) = '00:39:38'")
        tdSql.checkRows(1)
        tdSql.checkData(0, 1, "00:39:38")
        tdSql.query("select SEC_TO_TIME(v), count(*) from t where v is not null group by SEC_TO_TIME(v) order by 1")
        tdSql.checkRows(2)

        # Prepared parameter binding with placeholder.
        statement = self.conn.statement("select SEC_TO_TIME(?) from t where v > ? order by ts limit 1")
        try:
            params = new_bind_params(2)
            params[0].bigint(2378)
            params[1].bigint(0)
            statement.bind_param(params)
            statement.execute()
            values = statement.use_result().fetch_all()
            assert values[0][0] == "00:39:38"
        finally:
            statement.close()
        print("SEC_TO_TIME types and context ........ [ passed ]")

    def do_precision_and_timezone(self):
        for precision in ("ms", "us", "ns"):
            db = f"mysql_dt_part4_{precision}"
            tdSql.execute(f"drop database if exists {db}")
            tdSql.execute(f"create database {db} precision '{precision}'")
            tdSql.execute(f"use {db}")
            self.check("SEC_TO_TIME(2378.5)", "00:39:38.500000")
            self.check("SEC_TO_TIME(3020400)", "838:59:59")
            tdSql.execute(f"drop database if exists {db}")
        tdSql.execute("use mysql_dt_part4")
        for zone in ("UTC", "Asia/Shanghai", "America/New_York"):
            tdSql.execute(f"SET TIMEZONE '{zone}'")
            self.check("SEC_TO_TIME(2378.5)", "00:39:38.500000")
            self.check("SEC_TO_TIME(-3020400)", "-838:59:59")
        tdSql.execute("SET TIMEZONE 'UTC'")
        print("SEC_TO_TIME precision and timezone ... [ passed ]")

    def do_invalid_arguments(self):
        # Wrong arity or unsupported static type must be rejected at translation time.
        for sql in (
            "select SEC_TO_TIME()",
            "select SEC_TO_TIME(1, 2)",
            "select SEC_TO_TIME(ts) from t",
        ):
            tdSql.error(sql)
        print("SEC_TO_TIME invalid arguments ........ [ passed ]")

    def test_mysql_datetime_functions_part4(self):
        """MySQL-compatible date and time functions (part 4)

        1. Cover SEC_TO_TIME for NULL, zero, positive, negative and beyond 24 hours.
        2. Cover fractional seconds rounded to microseconds and carry behaviour.
        3. Cover TIME range clipping to +-838:59:59 without per-row warning.
        4. Cover numeric/DECIMAL/text/NCHAR inputs, column/expression/prepared parameters and composition.
        5. Cover ms/us/ns database precisions and connection-timezone independence.

        Catalog:
            - Function:Scalar

        Since: v3.5.0.0

        Labels: common,ci,integration,functional

        Jira: None

        History:
            - 2026-12-23 Implement MySQL SEC_TO_TIME function coverage.
        """
        self.prepare()
        try:
            self.do_sec_to_time_basics()
            self.do_sec_to_time_fractional()
            self.do_sec_to_time_range()
            self.do_sec_to_time_text()
            self.do_sec_to_time_types_and_context()
            self.do_precision_and_timezone()
            self.do_invalid_arguments()
        finally:
            self.cleanup()

# Copyright (c) 2019 TAOS Data, Inc. <jhtao@taosdata.com>
#
# SPDX-License-Identifier: AGPL-3.0-or-later
#
# This program is free software: you can use, redistribute, and/or modify
# it under the terms of the GNU Affero General Public License, version 3
# or later ("AGPL"), as published by the Free Software Foundation.
#
# This program is distributed in the hope that it will be useful,
# but WITHOUT ANY WARRANTY; without even the implied warranty of
# MERCHANTABILITY or FITNESS FOR A PARTICULAR PURPOSE.
# See the GNU Affero General Public License for more details.
#
# You should have received a copy of the GNU Affero General Public License
# along with this program. If not, see <http://www.gnu.org/licenses/>.

from new_test_framework.utils import tdLog, tdSql


class TestMysqlConvertTzFunctions:
    """MySQL CONVERT_TZ(dt, from_tz, to_tz).

    Semantics follow MySQL 8.0:
      - dt is a wall-clock datetime interpreted under from_tz, then re-rendered under to_tz.
      - Fixed offsets ('+08:00', '-5') and IANA names ('UTC', 'America/New_York') are supported.
      - Any NULL argument, illegal dt, illegal timezone, or year out of [1000, 9999] yields NULL.
    """

    def setup_class(cls):
        tdLog.debug(f"start to execute {__file__}")

    def prepare(self):
        tdSql.execute("drop database if exists mysql_convert_tz")
        tdSql.execute("create database mysql_convert_tz precision 'us'")
        tdSql.execute("use mysql_convert_tz")
        tdSql.execute("SET TIMEZONE 'UTC'")
        tdSql.execute(
            "create table t (ts timestamp, s varchar(64), n nchar(64))"
        )
        tdSql.execute(
            "insert into t values "
            "('2023-01-01 00:00:00.123456', '2023-01-01 00:00:00.123456', '2023-01-01 00:00:00.123456') "
            "('2023-03-12 07:30:00', '2023-03-12 02:30:00', '2023-03-12 02:30:00') "
            "('2023-11-05 05:30:00', '2023-11-05 01:30:00', '2023-11-05 01:30:00')"
        )
        print("mysql convert_tz setup ........... [ passed ]")

    def cleanup(self):
        tdSql.execute("SET TIMEZONE 'UTC'")
        tdSql.execute("use mysql_convert_tz")
        tdSql.execute("drop database if exists mysql_convert_tz")
        print("mysql convert_tz cleanup ......... [ passed ]")

    def check(self, sql, expected):
        tdSql.query(f"select {sql}")
        tdSql.checkRows(1)
        tdSql.checkData(0, 0, expected)

    def do_fixed_offset_basics(self):
        # Fixed offsets in both directions, including crossing day and year boundaries.
        cases = (
            ("CONVERT_TZ('2023-01-01 00:00:00','+00:00','+08:00')", "2023-01-01 08:00:00"),
            ("CONVERT_TZ('2023-01-01 08:00:00','+08:00','+00:00')", "2023-01-01 00:00:00"),
            ("CONVERT_TZ('2023-01-01 00:00:00','+00:00','-05:00')", "2022-12-31 19:00:00"),
            ("CONVERT_TZ('2023-01-01 20:00:00','+00:00','+08:00')", "2023-01-02 04:00:00"),
            ("CONVERT_TZ('2023-12-31 20:00:00','+00:00','+08:00')", "2024-01-01 04:00:00"),
            ("CONVERT_TZ('2023-01-01 00:00:00','+0000','+0800')", "2023-01-01 08:00:00"),
        )
        for sql, expected in cases:
            self.check(sql, expected)
        assert tdSql.checkDataType(0, 0, "VARCHAR")
        print("fixed offset basics ................ [ passed ]")

    def do_fixed_offset_microsecond(self):
        # Microseconds are preserved; no '.ffffff' suffix when input has none.
        cases = (
            ("CONVERT_TZ('2023-01-01 00:00:00.123456','+00:00','+08:00')", "2023-01-01 08:00:00.123456"),
            ("CONVERT_TZ('2023-01-01 08:00:00.123456','+08:00','+00:00')", "2023-01-01 00:00:00.123456"),
        )
        for sql, expected in cases:
            self.check(sql, expected)
        print("fixed offset microsecond ........... [ passed ]")

    def do_iana_winter(self):
        # Winter (standard time): New York is UTC-5 in January.
        cases = (
            ("CONVERT_TZ('2023-01-01 00:00:00','UTC','America/New_York')", "2022-12-31 19:00:00"),
            ("CONVERT_TZ('2023-01-01 00:00:00','America/New_York','UTC')", "2023-01-01 05:00:00"),
        )
        for sql, expected in cases:
            self.check(sql, expected)
        print("IANA winter standard time .......... [ passed ]")

    def do_iana_spring_gap(self):
        # Spring forward: 2023-03-12 02:30 New York does not exist (clocks jump 02:00 -> 03:00).
        # The sclmysqltime framework maps the whole missing interval to its first valid instant
        # (03:00 EDT, UTC-4), which renders 07:00 UTC.
        self.check(
            "CONVERT_TZ('2023-03-12 02:30:00','America/New_York','UTC')",
            "2023-03-12 07:00:00",
        )
        print("IANA spring gap .................... [ passed ]")

    def do_iana_fall_overlap(self):
        # Fall back: 2023-11-05 01:30 New York occurs twice (EDT then EST).
        # The framework's mktime_z resolves the ambiguous wall time to the later (EST, UTC-5)
        # occurrence, which renders 06:30 UTC.
        self.check(
            "CONVERT_TZ('2023-11-05 01:30:00','America/New_York','UTC')",
            "2023-11-05 06:30:00",
        )
        print("IANA fall overlap .................. [ passed ]")

    def do_null_arguments(self):
        # Any NULL argument yields NULL.
        cases = (
            "CONVERT_TZ(NULL,'+00:00','+08:00')",
            "CONVERT_TZ('2023-01-01 00:00:00',NULL,'+08:00')",
            "CONVERT_TZ('2023-01-01 00:00:00','+00:00',NULL)",
            "CONVERT_TZ(CAST(NULL AS VARCHAR),'+00:00','+08:00')",
        )
        for sql in cases:
            self.check(sql, None)
        print("null arguments ..................... [ passed ]")

    def do_invalid_timezone(self):
        # Illegal timezone text -> NULL (MySQL does not raise).
        cases = (
            "CONVERT_TZ('2023-01-01 00:00:00','bogus','+08:00')",
            "CONVERT_TZ('2023-01-01 00:00:00','+00:00','bogus')",
            "CONVERT_TZ('2023-01-01 00:00:00','+25:00','+08:00')",
            "CONVERT_TZ('2023-01-01 00:00:00','+ab:cd','+08:00')",
            "CONVERT_TZ('2023-01-01 00:00:00','','+08:00')",
        )
        for sql in cases:
            self.check(sql, None)
        print("invalid timezone ................... [ passed ]")

    def do_invalid_dt(self):
        # Illegal datetime text -> NULL.
        cases = (
            "CONVERT_TZ('2023-13-01 00:00:00','+00:00','+08:00')",
            "CONVERT_TZ('2023-02-30 00:00:00','+00:00','+08:00')",
            "CONVERT_TZ('abc','+00:00','+08:00')",
        )
        for sql in cases:
            self.check(sql, None)
        print("invalid dt ......................... [ passed ]")

    def do_year_boundaries(self):
        # MySQL clamps year to [1000, 9999].
        cases = (
            ("CONVERT_TZ('1000-01-01 00:00:00','+00:00','+00:00')", "1000-01-01 00:00:00"),
            ("CONVERT_TZ('0999-12-31 23:59:59','+00:00','+00:00')", None),
            # 9999-12-31 23:00 UTC -> +08:00 overflows into year 10000.
            ("CONVERT_TZ('9999-12-31 23:00:00','+00:00','+08:00')", None),
        )
        for sql, expected in cases:
            self.check(sql, expected)
        print("year boundaries .................... [ passed ]")

    def do_timestamp_column(self):
        # TIMESTAMP column: stored epoch is rendered under the connection timezone (UTC here),
        # then that wall-clock civil is interpreted under from_tz.
        tdSql.query(
            "select CONVERT_TZ(ts,'UTC','+08:00') from t where ts='2023-01-01 00:00:00.123456'"
        )
        tdSql.checkRows(1)
        tdSql.checkData(0, 0, "2023-01-01 08:00:00.123456")
        print("timestamp column ................... [ passed ]")

    def do_varchar_column(self):
        # VARCHAR column carrying a wall-clock string.
        tdSql.query(
            "select CONVERT_TZ(s,'+00:00','+08:00') from t where s like '2023-01-01%'"
        )
        tdSql.checkRows(1)
        tdSql.checkData(0, 0, "2023-01-01 08:00:00.123456")
        print("varchar column ..................... [ passed ]")

    def test_convert_tz(self):
        """MySQL CONVERT_TZ timezone conversion function.

        1. Cover fixed offsets in both directions, crossing day and year boundaries.
        2. Cover microsecond preservation and VARCHAR result typing.
        3. Cover IANA zones: winter standard time, spring-forward gap, fall-back overlap.
        4. Cover NULL arguments, invalid timezone text, invalid datetime text and year boundaries.
        5. Cover TIMESTAMP and VARCHAR column inputs.

        Catalog:
            - Function:Scalar

        Since: v3.5.0.0

        Labels: common,ci,integration,functional

        Jira: None

        History:
            - 2026-12-26 Implement MySQL CONVERT_TZ function.
        """
        self.prepare()
        try:
            self.do_fixed_offset_basics()
            self.do_fixed_offset_microsecond()
            self.do_iana_winter()
            self.do_iana_spring_gap()
            self.do_iana_fall_overlap()
            self.do_null_arguments()
            self.do_invalid_timezone()
            self.do_invalid_dt()
            self.do_year_boundaries()
            self.do_timestamp_column()
            self.do_varchar_column()
        finally:
            self.cleanup()
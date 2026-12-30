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
#
# You should have received a copy of the GNU Affero General Public License
# along with this program. If not, see <http://www.gnu.org/licenses/>.

import time

from new_test_framework.utils import tdLog, tdSql, tdStream


class TestMysqlTimestampdiffFunctions:
    """TIMESTAMPDIFF, TIMESTAMPADD, ADDTIME, SUBTIME, PERIOD_ADD and PERIOD_DIFF.

    Expected values follow MySQL 9.7.4, queried directly for every uncertain case.
    """

    DB = "mysql_timestampdiff_functions"
    # Only the low 16 bits of the errno are compared by tdSql.error.
    ERR_PARA_NUM = 0x2801
    ERR_PARA_TYPE = 0x2802
    ERR_PARA_VALUE = 0x2803

    def setup_class(cls):
        tdLog.debug(f"start to execute {__file__}")

    def prepare(self):
        tdSql.execute(f"drop database if exists {self.DB}")
        tdSql.execute(f"create database {self.DB} precision 'us'")
        tdSql.execute(f"use {self.DB}")
        tdSql.execute("SET TIMEZONE 'UTC'")
        tdSql.execute("create table t (ts timestamp, n int, s varchar(40), nc nchar(40))")
        tdSql.execute(
            "insert into t values "
            "('2024-01-31 10:00:00.250000', 1, '2024-01-31 10:00:00', '2024-01-31') "
            "('2024-02-29 23:59:59', -2, '2024-02-29', '2024-02-29 12:00:00') "
            "('2024-03-01 00:00:00', 3, 'abc', null)"
        )

    def scalar(self, sql):
        tdSql.query(sql)
        tdSql.checkRows(1)
        return tdSql.getData(0, 0)

    def check(self, sql, expected):
        actual = self.scalar(sql)
        assert actual == expected, f"{sql}: expected {expected!r}, got {actual!r}"

    def do_timestampdiff(self):
        for sql, expected in (
            ("timestampdiff(day, '2024-01-01', '2024-03-01')", 60),
            ("timestampdiff(day, '2024-03-01', '2024-01-01')", -60),
            ("timestampdiff(DAY, '2024-01-01 12:00:00', '2024-01-02 11:59:59')", 0),
            ("timestampdiff(week, '2024-01-01', '2024-01-15')", 2),
            ("timestampdiff(month, '2024-01-31', '2024-02-29')", 0),
            ("timestampdiff(month, '2024-01-31', '2024-03-31')", 2),
            ("timestampdiff(month, '2024-03-31', '2024-01-31')", -2),
            ("timestampdiff(month, '2024-01-31 10:00:00', '2024-03-31 09:59:59')", 1),
            ("timestampdiff(quarter, '2024-01-01', '2024-12-31')", 3),
            ("timestampdiff(year, '2020-02-29 10:00:00', '2024-02-28 10:00:00')", 3),
            ("timestampdiff(year, '2024-02-28 10:00:00', '2020-02-29 10:00:00')", -3),
            ("timestampdiff(sql_tsi_hour, '2024-01-01 00:00:00', '2024-01-02 03:00:00')", 27),
            ("timestampdiff(minute, '2024-01-01 00:00:00', '2024-01-01 00:59:59')", 59),
            ("timestampdiff(second, '2024-01-01 00:00:00', '2024-01-01 00:00:01.9')", 1),
            ("timestampdiff(microsecond, '2024-01-01 00:00:00', '2024-01-01 00:00:01.5')", 1500000),
            ("timestampdiff(day, '2024-01-01', '2024-01-01T12:00:00Z')", 0),
            ("timestampdiff(hour, '2024-01-01', '2024-01-01T12:00:00Z')", 12),
            ("timestampdiff(day, '0000-01-01', '0000-12-31')", 364),
        ):
            self.check(f"select {sql}", expected)
        # Columns of every accepted type, and NULL propagation.
        tdSql.query("select timestampdiff(day, ts, '2024-03-01'), timestampdiff(day, s, ts), "
                    "timestampdiff(day, nc, ts) from t order by ts")
        tdSql.checkRows(3)
        assert [tdSql.getData(i, 0) for i in range(3)] == [29, 0, 0]
        assert [tdSql.getData(i, 1) for i in range(3)] == [0, 0, None]
        assert [tdSql.getData(i, 2) for i in range(3)] == [0, 0, None]
        tdSql.query("select timestampdiff(day, null, ts), timestampdiff(day, ts, null) from t limit 1")
        assert tdSql.getData(0, 0) is None and tdSql.getData(0, 1) is None
        # Unparsable and zero dates give NULL.
        for text in ("'abc'", "'0000-00-00'", "'2024-00-10'", "'2024-02-30'"):
            tdSql.query(f"select timestampdiff(day, {text}, '2024-03-01')")
            assert tdSql.getData(0, 0) is None, text
        print("TIMESTAMPDIFF ......................... [ passed ]")

    def do_timestampadd(self):
        for sql, expected in (
            ("timestampadd(day, 1, '2024-01-31')", "2024-02-01"),
            ("timestampadd(day, -31, '2024-01-31')", "2023-12-31"),
            ("timestampadd(week, 1, '2024-01-31')", "2024-02-07"),
            ("timestampadd(month, 1, '2024-01-31')", "2024-02-29"),
            ("timestampadd(month, -1, '2024-03-31')", "2024-02-29"),
            ("timestampadd(quarter, 1, '2024-11-30')", "2025-02-28"),
            ("timestampadd(year, 1, '2024-02-29')", "2025-02-28"),
            ("timestampadd(hour, 25, '2024-01-31 10:00:00')", "2024-02-01 11:00:00"),
            ("timestampadd(hour, 1, '2024-01-31')", "2024-01-31 01:00:00"),
            ("timestampadd(minute, 90, '2024-01-31 23:30:00')", "2024-02-01 01:00:00"),
            ("timestampadd(second, -1, '2024-01-01 00:00:00')", "2023-12-31 23:59:59"),
            ("timestampadd(microsecond, 500000, '2024-01-01 00:00:00')", "2024-01-01 00:00:00.500000"),
            ("timestampadd(sql_tsi_day, 1, '2024-01-01')", "2024-01-02"),
            # Interval rounding: half away from zero, numeric types only.
            ("timestampadd(day, 1.5, '2024-01-31')", "2024-02-02"),
            ("timestampadd(day, -1.5, '2024-01-31')", "2024-01-29"),
            ("timestampadd(day, 2.5, '2024-01-01')", "2024-01-04"),
            ("timestampadd(day, 1.4, '2024-01-31')", "2024-02-01"),
            ("timestampadd(day, 1, '2024-01-01T12:00:00Z')", "2024-01-02 12:00:00"),
            ("timestampadd(day, 1, '0000-02-28')", "0000-03-01"),
        ):
            self.check(f"select {sql}", expected)
        # Out of range results are NULL.
        for sql in (
            "timestampadd(day, 9223372036854775807, '2024-01-01')",
            "timestampadd(year, 8000, '2024-01-01')",
            "timestampadd(day, -1000000, '2024-01-01')",
            "timestampadd(day, 1, '9999-12-31')",
            "timestampadd(day, 1, 'abc')",
            "timestampadd(day, 1, '0000-00-00')",
            "timestampadd(day, null, '2024-01-01')",
            "timestampadd(day, 1, null)",
        ):
            tdSql.query(f"select {sql}")
            assert tdSql.getData(0, 0) is None, sql
        tdSql.query("select timestampadd(day, n, s), timestampadd(hour, 1, ts), timestampadd(day, 1, nc) "
                    "from t order by ts")
        assert [tdSql.getData(i, 0) for i in range(3)] == ["2024-02-01 10:00:00", "2024-02-27", None]
        assert [tdSql.getData(i, 1) for i in range(3)] == [
            "2024-01-31 11:00:00.250000", "2024-03-01 00:59:59", "2024-03-01 01:00:00"]
        assert [tdSql.getData(i, 2) for i in range(3)] == ["2024-02-01", "2024-03-01 12:00:00", None]
        # DECIMAL intervals round from the exact digits: 1.49999999999999999 is 1 although its DOUBLE value is 1.5.
        tdSql.execute("create table dt (ts timestamp, v decimal(18,17))")
        tdSql.execute(
            "insert into dt values "
            "('2024-01-01 00:00:00.001', '1.49999999999999999') "
            "('2024-01-01 00:00:00.002', '-1.49999999999999999') "
            "('2024-01-01 00:00:00.003', '1.50000000000000000') "
            "('2024-01-01 00:00:00.004', '-1.50000000000000000') "
            "('2024-01-01 00:00:00.005', '0.49999999999999999')"
        )
        tdSql.query("select timestampadd(day, v, '2024-01-01') from dt order by ts")
        tdSql.checkRows(5)
        assert [tdSql.getData(i, 0) for i in range(5)] == [
            "2024-01-02", "2023-12-31", "2024-01-03", "2023-12-30", "2024-01-01"]
        tdSql.execute("create table dn (ts timestamp, v decimal(20,3))")
        tdSql.execute("insert into dn values ('2024-01-01 00:00:00.001', '20240101120000.125')")
        tdSql.query("select addtime('10:00:00', v), subtime('10:00:00', v) from dn")
        tdSql.checkRows(1)
        assert tdSql.getData(0, 0) == "22:00:00.125000", tdSql.getData(0, 0)
        assert tdSql.getData(0, 1) == "-02:00:00.125000", tdSql.getData(0, 1)
        print("TIMESTAMPADD .......................... [ passed ]")

    def do_addtime_subtime(self):
        for sql, expected in (
            ("addtime('2024-01-01 23:00:00', '02:30:00')", "2024-01-02 01:30:00"),
            ("subtime('2024-01-01 01:00:00', '02:30:00')", "2023-12-31 22:30:00"),
            ("addtime('2024-01-01', '12:00:00')", "2024-01-01 12:00:00"),
            ("addtime('2024-01-01 00:00:00', '00:00:00.5')", "2024-01-01 00:00:00.500000"),
            ("addtime('2024-01-01 10:00:00', '-01:00:00')", "2024-01-01 09:00:00"),
            ("subtime('2024-01-01 10:00:00', '-01:00:00')", "2024-01-01 11:00:00"),
            ("addtime('10:00:00', '2024-01-01 05:00:00')", "15:00:00"),
            ("addtime('23:59:59', '00:00:01')", "24:00:00"),
            ("addtime('10:00:00', '-11:00:00')", "-01:00:00"),
            ("addtime('838:59:59', '00:00:01')", "838:59:59"),
            ("subtime('-838:59:59', '00:00:01')", "-838:59:59"),
            ("addtime('10:00:00', '1000:00:00')", "838:59:59"),
            ("addtime('10:00:00.25', '00:00:00.5')", "10:00:00.750000"),
            # Numeric and abbreviated second arguments are HHMMSS, not seconds.
            ("addtime('10:00:00', 10000)", "11:00:00"),
            ("addtime('10:00:00', 3600)", "10:36:00"),
            ("addtime('10:00:00', 130)", "10:01:30"),
            ("subtime('10:00:00', 130)", "09:58:30"),
            ("addtime('10:00:00', -10000)", "09:00:00"),
            ("addtime('10:00:00', '1234')", "10:12:34"),
            ("addtime('10:00:00', '-1234')", "09:47:26"),
            ("addtime('10:00:00', '12')", "10:00:12"),
            ("addtime('10:00:00', '12:34')", "22:34:00"),
            ("addtime('2024-01-01 00:00:00', 10000)", "2024-01-01 01:00:00"),
            ("addtime('10:00:00', 10000.5)", "11:00:00.500000"),
            # MySQL 9.7.4: a numeric operand is valid up to 838:59:59 and only the final result clips.
            ("addtime('10:00:00', 100)", "10:01:00"),
            ("addtime('10:00:00', 5959)", "10:59:59"),
            ("addtime('10:00:00', 1.5)", "10:00:01.500000"),
            ("addtime('10:00:00', -130)", "09:58:30"),
            ("addtime('10:00:00', 8385959)", "838:59:59"),
            ("addtime('10:00:00', -8385959)", "-828:59:59"),
            ("subtime('10:00:00', -8385959)", "838:59:59"),
            ("subtime('10:00:00', 8385959)", "-828:59:59"),
            # A text operand above 838:59:59 clips instead.
            ("addtime('10:00:00', '8390000')", "838:59:59"),
            ("addtime('10:00:00', '-8390000')", "-828:59:59"),
            ("addtime('10:00:00', '839:00:00')", "838:59:59"),
            ("addtime('10:00:00', '-839:00:00')", "-828:59:59"),
            ("addtime('10:00:00', '1000:00:00')", "838:59:59"),
            # Fractional-second text without an integer part.
            ("addtime('10:00:00', '.5')", "10:00:00.500000"),
            ("addtime('10:00:00', '-.5')", "09:59:59.500000"),
            # The first argument accepts the same abbreviated TIME texts.
            ("addtime('.5', '00:00:01')", "00:00:01.500000"),
            ("addtime('10:00', '00:00:01')", "10:00:01"),
            ("addtime('-10:00', '00:00:01')", "-09:59:59"),
            ("addtime('1000', '00:00:01')", "00:10:01"),
            ("addtime('10', '00:00:01')", "00:00:11"),
            ("addtime('839:00', '00:00:01')", "838:59:59"),
            # MySQL 9.7.4: a number of at least 10^10 is a YYMMDDhhmmss / YYYYMMDDhhmmss date-time number and only its
            # time part is used. The month only has to be <= 12 and the day <= 31 (zero month and day are fine).
            ("addtime('10:00:00', 10000000000)", "10:00:00"),
            ("addtime('10:00:00', 10000000001)", "10:00:01"),
            ("subtime('10:00:00', 10000000001)", "09:59:59"),
            ("addtime('10:00:00', 20240101120000)", "22:00:00"),
            ("subtime('10:00:00', 20240101120000)", "-02:00:00"),
            ("addtime('10:00:00', 20240101120000.5)", "22:00:00.500000"),
            # Fractions that a double holds exactly must survive the 14-digit integer part.
            ("addtime('10:00:00', 20240101120000.125)", "22:00:00.125000"),
            ("subtime('10:00:00', 20240101120000.125)", "-02:00:00.125000"),
            ("addtime('10:00:00', 20240101120000.375)", "22:00:00.375000"),
            ("addtime('10:00:00', 10000.125)", "11:00:00.125000"),
            ("addtime('10:00:00', 20240001120000)", "22:00:00"),
            ("addtime('10:00:00', 20240230120000)", "22:00:00"),
            ("addtime('10:00:00', 240101120000)", "22:00:00"),
            ("addtime('10:00:00', 691231235959)", "33:59:59"),
            ("addtime('10:00:00', 700101000000)", "10:00:00"),
            ("addtime('10:00:00', 991231235959)", "33:59:59"),
            ("addtime('10:00:00', 99991231235959)", "33:59:59"),
            ("addtime('10:00:00', 59.9999995)", "10:01:00"),
            # The same numbers as text: 12 digits and more are date-time numbers, shorter ones are HHMMSS and clip.
            ("addtime('10:00:00', '20240101120000')", "22:00:00"),
            ("subtime('10:00:00', '20240101120000')", "-02:00:00"),
            ("addtime('10:00:00', '20240101120000.5')", "22:00:00.500000"),
            ("addtime('10:00:00', '20240101120000.1234567')", "22:00:00.123457"),
            ("addtime('10:00:00', '240101120000')", "22:00:00"),
            ("addtime('10:00:00', '2024010112')", "838:59:59"),
            # MySQL 9.7.4 treats even a trailing dot after 11 digits as a datetime marker.
            ("addtime('10:00:00', '10000000000.')", "10:00:00"),
            ("addtime('10:00:00', '10000000000.0')", "10:00:00"),
            ("subtime('10:00:00', '10000000000.')", "10:00:00"),
            ("subtime('10:00:00', '10000000000.0')", "10:00:00"),
            ("addtime('10:00:00', '24010112001.')", "22:00:01"),
            ("addtime('10:00:00', '24010112001.5')", "22:00:01.500000"),
            ("subtime('10:00:00', '24010112001.')", "-02:00:01"),
            ("subtime('10:00:00', '24010112001.5')", "-02:00:01.500000"),
            ("addtime('10:00:00', '100000000000')", "10:00:00"),
            ("addtime('10:00:00', '1000000000000')", "10:00:00"),
            ("addtime('10:00:00', '100000000000000')", "10:00:00"),
            ("addtime('10:00:00', '202401011200001')", "22:00:00"),
            ("addtime('10:00:00', '20240101120000123456')", "22:00:00"),
            ("subtime('10:00:00', '20240101120000123456')", "-02:00:00"),
            ("addtime('10:00:00', '20240101120000123456.5')", "22:00:00"),
            ("addtime('10:00:00', '20240101240000123456')", None),
            ("addtime('10:00:00', '24010112000.5')", "22:00:00.500000"),
            ("addtime('10:00:00', '  20240101120000')", "22:00:00"),
            # The first argument may be a number too: HHMMSS up to 838:59:59, then YYYYMMDD or a date-time number.
            ("addtime(120101, '01:00:00')", "13:01:01"),
            ("addtime(8385959, '01:00:00')", "838:59:59"),
            ("addtime(-5959, '01:00:00')", "00:00:01"),
            ("addtime(10000101, '01:00:00')", "1000-01-01 01:00:00"),
            ("addtime(20240101, '01:00:00')", "2024-01-01 01:00:00"),
            ("subtime(20240101, '01:00:00')", "2023-12-31 23:00:00"),
            ("addtime(20240229, '01:00:00')", "2024-02-29 01:00:00"),
            ("addtime(99991231, '01:00:00')", "9999-12-31 01:00:00"),
            ("addtime(20240101120000, '01:00:00')", "2024-01-01 13:00:00"),
            ("subtime(20240101120000, '01:00:00')", "2024-01-01 11:00:00"),
            ("addtime(20240101120000.5, '01:00:00')", "2024-01-01 13:00:00.500000"),
            ("addtime(20240101120000.125, '01:00:00')", "2024-01-01 13:00:00.125000"),
            ("subtime(20240101120000.125, '01:00:00')", "2024-01-01 11:00:00.125000"),
            ("addtime(240101120000, '01:00:00')", "2024-01-01 13:00:00"),
            ("addtime(691231235959, '01:00:00')", "2070-01-01 00:59:59"),
            ("addtime(700101000000, '01:00:00')", "1970-01-01 01:00:00"),
            ("addtime(101000000, '01:00:00')", "2000-01-01 01:00:00"),
            # A digit text as the first argument is cut into year, month, day, hour, minute and second.
            ("addtime('120101', '01:00:00')", "2012-01-01 01:00:00"),
            ("addtime('991231', '01:00:00')", "1999-12-31 01:00:00"),
            ("addtime('10000101', '01:00:00')", "1000-01-01 01:00:00"),
            ("addtime('20140101121212', '01:00:00')", "2014-01-01 13:12:12"),
            ("addtime('20140101121212.5', '01:00:00')", "2014-01-01 13:12:12.500000"),
            ("addtime('20140101.5', '01:00:00')", "2014-01-01 06:00:00"),
            ("addtime('1401011212.5', '01:00:00')", "2014-01-01 13:12:05"),
            ("addtime('20141301', '01:00:00')", "838:59:59"),
            ("addtime('5959', '01:00:00')", "01:59:59"),
        ):
            self.check(f"select {sql}", expected)
        # Rows that must be NULL (numeric minutes/seconds >= 60 and numeric hours > 838 are invalid).
        for sql in (
            "addtime('10:00:00', 60)",
            "addtime('10:00:00', 90)",
            "addtime('10:00:00', 99)",
            "addtime('10:00:00', 6000)",
            "addtime('10:00:00', '6000')",
            "addtime('10:00:00', 8390000)",
            "addtime('10:00:00', 9990000)",
            "addtime('10:00:00', -8390000)",
            "subtime('10:00:00', 8390000)",
            "addtime('10:00:00', 8385959.4)",
            "addtime('10:00:00', 8386000)",
            "addtime('10:00:00', '8386000')",
            "addtime('10:00:00', 9223372036854775807)",
            # Date-time numbers must have month <= 12, day <= 31, hour <= 23, minute and second <= 59.
            "addtime('10:00:00', 9999999999)",
            "addtime('10:00:00', 20241301120000)",
            "addtime('10:00:00', 20240132120000)",
            "addtime('10:00:00', 20240101240000)",
            "addtime('10:00:00', 20240101126000)",
            "addtime('10:00:00', 20240101120060)",
            "addtime('10:00:00', 691231235960)",
            "addtime('10:00:00', 692000000000)",
            "addtime('10:00:00', 100000000000000)",
            "addtime('10:00:00', -20240101120000)",
            "addtime('10:00:00', -10000000000)",
            "addtime('10:00:00', '9999999999')",
            "addtime('10:00:00', '10000000000')",
            "subtime('10:00:00', '10000000000')",
            "addtime('10:00:00', '24010112001')",
            "subtime('10:00:00', '24010112001')",
            "addtime('10:00:00', '202401011200')",
            "addtime('10:00:00', '2024010112000')",
            "addtime('10:00:00', '-240101120000')",
            "addtime('10:00:00', '+20240101120000')",
            "addtime('10:00:00', '20240101120000 ')",
            "addtime('10:00:00', '691231235960')",
            # Deliberately different from MySQL 9.7.4 (see FS section 7): MySQL parses these loosely and keeps the
            # leading date-time number, TDengine treats text that is not in a canonical format as invalid.
            "addtime('10:00:00', '240101120000.5x')",
            "addtime('10:00:00', '240101120000.5 ')",
            "addtime('10:00:00', '240101120000.x')",
            "addtime('10:00:00', '240101120000..5')",
            "addtime('10:00:00', '240101120000T')",
            "addtime('10:00:00', '20240101T120000')",
            "addtime('10:00:00', '12 34 56')",
            "addtime('10:00:00', '1 1000')",
            "addtime('10:00:00', '10.5.5')",
            "subtime('10:00:00', '240101120000.5x')",
            # Deliberately different from MySQL 9.7.4 (see FS section 7): a long digit text with zero month and day
            # is NULL here, MySQL rolls 13+ digits back to the end of the previous month but gives NULL for 12 digits.
            "addtime('1000000000000', '01:00:00')",
            "addtime('1000000000.5', '01:00:00')",
            "subtime('1000000000000', '01:00:00')",
            # Deliberately different from MySQL 9.7.4: trailing blanks after a first-argument digit text.
            "addtime('20140101 ', '01:00:00')",
            "addtime(60, '01:00:00')",
            "addtime(10000100, '01:00:00')",
            "addtime(20240230, '01:00:00')",
            "addtime(20241301, '01:00:00')",
            "addtime(20240100, '01:00:00')",
            "addtime(20240101240000, '01:00:00')",
            "addtime(20240001120000, '01:00:00')",
            "addtime(99991231235959, '01:00:00')",
            "addtime(-20240101, '01:00:00')",
            "addtime(100000000, '01:00:00')",
            "addtime('20140229', '01:00:00')",
            "addtime('20140100', '01:00:00')",
            "addtime('10000', '01:00:00')",
            "addtime('240000', '01:00:00')",
            "addtime('201401011212', '01:00:00')",
            "addtime('10:60', '00:00:01')",
            "addtime('10:00:00', '2024-01-01')",
            "addtime('abc', '01:00:00')",
            "addtime('10:00:00', 'abc')",
            "addtime('0000-00-00 10:00:00', '01:00:00')",
            "addtime('9999-12-31 23:59:59', '00:00:01')",
            "addtime(null, '01:00:00')",
            "subtime('10:00:00', null)",
        ):
            tdSql.query(f"select {sql}")
            assert tdSql.getData(0, 0) is None, sql
        tdSql.query("select addtime(ts, n), subtime(s, '00:00:01'), addtime(nc, '01:00:00') from t order by ts")
        assert [tdSql.getData(i, 0) for i in range(3)] == [
            "2024-01-31 10:00:01.250000", "2024-02-29 23:59:57", "2024-03-01 00:00:03"]
        assert [tdSql.getData(i, 1) for i in range(3)] == ["2024-01-31 09:59:59", "2024-02-28 23:59:59", None]
        assert [tdSql.getData(i, 2) for i in range(3)] == ["2024-01-31 01:00:00", "2024-02-29 13:00:00", None]
        print("ADDTIME / SUBTIME ..................... [ passed ]")

    def do_operand_offset(self):
        """A second operand with an explicit offset is located as an instant and read in the connection time zone.

        Expected values come from MySQL 9.7.4 with the same session time zone ('+00:00' and '+08:00'). 'Z' is a known
        difference: MySQL ignores it, TDengine reads it as UTC, so those rows are checked against the UTC reading.
        """
        try:
            for zone, rows in (
                ("UTC", (
                    ("addtime('10:00:00', '2024-01-01 12:00:00+05:00')", "17:00:00"),
                    ("subtime('10:00:00', '2024-01-01 12:00:00-02:00')", "-04:00:00"),
                    ("addtime('2024-01-01 10:00:00', '2024-01-01 12:00:00+05:00')", "2024-01-01 17:00:00"),
                    ("addtime('10:00:00', '2024-01-01 23:30:00-02:00')", "11:30:00"),
                    ("addtime('10:00:00', '2024-01-01 12:00:00+05:30')", "16:30:00"),
                    ("addtime('10:00:00', '2024-01-01 12:00:00+00:00')", "22:00:00"),
                    ("addtime('10:00:00', '2024-01-01T12:00:00Z')", "22:00:00"),
                )),
                ("Asia/Shanghai", (
                    ("addtime('10:00:00', '2024-01-01 12:00:00+00:00')", "30:00:00"),
                    ("addtime('10:00:00', '2024-01-01 12:00:00+05:00')", "25:00:00"),
                    ("subtime('10:00:00', '2024-01-01 12:00:00-02:00')", "-12:00:00"),
                    ("addtime('2024-01-01 10:00:00', '2024-01-01 12:00:00+00:00')", "2024-01-02 06:00:00"),
                    ("addtime('10:00:00', '2024-01-01T12:00:00Z')", "30:00:00"),
                )),
            ):
                tdSql.execute(f"SET TIMEZONE '{zone}'")
                for sql, expected in rows:
                    self.check(f"select {sql}", expected)
        finally:
            tdSql.execute("SET TIMEZONE 'UTC'")
        print("ADDTIME operand offset ................ [ passed ]")

    def do_period(self):
        for sql, expected in (
            ("period_add(202401, 3)", 202404),
            ("period_add(202401, 12)", 202501),
            ("period_add(202401, -13)", 202212),
            ("period_add(2401, 1)", 202402),
            ("period_add(7001, 1)", 197002),
            ("period_add(6912, 1)", 207001),
            ("period_add(202401, 1.5)", 202403),
            ("period_add(202401, 0)", 202401),
            # Halves round away from zero (MySQL 9.7.4 DECIMAL; MySQL DOUBLE rounds to even, a known difference).
            ("period_add(202401, 2.5)", 202404),
            ("period_add(202401, -2.5)", 202310),
            ("period_add(1, 0)", 200001),
            ("period_add(5, 0)", 200005),
            ("period_add(999912, 0)", 999912),
            # MySQL 9.7.4: month ordinal 0 maps back to period 0, not 200001.
            ("period_add(202401, -24288)", 0),
            ("period_add(200001, -24000)", 0),
            ("period_add(202401, -24287)", 200002),
            ("period_diff(202403, 202401)", 2),
            ("period_diff(202401, 202403)", -2),
            ("period_diff(2403, 2401)", 2),
            ("period_diff(202401, 199901)", 300),
            # 1970-01 versus 2069-12.
            ("period_diff(7001, 6912)", -1199),
            # A year above 9999 is a valid period (MySQL 9.7.4: 95712 and -1), so PERIOD_DIFF still measures it.
            ("period_diff(1000001, 202401)", 95712),
            ("period_diff(999912, 1000001)", -1),
        ):
            self.check(f"select {sql}", expected)
        for sql in (
            "period_add(null, 1)",
            "period_add(202401, null)",
            "period_diff(null, 202401)",
            "period_diff(202401, null)",
            "period_add(null, 0)",
            "period_diff(0, null)",
            # Valid periods whose result does not fit are row NULL, not a statement error. MySQL 9.7.4 returns a year
            # above 9999 (PERIOD_ADD(999912, 1) is 1000001) or a wrapped-around number for a negative month ordinal.
            "period_add(999912, 1)",
            "period_add(999912, 12)",
            "period_add(1000001, 0)",
            "period_add(202401, -24289)",
            "period_add(202401, 2147483648)",
            "period_add(202401, -2147483649)",
        ):
            tdSql.query(f"select {sql}")
            assert tdSql.getData(0, 0) is None, sql
        tdSql.query("select period_add(202401, n), period_diff(202405, period_add(202401, n)) from t order by ts")
        assert [tdSql.getData(i, 0) for i in range(3)] == [202402, 202311, 202404]
        assert [tdSql.getData(i, 1) for i in range(3)] == [3, 6, 1]
        # An overflowing row is NULL and does not fail the other rows.
        tdSql.query("select period_add(999912, n) from t order by ts")
        assert [tdSql.getData(i, 0) for i in range(3)] == [None, 999910, None]
        # Invalid periods fail the statement instead of returning NULL.
        for sql in ("period_add(202413, 1)", "period_add(202400, 1)", "period_diff(202413, 202401)",
                    "period_diff(202401, 202400)", "period_add(-202401, 1)", "period_add(0, 5)",
                    "period_diff(0, 0)", "period_diff(202401, 0)"):
            tdSql.error(f"select {sql}", expectedErrno=self.ERR_PARA_VALUE)
        # An invalid period is still an error when the other argument would make the row NULL only after the check.
        tdSql.error("select period_add(202413, 2147483648)", expectedErrno=self.ERR_PARA_VALUE)
        print("PERIOD_ADD / PERIOD_DIFF .............. [ passed ]")

    def do_dst(self):
        """Arithmetic works on connection-timezone civil fields, never on elapsed time."""
        tdSql.execute("create table dst (ts timestamp, id int)")
        tdSql.execute(
            "insert into dst values "
            "('2024-03-10T06:59:59Z', 1) ('2024-03-10T07:00:00Z', 2) "
            "('2024-11-03T05:30:00Z', 3) ('2024-11-03T06:30:00Z', 4)"
        )
        try:
            tdSql.execute("SET TIMEZONE 'America/New_York'")
            # Spring gap: the nonexistent civil time 02:30 stays representable.
            self.check("select timestampadd(hour, 1, '2024-03-10 01:30:00')", "2024-03-10 02:30:00")
            self.check("select addtime('2024-03-10 01:30:00', '01:00:00')", "2024-03-10 02:30:00")
            self.check("select subtime('2024-03-10 03:30:00', '01:00:00')", "2024-03-10 02:30:00")
            # A TIMESTAMP value is converted to local fields, and the text result stays local.
            self.check("select timestampadd(second, 0, ts) from dst where id = 1", "2024-03-10 01:59:59")
            self.check("select timestampadd(second, 0, ts) from dst where id = 2", "2024-03-10 03:00:00")
            # TIMESTAMPDIFF measures the wall-clock difference, so the skipped hour is counted.
            self.check("select timestampdiff(second, '2024-03-10T06:59:59Z', '2024-03-10T07:00:00Z')", 3601)
            tdSql.query("select timestampdiff(second, a.ts, b.ts) from dst a join dst b "
                        "on a.id = 1 and b.id = 2")
            assert tdSql.getData(0, 0) == 3601
            # Fall overlap: two distinct instants map to the same civil text.
            tdSql.query("select addtime(ts, '00:00:00') from dst where id >= 3 order by ts")
            assert [tdSql.getData(i, 0) for i in range(2)] == ["2024-11-03 01:30:00"] * 2
            self.check("select timestampdiff(second, '2024-11-03T05:30:00Z', '2024-11-03T06:30:00Z')", 0)
            # Under UTC the same instants keep their elapsed distance.
            tdSql.execute("SET TIMEZONE 'UTC'")
            self.check("select timestampdiff(second, '2024-11-03T05:30:00Z', '2024-11-03T06:30:00Z')", 3600)
            self.check("select timestampadd(second, 0, ts) from dst where id = 2", "2024-03-10 07:00:00")
        finally:
            tdSql.execute("SET TIMEZONE 'UTC'")
        self.dst_other_zones()
        print("DST civil-time arithmetic ............. [ passed ]")

    def dst_other_zones(self):
        """Europe/London (hour jump) and Australia/Lord_Howe (half-hour jump).

        The local texts below come from the IANA tz database (python zoneinfo), not from a MySQL run: the local
        MySQL 9.7.4 has no time zone tables loaded. The arithmetic itself works on civil fields, as in the
        America/New_York case verified against MySQL.
        """
        tdSql.execute("create table dst_zone (ts timestamp, id int)")
        tdSql.execute(
            "insert into dst_zone values "
            "('2024-03-31T00:59:59Z', 1) ('2024-03-31T01:00:00Z', 2) "
            "('2024-10-27T00:59:59Z', 3) ('2024-10-27T01:00:00Z', 4) "
            "('2024-10-05T15:29:59Z', 5) ('2024-10-05T15:30:00Z', 6) "
            "('2024-04-06T14:59:59Z', 7) ('2024-04-06T15:00:00Z', 8) ('2024-04-06T15:30:00Z', 9)"
        )
        try:
            tdSql.execute("SET TIMEZONE 'Europe/London'")
            for ident, expected in ((1, "2024-03-31 00:59:59"), (2, "2024-03-31 02:00:00"),
                                    (3, "2024-10-27 01:59:59"), (4, "2024-10-27 01:00:00")):
                self.check(f"select timestampadd(second, 0, ts) from dst_zone where id = {ident}", expected)
            # The skipped hour is counted by wall clock, and the nonexistent 01:30 stays representable.
            self.check("select timestampdiff(hour, '2024-03-31 00:30:00', '2024-03-31 02:30:00')", 2)
            self.check("select timestampadd(hour, 1, '2024-03-31 00:30:00')", "2024-03-31 01:30:00")
            self.check("select addtime('2024-03-31 00:30:00', '01:00:00')", "2024-03-31 01:30:00")
            # Fall back: the two 01:xx hours collapse to the same local text.
            self.check("select timestampdiff(second, a.ts, b.ts) from dst_zone a join dst_zone b "
                       "on a.id = 3 and b.id = 4", -3599)
            tdSql.execute("SET TIMEZONE 'Australia/Lord_Howe'")
            for ident, expected in ((5, "2024-10-06 01:59:59"), (6, "2024-10-06 02:30:00"),
                                    (7, "2024-04-07 01:59:59"), (8, "2024-04-07 01:30:00"),
                                    (9, "2024-04-07 02:00:00")):
                self.check(f"select timestampadd(second, 0, ts) from dst_zone where id = {ident}", expected)
            self.check("select timestampdiff(minute, '2024-10-06 01:59:00', '2024-10-06 02:31:00')", 32)
            self.check("select timestampadd(minute, 1, '2024-10-06 01:59:00')", "2024-10-06 02:00:00")
            tdSql.query("select timestampdiff(second, a.ts, b.ts) from dst_zone a join dst_zone b "
                        "on a.id = 5 and b.id = 6")
            assert tdSql.getData(0, 0) == 1801
        finally:
            tdSql.execute("SET TIMEZONE 'UTC'")
            tdSql.execute("drop table if exists dst_zone")

    def do_unit_spelling(self):
        # MySQL 9.7.4 accepts SQL_TSI_ for all units except MICROSECOND.
        for unit in ("SECOND", "MINUTE", "HOUR", "DAY", "WEEK", "MONTH", "QUARTER", "YEAR"):
            self.check(f"select timestampdiff(SQL_TSI_{unit}, '2024-01-01', "
                       f"timestampadd({unit}, 1, '2024-01-01'))", 1)
            self.check(f"select timestampdiff({unit}, '2024-01-01', "
                       f"timestampadd(SQL_TSI_{unit}, 1, '2024-01-01'))", 1)
        # A backquoted unit is a syntax error in MySQL but is accepted here, as in any other identifier position.
        tdSql.execute("create table unit_t (ts timestamp, day int, `month` int)")
        tdSql.execute("insert into unit_t values ('2024-01-01 00:00:00', 7, 9)")
        for sql, expected in (
            ("timestampdiff(DaY, '2024-01-01', '2024-01-03')", 2),
            ("timestampdiff(sql_tsi_day, '2024-01-01', '2024-01-03')", 2),
            ("timestampdiff(SQL_TSI_WEEK, '2024-01-01', '2024-01-15')", 2),
            ("timestampdiff(`DAY`, '2024-01-01', '2024-01-03')", 2),
            ("timestampdiff(microsecond, '2024-01-01', '2024-01-03')", 172800000000),
            ("timestampadd(week, 1, '2024-01-01')", "2024-01-08"),
            ("timestampadd(quarter, 1, '2024-01-31')", "2024-04-30"),
            ("timestampadd(`day`, 1, '2024-01-01')", "2024-01-02"),
        ):
            self.check(f"select {sql}", expected)
        # A column named like a unit never shadows the unit word.
        self.check("select timestampdiff(day, '2024-01-01', '2024-01-03') from unit_t", 2)
        self.check("select timestampadd(month, day, ts) from unit_t", "2024-08-01 00:00:00")
        # A qualified column is not a unit word: parameter type error. The 'day + 1' expression is resolved as a column
        # reference before the unit check runs, so it reports an unknown column instead (0x2602).
        for sql in (
            "timestampdiff(unit_t.day, '2024-01-01', '2024-01-03') from unit_t",
            "timestampdiff(`unit_t`.`day`, '2024-01-01', '2024-01-03') from unit_t",
            "timestampadd(unit_t.month, 1, ts) from unit_t",
        ):
            tdSql.error(f"select {sql}", expectedErrno=self.ERR_PARA_TYPE)
        # A quoted string or a number in the unit position: parameter type error.
        for sql in (
            "timestampdiff(1, '2024-01-01', '2024-01-03')",
            "timestampdiff(null, '2024-01-01', '2024-01-03')",
            "timestampdiff(\"day\", '2024-01-01', '2024-01-03')",
        ):
            tdSql.error(f"select {sql}", expectedErrno=self.ERR_PARA_TYPE)
        # An unqualified word that is not a unit: parameter value error.
        for sql in (
            "timestampdiff(frac_second, '2024-01-01', '2024-01-03')",
            "timestampdiff(foo, '2024-01-01', '2024-01-03')",
        ):
            tdSql.error(f"select {sql}", expectedErrno=self.ERR_PARA_VALUE)
        tdSql.error("select timestampdiff(day + 1, '2024-01-01', '2024-01-03')")
        tdSql.execute("drop table unit_t")
        print("unit spelling ......................... [ passed ]")

    def do_invalid_arguments(self):
        # Unknown unit words: parameter value error.
        for sql in (
            "timestampdiff(fortnight, '2024-01-01', '2024-01-02')",
            "timestampdiff(sql_tsi_microsecond, '2024-01-01', '2024-01-02')",
            "timestampdiff(sql_tsi_frac_second, '2024-01-01', '2024-01-02')",
            "timestampadd(frac_second, 1, '2024-01-01')",
            "timestampadd(sql_tsi_frac_second, 1, '2024-01-01')",
            "timestampadd(fortnight, 1, '2024-01-01')",
            "timestampadd(sql_tsi_microsecond, 1, '2024-01-01')",
        ):
            tdSql.error(f"select {sql}", expectedErrno=self.ERR_PARA_VALUE)
        # Quoted unit, text interval or period, boolean and TIMESTAMP operands: parameter type error.
        for sql in (
            "timestampdiff('day', '2024-01-01', '2024-01-02')",
            "timestampadd('day', 1, '2024-01-01')",
            "timestampadd(day, '1', '2024-01-01')",
            "period_add('202401', 1)",
            "timestampdiff(day, true, '2024-01-01')",
            "addtime('10:00:00', ts) from t",
        ):
            tdSql.error(f"select {sql}", expectedErrno=self.ERR_PARA_TYPE)
        # Wrong argument count: parameter number error.
        for sql in (
            "addtime('2024-01-01')",
            "subtime('2024-01-01', '01:00:00', 1)",
            "period_add(202401)",
            "period_diff(202401)",
            "addtime(1, 2, 3)",
        ):
            tdSql.error(f"select {sql}", expectedErrno=self.ERR_PARA_NUM)
        # The unit word is rewritten whatever the argument count, so the count error wins over "unknown column day".
        for sql in (
            "timestampdiff(day, '2024-01-01')",
            "timestampdiff(day, '2024-01-01', '2024-01-02', 1)",
            "timestampadd(day, 1)",
            "timestampadd(day, 1, '2024-01-01', 2)",
        ):
            tdSql.error(f"select {sql}", expectedErrno=self.ERR_PARA_NUM)
        for sql in (
            "period_add(202413, 1)",
            "period_add(202400, 1)",
            "period_diff(202413, 202401)",
            "period_diff(202401, 202400)",
        ):
            tdSql.error(f"select {sql}", expectedErrno=self.ERR_PARA_VALUE)
        print("invalid arguments ..................... [ passed ]")

    def do_precisions(self):
        for precision, ts_text in (("ms", "2024-01-31 10:00:00.250"), ("ns", "2024-01-31 10:00:00.250000000")):
            db = f"{self.DB}_{precision}"
            tdSql.execute(f"drop database if exists {db}")
            tdSql.execute(f"create database {db} precision '{precision}'")
            try:
                tdSql.execute(f"use {db}")
                tdSql.execute("SET TIMEZONE 'UTC'")
                tdSql.execute("create table p (ts timestamp, n int)")
                tdSql.execute(f"insert into p values ('{ts_text}', 5)")
                for sql, expected in (
                    ("timestampdiff(microsecond, ts, '2024-01-31 10:00:01')", 750000),
                    ("timestampdiff(second, ts, '2024-02-01 10:00:00')", 86399),
                    ("timestampadd(day, 1, ts)", "2024-02-01 10:00:00.250000"),
                    ("timestampadd(month, 1, ts)", "2024-02-29 10:00:00.250000"),
                    ("addtime(ts, '00:00:01')", "2024-01-31 10:00:01.250000"),
                    ("subtime(ts, 10000)", "2024-01-31 09:00:00.250000"),
                    ("addtime(ts, n)", "2024-01-31 10:00:05.250000"),
                ):
                    self.check(f"select {sql} from p", expected)
                self.do_dst()
            finally:
                tdSql.execute(f"drop database if exists {db}")
        tdSql.execute(f"use {self.DB}")
        print("ms/ns precision ....................... [ passed ]")

    def do_nchar_and_clauses(self):
        self.check("select timestampdiff(day, nc, '2024-03-01') from t where n = -2", 0)
        self.check("select timestampadd(day, n, nc) from t where n = 3 or n = -2 order by n limit 1",
                   "2024-02-27 12:00:00")
        tdSql.query("select timestampdiff(day, s, '2024-03-01') d, count(*) from t "
                    "where s != 'abc' group by timestampdiff(day, s, '2024-03-01') order by d")
        tdSql.checkRows(2)
        tdSql.checkData(0, 0, 1)
        tdSql.checkData(1, 0, 29)
        tdSql.query("select n from t order by timestampadd(day, n, ts) desc limit 1")
        tdSql.checkData(0, 0, 3)
        tdSql.query("select a.n from t a join t b on timestampdiff(day, a.ts, b.ts) = 29 and a.n = 1")
        tdSql.checkRows(2)
        tdSql.query("select x from (select period_add(202401, n) x from t) where x > 202401")
        tdSql.checkRows(2)
        print("NCHAR and SQL clauses ................. [ passed ]")

    def do_stream(self):
        tdSql.query("show snodes")
        created_snode = tdSql.queryRows == 0
        if created_snode:
            tdStream.createSnode()
        try:
            tdSql.execute("create table stream_src (ts timestamp, s varchar(40), n int)")
            # These functions are deterministic for a given row, so stream calculation accepts them.
            tdSql.execute(
                "create stream mysql_tsdiff_stream count_window(1) from stream_src "
                "into mysql_tsdiff_stream_out as select ts, "
                "timestampdiff(day, s, '2024-03-01') d, timestampadd(month, n, s) a, "
                "addtime(s, '01:00:00') at, subtime(s, 10000) st, period_add(202401, n) pa, "
                "period_diff(202403, 202401) pd from %%trows"
            )
            tdStream.checkStreamStatus("mysql_tsdiff_stream")
            tdSql.execute(
                "insert into stream_src values "
                "('2024-02-29 12:00:00', '2024-01-31 08:30:00', 1) "
                "('2024-02-29 12:00:01', 'abc', 2)"
            )
            deadline = time.monotonic() + 30
            while time.monotonic() < deadline:
                tdSql.query("select d, a, at, st, pa, pd from mysql_tsdiff_stream_out order by ts")
                if tdSql.queryRows == 2:
                    break
                time.sleep(0.5)
            tdSql.checkRows(2)
            for col, expected in enumerate((29, "2024-02-29 08:30:00", "2024-01-31 09:30:00",
                                            "2024-01-31 07:30:00", 202402, 2)):
                tdSql.checkData(0, col, expected)
            for col, expected in enumerate((None, None, None, None, 202403, 2)):
                tdSql.checkData(1, col, expected)
        finally:
            tdSql.execute("drop stream if exists mysql_tsdiff_stream")
            if created_snode:
                tdSql.execute("drop snode on dnode 1")
        print("stream calculation .................... [ passed ]")

    def cleanup(self):
        tdSql.execute(f"drop database if exists {self.DB}")
        print("mysql timestampdiff cleanup ........... [ passed ]")

    def test_mysql_timestampdiff_functions(self):
        """MySQL-compatible TIMESTAMPDIFF, TIMESTAMPADD, ADDTIME, SUBTIME, PERIOD_ADD and PERIOD_DIFF

        1. Cover every timestamp unit, SQL_TSI_ aliases, month-end clamping and rounding.
        2. Cover numeric and abbreviated ADDTIME/SUBTIME operands and TIME clipping.
        3. Cover period arithmetic, two-digit years and statement errors for invalid periods.
        4. Cover NULL propagation, column inputs and out-of-range results.
        5. Cover civil-time arithmetic across DST gaps and overlaps.
        6. Reject invalid units, signatures and operand types.

        Catalog:
            - Function:Scalar

        Since: v3.5.0.0

        Labels: common,ci,integration,functional

        Jira: None

        History:
            - 2026-12-15 Add MySQL TIMESTAMPDIFF, TIMESTAMPADD, ADDTIME, SUBTIME, PERIOD_ADD and PERIOD_DIFF regression.

        """
        self.prepare()
        try:
            self.do_timestampdiff()
            self.do_timestampadd()
            self.do_addtime_subtime()
            self.do_operand_offset()
            self.do_period()
            self.do_dst()
            self.do_unit_spelling()
            self.do_invalid_arguments()
            self.do_precisions()
            self.do_nchar_and_clauses()
            self.do_stream()
        finally:
            self.cleanup()

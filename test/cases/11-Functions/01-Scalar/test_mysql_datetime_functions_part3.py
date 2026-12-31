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

from decimal import Decimal

from new_test_framework.utils import tdLog, tdSql


class TestMysqlDatetimeFunctionsPart3:
    def setup_class(cls):
        tdLog.debug(f"start to execute {__file__}")

    def prepare(self):
        tdSql.execute("drop database if exists mysql_dt_part3")
        tdSql.execute("create database mysql_dt_part3 precision 'us'")
        tdSql.execute("use mysql_dt_part3")
        tdSql.execute("SET TIMEZONE 'UTC'")
        tdSql.execute("create table t (ts timestamp, v int, s varchar(40), n nchar(40), r varchar(40))")
        tdSql.execute(
            "insert into t values "
            "('2024-02-29 12:34:56.123456', 1, '2024-01-31', '12:34:56', 'USA') "
            "('2024-03-01 01:02:03.000001', 2, '12:34:56', '12:34:56', 'EUR')"
        )
        print("mysql datetime part3 setup ........... [ passed ]")

    def cleanup(self):
        tdSql.execute("SET TIMEZONE 'UTC'")
        tdSql.execute("use mysql_dt_part3")
        tdSql.execute("drop database if exists mysql_dt_part3")
        print("mysql datetime part3 cleanup ......... [ passed ]")

    def do_time_format(self):
        cases = (
            ("TIME_FORMAT('12:34:56', '%H:%i:%s')", "12:34:56"),
            ("TIME_FORMAT('1:2:3', '%T')", "01:02:03"),
            ("TIME_FORMAT('100:00:00', '%H|%k|%h|%I|%i|%l|%p|%r|%S|%s|%T|%f|%%')",
             "100|100|04|04|00|4|AM|04:00:00 AM|00|00|100:00:00|000000|%"),
            ("TIME_FORMAT('838:59:59', '%H:%i:%s')", "838:59:59"),
            ("TIME_FORMAT('00:30:00', '%h %p %r')", "12 AM 12:30:00 AM"),
            ("TIME_FORMAT('12:30:00', '%h %p %r')", "12 PM 12:30:00 PM"),
            ("TIME_FORMAT('23:30:00', '%h %p %r')", "11 PM 11:30:00 PM"),
            ("TIME_FORMAT('24:00:00', '%h %p %r')", "12 AM 12:00:00 AM"),
            ("TIME_FORMAT('12:34:56.123456', '%H:%i:%s.%f')", "12:34:56.123456"),
            ("TIME_FORMAT('-12:34:56', '%H:%i:%s')", "-12:34:56"),
            ("TIME_FORMAT('-100:00:00', '%H %h %p')", "-100 04 AM"),
            ("TIME_FORMAT('2024-02-29 12:34:56', '%T')", "12:34:56"),
            ("TIME_FORMAT('2024-02-29', '%T')", "00:00:00"),
            ("TIME_FORMAT('12:34:56', '%Y-%m-%c-%d-%e-%y')", "0000-00-0-00-0-00"),
            ("TIME_FORMAT('12:34:56', '%q')", "q"),
            ("TIME_FORMAT('12:34:56', 'abc%')", "abc%"),
            ("TIME_FORMAT('839:00:00', '%H:%i:%s')", "838:59:59"),
            ("TIME_FORMAT('838:59:59.123456', '%H:%i:%s')", "838:59:59"),
            ("TIME_FORMAT('12:34:56', '')", None),
            ("TIME_FORMAT(NULL, '%H')", None),
            ("TIME_FORMAT('12:34:56', NULL)", None),
            ("TIME_FORMAT('12:60:00', '%H:%i:%s')", None),
            ("TIME_FORMAT('12:00:60', '%H:%i:%s')", None),
            ("TIME_FORMAT('abc', '%H')", None),
        )
        for sql, expected in cases:
            tdSql.query(f"select {sql}")
            tdSql.checkData(0, 0, expected)
        for token in ("%M", "%b", "%W", "%a", "%D", "%j", "%U", "%u", "%V", "%v", "%X", "%x", "%w"):
            tdSql.query(f"select TIME_FORMAT('12:34:56', '{token}')")
            tdSql.checkData(0, 0, None)
        tdSql.query("select time_format(ts, '%H:%i:%s') from t order by ts")
        tdSql.checkData(0, 0, "12:34:56")
        tdSql.checkData(1, 0, "01:02:03")
        tdSql.query("select time_format(s, '%H:%i:%s'), time_format(n, '%H:%i:%s') from t order by ts")
        tdSql.checkData(0, 0, "00:00:00")
        tdSql.checkData(0, 1, "12:34:56")
        tdSql.checkData(1, 0, "12:34:56")
        tdSql.checkData(1, 1, "12:34:56")
        tdSql.execute("SET TIMEZONE 'Asia/Shanghai'")
        tdSql.query("select time_format('2024-02-29T12:34:56Z', '%T')")
        tdSql.checkData(0, 0, "20:34:56")
        tdSql.execute("SET TIMEZONE 'UTC'")
        print("TIME_FORMAT ........................... [ passed ]")

    def do_get_format(self):
        expected = {
            ("DATE", "USA"): "%m.%d.%Y",
            ("DATE", "JIS"): "%Y-%m-%d",
            ("DATE", "ISO"): "%Y-%m-%d",
            ("DATE", "EUR"): "%d.%m.%Y",
            ("DATE", "INTERNAL"): "%Y%m%d",
            ("TIME", "USA"): "%h:%i:%s %p",
            ("TIME", "JIS"): "%H:%i:%s",
            ("TIME", "ISO"): "%H:%i:%s",
            ("TIME", "EUR"): "%H.%i.%s",
            ("TIME", "INTERNAL"): "%H%i%s",
            ("DATETIME", "USA"): "%Y-%m-%d %H.%i.%s",
            ("DATETIME", "JIS"): "%Y-%m-%d %H:%i:%s",
            ("DATETIME", "ISO"): "%Y-%m-%d %H:%i:%s",
            ("DATETIME", "EUR"): "%Y-%m-%d %H.%i.%s",
            ("DATETIME", "INTERNAL"): "%Y%m%d%H%i%s",
        }
        for (kind, region), fmt in expected.items():
            tdSql.query(f"select GET_FORMAT({kind}, '{region}')")
            tdSql.checkData(0, 0, fmt)
        for sql in (
            "select get_format(date,'usa')",
            "select GET_FORMAT(Time,'jis')",
            "select GET_FORMAT(datetime,'Internal')",
        ):
            tdSql.query(sql)
            tdSql.checkRows(1)
        tdSql.query("select GET_FORMAT(TIMESTAMP,'ISO')")
        tdSql.checkData(0, 0, "%Y-%m-%d %H:%i:%s")
        for sql in (
            "select GET_FORMAT(DATE, NULL)",
            "select GET_FORMAT(TIME, 'BAD')",
            "select GET_FORMAT(DATETIME, '')",
        ):
            tdSql.query(sql)
            tdSql.checkData(0, 0, None)
        tdSql.query("select GET_FORMAT(DATE, r), GET_FORMAT(DATE, n) from t order by ts")
        tdSql.checkData(0, 0, "%m.%d.%Y")
        tdSql.checkData(0, 1, None)
        tdSql.checkData(1, 0, "%d.%m.%Y")
        tdSql.checkData(1, 1, None)
        tdSql.query("select DATE_FORMAT('2003-10-03', GET_FORMAT(DATE, 'EUR')), "
                    "STR_TO_DATE('03.10.2003', GET_FORMAT(DATE, 'EUR'))")
        tdSql.checkData(0, 0, "03.10.2003")
        tdSql.checkData(0, 1, "2003-10-03")
        tdSql.query("select TIME_FORMAT('12:34:56', GET_FORMAT(TIME, 'USA'))")
        tdSql.checkData(0, 0, "12:34:56 PM")
        for sql in (
            "select GET_FORMAT('DATE','USA')",
            "select GET_FORMAT(INVALID,'USA')",
            "select GET_FORMAT(s,'USA')",
            "select GET_FORMAT(DATE + 1,'USA')",
            "select GET_FORMAT(DATE, 1)",
            "select GET_FORMAT(DATE)",
            "select GET_FORMAT(DATE,'USA','EUR')",
        ):
            tdSql.error(sql)
        print("GET_FORMAT ............................ [ passed ]")

    def do_date_add_sub(self):
        cases = (
            ("DATE_ADD('2024-01-01 10:20:30.123456', INTERVAL 1 DAY)", "2024-01-02 10:20:30.123456"),
            ("DATE_ADD('2024-01-01', INTERVAL '1' DAY)", "2024-01-02"),
            ("DATE_ADD('2024-01-01', INTERVAL '1' YEAR)", "2025-01-01"),
            ("DATE_ADD('2024-01-01', INTERVAL CAST('1' AS NCHAR(8)) HOUR)", "2024-01-01 01:00:00"),
            ("DATE_ADD('2024-01-31', INTERVAL 1 MONTH)", "2024-02-29"),
            ("DATE_ADD('2023-01-31', INTERVAL 1 MONTH)", "2023-02-28"),
            ("DATE_ADD('2024-01-31', INTERVAL 1 QUARTER)", "2024-04-30"),
            ("DATE_ADD('2024-02-29', INTERVAL 1 YEAR)", "2025-02-28"),
            ("DATE_ADD('2024-01-01 23:59:59', INTERVAL 1 SECOND)", "2024-01-02 00:00:00"),
            ("DATE_ADD('2024-01-01', INTERVAL '1 2' DAY_HOUR)", "2024-01-02 02:00:00"),
            ("DATE_ADD('2024-01-01', INTERVAL '1 2:3:4.5' DAY_MICROSECOND)", "2024-01-02 02:03:04.500000"),
            ("DATE_ADD('2024-01-01', INTERVAL '1-2' YEAR_MONTH)", "2025-03-01"),
            ("DATE_ADD('2024-01-01', INTERVAL '1:2.5' MINUTE_MICROSECOND)", "2024-01-01 00:01:02.500000"),
            ("DATE_ADD('2024-01-01', INTERVAL 1.5 SECOND)", "2024-01-01 00:00:01.500000"),
            ("DATE_ADD('2024-01-01', INTERVAL -1 DAY)", "2023-12-31"),
            ("DATE_ADD('2024-01-01', INTERVAL '-1 2:3' DAY_MINUTE)", "2023-12-30 21:57:00"),
            ("DATE_ADD('2024-02-29', INTERVAL 0 DAY)", "2024-02-29"),
            ("DATE_ADD('2024-01-01', INTERVAL 1 WEEK)", "2024-01-08"),
            ("DATE_SUB('2024-01-02 10:20:30.123456', INTERVAL 1 DAY)", "2024-01-01 10:20:30.123456"),
            ("DATE_SUB('2024-01-02', INTERVAL '1' DAY)", "2024-01-01"),
            ("DATE_SUB('2024-03-31', INTERVAL 1 MONTH)", "2024-02-29"),
            ("DATE_SUB('2023-03-31', INTERVAL 1 MONTH)", "2023-02-28"),
            ("DATE_SUB('2024-02-29', INTERVAL 1 YEAR)", "2023-02-28"),
            ("DATE_SUB('2024-01-01', INTERVAL -1 DAY)", "2024-01-02"),
            ("DATE_SUB('2024-01-01', INTERVAL '-1 2:3' DAY_MINUTE)", "2024-01-02 02:03:00"),
            ("SUBDATE('2024-03-31', INTERVAL 1 MONTH)", "2024-02-29"),
            ("SUBDATE('2024-01-01 23:59:59', INTERVAL 1 SECOND)", "2024-01-01 23:59:58"),
            ("SUBDATE('2024-03-01', 1)", "2024-02-29"),
            ("SUBDATE('2024-03-01', '1')", "2024-02-29"),
            ("SUBDATE('2024-03-01', 0)", "2024-03-01"),
            ("SUBDATE('2024-03-01', 30)", "2024-01-31"),
            ("SUBDATE('2024-03-01', -1)", "2024-03-02"),
            ("SUBDATE('2024-02-29', 1)", "2024-02-28"),
            ("SUBDATE('2025-01-01', 1)", "2024-12-31"),
            ("ADDDATE('2008-01-02', INTERVAL 31 DAY)", "2008-02-02"),
            ("ADDDATE('2008-01-02', 31)", "2008-02-02"),
            ("ADDDATE('2008-01-02', '31')", "2008-02-02"),
            ("ADDDATE('2024-03-01', -1)", "2024-02-29"),
            ("adddate('2009-01-30', interval 1 month)", "2009-02-28"),
            ("ADDDATE('2024-03-31', INTERVAL 1 MONTH)", "2024-04-30"),
            ("ADDDATE('2024-02-29', INTERVAL 1 YEAR)", "2025-02-28"),
            ("ADDDATE('2020-12-31 23:59:59', INTERVAL 1 SECOND)", "2021-01-01 00:00:00"),
            ("ADDDATE('2024-01-01', INTERVAL 1.5 SECOND)", "2024-01-01 00:00:01.500000"),
            ("ADDDATE('2100-12-31 23:59:59', INTERVAL '1:1' MINUTE_SECOND)", "2101-01-01 00:01:00"),
            ("ADDDATE('2025-01-01 00:00:00', INTERVAL '-1 1:1:1' DAY_SECOND)", "2024-12-30 22:58:59"),
            ("ADDDATE('1900-01-01 00:00:00', INTERVAL '-1 10' DAY_HOUR)", "1899-12-30 14:00:00"),
            ("ADDDATE('2006-07-00', INTERVAL 1 DAY)", None),
            ("ADDDATE('9999-12-31 23:59:59.999999', INTERVAL 1 MICROSECOND)", None),
            ("ADDDATE(NULL, 1)", None),
            ("ADDDATE('2024-01-01', NULL)", None),
            ("ADDDATE(NULL, INTERVAL 1 DAY)", None),
            ("DATE_ADD('9999-12-31 23:59:59.999999', INTERVAL 1 MICROSECOND)", None),
            ("DATE_ADD('0001-01-01', INTERVAL -1 DAY)", None),
            ("DATE_ADD('2024-02-30', INTERVAL 1 DAY)", None),
            ("DATE_ADD('0000-00-00', INTERVAL 1 DAY)", None),
            ("DATE_ADD('abc', INTERVAL 1 DAY)", None),
            ("DATE_ADD('2024-01-01', INTERVAL '1:2:3:4' DAY_MINUTE)", None),
            ("DATE_ADD('2024-01-01', INTERVAL '1x' DAY_HOUR)", "2024-01-01 01:00:00"),
            ("DATE_ADD(NULL, INTERVAL 1 DAY)", None),
            ("DATE_ADD('2024-01-01', INTERVAL NULL DAY)", None),
            ("DATE_SUB(NULL, INTERVAL 1 DAY)", None),
            ("SUBDATE(NULL, 1)", None),
            ("SUBDATE('2024-01-01', NULL)", None),
            ("SUBDATE(NULL, INTERVAL 1 DAY)", None),
        )
        for sql, expected in cases:
            tdSql.query(f"select {sql}")
            tdSql.checkData(0, 0, expected)
        for unit, value, expected in (
            ("MICROSECOND", "1", "2024-01-01 00:00:00.000001"),
            ("SECOND", "1", "2024-01-01 00:00:01"),
            ("MINUTE", "1", "2024-01-01 00:01:00"),
            ("HOUR", "1", "2024-01-01 01:00:00"),
            ("DAY", "1", "2024-01-02"),
            ("WEEK", "1", "2024-01-08"),
            ("MONTH", "1", "2024-02-01"),
            ("QUARTER", "1", "2024-04-01"),
            ("YEAR", "1", "2025-01-01"),
            ("SECOND_MICROSECOND", "'1.5'", "2024-01-01 00:00:01.500000"),
            ("MINUTE_SECOND", "'1:2'", "2024-01-01 00:01:02"),
            ("HOUR_MICROSECOND", "'1:2:3.5'", "2024-01-01 01:02:03.500000"),
            ("HOUR_SECOND", "'1:2:3'", "2024-01-01 01:02:03"),
            ("HOUR_MINUTE", "'1:2'", "2024-01-01 01:02:00"),
            ("DAY_SECOND", "'1 2:3:4'", "2024-01-02 02:03:04"),
            ("DAY_MINUTE", "'1 2:3'", "2024-01-02 02:03:00"),
            ("YEAR_MONTH", "'1-2'", "2025-03-01"),
        ):
            tdSql.query(f"select DATE_ADD('2024-01-01', INTERVAL {value} {unit})")
            tdSql.checkData(0, 0, expected)
        tdSql.query("select date_add(ts, INTERVAL 1 DAY), date_sub(ts, INTERVAL 1 SECOND) from t order by ts")
        assert tdSql.checkDataType(0, 0, "TIMESTAMP")
        tdSql.query("select adddate(ts, INTERVAL 1 DAY), adddate(ts, 1) from t order by ts")
        assert tdSql.checkDataType(0, 0, "TIMESTAMP")
        assert tdSql.checkDataType(0, 1, "TIMESTAMP")
        tdSql.query("select cast(adddate(ts, INTERVAL 1 DAY) as bigint) - cast(ts as bigint), "
                    "cast(adddate(ts, 1) as bigint) - cast(ts as bigint) from t order by ts")
        tdSql.checkData(0, 0, 86400000000)
        tdSql.checkData(0, 1, 86400000000)
        tdSql.query("select date_format(date_add(ts, INTERVAL 1 DAY), '%Y-%m-%d %H:%i:%s.%f'), "
                    "date_format(date_sub(ts, INTERVAL 1 SECOND), '%Y-%m-%d %H:%i:%s.%f') from t order by ts")
        tdSql.checkData(0, 0, "2024-03-01 12:34:56.123456")
        tdSql.checkData(0, 1, "2024-02-29 12:34:55.123456")
        tdSql.query("select cast(date_add(ts, INTERVAL 1 DAY) as bigint) - cast(ts as bigint), "
                    "cast(date_sub(ts, INTERVAL 1 SECOND) as bigint) - cast(ts as bigint) from t order by ts")
        tdSql.checkData(0, 0, 86400000000)
        tdSql.checkData(0, 1, -1000000)
        tdSql.query("select date_format(date_add(ts, INTERVAL 1 MICROSECOND), '%Y-%m-%d %H:%i:%s.%f'), "
                    "date_format(date_add(ts, INTERVAL 500 MICROSECOND), '%Y-%m-%d %H:%i:%s.%f') "
                    "from t where v = 1")
        tdSql.checkData(0, 0, "2024-02-29 12:34:56.123457")
        tdSql.checkData(0, 1, "2024-02-29 12:34:56.123956")
        for sql in (
            "select DATE_ADD('2024-01-01', 1)",
            "select DATE_ADD('2024-01-01', INTERVAL 1 DAYS)",
            "select DATE_ADD('2024-01-01', INTERVAL 1 'DAY')",
            "select DATE_ADD(123, INTERVAL 1 DAY)",
            "select DATE_ADD('2024-01-01', INTERVAL 1 DAY, 2)",
            "select DATE_SUB('2024-01-01', 1)",
            "select SUBDATE('2024-01-01', 1, 2)",
            "select SUBDATE('2024-01-01')",
            "select ADDDATE('2024-01-01')",
            "select ADDDATE('2024-01-01', 1, 2)",
            "select ADDDATE(20240101, 1)",
            "select ADDDATE('2024-01-01', INTERVAL 1 DAYS)",
            "select ADDDATE('2024-01-01', INTERVAL 1 'DAY')",
        ):
            tdSql.error(sql)
        print("DATE_ADD / DATE_SUB / SUBDATE / ADDDATE ....... [ passed ]")

    def do_maketime_makedate(self):
        time_cases = (
            ("MAKETIME(12,15,30)", "1970-01-01 12:15:30.000000"),
            ("MAKETIME(1,2,3)", "1970-01-01 01:02:03.000000"),
            ("MAKETIME(0,0,0)", "1970-01-01 00:00:00.000000"),
            ("MAKETIME(23,59,59)", "1970-01-01 23:59:59.000000"),
            ("MAKETIME(12,15,30.5)", "1970-01-01 12:15:30.500000"),
            ("MAKETIME(12,15,30.123456)", "1970-01-01 12:15:30.123456"),
            ("MAKETIME(12,15,30.000001)", "1970-01-01 12:15:30.000001"),
            ("MAKETIME(12,15,30.0)", "1970-01-01 12:15:30.000000"),
            ("MAKETIME(12,15,59.9999994)", "1970-01-01 12:15:59.999999"),
            ("MAKETIME(12,15,59.9999995)", "1970-01-01 12:16:00.000000"),
            ("MAKETIME(12,59,CAST('59.9999995' AS DECIMAL(10,7)))", "1970-01-01 13:00:00.000000"),
            ("MAKETIME(23,59,59.9999995)", "1970-01-02 00:00:00.000000"),
            ("MAKETIME(24,0,0)", None),
            ("MAKETIME(100,0,0)", None),
            ("MAKETIME(838,59,59)", None),
            ("MAKETIME(-1,2,3)", None),
            ("MAKETIME(-12,0,0)", None),
            ("MAKETIME(-1,59,59.9999995)", None),
            ("MAKETIME(CAST(-0.5 AS DOUBLE),0,0)", None),
            ("MAKETIME(CAST(23.5 AS DOUBLE),0,0)", None),
            ("MAKETIME(12,CAST(-0.5 AS DOUBLE),0)", None),
            ("MAKETIME(CAST(-0.5 AS DECIMAL(10,1)),0,0)", None),
            ("MAKETIME(CAST('23.000000000000000001' AS DECIMAL(20,18)),0,0)", None),
            ("MAKETIME(CAST('23.000000000000000000' AS DECIMAL(20,18)),0,0)", "1970-01-01 23:00:00.000000"),
            ("MAKETIME(12,CAST('59.000000000000000001' AS DECIMAL(20,18)),0)", None),
            ("MAKETIME(CAST('-0.000000000000000001' AS DECIMAL(20,18)),0,0)", None),
            ("MAKETIME(CAST('-0.000000000000000000' AS DECIMAL(20,18)),0,0)", "1970-01-01 00:00:00.000000"),
            ("MAKEDATE(CAST('9999.000000000000000001' AS DECIMAL(22,18)),1)", None),
            ("MAKEDATE(CAST('9999.000000000000000000' AS DECIMAL(22,18)),1)", "9999-01-01 00:00:00.000000"),
            ("MAKETIME(12,60,0)", None),
            ("MAKETIME(12,-1,0)", None),
            ("MAKETIME(12,0,60)", None),
            ("MAKETIME(12,0,60.0000001)", None),
            ("MAKETIME(12,0,-1)", None),
            ("MAKETIME(12,0,-0.5)", None),
            ("MAKETIME(NULL,0,0)", None),
            ("MAKETIME(12,NULL,0)", None),
            ("MAKETIME(12,0,NULL)", None),
        )
        for sql, expected in time_cases:
            if expected is None:
                tdSql.query(f"select {sql} from t limit 1")
                tdSql.checkData(0, 0, None)
            else:
                tdSql.query(f"select {sql}, DATE_FORMAT({sql}, '%Y-%m-%d %H:%i:%s.%f') from t limit 1")
                assert tdSql.checkDataType(0, 0, "TIMESTAMP")
                tdSql.checkData(0, 1, expected)
        date_cases = (
            ("MAKEDATE(2011,1)", "2011-01-01 00:00:00"),
            ("MAKEDATE(2011,31)", "2011-01-31 00:00:00"),
            ("MAKEDATE(2011,32)", "2011-02-01 00:00:00"),
            ("MAKEDATE(2011,365)", "2011-12-31 00:00:00"),
            ("MAKEDATE(2024,60)", "2024-02-29 00:00:00"),
            ("MAKEDATE(2024,366)", "2024-12-31 00:00:00"),
            ("MAKEDATE(2023,60)", "2023-03-01 00:00:00"),
            ("MAKEDATE(2000,60)", "2000-02-29 00:00:00"),
            ("MAKEDATE(1900,60)", "1900-03-01 00:00:00"),
            ("MAKEDATE(2011,366)", "2012-01-01 00:00:00"),
            ("MAKEDATE(2012,367)", "2013-01-01 00:00:00"),
            ("MAKEDATE(2024,367)", "2025-01-01 00:00:00"),
            ("MAKEDATE(2100,366)", "2101-01-01 00:00:00"),
            ("MAKEDATE(0,1)", "2000-01-01 00:00:00"),
            ("MAKEDATE(24,1)", "2024-01-01 00:00:00"),
            ("MAKEDATE(69,1)", "2069-01-01 00:00:00"),
            ("MAKEDATE(70,1)", "1970-01-01 00:00:00"),
            ("MAKEDATE(99,1)", "1999-01-01 00:00:00"),
            ("MAKEDATE(100,1)", "0100-01-01 00:00:00"),
            ("MAKEDATE(2024,0)", None),
            ("MAKEDATE(2024,-1)", None),
            ("MAKEDATE(-1,1)", None),
            ("MAKEDATE(CAST(-0.5 AS DOUBLE),1)", None),
            ("MAKEDATE(10000,1)", None),
            ("MAKEDATE(9999,365)", "9999-12-31 00:00:00"),
            ("MAKEDATE(9999,366)", None),
            ("MAKEDATE(NULL,1)", None),
            ("MAKEDATE(2024,NULL)", None),
        )
        for sql, expected in date_cases:
            if expected is None:
                tdSql.query(f"select {sql}")
                tdSql.checkData(0, 0, None)
            else:
                tdSql.query(f"select {sql}, DATE_FORMAT({sql}, '%Y-%m-%d %H:%i:%s')")
                assert tdSql.checkDataType(0, 0, "TIMESTAMP")
                tdSql.checkData(0, 1, expected)
        tdSql.query("select TIME_FORMAT(MAKETIME(12,15,30.5), '%H:%i:%s.%f')")
        tdSql.checkData(0, 0, "12:15:30.500000")
        tdSql.query("select DATE_FORMAT(MAKEDATE(2024,60), '%Y-%m-%d'), "
                    "STR_TO_DATE(DATE_FORMAT(MAKEDATE(2024,60), '%Y-%m-%d'), '%Y-%m-%d'), "
                    "MAKEDATE(2024,60), DATE_FORMAT(MAKEDATE(2024,60), '%Y-%m-%d %H:%i:%s')")
        tdSql.checkData(0, 0, "2024-02-29")
        tdSql.checkData(0, 1, "2024-02-29")
        assert tdSql.checkDataType(0, 2, "TIMESTAMP")
        tdSql.checkData(0, 3, "2024-02-29 00:00:00")
        for sql in (
            "select MAKETIME(1,2)",
            "select MAKETIME(1,2,3,4)",
            "select MAKETIME('1',2,3)",
            "select MAKETIME(true,2,3)",
            "select MAKETIME(1,2,'3')",
            "select MAKEDATE(2024)",
            "select MAKEDATE(2024,1,2)",
            "select MAKEDATE('2024',1)",
            "select MAKEDATE(2024,'1')",
        ):
            tdSql.error(sql)
        print("MAKETIME / MAKEDATE .................. [ passed ]")

    def do_precision_and_context(self):
        for precision in ("ms", "ns"):
            database = f"mysql_dt_part3_{precision}"
            tdSql.execute(f"drop database if exists {database}")
            tdSql.execute(f"create database {database} precision '{precision}'")
            tdSql.execute(f"use {database}")
            try:
                tdSql.execute("create table p (ts timestamp, v int)")
                tdSql.execute("insert into p values ('2024-02-29 12:34:56.123456789', 1)")
                tdSql.query("select cast(date_add(ts, INTERVAL 1 MICROSECOND) as bigint), "
                            "cast(date_add(ts, INTERVAL 1 SECOND) as bigint) from p")
                if precision == "ms":
                    assert tdSql.getData(0, 0) == tdSql.getData(0, 1) - 1000
                    assert tdSql.checkDataType(0, 0, "BIGINT")
                    tdSql.query("select date_add(ts, INTERVAL 500 MICROSECOND) from p")
                    assert tdSql.checkDataType(0, 0, "TIMESTAMP")
                else:
                    assert tdSql.getData(0, 1) - tdSql.getData(0, 0) == 999_999_000
                    tdSql.query("select date_add(ts, INTERVAL 1 MICROSECOND) from p")
                    assert tdSql.checkDataType(0, 0, "TIMESTAMP")
                    assert tdSql.getData(0, 0) % 1000 == 789
                tdSql.query("select makedate(2011, 1), cast(makedate(2011, 1) as bigint) from p")
                assert tdSql.checkDataType(0, 0, "TIMESTAMP")
                factor = 1000 if precision == "ms" else 1000000000
                tdSql.checkData(0, 1, 1293840000 * factor)
                tdSql.query("select maketime(1, 2, 3), cast(maketime(1, 2, 3) as bigint) from p")
                assert tdSql.checkDataType(0, 0, "TIMESTAMP")
                tdSql.checkData(0, 1, 3723 * factor)
                if precision == "ns":
                    tdSql.query("select makedate(9999, 365) from p")
                    tdSql.checkData(0, 0, None)
            finally:
                tdSql.execute("use mysql_dt_part3")
                tdSql.execute(f"drop database if exists {database}")
        tdSql.execute("SET TIMEZONE 'America/New_York'")
        tdSql.query("select date_format(date_add(CAST('2024-03-10 01:30:00' AS TIMESTAMP), INTERVAL 1 HOUR), "
                    "'%Y-%m-%d %H:%i:%s')")
        tdSql.checkData(0, 0, "2024-03-10 03:00:00")
        tdSql.query("select cast(maketime(1, 2, 3) as bigint), "
                    "date_format(maketime(1, 2, 3), '%Y-%m-%d %H:%i:%s')")
        tdSql.checkData(0, 0, 21723 * 1000)
        tdSql.checkData(0, 1, "1970-01-01 01:02:03")
        tdSql.execute("create table dst_fold (ts timestamp, v int)")
        tdSql.execute("insert into dst_fold values (1730611800123456, 1) (1730615400123456, 2)")
        tdSql.query("select date_format(ts, '%Y-%m-%d %H:%i:%s.%f'), "
                    "cast(date_add(ts, INTERVAL 0 DAY) as bigint), "
                    "cast(date_sub(ts, INTERVAL 0 DAY) as bigint), "
                    "cast(subdate(ts, 0) as bigint), unix_timestamp(ts) from dst_fold order by ts")
        tdSql.checkRows(2)
        for row, ticks in enumerate((1730611800123456, 1730615400123456)):
            tdSql.checkData(row, 0, "2024-11-03 01:30:00.123456")
            for col in range(1, 4):
                tdSql.checkData(row, col, ticks)
            tdSql.checkData(row, 4, Decimal(ticks) / Decimal(1000000))
        tdSql.execute("SET TIMEZONE 'UTC'")
        print("precision, timezone and types ........ [ passed ]")

    def test_mysql_datetime_functions_part3(self):
        """MySQL-compatible date and time functions (part 3)

        1. Cover TIME_FORMAT, GET_FORMAT, MAKETIME and MAKEDATE.
        2. Cover DATE_ADD, DATE_SUB, SUBDATE and ADDDATE with INTERVAL syntax and all units.
        3. Cover NULL, invalid arguments, month-end, leap year and precision boundaries.
        4. Cover timezone conversion, DST gap and fold semantics, and database precisions.

        Catalog:
            - Function:Scalar

        Since: v3.5.0.0

        Labels: common,ci,integration,functional

        Jira: None

        History:
            - 2026-12-16 Implement MySQL date and time functions part 3.
            - 2026-12-30 Add ADDDATE coverage.
        """
        self.prepare()
        try:
            self.do_time_format()
            self.do_get_format()
            self.do_date_add_sub()
            self.do_maketime_makedate()
            self.do_precision_and_context()
        finally:
            self.cleanup()

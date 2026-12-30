# Copyright (c) 2016 TAOS Data, Inc. <jhtao@taosdata.com>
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

# -*- coding: utf-8 -*-
from new_test_framework.utils import tdLog, tdSql, etool, inspect, tdCom
import os
import platform

class TestScalarFunction:
    updatecfgDict = {
        "keepColumnName": "1",
        "ttlChangeOnWrite": "1",
        "querySmaOptimize": "1",
        "slowLogScope": "none"
    }

    def setup_class(cls):
        tdLog.info(f"insert data.")
        datafile = etool.getFilePath(os.path.dirname(__file__), "resource", "data", "d1001.data")

        tdSql.execute("create database ts_4893;")
        tdSql.execute("use ts_4893;")
        tdSql.execute("select database();")
        tdSql.execute("CREATE STABLE `meters` (`ts` TIMESTAMP, `current` FLOAT, `voltage` INT, `phase` FLOAT, "
            "`id` INT, `name` VARCHAR(64), `nch1` NCHAR(50), `nch2` NCHAR(50), `var1` VARCHAR(50), "
            "`var2` VARCHAR(50)) TAGS (`groupid` TINYINT, `location` VARCHAR(16));")
        tdSql.execute("CREATE table d0 using meters tags(1, 'beijing')")
        tdSql.execute('insert into d0 file "%s"' % datafile)
        tdSql.execute("CREATE TABLE `n1` (`ts` TIMESTAMP, `current` FLOAT, `voltage` INT, co NCHAR(10))")
        tdSql.execute("insert into n1 values(now, 1, null, '23')")
        tdSql.execute("insert into n1 values(now+1a, null, 3, '23')")
        tdSql.execute("insert into n1 values(now+2a, 5, 3, '23')")
        tdSql.execute("create database msdb precision 'ms'")
        tdSql.execute("create table msdb.mstb (ts timestamp, val int)")
        tdSql.execute("insert into msdb.mstb values(\"2025-12-24\", 1)")
        tdSql.execute("create database usdb precision 'us'")
        tdSql.execute("create table usdb.ustb (ts timestamp, val int)")
        tdSql.execute("insert into usdb.ustb values(\"2025-12-25\", 1)")
        tdSql.execute("create database nsdb precision 'ns'")
        tdSql.execute("create table nsdb.nstb (ts timestamp, val int)")
        tdSql.execute("insert into nsdb.nstb values(\"2025-12-26\", 1)")

    def run_normal_query_new(self, testCase):
        # read sql from .sql file and execute
        tdLog.info("test normal query.")
        self.sqlFile = os.path.join(os.path.dirname(os.path.dirname(__file__)), "resource", "in", f"{testCase}.in")
        self.ansFile = os.path.join(os.path.dirname(os.path.dirname(__file__)), "resource", "ans", f"{testCase}.csv")

        tdCom.compare_testcase_result(self.sqlFile, self.ansFile, testCase)

    def run_pi(self):
        self.run_normal_query_new("pi")

    def run_round(self):
        self.run_normal_query_new("round")
        tdSql.error("select round(name, 2) from ts_4893.meters limit 1;")

    def run_exp(self):
        self.run_normal_query_new("exp")

    def run_truncate(self):
        self.run_normal_query_new("trunc")
        tdSql.error("select truncate(0.999);")
        tdSql.error("select truncate(-1.999);")
        tdSql.error("select truncate(null);")
        tdSql.error("select truncate(name, 1) from ts_4893.meters limit 1;")

    def run_ln(self):
        self.run_normal_query_new("ln")
        tdSql.error("select ln(name) from ts_4893.meters limit 1;")

    def run_mod(self):
        self.run_normal_query_new("mod")
        tdSql.error("select mod(name, 2) from ts_4893.meters limit 1;")

    def run_sign(self):
        self.run_normal_query_new("sign")
        tdSql.error("select sign('');")
        tdSql.error("select sign('abc');")
        tdSql.error("select sign('123');")
        tdSql.error("select sign('-456');")

    def run_degrees(self):
        self.run_normal_query_new("degrees")
        tdSql.error("select degrees('');")
        tdSql.error("select degrees('abc');")
        tdSql.error("select degrees('1.57');")

    def run_radians(self):
        self.run_normal_query_new("radians")
        tdSql.error("select radians('');")
        tdSql.error("select radians('abc');")
        tdSql.error("select radians('45');")

    def run_char_length(self):
        self.run_normal_query_new("char_length")
        tdSql.error("select char_length(12345);")
        tdSql.error("select char_length(true);")
        tdSql.error("select char_length(repeat('a', 1000000));")
        tdSql.error("select char_length(id) from ts_4893.meters;")

    def run_char(self):
        self.run_normal_query_new("char")
        res = [[chr(0)], [chr(1)], [chr(2)], [chr(3)], [chr(4)], [chr(5)], [chr(6)], [chr(7)], [chr(8)], [chr(9)]]
        tdSql.checkDataMem("select char(id) from ts_4893.d0 limit 10;", res)
        tdSql.checkDataMem("select char(id) from ts_4893.meters limit 10;", res)
        res = [[chr(0)], [chr(0)], [chr(0)], [chr(0)], [chr(0)], [chr(0)], [chr(0)], [chr(0)], [chr(0)], [chr(0)]]
        tdSql.checkDataMem("select char(nch1) from ts_4893.d0 limit 10;", res)
        tdSql.checkDataMem("select char(nch1) from ts_4893.meters limit 10;", res)
        tdSql.checkDataMem("select char(var1) from ts_4893.d0 limit 10;", res)
        tdSql.checkDataMem("select char(var1) from ts_4893.meters limit 10;", res)

    def run_ascii(self):
        self.run_normal_query_new("ascii")
        tdSql.error("select ascii(123);")

    def run_position(self):
        self.run_normal_query_new("position")

    def run_replace(self):
        self.run_normal_query_new("replace")

    def run_repeat(self):
        self.run_normal_query_new("repeat")

    def run_substr(self):
        self.run_normal_query_new("substr")

    def run_substr_idx(self):
        self.run_normal_query_new("substr_idx")

    def run_trim(self):
        self.run_normal_query_new("trim")

    def run_base64(self):
        self.run_normal_query_new("base64")

    def run_crc32(self):
        self.run_normal_query_new("crc32")

    def run_timediff(self):
        self.run_normal_query_new("timediff")
        tdSql.query("select timediff(min(ts), '2023-01-01 00:00:00') from ts_4893.meters limit 1;")
        tdSql.query("select timediff(max(ts), '2023-12-31 23:59:59') from ts_4893.meters limit 1;")
        tdSql.error("select (select timediff(ts, (select max(ts) from ts_4893.meters)) from ts_4893.meters where id = m.id) from ts_4893.meters m;")

    def run_week(self):
        self.run_normal_query_new("week")

    def run_weekday(self):
        self.run_normal_query_new("weekday")
        tdSql.error("select weekday(hello) from ts_4893.meters limit 1;")

    def run_weekofyear(self):
        self.run_normal_query_new("weekofyear")

    def run_dayofweek(self):
        self.run_normal_query_new("dayofweek")

    def run_date(self):
        self.run_normal_query_new("date")
        tdSql.error("select date()")                        # need 1 parameter
        tdSql.error("select date(1000.0)")                  # don't support float
        tdSql.error("select date(1000, \"yyyy-mm-dd\")")    # don't support format
        tdSql.error("select date(1000, \"Asia/Shanghai\")") # don't support timezone
        tdSql.error("select date(current) from ts_4893.meters limit 1;")
        # Arithmetic over integer operands now yields a 64-bit integer instead of
        # DOUBLE, so `date(100*100)` is accepted like `date(1000)`; use float
        # expressions here to keep covering the rejected non-integer input.
        tdSql.error("select date(100*100.0);")
        tdSql.error("select date(100+100.0);")

    def run_stddev_pop(self):
        self.run_normal_query_new("stddev")
        tdSql.error("select stddev_pop(var1) from ts_4893.meters;")
        tdSql.error("select stddev_pop(current) from empty_ts_4893.meters;")
        tdSql.error("select stddev_pop(name) from ts_4893.meters;")
        tdSql.error("select stddev_pop(nonexistent_column) from ts_4893.meters;")

    def run_varpop(self):
        self.run_normal_query_new("varpop")
        tdSql.error("select var_pop(var1) from ts_4893.meters;")
        tdSql.error("select var_pop(current) from empty_ts_4893.meters;")
        tdSql.error("select var_pop(name) from ts_4893.meters;")
        tdSql.error("select var_pop(nonexistent_column) from ts_4893.meters;")

    def run_rand(self):
        self.run_normal_query_new("rand")
        tdSql.query("select rand();")
        tdSql.checkRows(1)
        tdSql.checkCols(1)
        res = tdSql.getData(0, 0)
        self.check_rand_data_range(res, 0)
        tdSql.query("select rand(null);")
        tdSql.checkRows(1)
        tdSql.checkCols(1)
        res = tdSql.getData(0, 0)
        self.check_rand_data_range(res, 0)
        tdSql.query("select rand() where rand() >= 0;")
        tdSql.checkRows(1)
        tdSql.checkCols(1)
        res = tdSql.getData(0, 0)
        self.check_rand_data_range(res, 0)
        tdSql.query("select rand() where rand() < 1;")
        tdSql.checkRows(1)
        tdSql.checkCols(1)
        res = tdSql.getData(0, 0)
        self.check_rand_data_range(res, 0)
        tdSql.query("select rand() where rand() >= 0 and rand() < 1;")
        tdSql.checkRows(1)
        tdSql.checkCols(1)
        res = tdSql.getData(0, 0)
        self.check_rand_data_range(res, 0)
        tdSql.query("select rand() from (select 1) t limit 1;")
        tdSql.checkRows(1)
        tdSql.checkCols(1)
        res = tdSql.getData(0, 0)
        self.check_rand_data_range(res, 0)
        tdSql.query("select round(rand(), 3)")
        tdSql.checkRows(1)
        tdSql.checkCols(1)
        res = tdSql.getData(0, 0)
        self.check_rand_data_range(res, 0)
        tdSql.query("select pow(rand(), 2)")
        tdSql.checkRows(1)
        tdSql.checkCols(1)
        res = tdSql.getData(0, 0)
        self.check_rand_data_range(res, 0)
        tdSql.query("select rand(12345), rand(12345);")
        tdSql.checkRows(1)
        tdSql.checkCols(2)
        res0 = tdSql.getData(0, 0)
        res1 = tdSql.getData(0, 1)
        if res0 != res1:
            caller = inspect.getframeinfo(inspect.stack()[1][0])
            args = (caller.filename, caller.lineno, tdSql.sql, 1, tdSql.queryRows)
            tdLog.exit("%s(%d) failed: sql:%s, row:%d is larger than queryRows:%d" % args)

        tdSql.error("select rand(3.14);")
        tdSql.error("select rand(-3.14);")
        tdSql.error("select rand('');")
        tdSql.error("select rand('hello');")

    def check_rand_data_range(self, data, row):
        if data < 0 or data >= 1:
            caller = inspect.getframeinfo(inspect.stack()[1][0])
            args = (caller.filename, caller.lineno, tdSql.sql, row+1, tdSql.queryRows)
            tdLog.exit("%s(%d) failed: sql:%s, row:%d is larger than queryRows:%d" % args)

    def run_max(self):
        self.run_normal_query_new("max")
        tdSql.error("select max(nonexistent_column) from ts_4893.meters;")

    def run_min(self):
        self.run_normal_query_new("min")
        tdSql.error("select min(nonexistent_column) from ts_4893.meters;")

    def run_sum(self):
        self.run_normal_query_new("sum")

    def run_statecount(self):
        self.run_normal_query_new("statecount")

    def run_avg(self):
        self.run_normal_query_new("avg")

    def run_leastsquares(self):
        self.run_normal_query_new("leastsquares")

    def run_error(self):
        tdSql.error("select * from (select to_iso8601(ts, timezone()), timezone() from ts_4893.meters \
            order by ts desc) limit 1000;",
            # the message quotes the rejected timezone, which varies per host
            expectErrInfo="Invalid or unsupported timezone",
            fullMatched=False) # TS-5340
        tdSql.error("select * from ts_4893.meters where ts between(timetruncate(now, 1h) - 10y) and timetruncate(now(), 10y) partition by voltage;",
                    expectErrInfo="Invalid time unit : timetruncate") #

    def run_greatest(self):
        self.run_normal_query_new("greatest")
        tdSql.execute("alter local 'compareAsStrInGreatest' '1';")
        tdSql.query("select GREATEST(NULL, NULL, NULL, NULL);")
        tdSql.checkRows(1)
        tdSql.checkData(0, 0, None)
        tdSql.query("select GREATEST(1, NULL, NULL, NULL);")
        tdSql.checkRows(1)
        tdSql.checkData(0, 0, None)
        tdSql.query("select GREATEST(id, NULL, 1) from ts_4893.meters order by ts limit 10;")
        tdSql.checkRows(10)
        tdSql.checkData(0, 0, None)
        tdSql.query("select GREATEST(cast(100 as tinyint), cast(101 as timestamp));")
        tdSql.checkRows(1)
        tdSql.checkData(0, 0, "1970-01-01 08:00:00.101")
        tdSql.query("select GREATEST(cast(101 as tinyint), cast(100 as timestamp));")
        tdSql.checkRows(1)
        tdSql.checkData(0, 0, "1970-01-01 08:00:00.101")
        tdSql.query("select GREATEST(cast(1000 as smallint), cast(1001 as timestamp));")
        tdSql.checkRows(1)
        tdSql.checkData(0, 0, "1970-01-01 08:00:01.001")
        tdSql.query("select GREATEST(cast(1001 as smallint), cast(1000 as timestamp));")
        tdSql.checkRows(1)
        tdSql.checkData(0, 0, "1970-01-01 08:00:01.001")
        tdSql.query("select GREATEST(cast(1000000 as int), cast(1000001 as timestamp));")
        tdSql.checkRows(1)
        tdSql.checkData(0, 0, "1970-01-01 08:16:40.001")
        tdSql.query("select GREATEST(cast(1000001 as int), cast(1000000 as timestamp));")
        tdSql.checkRows(1)
        tdSql.checkData(0, 0, "1970-01-01 08:16:40.001")
        tdSql.query("select GREATEST(cast(1000000000 as bigint), cast(1000000001 as timestamp));")
        tdSql.checkRows(1)
        tdSql.checkData(0, 0, "1970-01-12 21:46:40.001")
        tdSql.query("select GREATEST(cast(1000000001 as bigint), cast(1000000000 as timestamp));")
        tdSql.checkRows(1)
        tdSql.checkData(0, 0, "1970-01-12 21:46:40.001")
        tdSql.query("select GREATEST(cast(1725506504000 as timestamp), cast(1725506510000 as timestamp));")
        tdSql.checkRows(1)
        tdSql.checkData(0, 0, "2024-09-05 11:21:50")
        tdSql.query("select GREATEST(cast(1725506510000 as timestamp), cast(1725506504000 as timestamp));")
        tdSql.checkRows(1)
        tdSql.checkData(0, 0, "2024-09-05 11:21:50")
        tdSql.query("select GREATEST(cast(100 as tinyint), cast(101 as varchar(20)), cast(102 as float));")
        tdSql.checkRows(1)
        tdSql.checkData(0, 0, "102.000000")
        tdSql.query("select GREATEST(cast(100 as varchar(20)), cast(101 as tinyint), cast(102 as float));")
        tdSql.checkRows(1)
        tdSql.checkData(0, 0, "102.000000")
        tdSql.query("select GREATEST(now, 1);")
        tdSql.query("select GREATEST(now, 1.0);")
        tdSql.query("select GREATEST(now, '1');")
        tdSql.error("select GREATEST(1)")
        tdSql.error("select GREATEST(cast('a' as varbinary), cast('b' as varbinary), 'c', 'd');")
        tdSql.error("select GREATEST(6, cast('f' as varbinary), cast('b' as varbinary), 'c', 'd');")

    def run_least(self):
        self.run_normal_query_new("least")
        tdSql.execute("alter local 'compareAsStrInGreatest' '1';")
        tdSql.query("select LEAST(NULL, NULL, NULL, NULL);")
        tdSql.checkRows(1)
        tdSql.checkData(0, 0, None)
        tdSql.query("select LEAST(1, NULL, NULL, NULL);")
        tdSql.checkRows(1)
        tdSql.checkData(0, 0, None)
        tdSql.query("select LEAST(id, NULL, 1) from ts_4893.meters order by ts limit 10;")
        tdSql.checkRows(10)
        tdSql.checkData(0, 0, None)
        tdSql.query("select LEAST(cast(100 as tinyint), cast(101 as timestamp));")
        tdSql.checkRows(1)
        tdSql.checkData(0, 0, "1970-01-01 08:00:00.100")
        tdSql.query("select LEAST(cast(101 as tinyint), cast(100 as timestamp));")
        tdSql.checkRows(1)
        tdSql.checkData(0, 0, "1970-01-01 08:00:00.100")
        tdSql.query("select LEAST(cast(1000 as smallint), cast(1001 as timestamp));")
        tdSql.checkRows(1)
        tdSql.checkData(0, 0, "1970-01-01 08:00:01.000")
        tdSql.query("select LEAST(cast(1001 as smallint), cast(1000 as timestamp));")
        tdSql.checkRows(1)
        tdSql.checkData(0, 0, "1970-01-01 08:00:01.000")
        tdSql.query("select LEAST(cast(1000000 as int), cast(1000001 as timestamp));")
        tdSql.checkRows(1)
        tdSql.checkData(0, 0, "1970-01-01 08:16:40.000")
        tdSql.query("select LEAST(cast(1000001 as int), cast(1000000 as timestamp));")
        tdSql.checkRows(1)
        tdSql.checkData(0, 0, "1970-01-01 08:16:40.000")
        tdSql.query("select LEAST(cast(1000000000 as bigint), cast(1000000001 as timestamp));")
        tdSql.checkRows(1)
        tdSql.checkData(0, 0, "1970-01-12 21:46:40.000")
        tdSql.query("select LEAST(cast(1000000001 as bigint), cast(1000000000 as timestamp));")
        tdSql.checkRows(1)
        tdSql.checkData(0, 0, "1970-01-12 21:46:40.000")
        tdSql.query("select LEAST(cast(1725506504000 as timestamp), cast(1725506510000 as timestamp));")
        tdSql.checkRows(1)
        tdSql.checkData(0, 0, "2024-09-05 11:21:44")
        tdSql.query("select LEAST(cast(1725506510000 as timestamp), cast(1725506504000 as timestamp));")
        tdSql.checkRows(1)
        tdSql.checkData(0, 0, "2024-09-05 11:21:44")
        tdSql.query("select LEAST(cast(100 as tinyint), cast(101 as varchar(20)), cast(102 as float));")
        tdSql.checkRows(1)
        tdSql.checkData(0, 0, "100")
        tdSql.query("select LEAST(cast(100 as varchar(20)), cast(101 as tinyint), cast(102 as float));")
        tdSql.checkRows(1)
        tdSql.checkData(0, 0, "100")
        tdSql.query("select LEAST(cast(100 as float), cast(101 as tinyint), cast(102 as varchar(20)));")
        tdSql.checkRows(1)
        tdSql.checkData(0, 0, "100.000000")
        tdSql.query("select LEAST(cast(100 as float), cast(101 as varchar(20)), cast(102 as tinyint));")
        tdSql.checkRows(1)
        tdSql.checkData(0, 0, "100.000000")
        tdSql.query("select LEAST(now, 1);")
        tdSql.checkRows(1)
        tdSql.checkCols(1)
        tdSql.checkData(0, 0, "1970-01-01 08:00:00.001")
        tdSql.query("select LEAST(now, 1.0);")
        tdSql.checkRows(1)
        tdSql.checkCols(1)
        tdSql.checkData(0, 0, 1)
        tdSql.query("select LEAST(now, '1');")
        tdSql.checkRows(1)
        tdSql.checkCols(1)
        tdSql.checkData(0, 0, "1")
        tdSql.error("select LEAST(cast('a' as varbinary), cast('b' as varbinary), 'c', 'd');")
        tdSql.error("select LEAST(cast('f' as varbinary), cast('b' as varbinary), 'c', 'd');")

    def run_greatest_large_table(self):
        tdLog.info("test greatest large table.")
        ts = 1741341251000
        create_table_sql = "CREATE TABLE `large_table` (`ts` TIMESTAMP"
        for i in range(1, 1001):
            if i % 5 == 1:
                create_table_sql += f", `col{i}` INT"
            elif i % 5 == 2:
                create_table_sql += f", `col{i}` FLOAT"
            elif i % 5 == 3:
                create_table_sql += f", `col{i}` DOUBLE"
            elif i % 5 == 4:
                create_table_sql += f", `col{i}` VARCHAR(64)"
            else:
                create_table_sql += f", `col{i}` NCHAR(50)"
        create_table_sql += ");"
        tdSql.execute(create_table_sql)
        for j in range(1000):
            insert_sql = f"INSERT INTO `large_table` VALUES ({ts +j}"
            for i in range(1, 1001):
                if i % 5 == 1:
                    insert_sql += f", {j + i}"
                elif i % 5 == 2:
                    insert_sql += f", {j + i}.1"
                elif i % 5 == 3:
                    insert_sql += f", {j + i}.2"
                elif i % 5 == 4:
                    insert_sql += f", '{j + i}'"
                else:
                    insert_sql += f", '{j + i}'"
            insert_sql += ");"
            tdSql.execute(insert_sql)
        greatest_query = "SELECT GREATEST("
        for i in range(1, 1001):
            greatest_query += f"`col{i}`"
            if i < 1000:
                greatest_query += ", "
        greatest_query += ") FROM `large_table` LIMIT 1;"
        tdLog.info(f"greatest_query: {greatest_query}")
        tdSql.execute(greatest_query)
        greatest_query = "SELECT "
        for i in range(1, 1001):
            greatest_query += f"`col{i}` > `col5`"
            if i < 1000:
                greatest_query += ", "
        greatest_query += " FROM `large_table` LIMIT 1;"
        tdLog.info(f"greatest_query: {greatest_query}")
        tdSql.execute(greatest_query)


    def test_salar_function(self):
        """Scalar: All

        test math function pi, round, exp, truncate, ln, mod, sign, degrees, radians, rand, greatest, least
        test char function char_length, char, ascii, position, replace, repeat, substr, substr_idx, trim
        test time function timediff, week, weekday, weekofyear, dayofweek

        Catalog:
            - Function:Sclar

        Since: v3.3.0.0

        Labels: common,ci,integration,functional

        History:
            - 2024-9-28 qevolg Created
            - 2025-5-08 Huo Hong Migrated to new test framework

        """
        self.run_round()
        self.run_greatest_large_table()

        self.run_timediff()


    def test_fun_sca_degrees(self):
        """ Fun: degrees()

        1. Support datatype types
        2. Query with constant parameter
        3. Query with function parameter (abs/sin/cos)
        4. Query with limit
        5. Query with order by
        6. Query with null value
        7. Error query with no parameter
        8. Error query with string parameter

        Since: v3.3.0.0

        Labels: common,ci,integration,functional

        History:
            - 2025-10-13 Alex Duan add doc

        """
        self.run_degrees()

    def test_fun_sca_exp(self):
        """ Fun: exp()

        1. Support datatype types
        2. Query with constant/boundary/null/expr parameter
        3. Query with function parameter (abs/log/round)
        4. Query with limit
        5. Query with order by
        6. Query on stable/notable
        7. Error query with no parameter
        8. Error query with string parameter

        Since: v3.3.0.0

        Labels: common,ci,integration,functional

        History:
            - 2025-10-13 Alex Duan add doc

        """
        self.run_exp()

    def test_fun_sca_greatest(self):
        """ Fun: greatest()

        1. Support data types
        2. Query with constant/boundary/null/chinese/now parameter
        3. Query with function parameter (cast)
        4. Query with limit
        5. Query with order by
        6. Query on stable/notable
        7. Error query with no parameter
        8. Error query with string parameter

        Since: v3.3.0.0

        Labels: common,ci,integration,functional

        History:
            - 2025-10-13 Alex Duan add doc

        """
        self.run_greatest()

    def test_fun_sca_least(self):
        """ Fun: least()

        1. Support data types
        2. Query with constant/boundary/null/chinese/now parameter
        3. Query with function parameter (cast)
        4. Query with limit
        5. Query with order by
        6. Query on stable/notable
        7. Error query with no parameter
        8. Error query with string parameter

        Since: v3.3.0.0

        Labels: common,ci,integration,functional

        History:
            - 2025-10-13 Alex Duan add doc

        """
        self.run_least()

    def test_fun_sca_ln(self):
        """ Fun: ln()

        1. Support data types
        2. Query with constant/boundary/null/chinese/now parameter
        3. Query with function parameter (cast)
        4. Query with limit
        5. Query with order by
        6. Query on stable/notable
        7. Error query with no parameter
        8. Error query with string parameter

        Since: v3.3.0.0

        Labels: common,ci,integration,functional

        History:
            - 2025-10-13 Alex Duan add doc

        """
        self.run_ln()

    def test_fun_sca_mod(self):
        """ Fun: mod()

        1. Support data types
        2. Query with constant/boundary/null/chinese/now parameter
        3. Query with function parameter (cast)
        4. Query with limit
        5. Query with order by
        6. Query on stable/notable
        7. Error query with no parameter
        8. Error query with string parameter

        Since: v3.3.0.0

        Labels: common,ci,integration,functional

        History:
            - 2025-10-13 Alex Duan add doc

        """
        self.run_mod()

    def test_fun_sca_pi(self):
        """ Fun: pi()

        1. Support data types
        2. Query with constant/boundary/null/chinese/now parameter
        3. Query with function parameter (cast)
        4. Query with limit
        5. Query with order by
        6. Query on stable/notable
        7. Error query with no parameter
        8. Error query with string parameter

        Since: v3.3.0.0

        Labels: common,ci,integration,functional

        History:
            - 2025-10-13 Alex Duan add doc

        """
        self.run_pi()

    def test_fun_sca_radians(self):
        """ Fun: radians()

        1. Support data types
        2. Query with constant/boundary/null parameter
        3. Query with function parameter (sqrt/degrees)
        4. Query with limit
        5. Query with order by
        6. Query on stable/notable
        7. Error query with no parameter

        Since: v3.3.0.0

        Labels: common,ci,integration,functional

        History:
            - 2025-10-13 Alex Duan add doc

        """
        self.run_radians()

    def test_fun_sca_rand(self):
        """ Fun: rand()

        1. Support data types
        2. Query with constant/boundary/null/big parameter
        3. Query with limit
        4. Query with order by
        5. Query on stable/notable
        6. Query on where clause

        Since: v3.3.0.0

        Labels: common,ci,integration,functional

        History:
            - 2025-10-13 Alex Duan add doc

        """
        # Windows has a incompatible implementation of srand/rand, skip it for now
        if platform.system().lower() != 'windows':
            self.run_rand()

    def test_fun_sca_sign(self):
        """ Fun: sign()

        1. Support data types
        2. Query with constant/boundary/null parameter
        3. Query with function parameter (sqrt/abs/round/log)
        4. Query with limit
        5. Query with order by
        6. Query on stable/notable
        7. Error query with no parameter
        8. Error query with string parameter
        9. Error query with two parameter

        Since: v3.3.0.0

        Labels: common,ci,integration,functional

        History:
            - 2025-10-13 Alex Duan add doc

        """
        self.run_sign()

    def test_fun_sca_truncate(self):
        """ Fun: truncate()

        1. Support data types
        2. Query with constant/boundary/null parameter
        3. Query with function parameter (exp/abs/log)
        4. Query with limit
        5. Query with order by
        6. Query on stable/notable
        7. Query like TRUNCATE(TRUNCATE(TRUNCATE(...
        8. Error query with no parameter
        9. Error query with string parameter

        Since: v3.3.0.0

        Labels: common,ci,integration,functional

        History:
            - 2025-10-13 Alex Duan add doc

        """
        self.run_truncate()

    def test_fun_sca_crc32(self):
        """ Fun: crc32()

        1. Support data types
        2. Query with constant/null/blank/chinese parameter
        3. Query with function parameter (to_timestamp/to_char)
        4. Query with float/int/expr parameter
        5. Error query with no parameter

        Since: v3.3.0.0

        Labels: common,ci,integration,functional

        History:
            - 2025-10-13 Alex Duan add doc

        """
        self.run_crc32()

    def test_fun_sca_base64(self):
        """ Fun: base64()

        1. Support data types
        2. Query with constant/boundary/null/blank/chinese parameter
        3. Query with function parameter (trim/repeat/concat/lower)
        4. Error query with no parameter
        5. Error query with number parameter
        6. Error query with cast as integer parameter

        Since: v3.3.0.0

        Labels: common,ci,integration,functional

        History:
            - 2025-10-14 Alex Duan add doc

        """
        self.run_base64()

    def test_fun_sca_ascii(self):
        """ Fun: ascii()

        1. Support data types
        2. Query with constant/null/blank/special char/chinese parameter
        3. Query with input parameter cast/concat/substring
        4. Query with output parameter pow/sqrt/cast
        5. Query with limit/order by
        6. Query on super/no table
        7. Error query with no parameter
        8. Error query with number parameter

        Since: v3.3.0.0

        Labels: common,ci,integration,functional

        History:
            - 2025-10-14 Alex Duan add doc

        """
        self.run_ascii()

    def test_fun_sca_char(self):
        """ Fun: char()

        1. Support data types
        2. Query with constant/null/string/float/int/expr parameter
        3. Query with output parameter concat/cast
        4. Query with 1 ~ 5 parameter
        5. Query with limit/order by
        6. Query on super/no table
        7. Error query with no parameter

        Since: v3.3.0.0

        Labels: common,ci,integration,functional

        History:
            - 2025-10-14 Alex Duan add doc

        """
        self.run_char()

    def test_fun_sca_char_length(self):
        """ Fun: char_length() extend

        1. Support data types
        2. Query with constant/null/blank/chinese/japanese parameter
        3. Query with input parameter concat/cast
        4. Query with output parameter sqrt/cast/min/max/avg
        5. Query with limit/order by/group by/
        6. Query on super/child/no table
        7. Error query with no parameter
        8. Error query with number parameter


        Since: v3.3.0.0

        Labels: common,ci,integration,functional

        History:
            - 2025-10-14 Alex Duan add doc

        """
        self.run_char_length()

    def test_fun_sca_position(self):
        """ Fun: position()

        1. Support datatype varchar/nchar
        2. Query with constant/null/blank/expr parameter
        3. Call in function abs/pow
        4. Call with function input substring/trim/upper/concat
        5. Query with limit/order by
        6. Query on stable/notable
        7. Error query with no parameter
        8. Error query with 1 parameter
        9. Error query with number parameter

        Since: v3.3.0.0

        Labels: common,ci,integration,functional

        History:
            - 2025-10-15 Alex Duan add doc

        """
        self.run_position()

    def test_fun_sca_repeat(self):
        """ Fun: repeat()

        1. Support datatype varchar/nchar
        2. Query with first parameter null or second parameter null
        3. Call in function concat/concat_ws/position
        4. Call with function input trim/concat/length
        5. Query with limit/order by/where
        6. Query on stable/notable
        7. Query on column/tag
        8. Error query with no parameter
        9. Error query with 1 and 3 parameter

        Since: v3.3.0.0

        Labels: common,ci,integration,functional

        History:
            - 2025-10-15 Alex Duan add doc

        """
        self.run_repeat()

    def test_string_result_length_bounds(self):
        """Reject scalar string results beyond the field limit.

        1. Accept REPEAT and REPLACE results at the maximum payload boundary.
        2. Reject results one byte beyond the maximum payload boundary.
        3. Reject a row-driven REPEAT count that would overflow multiplication.

        Since: v3.4.0.0

        Labels: common,ci,functional
        """
        tdSql.query("select char_length(repeat('a', 65517));")
        tdSql.checkData(0, 0, 65517)
        tdSql.error("select repeat('a', 65518);")

        tdSql.query("select char_length(replace(repeat('a', 32758), 'a', 'aa'));")
        tdSql.checkData(0, 0, 65516)
        tdSql.error("select replace(repeat('a', 32759), 'a', 'aa');")

        tdSql.execute("create table repeat_overflow_input (ts timestamp, repeat_count int);")
        try:
            tdSql.execute("insert into repeat_overflow_input values (now, 2147483647);")
            tdSql.error("select repeat('ab', repeat_count) from repeat_overflow_input;")
        finally:
            tdSql.execute("drop table repeat_overflow_input;")

    def test_fun_sca_replace(self):
        """ Fun: replace()

        1. Support datatype varchar/nchar
        2. Query with first and second parameter null
        3. Call with function input lower/substr/concat/upper/trim
        4. Query with limit/order by/where
        5. Query on stable/notable
        6. Query on column/tag/constant
        7. Error query with no parameter
        8. Error query with invalid datatype parameter

        Since: v3.3.0.0

        Labels: common,ci,integration,functional

        History:
            - 2025-10-15 Alex Duan add doc

        """
        self.run_replace()

    def test_fun_sca_substr(self):
        """ Fun: substr()

        1. Support datatype varchar/nchar
        2. Query with 1 ~ 3 parameter null
        3. Query with from/for keyword
        4. Call with function input concat/upper/trim/sign
        5. Query with limit/order by/where
        6. Query on stable/notable
        7. Query on column/tag/constant
        8. Query with alias name substring
        9. Error query with no parameter
        10. Error query with invalid datatype parameter

        Since: v3.3.0.0

        Labels: common,ci,integration,functional

        History:
            - 2025-10-15 Alex Duan add doc

        """
        self.run_substr()

    def test_fun_sca_substring_index(self):
        """ Fun: substring_index()

        1. Support datatype varchar/nchar
        2. Query with 1 ~ 3 parameter null
        3. Call with function input concat/upper/trim/length
        4. Query with limit/order by/where
        5. Query on stable/child/notable
        6. Error query with no parameter
        7. Error query with first parameter number
        8. Error query with second parameter string

        Since: v3.3.0.0

        Labels: common,ci,integration,functional

        History:
            - 2025-10-15 Alex Duan add doc

        """
        self.run_substr_idx()

    def test_fun_sca_trim(self):
        """ Fun: trim()

        1. Support data types varchar/nchar
        2. Query with keyword both/leading/trailing/from
        3. Query with constant/null/chinese parameter
        4. Query with input function parameter concat/upper/substring/replace
        5. Query with limit/order by asc/where
        6. Query on super/child/no table
        7. Error query with no parameter
        8. Error query with number parameter
        9. Error query with both from with number parameter


        Since: v3.3.0.0

        Labels: common,ci,integration,functional

        History:
            - 2025-10-14 Alex Duan add doc

        """
        self.run_trim()

    def test_fun_sca_date(self):
        """ Fun: date()

        1. Support data type timestamp/bigint/float
        2. Query with group by
        3. Query with null/boundary/0/-1000 parameter
        4. Query with parameter "9999-12-31"/"01-JAN-25"/"#$@!+-*/"/"abcd"
        5. Query with limit/order by asc/where
        6. Query on super/no table
        7. Error query with no parameter
        8. Error query with invalid parameter


        Since: v3.3.0.0

        Labels: common,ci,integration,functional

        History:
            - 2025-10-16 Alex Duan add doc

        """
        self.run_date()

    def test_fun_sca_dayofweek(self):
        """ Fun: dayofweek()

        1. Support data types timestamp/varchar/bigint
        2. Query with null/'9999-12-31'/'01-JAN-20'/'abc' parameter
        3. Query with input parameter timediff
        4. Query with output parameter sum
        5. Query with limit/order by/group by
        6. Query on super/child/no table
        7. Error query with no parameter
        8. Error query with 2 parameter

        Since: v3.3.0.0

        Labels: common,ci,integration,functional

        History:
            - 2025-10-16 Alex Duan add doc

        """
        self.run_dayofweek()

    def test_fun_sca_week(self):
        """ Fun: week()

        1. Support data types timestamp/varchar/bigint
        2. Query with null/'abc'/'01-JAN-20'/'9999-12-31' parameter
        3. Query with second parameter mode 0/1/2/3/4/5/6/7
        4. Query with input parameter timediff
        5. Query with output parameter sum
        6. Query with limit/order by/group by
        7. Query on super/child/no table
        8. Error query with no parameter
        9. Error query with no input first parameter
        10. Error query with input second float parameter

        Since: v3.3.0.0

        Labels: common,ci,integration,functional

        History:
            - 2025-10-16 Alex Duan add doc

        """
        self.run_week()

    def test_fun_sca_weekday(self):
        """ Fun: weekday()

        1. Support data types timestamp/varchar/bigint
        2. Query with null/'abc'/'01-JAN-20'/'9999-12-31' parameter
        3. Query with input parameter timediff
        4. Query with output parameter sum
        5. Query with limit/order by/group by
        6. Query on super/child/no table
        7. Error query with no parameter
        8. Error query with 2 parameters

        Since: v3.3.0.0

        Labels: common,ci,integration,functional

        History:
            - 2025-10-16 Alex Duan add doc

        """
        self.run_weekday()


    def test_fun_sca_weekofyear(self):
        """ Fun: weekofyear()

        1. Support data types timestamp/varchar/bigint
        2. Query with null/'abc'/'11/01/31'/'01-JAN-20'/'9999-12-31' parameter
        3. Query with input parameter timediff
        4. Query with output parameter sum
        5. Query with limit/order by/group by/where
        6. Query on super/child/no table
        7. Error query with no parameter
        8. Error query with 2 parameters

        Since: v3.3.0.0

        Labels: common,ci,integration,functional

        History:
            - 2025-10-16 Alex Duan add doc

        """
        self.run_weekofyear()

# Copyright (c) 2025 TAOS Data, Inc. <jhtao@taosdata.com>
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

from new_test_framework.utils import tdLog, tdSql, sc, clusterComCheck, tdCom
import random
import time

class TestAndOr:
    #
    # ------------------- 1 ----------------
    #    
    def do_sim(self):
        tdLog.info(f"======== step1")
        tdSql.prepare("db1", drop=True, vgroups=3)
        tdSql.execute(f"use db1;")
        tdSql.execute(
            f"create stable st1 (fts timestamp, fbool bool, ftiny tinyint, fsmall smallint, fint int, fbig bigint, futiny tinyint unsigned, fusmall smallint unsigned, fuint int unsigned, fubig bigint unsigned, ffloat float, fdouble double, fbin binary(10), fnchar nchar(10)) tags(tts timestamp, tbool bool, ttiny tinyint, tsmall smallint, tint int, tbig bigint, tutiny tinyint unsigned, tusmall smallint unsigned, tuint int unsigned, tubig bigint unsigned, tfloat float, tdouble double, tbin binary(10), tnchar nchar(10));"
        )
        
        sql = "create table "
        sql += " tb1 using st1 tags('2022-07-10 16:31:00', true, 1, 1, 1, 1, 1, 1, 1, 1, 1.0, 1.0, 'a', 'a')"
        sql += " tb2 using st1 tags('2022-07-10 16:32:00', false, 2, 2, 2, 2, 2, 2, 2, 2, 2.0, 2.0, 'b', 'b')"
        sql += " tb3 using st1 tags('2022-07-10 16:33:00', true, 3, 3, 3, 3, 3, 3, 3, 3, 3.0, 3.0, 'c', 'c')"
        tdSql.execute(sql)
        
        sql = "insert into "
        sql += " tb1 values "
        sql += " ('2022-07-10 16:31:01', false, 1, 1, 1, 1, 1, 1, 1, 1, 1.0, 1.0, 'a', 'a')"
        sql += " ('2022-07-10 16:31:02', true, 2, 2, 2, 2, 2, 2, 2, 2, 2.0, 2.0, 'b', 'b')"
        sql += " ('2022-07-10 16:31:03', false, 3, 3, 3, 3, 3, 3, 3, 3, 3.0, 3.0, 'c', 'c')"
        sql += " ('2022-07-10 16:31:04', true, 4, 4, 4, 4, 4, 4, 4, 4, 4.0, 4.0, 'd', 'd')"
        sql += " ('2022-07-10 16:31:05', false, 5, 5, 5, 5, 5, 5, 5, 5, 5.0, 5.0, 'e', 'e')"
        sql += " tb2 values "
        sql += " ('2022-07-10 16:32:01', false, 1, 1, 1, 1, 1, 1, 1, 1, 1.0, 1.0, 'a', 'a') "
        sql += " ('2022-07-10 16:32:02', true, 2, 2, 2, 2, 2, 2, 2, 2, 2.0, 2.0, 'b', 'b')"
        sql += " ('2022-07-10 16:32:03', false, 3, 3, 3, 3, 3, 3, 3, 3, 3.0, 3.0, 'c', 'c')"
        sql += " ('2022-07-10 16:32:04', true, 4, 4, 4, 4, 4, 4, 4, 4, 4.0, 4.0, 'd', 'd')"
        sql += " ('2022-07-10 16:32:05', false, 5, 5, 5, 5, 5, 5, 5, 5, 5.0, 5.0, 'e', 'e')"
        sql += " tb3 values "
        sql += " ('2022-07-10 16:33:01', false, 1, 1, 1, 1, 1, 1, 1, 1, 1.0, 1.0, 'a', 'a')"
        sql += " ('2022-07-10 16:33:02', true, 2, 2, 2, 2, 2, 2, 2, 2, 2.0, 2.0, 'b', 'b')"
        sql += " ('2022-07-10 16:33:03', false, 3, 3, 3, 3, 3, 3, 3, 3, 3.0, 3.0, 'c', 'c')"
        sql += " ('2022-07-10 16:33:04', true, 4, 4, 4, 4, 4, 4, 4, 4, 4.0, 4.0, 'd', 'd')"
        sql += " ('2022-07-10 16:33:05', false, 5, 5, 5, 5, 5, 5, 5, 5, 5.0, 5.0, 'e', 'e')"
        tdSql.execute(sql)

        tdSql.query(f"select * from st1 where (ttiny > 2 or ftiny < 5) and ftiny > 2;")
        tdSql.checkRows(7)

        print("do sim case ........................... [passed]")

    #
    # ------------------- 2 ----------------
    #
    def setup_class(cls):
        cls.tb_nums = 10
        cls.row_nums = 20
        cls.ts = 1434938400000
        cls.time_step = 1000
        cls.keep_duration = 36500  

    def insert_datas_and_check_abs(self ,tbnums , rownums , time_step ):
        dbname = "test"
        stb = f"{dbname}.stb"
        ctb_pre = f"{dbname}.sub_tb_"
        tdLog.info(" prepare datas for auto check abs function ")

        tdSql.execute(f" create database {dbname} keep {self.keep_duration} ")
        tdSql.execute(f" use {dbname} ")
        tdSql.execute(f" create stable {stb} (ts timestamp, c1 int, c2 bigint, c3 smallint, c4 tinyint,\
             c5 float, c6 double, c7 bool, c8 binary(16),c9 nchar(32), c10 timestamp) tags (t1 int)")
        sql1 = "create table "
        sql2 = "insert into "
        for tbnum in range(tbnums):
            tbname = f"{ctb_pre}{tbnum}"
            sql1 += f" {tbname} using {stb} tags({tbnum}) "

            sql2 += f" {tbname} values "
            ts = self.ts
            for row in range(rownums):
                ts = self.ts + time_step*row
                c1 = random.randint(0,10000)
                c2 = random.randint(0,100000)
                c3 = random.randint(0,125)
                c4 = random.randint(0,125)
                c5 = random.random()/1.0
                c6 = random.random()/1.0
                c7 = "'true'"
                c8 = "'binary_val'"
                c9 = "'nchar_val'"
                c10 = ts
                sql2 += f" ({ts},{c1},{c2},{c3},{c4},{c5},{c6},{c7},{c8},{c9},{c10})"

        tdSql.execute(sql1)
        tdSql.execute(sql2)
        tdSql.execute("use test")
        tbnames = [stb, f"{ctb_pre}1"]
        support_types = ["BIGINT", "SMALLINT", "TINYINT", "FLOAT", "DOUBLE", "INT"]
        for tbname in tbnames:
            tdSql.query("desc {}".format(tbname))
            coltypes = tdSql.queryResult
            colnames = []
            for coltype in coltypes:
                colname = coltype[0]
                if coltype[1] in support_types:
                    colnames.append(colname)
            cols = random.sample(colnames,3)
            self.check_function("&",False,tbname,cols[0],cols[1],cols[2])
            self.check_function("|",False,tbname,cols[0],cols[1],cols[2])

    def prepare_datas(self, dbname="db"):
        tdSql.execute(
            f'''create table {dbname}.stb1
            (ts timestamp, c1 int, c2 bigint, c3 smallint, c4 tinyint, c5 float, c6 double, c7 bool, c8 binary(16),c9 nchar(32), c10 timestamp)
            tags (t1 int)
            '''
        )

        tdSql.execute(
            f'''
            create table {dbname}.t1
            (ts timestamp, c1 int, c2 bigint, c3 smallint, c4 tinyint, c5 float, c6 double, c7 bool, c8 binary(16),c9 nchar(32), c10 timestamp)
            '''
        )
        for i in range(4):
            tdSql.execute(f'create table {dbname}.ct{i+1} using {dbname}.stb1 tags ( {i+1} )')

        for i in range(9):
            tdSql.execute(
                f"insert into {dbname}.ct1 values ( now()-{i*10}s, {1*i}, {11111*i}, {111*i}, {11*i}, {1.11*i}, {11.11*i}, {i%2}, 'binary{i}', 'nchar{i}', now()+{1*i}a )"
            )
            tdSql.execute(
                f"insert into {dbname}.ct4 values ( now()-{i*90}d, {1*i}, {11111*i}, {111*i}, {11*i}, {1.11*i}, {11.11*i}, {i%2}, 'binary{i}', 'nchar{i}', now()+{1*i}a )"
            )
        tdSql.execute(
            f"insert into {dbname}.ct1 values (now()-45s, 0, 0, 0, 0, 0, 0, 0, 'binary0', 'nchar0', now()+8a )")
        tdSql.execute(
            f"insert into {dbname}.ct1 values (now()+10s, 9, -99999, -999, -99, -9.99, -99.99, 1, 'binary9', 'nchar9', now()+9a )")
        tdSql.execute(
            f"insert into {dbname}.ct1 values (now()+15s, 9, -99999, -999, -99, -9.99, NULL, 1, 'binary9', 'nchar9', now()+9a )")
        tdSql.execute(
            f"insert into {dbname}.ct1 values (now()+20s, 9, -99999, -999, NULL, -9.99, -99.99, 1, 'binary9', 'nchar9', now()+9a )")

        tdSql.execute(
            f"insert into {dbname}.ct4 values (now()-810d, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL ) ")
        tdSql.execute(
            f"insert into {dbname}.ct4 values (now()-400d, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL ) ")
        tdSql.execute(
            f"insert into {dbname}.ct4 values (now()+90d, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL  ) ")

        tdSql.execute(
            f'''insert into {dbname}.t1 values
            ( '2020-04-21 01:01:01.000', NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL )
            ( '2020-10-21 01:01:01.000', 1, 11111, 111, 11, 1.11, 11.11, 1, "binary1", "nchar1", now()+1a )
            ( '2020-12-31 01:01:01.000', 2, 22222, 222, 22, 2.22, 22.22, 0, "binary2", "nchar2", now()+2a )
            ( '2021-01-01 01:01:06.000', 3, 33333, 333, 33, 3.33, 33.33, 0, "binary3", "nchar3", now()+3a )
            ( '2021-05-07 01:01:10.000', 4, 44444, 444, 44, 4.44, 44.44, 1, "binary4", "nchar4", now()+4a )
            ( '2021-07-21 01:01:01.000', NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL )
            ( '2021-09-30 01:01:16.000', 5, 55555, 555, 55, 5.55, 55.55, 0, "binary5", "nchar5", now()+5a )
            ( '2022-02-01 01:01:20.000', 6, 66666, 666, 66, 6.66, 66.66, 1, "binary6", "nchar6", now()+6a )
            ( '2022-10-28 01:01:26.000', 7, 00000, 000, 00, 0.00, 00.00, 1, "binary7", "nchar7", "1970-01-01 08:00:00.000" )
            ( '2022-12-01 01:01:30.000', 8, -88888, -888, -88, -8.88, -88.88, 0, "binary8", "nchar8", "1969-01-01 01:00:00.000" )
            ( '2022-12-31 01:01:36.000', 9, -99999999999999999, -999, -99, -9.99, -999999999999999999999.99, 1, "binary9", "nchar9", "1900-01-01 00:00:00.000" )
            ( '2023-02-21 01:01:01.000', NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL )
            '''
        )

    def prepare_tag_datas(self, dbname="testdb"):
        # prepare datas
        tdSql.execute(
            f"create database if not exists {dbname} keep {self.keep_duration} duration 100")
        tdSql.execute(f" use {dbname} ")
        tdSql.execute(
            f'''create table {dbname}.stb1
            (ts timestamp, c1 int, c2 bigint, c3 smallint, c4 tinyint, c5 float, c6 double, c7 bool, c8 binary(16),c9 nchar(32), c10 timestamp)
            tags (t0 timestamp, t1 int, t2 bigint, t3 smallint, t4 tinyint, t5 float, t6 double, t7 bool, t8 binary(16),t9 nchar(32))
            '''
        )

        tdSql.execute(
            f'''
            create table {dbname}.t1
            (ts timestamp, c1 int, c2 bigint, c3 smallint, c4 tinyint, c5 float, c6 double, c7 bool, c8 binary(16),c9 nchar(32), c10 timestamp)
            '''
        )
        for i in range(4):
            tdSql.execute(
                f'create table {dbname}.ct{i+1} using {dbname}.stb1 tags ( now(), {1*i}, {11111*i}, {111*i}, {1*i}, {1.11*i}, {11.11*i}, {i%2}, "binary{i}", "nchar{i}" )')

        for i in range(9):
            tdSql.execute(
                f"insert into {dbname}.ct1 values ( now()-{i*10}s, {1*i}, {11111*i}, {111*i}, {11*i}, {1.11*i}, {11.11*i}, {i%2}, 'binary{i}', 'nchar{i}', now()+{1*i}a )"
            )
            tdSql.execute(
                f"insert into {dbname}.ct4 values ( now()-{i*90}d, {1*i}, {11111*i}, {111*i}, {11*i}, {1.11*i}, {11.11*i}, {i%2}, 'binary{i}', 'nchar{i}', now()+{1*i}a )"
            )
        tdSql.execute(
            f"insert into {dbname}.ct1 values (now()-45s, 0, 0, 0, 0, 0, 0, 0, 'binary0', 'nchar0', now()+8a )")
        tdSql.execute(
            f"insert into {dbname}.ct1 values (now()+10s, 9, -99999, -999, -99, -9.99, -99.99, 1, 'binary9', 'nchar9', now()+9a )")
        tdSql.execute(
            f"insert into {dbname}.ct1 values (now()+15s, 9, -99999, -999, -99, -9.99, NULL, 1, 'binary9', 'nchar9', now()+9a )")
        tdSql.execute(
            f"insert into {dbname}.ct1 values (now()+20s, 9, -99999, -999, NULL, -9.99, -99.99, 1, 'binary9', 'nchar9', now()+9a )")

        tdSql.execute(
            f"insert into {dbname}.ct4 values (now()-810d, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL ) ")
        tdSql.execute(
            f"insert into {dbname}.ct4 values (now()-400d, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL ) ")
        tdSql.execute(
            f"insert into {dbname}.ct4 values (now()+90d, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL  ) ")

        tdSql.execute(
            f'''insert into {dbname}.t1 values
            ( '2020-04-21 01:01:01.000', NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL )
            ( '2020-10-21 01:01:01.000', 1, 11111, 111, 11, 1.11, 11.11, 1, "binary1", "nchar1", now()+1a )
            ( '2020-12-31 01:01:01.000', 2, 22222, 222, 22, 2.22, 22.22, 0, "binary2", "nchar2", now()+2a )
            ( '2021-01-01 01:01:06.000', 3, 33333, 333, 33, 3.33, 33.33, 0, "binary3", "nchar3", now()+3a )
            ( '2021-05-07 01:01:10.000', 4, 44444, 444, 44, 4.44, 44.44, 1, "binary4", "nchar4", now()+4a )
            ( '2021-07-21 01:01:01.000', NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL )
            ( '2021-09-30 01:01:16.000', 5, 55555, 555, 55, 5.55, 55.55, 0, "binary5", "nchar5", now()+5a )
            ( '2022-02-01 01:01:20.000', 6, 66666, 666, 66, 6.66, 66.66, 1, "binary6", "nchar6", now()+6a )
            ( '2022-10-28 01:01:26.000', 7, 00000, 000, 00, 0.00, 00.00, 1, "binary7", "nchar7", "1970-01-01 08:00:00.000" )
            ( '2022-12-01 01:01:30.000', 8, -88888, -888, -88, -8.88, -88.88, 0, "binary8", "nchar8", "1969-01-01 01:00:00.000" )
            ( '2022-12-31 01:01:36.000', 9, -99999999999999999, -999, -99, -9.99, -999999999999999999999.99, 1, "binary9", "nchar9", "1900-01-01 00:00:00.000" )
            ( '2023-02-21 01:01:01.000', NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL )
            '''
        )

    def check_result_auto(self, origin_query, abs_query):
        abs_result = tdSql.getResult(abs_query)
        origin_result = tdSql.getResult(origin_query)

        auto_result = []

        for row in origin_result:
            row_check = []
            for elem in row:
                if elem == None:
                    elem = None
                elif elem >= 0:
                    elem = elem
                else:
                    elem = -elem
                row_check.append(elem)
            auto_result.append(row_check)

        check_status = True
        for row_index, row in enumerate(abs_result):
            for col_index, elem in enumerate(row):
                if auto_result[row_index][col_index] != elem:
                    check_status = False
        if not check_status:
            tdLog.notice(
                "abs function value has not as expected , sql is \"%s\" " % abs_query)
            sys.exit(1)
        else:
            tdLog.info(
                "abs value check pass , it work as expected ,sql is \"%s\"   " % abs_query)

    def check_function(self, opera ,agg, tbname ,  *args):

        if opera =="&":
            pass
        elif opera =="|":
            pass
        else:
            pass
        work_sql = " select "
        for ind , arg in enumerate(args):
            if ind ==len(args)-1:
                work_sql += f"cast({arg} as bigint) "
            else:
                work_sql += f"cast({arg} as bigint){opera}"

        if not agg:
            work_sql+= f" from {tbname} order by tbname ,ts"
        else:
            work_sql+= f" from {tbname} "
        tdSql.query(work_sql)
        work_result = tdSql.queryResult

        origin_sql = " select "
        for ind , arg in enumerate(args):
            if ind ==len(args)-1:
                origin_sql += f"cast({arg} as bigint) "
            else:
                origin_sql += f"cast({arg} as bigint),"
        if not agg:
            origin_sql+= f" from {tbname} order by tbname ,ts"
        else:
            origin_sql+= f" from {tbname} "
        tdSql.query(origin_sql)
        origin_result = tdSql.queryResult

        # compute and or with byte in binary data
        compute_result = []

        for row in origin_result:
            if None in row:
                compute_result.append(None)
            else:
                if opera == "&":
                    result = row[0]
                    for elem in row:
                        result = result&elem
                elif opera == "|":
                    result = row[0]
                    for elem in row:
                        result = result|elem
                # & and | return BIGINT UNSIGNED, so a negative bit pattern is
                # returned as its unsigned two's complement representation
                # instead of a signed 64-bit negative number.
                compute_result.append(result & 0xFFFFFFFFFFFFFFFF)

        tdSql.query(work_sql)
        for ind , result in enumerate(compute_result):
            tdSql.checkData(ind,0,result)

    def check_errors(self, dbname="testdb"):
        tdSql.execute(f"use {dbname}")
        error_sql_lists = [
            f"select c1&&c2 from {dbname}.t1",
            f"select c1&|c2 from {dbname}.t1",
            f"select c1&(c1=c2) from {dbname}.t1",
            f"select c1&* from {dbname}.t1",
            f"select 123&, from {dbname}.t1",
            f"select 123&\" from {dbname}.t1",
            f"select c1&- from {dbname}.t1;",
            f"select c1&&= from {dbname}.t1)",
            f"select c1&! from {dbname}.t1",
            f"select c1&@ from {dbname}.stb1",
            f"select c1&# from {dbname}.stb1",
            f"select c1&$ from {dbname}.stb1",
            f"select c1&% from {dbname}.stb1",
            f"select c1&() from {dbname}.stb1",
        ]
        for error_sql in error_sql_lists:
            tdSql.error(error_sql)

    def basic_query(self, dbname="testdb"):
        # basic query
        tdSql.query(f"select c1&c2|c3 from {dbname}.ct1")
        tdSql.checkRows(13)
        tdSql.query(f"select c1 ,c2&c3, c1&c2&c3 from {dbname}.t1")
        tdSql.checkRows(12)
        tdSql.query(f"select c1 ,c1&c1&c1|c1 from {dbname}.stb1")
        tdSql.checkRows(25)

        # used for empty table  , ct3 is empty
        tdSql.query(f"select abs(c1)&c2&c3 from {dbname}.ct3")
        tdSql.checkRows(0)
        tdSql.query(f"select abs(c2&c1&c3) from {dbname}.ct3")
        tdSql.checkRows(0)
        tdSql.query(f"select abs(c3)+c1&c3+c2 from {dbname}.ct3")
        tdSql.checkRows(0)

        tdSql.query(f"select abs(c1)&c2&c3 from {dbname}.ct4")
        tdSql.checkRows(12)
        tdSql.checkData(0,0,None)
        tdSql.checkData(1,0,8)
        tdSql.checkData(10,0,0)
        tdSql.query(f"select abs(c2&c1&c3) from {dbname}.ct4")
        tdSql.checkRows(12)
        tdSql.checkData(0,0,None)
        tdSql.checkData(1,0,8)
        tdSql.checkData(10,0,0)
        tdSql.query(f"select (abs(c3)+c1)&(c3+c2) from {dbname}.ct4")
        tdSql.checkRows(12)
        tdSql.checkData(0,0,None)
        tdSql.checkData(1,0,640)
        tdSql.checkData(10,0,0)

        # used for regular table
        tdSql.query(f"select abs(c1)&c3&c3 from {dbname}.t1")
        tdSql.checkData(0, 0, None)
        tdSql.checkData(1, 0, 1)
        tdSql.checkData(3, 0, 1)
        tdSql.checkData(5, 0, None)

        tdSql.query(f"select abs(c1)&c2|ceil(c3)&c4|floor(c5) from {dbname}.t1")
        tdSql.checkData(1, 0, 11)
        tdSql.checkData(3, 0, 3)
        tdSql.checkData(5, 0, None)
        tdSql.query(f"select ts,c1, c2, c3&c4|c5 from {dbname}.t1")
        tdSql.checkData(1, 3, 11)
        tdSql.checkData(3, 3, 3)
        tdSql.checkData(5, 3, None)

        self.check_function("&",False,f"{dbname}.stb1","c1","ceil(c2)","abs(c3)","c4+1")
        self.check_function("|",False,f"{dbname}.stb1","c1","ceil(c2)","abs(c3)","c4+1")
        self.check_function("&",False,f"{dbname}.stb1","c1+c2","ceil(c2)","abs(c3+c2)","c4+1")
        self.check_function("&",False,f"{dbname}.ct4","123","ceil(c2)","abs(c3+c2)","c4+1")
        self.check_function("&",False,f"{dbname}.ct4","123","ceil(t1)","abs(c3+c2)","c4+1")
        self.check_function("&",False,f"{dbname}.ct4","t1+c1","-ceil(t1)","abs(c3+c2)","c4+1")
        self.check_function("&",False,f"{dbname}.stb1","c1","floor(t1)","abs(c1+c2)","t1+1")
        self.check_function("&",True,f"{dbname}.stb1","max(c1)","min(floor(t1))","sum(abs(c1+c2))","last(t1)+1")
        self.check_function("&",False,f"{dbname}.stb1","abs(abs(abs(abs(abs(abs(abs(abs(abs(abs(c1))))))))))","floor(t1)","abs(c1+c2)","t1+1")

        # mix with common col
        tdSql.query(f"select c1&abs(c1)&c2&c3 ,c1,c2, t1 from {dbname}.ct1")
        tdSql.checkData(0, 0, 8)
        tdSql.checkData(1, 0, 1)
        tdSql.checkData(4, 0, 0)
        tdSql.checkData(4, 3, 0)
        tdSql.checkData(3, 2, 55555)

        # mix with common functions
        tdSql.query(f" select c1&abs(c1)&c2&c3, abs(c1), c5, floor(c5) from {dbname}.ct4 ")
        tdSql.checkData(0, 0, None)
        tdSql.checkData(0, 1, None)
        tdSql.checkData(0, 2, None)
        tdSql.checkData(0, 3, None)

        tdSql.checkData(3, 0, 2)
        tdSql.checkData(3, 1, 6)
        tdSql.checkData(3, 2, 6.66000)
        tdSql.checkData(3, 3, 6.00000)

        tdSql.query(f"select c1&abs(c1)&c2&c3, abs(c1),c5, floor(c5) from {dbname}.stb1 order by ts ")
        tdSql.checkData(3, 0, 2)
        tdSql.checkData(3, 1, 6)
        tdSql.checkData(3, 2, 6.66000)
        tdSql.checkData(3, 3, 6.00000)

        # mix with agg functions , not support
        tdSql.error(f"select c1&abs(c1)&c2&c3, abs(c1),c5, count(c5) from {dbname}.stb1 ")
        tdSql.error(f"select c1&abs(c1)&c2&c3, abs(c1),c5, count(c5) from {dbname}.ct1 ")
        tdSql.error(f"select c1&abs(c1)&c2&c3, count(c5) from {dbname}.stb1 ")
        tdSql.error(f"select c1&abs(c1)&c2&c3, count(c5) from {dbname}.ct1 ")
        tdSql.error(f"select c1&abs(c1)&c2&c3, count(c5) from {dbname}.ct1 ")
        tdSql.error(f"select c1&abs(c1)&c2&c3, count(c5) from {dbname}.stb1 ")

        # agg functions mix with agg functions

        tdSql.query(f"select sum(c1&abs(c1)&c2&c3) ,max(c5), count(c5) from {dbname}.stb1")

        tdSql.query(f"select max(c1)&max(c2)|first(ts), count(c5) from {dbname}.ct1")

        # bug fix for compute
        tdSql.query(f"select c1&abs(c1)&c2&c3, abs(c1&abs(c1)&c2&c3) -0 ,ceil(c1&abs(c1)&c2&c3)-0 from {dbname}.ct4 ")
        tdSql.checkData(0, 0, None)
        tdSql.checkData(0, 1, None)
        tdSql.checkData(0, 2, None)
        tdSql.checkData(1, 0, 8)
        tdSql.checkData(1, 1, 8.000000000)
        tdSql.checkData(1, 2, 8.000000000)

        tdSql.query(f" select c1&c2|c3, abs(c1&c2|c3) -0 ,ceil(c1&c2|c3-0.1)-0.1 from {dbname}.ct4")
        tdSql.checkData(0, 0, None)
        tdSql.checkData(0, 1, None)
        tdSql.checkData(0, 2, None)
        tdSql.checkData(1, 0, 888)
        tdSql.checkData(1, 1, 888.000000000)
        # c3 - 0.1 is converted to an integer operand of | by rounding (887.9 -> 888),
        # so the result of c1&c2|c3-0.1 is 888 and the final value is 887.9.
        tdSql.checkData(1, 2, 887.900000000)

    def check_boundary_values(self, dbname="bound_test"):

        tdSql.execute(f"drop database if exists {dbname}")
        tdSql.execute(f"create database if not exists {dbname} keep {self.keep_duration} ")
        time.sleep(3)
        tdSql.execute(f"use {dbname}")
        tdSql.execute(
            f"create table {dbname}.stb_bound (ts timestamp, c1 int, c2 bigint, c3 smallint, c4 tinyint, c5 float, c6 double, c7 bool, c8 binary(32),c9 nchar(32), c10 timestamp) tags (t1 int);"
        )
        tdSql.execute(f'create table {dbname}.sub1_bound using {dbname}.stb_bound tags ( 1 )')
        tdSql.execute(
            f"insert into {dbname}.sub1_bound values ( now()-10s, 2147483647, 9223372036854775807, 32767, 127, 3.40E+38, 1.7e+308, True, 'binary_tb1', 'nchar_tb1', now() )"
        )
        tdSql.execute(
            f"insert into {dbname}.sub1_bound values ( now()-5s, -2147483647, -9223372036854775807, -32767, -127, -3.40E+38, -1.7e+308, True, 'binary_tb1', 'nchar_tb1', now() )"
        )
        tdSql.execute(
            f"insert into {dbname}.sub1_bound values ( now(), 2147483646, 9223372036854775806, 32766, 126, 3.40E+38, 1.7e+308, True, 'binary_tb1', 'nchar_tb1', now() )"
        )
        tdSql.execute(
            f"insert into {dbname}.sub1_bound values ( now()+5s, -2147483646, -9223372036854775806, -32766, -126, -3.40E+38, -1.7e+308, True, 'binary_tb1', 'nchar_tb1', now() )"
        )
        tdSql.error(
            f"insert into {dbname}.sub1_bound values ( now()+10s, 2147483648, 9223372036854775808, 32768, 128, 3.40E+38, 1.7e+308, True, 'binary_tb1', 'nchar_tb1', now() )"
        )
        self.check_function("&", False , f"{dbname}.sub1_bound" ,"c1","c2","c3","c4","c5","c6" )
        self.check_function("&", False , f"{dbname}.sub1_bound","abs(c1)","abs(c2)","abs(c3)","abs(c4)","abs(c5)","abs(c6)" )
        self.check_function("&", False , f"{dbname}.stb_bound","123","abs(c2)","t1","abs(c4)","abs(c5)","abs(c6)" )

        # check basic elem for table per row
        tdSql.query(
            f"select abs(c1) ,abs(c2) , abs(c3) , abs(c4), abs(c5), abs(c6) from {dbname}.sub1_bound ")
        tdSql.checkData(0, 0, 2147483647)
        tdSql.checkData(0, 1, 9223372036854775807)
        tdSql.checkData(0, 2, 32767)
        tdSql.checkData(0, 3, 127)
        tdSql.checkData(0, 4, 339999995214436424907732413799364296704.00000)
        tdSql.checkData(0, 5, 169999999999999993883079578865998174333346074304075874502773119193537729178160565864330091787584707988572262467983188919169916105593357174268369962062473635296474636515660464935663040684957844303524367815028553272712298986386310828644513212353921123253311675499856875650512437415429217994623324794855339589632.000000000)
        tdSql.checkData(1, 0, 2147483647)
        tdSql.checkData(1, 1, 9223372036854775807)
        tdSql.checkData(1, 2, 32767)
        tdSql.checkData(1, 3, 127)
        tdSql.checkData(1, 4, 339999995214436424907732413799364296704.00000)
        tdSql.checkData(1, 5, 169999999999999993883079578865998174333346074304075874502773119193537729178160565864330091787584707988572262467983188919169916105593357174268369962062473635296474636515660464935663040684957844303524367815028553272712298986386310828644513212353921123253311675499856875650512437415429217994623324794855339589632.000000000)
        tdSql.checkData(3, 0, 2147483646)
        tdSql.checkData(3, 1, 9223372036854775806)
        tdSql.checkData(3, 2, 32766)
        tdSql.checkData(3, 3, 126)
        tdSql.checkData(3, 4, 339999995214436424907732413799364296704.00000)
        tdSql.checkData(3, 5, 169999999999999993883079578865998174333346074304075874502773119193537729178160565864330091787584707988572262467983188919169916105593357174268369962062473635296474636515660464935663040684957844303524367815028553272712298986386310828644513212353921123253311675499856875650512437415429217994623324794855339589632.000000000)

        # check  + - * / in functions
        self.check_function("&", False , f"{dbname}.stb_bound","abs(c1+1)","abs(c2)","t1","abs(c3*1)","abs(c5)/2","abs(c6)" )

        tdSql.query(
            f"select abs(c1+1) ,abs(c2) , abs(c3*1) , abs(c4/2), abs(c5)/2, abs(c6) from {dbname}.sub1_bound ")
        tdSql.checkData(0, 0, 2147483648.000000000)
        tdSql.checkData(0, 1, 9223372036854775807)
        tdSql.checkData(0, 2, 32767.000000000)
        tdSql.checkData(0, 3, 63.500000000)
        tdSql.checkData(
            0, 4, 169999997607218212453866206899682148352.000000000)
        tdSql.checkData(0, 5, 169999999999999993883079578865998174333346074304075874502773119193537729178160565864330091787584707988572262467983188919169916105593357174268369962062473635296474636515660464935663040684957844303524367815028553272712298986386310828644513212353921123253311675499856875650512437415429217994623324794855339589632.000000000)

        tdSql.checkData(1, 0, 2147483646.000000000)
        tdSql.checkData(1, 1, 9223372036854775808.000000000)
        tdSql.checkData(1, 2, 32767.000000000)
        tdSql.checkData(1, 3, 63.500000000)
        tdSql.checkData(
            1, 4, 169999997607218212453866206899682148352.000000000)

    def check_tag_compute_for_scalar_function(self, dbname="testdb"):

        tdSql.execute(f"use {dbname}")

        self.check_function("&", False , f"{dbname}.ct4","123","abs(c1)","t1","abs(t2)","abs(t3)","abs(t4)","t5")
        self.check_function("&", False , f"{dbname}.ct4","c1+2","abs(t2+2)","t3","abs(t4)","abs(t5)","abs(c1)","t5")

        tdSql.query(f" select sum(c1) from {dbname}.stb1 where t1+10 >1; ")
        tdSql.query(f"select c1 ,t1 from {dbname}.stb1 where t1 =0 ")
        tdSql.checkRows(13)
        self.check_function("&", False , f"{dbname}.t1","c1+2","abs(c2)")
        tdSql.query(f"select t1 from {dbname}.stb1 where t1 >0 ")
        tdSql.checkRows(12)
        tdSql.query(f"select t1 from {dbname}.stb1 where t1 =3 ")
        tdSql.checkRows(12)
        # tdSql.query("select sum(t1) from (select c1 ,t1 from stb1)")
        # tdSql.checkData(0,0,61)
        # tdSql.query("select distinct(c1) ,t1 from stb1")
        # tdSql.checkRows(20)
        tdSql.query(f"select max(c1) , t1&c2&t2 from {dbname}.stb1;")
        tdSql.checkData(0,1,0)

        # tag filter with abs function
        tdSql.query(f"select t1 from {dbname}.stb1 where abs(t1)=1")
        tdSql.checkRows(0)
        tdSql.query(f"select t1 from {dbname}.stb1 where abs(c1+t1)=1")
        tdSql.checkRows(1)
        tdSql.checkData(0,0,0)
        tdSql.query(f"select * from {dbname}.stb1")
        rows = tdSql.queryRows
        tdSql.query(f"select t1 from {dbname}.stb1 where abs(c1+t1)=1 or (1<2)")
        tdSql.checkRows(rows)
        tdSql.query(f"select t1 from {dbname}.stb1 where abs(c1+t1)=1 and (1<2)")
        tdSql.checkRows(1)
        tdSql.checkData(0,0,0)
        tdSql.query(f"select t1 from {dbname}.stb1 where abs(c1+t1)=1 and (1>2)")
        tdSql.checkRows(0)
        tdSql.query(f"select t1 from {dbname}.stb1 where abs(c1+t1)=1 or (1>2)")
        tdSql.checkRows(1)
        tdSql.checkData(0,0,0)

        tdSql.query(
            f"select abs(c1+t1)*t1 from {dbname}.stb1 where abs(c1)/floor(abs(ceil(t1))) ==1")

    def support_super_table_test(self, dbname="testdb"):
        tdSql.execute(f" use {dbname} ")
        self.check_function("|", False , f"{dbname}.stb1" , "c1","c2","c3","c4" )
        self.check_function("|", False , f"{dbname}.stb1" , "c1","c2","abs(c3)","c4","ceil(t1)" )
        self.check_function("&", False , f"{dbname}.stb1" , "c1","c2","abs(c3)","floor(c4)","ceil(t1)" )
        self.check_function("&", True , f"{dbname}.stb1" , "max(c1)","max(c2)","sum(abs(c3))","max(floor(c4))","min(ceil(t1))" )

    def do_and_or_for_byte(self):
        tdSql.prepare()
        self.prepare_datas()
        self.prepare_tag_datas()
        self.check_errors()
        self.basic_query()
        self.check_boundary_values()
        self.check_tag_compute_for_scalar_function()
        self.support_super_table_test()
        self.insert_datas_and_check_abs(self.tb_nums,self.row_nums,self.time_step)

        print("do python case ........................ [passed]")

    #
    # ------------------- 2-query ----------------
    #
    def do_logical_operators(self):
        tdSql.prepare()

        tdSql.execute(f'''create table db.tb (ts timestamp, v int, f float, b varchar(8))''')
        sql = "insert into db.tb values"
        sql += " ('2024-07-04 10:00:00', 1, 2.0, 't0')"
        sql += " ('2024-07-04 10:01:00', 11, 12.1, 't0')"
        sql += " ('2024-07-04 10:02:00', 21, 22.2, 't0')"
        sql += " ('2024-07-04 10:03:00', 31, 32.3, 't0')"
        sql += " ('2024-07-04 10:04:00', 41, 42.4, 't0')"
        sql += " ('2024-07-04 10:05:00', 51, 52.5, 't1')"
        sql += " ('2024-07-04 10:06:00', 61, 62.6, 't1')"
        sql += " ('2024-07-04 10:07:00', 71, 72.7, 't1')"
        sql += " ('2024-07-04 10:08:00', 81, 82.8, 't1')"
        sql += " ('2024-07-04 10:09:00', 91, 92.9, 't1')"
        sql += " ('2024-07-04 10:00:00',101,112.9, 't2')"
        sql += " ('2024-07-04 10:01:00',111,112.1, 't2')"
        sql += " ('2024-07-04 10:02:00',121,122.2, 't2')"
        sql += " ('2024-07-04 10:03:00',131,132.3, 't2')"
        sql += " ('2024-07-04 10:04:00',141,142.4, 't2')"
        sql += " ('2024-07-04 10:05:00',151,152.5, 't3')"
        sql += " ('2024-07-04 10:06:00',161,162.6, 't3')"
        sql += " ('2024-07-04 10:07:00',171,172.7, 't3')"
        sql += " ('2024-07-04 10:08:00',181,182.8, 't3')"
        sql += " ('2024-07-04 10:09:00',191,192.9, 't3')"
        tdSql.execute(sql)        
        
        #test for operator and
        tdSql.query('''select 
`T_9048C6F41B2A45CE94FF3`.`ts` as `__fcol_0`,
  `T_9048C6F41B2A45CE94FF3`.`v` as `__fcol_1`,
  `T_9048C6F41B2A45CE94FF3`.`f` as `__fcol_2`,
  `T_9048C6F41B2A45CE94FF3`.`b` as `__fcol_3`,
  `T_9048C6F41B2A45CE94FF3`.`v` > 0
  and `T_9048C6F41B2A45CE94FF3`.`f` > `T_9048C6F41B2A45CE94FF3`.`v`
from `db`.`tb` as `T_9048C6F41B2A45CE94FF3`
limit 5000''')
        tdSql.checkRows(10)
        #test for operator or
        tdSql.query('''select 
  `T_9048C6F41B2A45CE94FF3`.`ts` as `__fcol_0`,
  `T_9048C6F41B2A45CE94FF3`.`v` as `__fcol_1`,
  `T_9048C6F41B2A45CE94FF3`.`f` as `__fcol_2`,
  `T_9048C6F41B2A45CE94FF3`.`b` as `__fcol_3`,
  `T_9048C6F41B2A45CE94FF3`.`v` > 0
  or `T_9048C6F41B2A45CE94FF3`.`f` > `T_9048C6F41B2A45CE94FF3`.`v`
from `db`.`tb` as `T_9048C6F41B2A45CE94FF3`
limit 5000''')
        tdSql.checkRows(10)
        #test for operator in
        tdSql.query('''select 
  `T_9048C6F41B2A45CE94FF3`.`ts` as `__fcol_0`,
  `T_9048C6F41B2A45CE94FF3`.`v` as `__fcol_1`,
  `T_9048C6F41B2A45CE94FF3`.`f` as `__fcol_2`,
  `T_9048C6F41B2A45CE94FF3`.`b` as `__fcol_3`,
  `T_9048C6F41B2A45CE94FF3`.`v` in (1)
from `db`.`tb` as `T_9048C6F41B2A45CE94FF3`
limit 5000;''')
        tdSql.checkRows(10)
        #test for operator not
        tdSql.query('''select 
  `T_9048C6F41B2A45CE94FF3`.`ts` as `__fcol_0`,
  `T_9048C6F41B2A45CE94FF3`.`v` as `__fcol_1`,
  `T_9048C6F41B2A45CE94FF3`.`f` as `__fcol_2`,
  `T_9048C6F41B2A45CE94FF3`.`b` as `__fcol_3`,
  not `T_9048C6F41B2A45CE94FF3`.`v` > 0
from `db`.`tb` as `T_9048C6F41B2A45CE94FF3`
limit 5000''')
        tdSql.checkRows(10)
        #test for operator between and
        tdSql.query('''select 
  `T_9048C6F41B2A45CE94FF3`.`ts` as `__fcol_0`,
  `T_9048C6F41B2A45CE94FF3`.`v` as `__fcol_1`,
  `T_9048C6F41B2A45CE94FF3`.`f` as `__fcol_2`,
  `T_9048C6F41B2A45CE94FF3`.`b` as `__fcol_3`,
  `T_9048C6F41B2A45CE94FF3`.`v` between 1 and 200
from `db`.`tb` as `T_9048C6F41B2A45CE94FF3`
limit 5000''')
        tdSql.checkRows(10)
        #test for operator is null
        tdSql.query('''select 
  `T_9048C6F41B2A45CE94FF3`.`ts` as `__fcol_0`,
  `T_9048C6F41B2A45CE94FF3`.`v` as `__fcol_1`,
  `T_9048C6F41B2A45CE94FF3`.`f` as `__fcol_2`,
  `T_9048C6F41B2A45CE94FF3`.`b` as `__fcol_3`,
  `T_9048C6F41B2A45CE94FF3`.`v` is null
from `db`.`tb` as `T_9048C6F41B2A45CE94FF3`
limit 5000''')
        tdSql.checkRows(10)
        #test for operator is not null
        tdSql.query('''select 
  `T_9048C6F41B2A45CE94FF3`.`ts` as `__fcol_0`,
  `T_9048C6F41B2A45CE94FF3`.`v` as `__fcol_1`,
  `T_9048C6F41B2A45CE94FF3`.`f` as `__fcol_2`,
  `T_9048C6F41B2A45CE94FF3`.`b` as `__fcol_3`,
  `T_9048C6F41B2A45CE94FF3`.`v` is not null
from `db`.`tb` as `T_9048C6F41B2A45CE94FF3`
limit 5000''')
        tdSql.checkRows(10)
        
        print("do 2-query case ....................... [passed]")


    #
    # ------------------- main ----------------
    #
    def inAndNotinTest(self):
        dbname = "db"
        rowNum = 10
        ts = 1537146000000
        
        tdSql.query(f"select 1 in (1, 2)")
        tdSql.checkRows(1)
        tdSql.checkData(0, 0, True)
        
        tdSql.query(f"select 1 in (2, 3)")  
        tdSql.checkRows(1)
        tdSql.checkData(0, 0, False)
        
        tdSql.query(f"select 1 not in (2, 3)")  
        tdSql.checkRows(1)
        tdSql.checkData(0, 0, True) 
        
        tdSql.query(f"select 1 not in (1)")  
        tdSql.checkRows(1)
        tdSql.checkData(0, 0, False)
        
        tdSql.query(f"select 1 in (1, null)")
        tdSql.checkRows(1)
        tdSql.checkData(0, 0, True)
        
        tdSql.query(f"select 1 in (2, null)")  
        tdSql.checkRows(1)
        tdSql.checkData(0, 0, None)   # 1 not in (2, null) is NULL
 
        tdSql.query(f"select 1 not in (1, null)")  
        tdSql.checkRows(1)
        tdSql.checkData(0, 0, False) 
               
        tdSql.query(f"select 1 not in (2, null)")  
        tdSql.checkRows(1)
        tdSql.checkData(0, 0, None)    # 1 not in (2, null) is NULL
        
        tdSql.query(f"select 1 not in (null)")  
        tdSql.checkRows(1)
        tdSql.checkData(0, 0, None)    # 1 not in (null) is NULL
               
        tdSql.execute(f'''create table {dbname}.stb(ts timestamp, col1 int, col2 nchar(20)) tags(loc nchar(20))''')
        tdSql.execute(f"create table {dbname}.stb_1 using {dbname}.stb tags('beijing')")
        tdSql.execute(f"create table {dbname}.stb_2 using {dbname}.stb tags('shanghai')")
        
        sql = "insert into "
        sql += f"{dbname}.stb_1 values"
        for i in range(rowNum):
            sql += f"({ts + i + 1}, {i+1}, 'taosdata_{i+1}')"
        sql += f"{dbname}.stb_2 values"
        for i in range(rowNum):
            sql += f"({ts + i + 1}, {i+1}, 'taosdata_{i+1}')"
        tdSql.execute(sql)

        tdSql.query(f"select * from {dbname}.stb_1 where col1 in (1, 2) order by ts")
        tdSql.checkRows(2)
        tdSql.checkData(0, 1, 1)
        tdSql.checkData(1, 1, 2)
        
        tdSql.query(f"select * from {dbname}.stb_1 where col1 in (1, 9, 3) order by ts")
        tdSql.checkRows(3)
        tdSql.checkData(0, 1, 1)
        tdSql.checkData(1, 1, 3)
        tdSql.checkData(2, 1, 9)
        
        tdSql.query(f"select * from {dbname}.stb_1  order by ts")
        rows = tdSql.queryRows
        tdSql.query(f"select * from {dbname}.stb_1 where col1 in (1, 2) or (1<2) order by ts")
        tdSql.checkRows(rows)
        
        tdSql.query(f"select * from (select * from {dbname}.stb_1 where col1 in (1, 9, 3) or (1<2) order by ts)")
        tdSql.checkRows(rows)
        
        tdSql.query(f"select * from {dbname}.stb_1 where col1 in (1, 2) and (1<2) order by ts")
        tdSql.checkRows(2)
        tdSql.checkData(0, 1, 1)
        tdSql.checkData(1, 1, 2)
        
        tdSql.query(f"select * from {dbname}.stb_1 where col1 in (1, 9, 3) and (1<2) order by ts")
        tdSql.checkRows(3)
        tdSql.checkData(0, 1, 1)
        tdSql.checkData(1, 1, 3)
        tdSql.checkData(2, 1, 9)
        
        tdSql.query(f"select * from {dbname}.stb_1 where col1 in (1, 9, 3, 'xy') order by ts")
        tdSql.checkRows(3)
        tdSql.checkData(0, 1, 1)
        tdSql.checkData(1, 1, 3)
        tdSql.checkData(2, 1, 9)
        
        tdSql.query(f"select * from {dbname}.stb_1 where col1 in (1, '9', 3) order by ts")
        tdSql.checkRows(3)
        tdSql.checkData(0, 1, 1)
        tdSql.checkData(1, 1, 3)
        tdSql.checkData(2, 1, 9)
        
        tdSql.query(f"select * from {dbname}.stb_1 where col1 in (1, 9, 3, null) order by ts")
        tdSql.checkRows(3)
        tdSql.checkData(0, 1, 1)
        tdSql.checkData(1, 1, 3)
        tdSql.checkData(2, 1, 9)
        
        tdSql.query(f"select * from {dbname}.stb_1 where col2 in (1, 'taosdata_1', 3, null) order by ts")
        tdSql.checkRows(1)
        tdSql.checkData(0, 1, 1)
        
        tdSql.query(f"select * from {dbname}.stb_1 where col2  not in (1, 'taosdata_1', 3, null) order by ts")
        tdSql.checkRows(0)
        
        tdSql.execute(f"insert into {dbname}.stb_1 values({ts + rowNum + 1}, {rowNum+1}, null)" )
        tdSql.execute(f"insert into {dbname}.stb_2 values({ts + rowNum + 1}, {rowNum+1}, null)" )
        
        tdSql.query(f"select * from {dbname}.stb_1 where col2 in (1, 'taosdata_1', 3, null) order by ts")
        tdSql.checkRows(1)
        tdSql.checkData(0, 1, 1)
        
        tdSql.query(f"select * from {dbname}.stb_1 where col2 not in (1, 'taosdata_1', 3, null) order by ts")
        tdSql.checkRows(0)
        
        tdSql.query(f"select * from {dbname}.stb where loc in ('beijing', null)")
        tdSql.checkRows(11)
        
        tdSql.query(f"select * from {dbname}.stb where loc in ('shanghai', null)")
        tdSql.checkRows(11)
        
        tdSql.query(f"select * from {dbname}.stb where loc in ('shanghai', 'shanghai', null)")
        tdSql.checkRows(11)
        
        tdSql.query(f"select * from {dbname}.stb where loc in ('beijing', 'shanghai', null)")
        tdSql.checkRows(22)
        
        tdSql.query(f"select * from {dbname}.stb where loc not in ('beijing', null)")
        tdSql.checkRows(0)
        
        tdSql.query(f"select * from {dbname}.stb where loc not in ('shanghai', 'shanghai', null)")
        tdSql.checkRows(0)

    def timeZoneTest(self):
        dbname = "db"
        ts = 1537146000000

        tdsql1 = tdCom.newTdSqlWithTimezone(timezone="Asia/Shanghai")
        tdsql1.execute(f'create table {dbname}.tzt(ts timestamp, c1 int)')
        tdsql1.execute(f'insert into {dbname}.tzt values({ts}, 1)')
        tdsql1.query(f"select * from {dbname}.tzt")
        tdsql1.checkRows(1)
        tdsql1.checkData(0, 0, "2018-09-17 09:00:00")
        
        tdsql2 = tdCom.newTdSqlWithTimezone(timezone="UTC")
        tdsql2.query(f"select * from {dbname}.tzt")
        tdsql2.checkRows(1)
        # checkData:The expected date and time is the local time zone of the machine where the test case is executed.
        tdsql2.checkData(0, 0, "2018-09-17 09:00:00")

        tdsql2.execute(f'insert into {dbname}.tzt values({ts + 1000}, 2)')
        tdsql2.query(f"select * from {dbname}.tzt order by ts")
        tdsql2.checkRows(2)
        tdsql2.checkData(0, 0, "2018-09-17 09:00:00")
        tdsql2.checkData(1, 0, "2018-09-17 09:00:01")
        
        tdsql2 = tdCom.newTdSqlWithTimezone(timezone="Asia/Shanghai")
        tdsql2.query(f"select * from {dbname}.tzt order by ts")
        tdsql2.checkRows(2)
        tdsql2.checkData(0, 0, "2018-09-17 09:00:00")
        tdsql2.checkData(1, 0, "2018-09-17 09:00:01")

    def do_normal(self):
        tdSql.prepare()
        self.timeZoneTest()
        self.inAndNotinTest()

    #
    # ------------------- test_not.py ----------------
    #
    def do_notCondition(self):
        dbname = "nottest"
        stbname = "st1"
        self.ts = 1537146000000
        
        tdsql = tdCom.newTdSql()
        tdsql.execute(f"create database if not exists {dbname}")
        
        stype = ["INT", "INT UNSIGNED", "BIGINT", "BIGINT UNSIGNED", "DOUBLE", "FLOAT", "SMALLINT", "SMALLINT UNSIGNED", "TINYINT", "TINYINT UNSIGNED"]
        
        for type_name in stype:
            tdsql.execute(f"drop table if exists {dbname}.{stbname}")
            tdsql.execute(f"create table if not exists {dbname}.{stbname} (ts timestamp, v1 {type_name}) tags(t1 {type_name})")
            
            tdsql.query(f"select t1, * from {dbname}.{stbname} where t1 not in (1, 2) or (1<2) order by t1")
            tdsql.checkRows(0)
            
            tdsql.execute(f"insert into {dbname}.sub_1 using {dbname}.{stbname} tags(1) values({self.ts}, 10)")
            tdsql.execute(f"insert into {dbname}.sub_2 using {dbname}.{stbname} tags(2) values({self.ts + 1000}, 20)")
            tdsql.execute(f"insert into {dbname}.sub_3 using {dbname}.{stbname} tags(3) values({self.ts + 2000}, 30)")
    
            # Test case 1: NOT IN
            tdsql.query(f"select t1, * from {dbname}.{stbname} where t1 not in (1, 2) order by t1")
            tdsql.checkRows(1)
            tdsql.checkData(0, 0, 3)
            tdsql.query(f"select * from {dbname}.{stbname} where t1 not in (1, 2) or (1<2) order by t1")
            tdsql.checkRows(3)
            tdsql.checkData(0, 1, 10)
            tdsql.checkData(1, 1, 20)
            tdsql.checkData(2, 1, 30)
    
            # Test case 2: NOT BETWEEN
            tdsql.query(f"select * from {dbname}.{stbname} where v1 not between 10 and 20 order by t1")
            tdsql.checkRows(1)
            tdsql.checkData(0, 1, 30)
            tdsql.query(f"select * from {dbname}.{stbname} where not(v1 not between 10 and 20) order by t1")
            tdsql.checkRows(2)
    
            # Test case 4: NOT EQUAL
            tdsql.query(f"select * from {dbname}.{stbname} where v1 != 20 order by t1")
            tdsql.checkRows(2)
            tdsql.checkData(0, 1, 10)
            tdsql.checkData(1, 1, 30)
    
            # Test case 8: NOT (v1 < 20 OR v1 > 30)
            tdsql.query(f"select * from {dbname}.{stbname} where not (v1 < 20 or v1 > 30) order by t1")
            tdsql.checkRows(2)
            tdsql.checkData(0, 1, 20)
            tdsql.checkData(1, 1, 30)
            
            tdsql.query(f"select * from {dbname}.{stbname} where not (v1 < 20 or v1 >= 30) order by t1")
            tdsql.checkRows(1)
    
            # Test case 9: NOT (t1 != 1)     
            tdsql.query(f"select * from {dbname}.{stbname} where not (t1 != 1) order by t1")
            tdsql.checkRows(1)
            tdsql.checkData(0, 1, 10)
            
            tdsql.query(f"select * from {dbname}.{stbname} where (t1 != 1) or not (v1 == 20) order by t1")
            tdsql.checkRows(3)
            tdsql.checkData(0, 1, 10)
            tdsql.checkData(1, 1, 20)
            tdsql.checkData(2, 1, 30)
            
            tdsql.query(f"select * from {dbname}.{stbname} where not((t1 != 1) or not (v1 == 20)) order by t1")
            tdsql.checkRows(0)
            
            tdsql.query(f"select * from {dbname}.{stbname} where not (t1 != 1) and not (v1 != 20) order by t1")
            tdsql.checkRows(0)
            
            tdsql.query(f"select * from {dbname}.{stbname} where not(not (t1 != 1) and not (v1 != 20)) order by t1")
            tdsql.checkRows(3)
    
            tdsql.query(f"select * from {dbname}.{stbname} where not (t1 != 1) and not (v1 != 10) order by t1")
            tdsql.checkRows(1)
            tdsql.checkData(0, 1, 10)
            
            tdsql.query(f"select * from {dbname}.{stbname} where not (t1 > 2) order by t1")
            tdsql.checkRows(2)
            tdsql.checkData(0, 1, 10)
            tdsql.checkData(1, 1, 20)
            
            tdsql.query(f"select * from {dbname}.{stbname} where not (t1 == 2) order by t1")
            tdsql.checkRows(2)
            tdsql.checkData(0, 1, 10)
            tdsql.checkData(1, 1, 30)
            
            tdsql.query(f"select * from {dbname}.{stbname} where not (v1 > 10 and v1 < 30) order by t1")
            tdsql.checkRows(2)
            tdsql.checkData(0, 1, 10)
            tdsql.checkData(1, 1, 30)
    
            tdsql.query(f"select * from {dbname}.{stbname} where not(not (v1 < 20 or v1 > 30)) order by t1")
            tdsql.checkRows(1)

            tdsql.query(f"select * from {dbname}.{stbname} where not(not (v1 < 20 or v1 >= 30)) order by t1")
            tdsql.checkRows(2)

            tdsql.query(f"select * from {dbname}.{stbname} where not(not (t1 != 1)) order by t1")
            tdsql.checkRows(2)

            tdsql.query(f"select * from {dbname}.{stbname} where not(not (t1 > 2)) order by t1")
            tdsql.checkRows(1)

            tdsql.query(f"select * from {dbname}.{stbname} where not(not (t1 == 2)) order by t1")
            tdsql.checkRows(1)

            tdsql.query(f"select * from {dbname}.{stbname} where not(not (v1 > 10 and v1 < 30)) order by t1")
            tdsql.checkRows(1)

    #
    # ------------------- main ----------------
    #
    def test_and_or(self):
        """Logical and & or & in

        1. And or with super table tags and columns
        2. And or with normal table columns
        3. And or with abs function
        4. And or with boundary values
        5. And or for byte
        6. In on select clause
        7. Is null / is not null on select clause
        8. Between and on select clause
        9. Not on select clause
        10.In and not in on where clause
        11.Query with timezone

        Since: v3.0.0.0

        Labels: common,ci,integration,functional

        Jira: None

        History:
            - 2025-12-19 Alex Duan Migrated from uncatalog/system-test/2-query/test_and_or_for_byte.py
            - 2025-12-20 Alex Duan Migrated from uncatalog/system-test/2-query/test_logical_operators.py
            - 2025-12-20 Alex Duan Migrated from uncatalog/system-test/2-query/test_normal.py
            - 2025-12-20 Alex Duan Migrated from uncatalog/system-test/2-query/test_not.py

        """
        self.do_sim()
        self.do_and_or_for_byte()
        self.do_logical_operators()
        self.do_normal()
        self.do_notCondition()
        

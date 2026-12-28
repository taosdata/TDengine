# Copyright (c) 2022 TAOS Data, Inc. <jhtao@taosdata.com>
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

from new_test_framework.utils import tdLog, tdSql
import time
import math


class TestFunScaMathPow:

    def setup_class(cls):
        cls.replicaVar = 1
        tdLog.debug(f"start to excute {__file__}")

    def setup_method(self):
        # These methods used to run in their own taosd process, so every one of
        # them started from an empty server. They now share a single deployment,
        # therefore drop every user database first to keep that isolation
        # (several cases assert on information_schema.ins_databases).
        tdSql.query(
            "select name from information_schema.ins_databases "
            "where name not in ('information_schema', 'performance_schema')"
        )
        for i in range(tdSql.queryRows):
            tdSql.execute(f"drop database if exists `{tdSql.getData(i, 0)}`")

        # tdSql.init(conn.cursor())

    def prepare_datas_pow(self, dbname="db"):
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
        tdSql.execute(f"insert into {dbname}.ct1 values (now()-45s, 0, 0, 0, 0, 0, 0, 0, 'binary0', 'nchar0', now()+8a )")
        tdSql.execute(f"insert into {dbname}.ct1 values (now()+10s, 9, -99999, -999, -99, -9.99, -99.99, 1, 'binary9', 'nchar9', now()+9a )")
        tdSql.execute(f"insert into {dbname}.ct1 values (now()+15s, 9, -99999, -999, -99, -9.99, NULL, 1, 'binary9', 'nchar9', now()+9a )")
        tdSql.execute(f"insert into {dbname}.ct1 values (now()+20s, 9, -99999, -999, NULL, -9.99, -99.99, 1, 'binary9', 'nchar9', now()+9a )")

        tdSql.execute(f"insert into {dbname}.ct4 values (now()-810d, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL ) ")
        tdSql.execute(f"insert into {dbname}.ct4 values (now()-400d, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL ) ")
        tdSql.execute(f"insert into {dbname}.ct4 values (now()+90d, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL  ) ")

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


    def check_result_auto_pow(self ,base , origin_query , pow_query):
        pow_result = tdSql.getResult(pow_query)
        origin_result = tdSql.getResult(origin_query)

        auto_result =[]

        for row in origin_result:
            row_check = []
            for elem in row:
                if elem == None:
                    elem = None
                else :
                    elem = float(pow(elem ,base))
                row_check.append(elem)
            auto_result.append(row_check)

        tdSql.query(pow_query)
        for row_index , row in enumerate(pow_result):
            for col_index , elem in enumerate(row):
                tdSql.checkData(row_index,col_index ,auto_result[row_index][col_index])


    def check_errors_pow(self, dbname="db"):
        error_sql_lists = [
            f"select pow from {dbname}.t1",
            # f"select pow(-+--+c1 ,2) from {dbname}.t1",
            # f"select +-pow(c1,2) from {dbname}.t1",
            # f"select ++-pow(c1,2) from {dbname}.t1",
            # f"select ++--pow(c1,2) from {dbname}.t1",
            # f"select - -pow(c1,2)*0 from {dbname}.t1",
            # f"select pow(tbname+1,2) from {dbname}.t1 ",
            f"select pow(123--123,2)==1 from {dbname}.t1",
            f"select pow(c1,2) as 'd1' from {dbname}.t1",
            f"select pow(c1 ,c2 ,2) from {dbname}.t1",
            f"select pow(c1 ,NULL ,2) from {dbname}.t1",
            f"select pow(, 2) from {dbname}.t1;",
            f"select pow(pow(c1, 2) ab from {dbname}.t1)",
            f"select pow(c1 ,2 ) as int from {dbname}.t1",
            f"select pow from {dbname}.stb1",
            # f"select pow(-+--+c1) from {dbname}.stb1",
            # f"select +-pow(c1) from {dbname}.stb1",
            # f"select ++-pow(c1) from {dbname}.stb1",
            # f"select ++--pow(c1) from {dbname}.stb1",
            # f"select - -pow(c1)*0 from {dbname}.stb1",
            # f"select pow(tbname+1) from {dbname}.stb1 ",
            f"select pow(123--123 ,2)==1 from {dbname}.stb1",
            f"select pow(c1 ,2) as 'd1' from {dbname}.stb1",
            f"select pow(c1 ,c2 ,2 ) from {dbname}.stb1",
            f"select pow(c1 ,NULL,2) from {dbname}.stb1",
            f"select pow(,) from {dbname}.stb1;",
            f"select pow(pow(c1 , 2) ab from {dbname}.stb1)",
            f"select pow(c1 , 2) as int from {dbname}.stb1"
        ]
        for error_sql in error_sql_lists:
            tdSql.error(error_sql)


    def support_types_pow(self, dbname="db"):
        type_error_sql_lists = [
            f"select pow(ts ,2 ) from {dbname}.t1" ,
            f"select pow(c7,c1 ) from {dbname}.t1",
            f"select pow(c8,c2) from {dbname}.t1",
            f"select pow(c9,c3 ) from {dbname}.t1",
            f"select pow(ts,c4 ) from {dbname}.ct1" ,
            f"select pow(c7,c5 ) from {dbname}.ct1",
            f"select pow(c8,c6 ) from {dbname}.ct1",
            f"select pow(c9,c8 ) from {dbname}.ct1",
            f"select pow(ts,2 ) from {dbname}.ct3" ,
            f"select pow(c7,2 ) from {dbname}.ct3",
            f"select pow(c8,2 ) from {dbname}.ct3",
            f"select pow(c9,2 ) from {dbname}.ct3",
            f"select pow(ts,2 ) from {dbname}.ct4" ,
            f"select pow(c7,2 ) from {dbname}.ct4",
            f"select pow(c8,2 ) from {dbname}.ct4",
            f"select pow(c9,2 ) from {dbname}.ct4",
            f"select pow(ts,2 ) from {dbname}.stb1" ,
            f"select pow(c7,2 ) from {dbname}.stb1",
            f"select pow(c8,2 ) from {dbname}.stb1",
            f"select pow(c9,2 ) from {dbname}.stb1" ,

            f"select pow(ts,2 ) from {dbname}.stbbb1" ,
            f"select pow(c7,2 ) from {dbname}.stbbb1",

            f"select pow(ts,2 ) from {dbname}.tbname",
            f"select pow(c9,2 ) from {dbname}.tbname"

        ]

        for type_sql in type_error_sql_lists:
            tdSql.error(type_sql)

        type_sql_lists = [
            f"select pow(c1,2 ) from {dbname}.t1",
            f"select pow(c2,2 ) from {dbname}.t1",
            f"select pow(c3,2 ) from {dbname}.t1",
            f"select pow(c4,2 ) from {dbname}.t1",
            f"select pow(c5,2 ) from {dbname}.t1",
            f"select pow(c6,2 ) from {dbname}.t1",

            f"select pow(c1,2 ) from {dbname}.ct1",
            f"select pow(c2,2 ) from {dbname}.ct1",
            f"select pow(c3,2 ) from {dbname}.ct1",
            f"select pow(c4,2 ) from {dbname}.ct1",
            f"select pow(c5,2 ) from {dbname}.ct1",
            f"select pow(c6,2 ) from {dbname}.ct1",

            f"select pow(c1,2 ) from {dbname}.ct3",
            f"select pow(c2,2 ) from {dbname}.ct3",
            f"select pow(c3,2 ) from {dbname}.ct3",
            f"select pow(c4,2 ) from {dbname}.ct3",
            f"select pow(c5,2 ) from {dbname}.ct3",
            f"select pow(c6,2 ) from {dbname}.ct3",

            f"select pow(c1,2 ) from {dbname}.stb1",
            f"select pow(c2,2 ) from {dbname}.stb1",
            f"select pow(c3,2 ) from {dbname}.stb1",
            f"select pow(c4,2 ) from {dbname}.stb1",
            f"select pow(c5,2 ) from {dbname}.stb1",
            f"select pow(c6,2 ) from {dbname}.stb1",

            f"select pow(c6,2) as alisb from {dbname}.stb1",
            f"select pow(c6,2) alisb from {dbname}.stb1",
        ]

        for type_sql in type_sql_lists:
            tdSql.query(type_sql)


    def basic_pow_function(self, dbname="db"):

        # basic query
        tdSql.query(f"select c1 from {dbname}.ct3")
        tdSql.checkRows(0)
        tdSql.query(f"select c1 from {dbname}.t1")
        tdSql.checkRows(12)
        tdSql.query(f"select c1 from {dbname}.stb1")
        tdSql.checkRows(25)

        # used for empty table  , ct3 is empty
        tdSql.query(f"select pow(c1 ,2) from {dbname}.ct3")
        tdSql.checkRows(0)
        tdSql.query(f"select pow(c2 ,2) from {dbname}.ct3")
        tdSql.checkRows(0)
        tdSql.query(f"select pow(c3 ,2) from {dbname}.ct3")
        tdSql.checkRows(0)
        tdSql.query(f"select pow(c4 ,2) from {dbname}.ct3")
        tdSql.checkRows(0)
        tdSql.query(f"select pow(c5 ,2) from {dbname}.ct3")
        tdSql.checkRows(0)
        tdSql.query(f"select pow(c6 ,2) from {dbname}.ct3")
        tdSql.checkRows(0)

        # pow used for different param types

        tdSql.query(f"select pow(c1,c2) from {dbname}.ct1;")
        tdSql.query(f"select pow(c1,c2) from {dbname}.stb1 partition by tbname order by tbname;")

        tdSql.query(f"select pow(c1,2) from {dbname}.ct1;")
        tdSql.query(f"select pow(c1,2) from {dbname}.stb1 partition by tbname order by tbname;")

        tdSql.query(f"select pow(2,c2) from {dbname}.ct1;")
        tdSql.query(f"select pow(2,c2) from {dbname}.stb1 partition by tbname order by tbname;")

        tdSql.query(f"select pow(2,1) from {dbname}.ct1;")
        tdSql.query(f"select pow(2,2) from {dbname}.stb1 partition by tbname order by tbname;")

        tdSql.query(f"select pow(2,floor(1)) from {dbname}.ct1;")
        tdSql.query(f"select pow(2,floor(2)) from {dbname}.stb1 partition by tbname order by tbname;")

        tdSql.query(f"select pow(abs(2),floor(1)) from {dbname}.ct1;")
        tdSql.query(f"select pow(abs(2),floor(2)) from {dbname}.stb1 partition by tbname order by tbname;")

        tdSql.query(f"select pow(abs(c2),c1) from {dbname}.ct1;")
        tdSql.query(f"select pow(abs(c2),c1) from {dbname}.stb1 partition by tbname order by tbname;")

        tdSql.query(f"select pow(c2,abs(c1)) from {dbname}.ct1;")
        tdSql.query(f"select pow(c2,abs(c1)) from {dbname}.stb1 partition by tbname order by tbname;")

        tdSql.query(f"select pow(abs(c2),2) from {dbname}.ct1;")
        tdSql.query(f"select pow(abs(c2),2) from {dbname}.stb1 partition by tbname order by tbname;")

        # # used for regular table
        tdSql.query(f"select pow(c1 ,2) from {dbname}.t1")
        tdSql.checkData(0, 0, None)
        tdSql.checkData(1 , 0, 1.000000000)
        tdSql.checkData(3 , 0, 9.000000000)
        tdSql.checkData(5 , 0, None)

        tdSql.query(f"select c1, c2, c3 , c4, c5 from {dbname}.t1")
        tdSql.checkData(1, 4, 1.11000)
        tdSql.checkData(3, 3, 33)
        tdSql.checkData(5, 4, None)

        tdSql.query(f"select ts,c1, c2, c3 , c4, c5 from {dbname}.t1")
        tdSql.checkData(1, 5, 1.11000)
        tdSql.checkData(3, 4, 33)
        tdSql.checkData(5, 5, None)

        self.check_result_auto_pow( 2, f"select c1,  c3 , c4, c5 from {dbname}.t1", f"select pow(c1 ,2) , pow(c3, 2), pow(c4 ,2), pow(c5 ,2) from {dbname}.t1")
        self.check_result_auto_pow( 1,f"select c1,  c3 , c4, c5 from {dbname}.t1", f"select pow(c1 ,1) , pow(c3, 1), pow(c4 ,1), pow(c5 ,1) from {dbname}.t1")
        self.check_result_auto_pow( 10,f"select c1,  c3 , c4, c5 from {dbname}.t1", f"select pow(c1 ,10) ,pow(c3, 10), pow(c4 ,10), pow(c5 ,10) from {dbname}.t1")

        # used for sub table
        tdSql.query(f"select c1 ,pow(c1 ,2) from {dbname}.ct1")
        tdSql.checkData(0, 1, 64.000000000)
        tdSql.checkData(1 , 1, 49.000000000)
        tdSql.checkData(3 , 1, 25.000000000)
        tdSql.checkData(4 , 1, 0)

        # # test bug fix for pow(c1,c2)

        tdSql.query(f"select c1, c5 ,pow(c1,c5) from {dbname}.ct4")
        tdSql.checkData(0 , 2, None)
        tdSql.checkData(1 , 2, 104577724.506799981)
        tdSql.checkData(2 , 2, 3684781.623933245)
        tdSql.checkData(3 , 2, 152225.429759376)
        tdSql.checkData(4 , 2, 7573.273783071)

        self.check_result_auto_pow( 2, f"select c1,  c3 , c4, c5 from {dbname}.ct1", f"select pow(c1,2), pow(c3,2), pow(c4,2), pow(c5,2) from {dbname}.ct1")
        self.check_result_auto_pow( 10, f"select c1, c3 , c4, c5 from {dbname}.ct1", f"select pow(c1,10), pow(c3,10), pow(c4,10), pow(c5,10) from {dbname}.ct1")

        # nest query for pow functions
        tdSql.query(f"select c1  , pow(c1,2) ,pow(pow(c1,2),2) , pow(pow(pow(c1,2),2),2) from {dbname}.ct1;")
        tdSql.checkData(0 , 0 , 8)
        tdSql.checkData(0 , 1 , 64.000000000)
        tdSql.checkData(0 , 2 , 4096.000000000)
        tdSql.checkData(0 , 3 , 16777216.000000000)

        tdSql.checkData(1 , 0 , 7)
        tdSql.checkData(1 , 1 , 49.000000000)
        tdSql.checkData(1 , 2 , 2401.000000000)
        tdSql.checkData(1 , 3 , 5764801.000000000)

        tdSql.checkData(4 , 0 , 0)
        tdSql.checkData(4 , 1 , 0.000000000)
        tdSql.checkData(4 , 2 , 0.000000000)
        tdSql.checkData(4 , 3 , 0.000000000)

        # # used for stable table

        tdSql.query(f"select pow(c1, 2) from {dbname}.stb1")
        tdSql.checkRows(25)

        # used for not exists table
        tdSql.error(f"select pow(c1, 2) from {dbname}.stbbb1")
        tdSql.error(f"select pow(c1, 2) from {dbname}.tbname")
        tdSql.error(f"select pow(c1, 2) from {dbname}.ct5")

        # mix with common col
        tdSql.query(f"select c1, pow(c1 ,2) from {dbname}.ct1")
        tdSql.checkData(0 , 0 ,8)
        tdSql.checkData(0 , 1 ,64.000000000)
        tdSql.checkData(4 , 0 ,0)
        tdSql.checkData(4 , 1 ,0.000000000)
        tdSql.query(f"select c1, pow(c1,2) from {dbname}.ct4")
        tdSql.checkData(0 , 0 , None)
        tdSql.checkData(0 , 1 ,None)
        tdSql.checkData(4 , 0 ,5)
        tdSql.checkData(4 , 1 ,25.000000000)
        tdSql.checkData(5 , 0 ,None)
        tdSql.checkData(5 , 1 ,None)

        # mix with common functions
        tdSql.query(f"select c1, pow(c1 ,2),pow(c1,2), log(pow(c1,2) ,2) from {dbname}.ct4 ")
        tdSql.checkData(0 , 0 ,None)
        tdSql.checkData(0 , 1 ,None)
        tdSql.checkData(0 , 2 ,None)
        tdSql.checkData(0 , 3 ,None)

        tdSql.checkData(3 , 0 , 6)
        tdSql.checkData(3 , 1 ,36.000000000)
        tdSql.checkData(3 , 2 ,36.000000000)
        tdSql.checkData(3 , 3 ,5.169925001)

        tdSql.query(f"select c1, pow(c1,1),c5, floor(c5 ) from {dbname}.stb1 ")

        # # mix with agg functions , not support
        tdSql.error(f"select c1, pow(c1 ,2),c5, count(c5) from {dbname}.stb1 ")
        tdSql.error(f"select c1, pow(c1 ,2),c5, count(c5) from {dbname}.ct1 ")
        tdSql.error(f"select pow(c1 ,2), count(c5) from {dbname}.stb1 ")
        tdSql.error(f"select pow(c1 ,2), count(c5) from {dbname}.ct1 ")
        tdSql.error(f"select c1, count(c5) from {dbname}.ct1 ")
        tdSql.error(f"select c1, count(c5) from {dbname}.stb1 ")

        # agg functions mix with agg functions

        tdSql.query(f"select max(c5), count(c5) from {dbname}.stb1")
        tdSql.query(f"select max(c5), count(c5) from {dbname}.ct1")

        # bug fix for count
        tdSql.query(f"select count(c1) from {dbname}.ct4 ")
        tdSql.checkData(0,0,9)
        tdSql.query(f"select count(*) from {dbname}.ct4 ")
        tdSql.checkData(0,0,12)
        tdSql.query(f"select count(c1) from {dbname}.stb1 ")
        tdSql.checkData(0,0,22)
        tdSql.query(f"select count(*) from {dbname}.stb1 ")
        tdSql.checkData(0,0,25)

        # # bug fix for compute
        tdSql.query(f"select c1, pow(c1 ,2) -0 ,pow(c1-4 ,2)-0 from {dbname}.ct4 ")
        tdSql.checkData(0, 0, None)
        tdSql.checkData(0, 1, None)
        tdSql.checkData(0, 2, None)
        tdSql.checkData(1, 0, 8)
        tdSql.checkData(1, 1, 64.000000000)
        tdSql.checkData(1, 2, 16.000000000)

        tdSql.query(f"select c1, pow(c1 ,2) -0 ,pow(c1-0.1 ,2)-0.1 from {dbname}.ct4")
        tdSql.checkData(0, 0, None)
        tdSql.checkData(0, 1, None)
        tdSql.checkData(0, 2, None)
        tdSql.checkData(1, 0, 8)
        tdSql.checkData(1, 1, 64.000000000)
        tdSql.checkData(1, 2, 62.310000000)

        tdSql.query(f"select c1, pow(c1, -10), c2, pow(c2, -10), c3, pow(c3, -10) from {dbname}.ct1")


    def check_big_number_pow(self, dbname="db"):

        tdSql.query(f"select c1, pow(c1, 100000000) from {dbname}.ct1")  # bigint to double data overflow
        tdSql.checkData(0, 1, None)
        tdSql.checkData(1, 1, None)
        tdSql.checkData(4, 1, 0.000000000)

        tdSql.query(f"select c1, pow(c1, 10000000000000) from {dbname}.ct1")  # bigint to double data overflow
        tdSql.checkData(0, 1, None)
        tdSql.checkData(1, 1, None)
        tdSql.checkData(4, 1, 0.000000000)

        tdSql.query(f"select c1, pow(c1, 10000000000000000000000000) from {dbname}.ct1")  # bigint to double data overflow
        tdSql.query(f"select c1, pow(c1, 10000000000000000000000000.0) from {dbname}.ct1") # 10000000000000000000000000.0 is a double value
        tdSql.checkData(0, 1, None)
        tdSql.checkData(1, 1, None)
        tdSql.checkData(4, 1, 0.000000000)

        tdSql.query(f"select c1, pow(c1, 10000000000000000000000000000000000) from {dbname}.ct1")  # bigint to double data overflow
        tdSql.query(f"select c1, pow(c1, 10000000000000000000000000000000000.0) from {dbname}.ct1") # 10000000000000000000000000.0 is a double value
        tdSql.checkData(0, 1, None)
        tdSql.checkData(1, 1, None)
        tdSql.checkData(4, 1, 0.000000000)

        tdSql.query(f"select c1, pow(c1, 10000000000000000000000000000000000000000) from {dbname}.ct1")  # bigint to double data overflow
        tdSql.query(f"select c1, pow(c1, 10000000000000000000000000000000000000000.0) from {dbname}.ct1") # 10000000000000000000000000.0 is a double value
        tdSql.checkData(0, 1, None)
        tdSql.checkData(1, 1, None)
        tdSql.checkData(4, 1, 0.000000000)

        tdSql.query(f"select c1, pow(c1, 10000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000) from {dbname}.ct1")  # bigint to double data overflow


    def pow_base_test_pow(self, dbname="db"):

        # base is an regular number ,int or double
        tdSql.query(f"select c1, pow(c1, 2) from {dbname}.ct1")
        tdSql.checkData(0, 1,64.000000000)
        tdSql.query(f"select c1, pow(c1, 2.0) from {dbname}.ct1")
        tdSql.checkData(0, 1, 64.000000000)

        tdSql.query(f"select c1, pow(1, 2.0) from {dbname}.ct1")
        tdSql.checkData(0, 1, 1.000000000)
        tdSql.checkRows(13)

        # # bug for compute in functions
        # tdSql.query(f"select c1, abs(1/0) from {dbname}.ct1")
        # tdSql.checkData(0, 0, 8)
        # tdSql.checkData(0, 1, 1)

        tdSql.query(f"select c1, pow(1, 2.0) from {dbname}.ct1")
        tdSql.checkData(0, 1, 1.000000000)
        tdSql.checkRows(13)

        # two cols start pow(x,y)
        tdSql.query(f"select c1,c2, pow(c1,c2) from {dbname}.ct1")
        tdSql.checkData(0, 2, None)
        tdSql.checkData(1, 2, None)
        tdSql.checkData(4, 2, 1.000000000)

        tdSql.query(f"select c1,c2, pow(c2,c1) from {dbname}.ct1")
        tdSql.checkData(0, 2, 3897131646727578700481513520437089271808.000000000)
        tdSql.checkData(1, 2, 17217033054561120738612297152331776.000000000)
        tdSql.checkData(4, 2, 1.000000000)

        tdSql.query(f"select c1, pow(2.0 , c1) from {dbname}.ct1")
        tdSql.checkData(0, 1, 256.000000000)
        tdSql.checkData(1, 1, 128.000000000)
        tdSql.checkData(4, 1, 1.000000000)

        tdSql.query(f"select c1, pow(2.0 , c1) from {dbname}.ct1")
        tdSql.checkData(0, 1, 256.000000000)
        tdSql.checkData(1, 1, 128.000000000)
        tdSql.checkData(4, 1, 1.000000000)


    def abs_func_filter_pow(self, dbname="db"):
        tdSql.query(f"select c1, abs(c1) -0 ,ceil(c1-0.1)-0 ,floor(c1+0.1)-0.1 ,ceil(pow(c1,2)-0.5) from {dbname}.ct4 where c1>5 ")
        tdSql.checkRows(3)
        tdSql.checkData(0,0,8)
        tdSql.checkData(0,1,8.000000000)
        tdSql.checkData(0,2,8.000000000)
        tdSql.checkData(0,3,7.900000000)
        tdSql.checkData(0,4,64.000000000)

        tdSql.query(f"select c1, abs(c1) -0 ,ceil(c1-0.1)-0 ,floor(c1+0.1)-0.1 ,ceil(pow(c1,2)-0.5) from {dbname}.ct4 where c1=5 ")
        tdSql.checkRows(1)
        tdSql.checkData(0,0,5)
        tdSql.checkData(0,1,5.000000000)
        tdSql.checkData(0,2,5.000000000)
        tdSql.checkData(0,3,4.900000000)
        tdSql.checkData(0,4,25.000000000)

        tdSql.query(f"select c1, abs(c1) -0 ,ceil(c1-0.1)-0 ,floor(c1+0.1)-0.1 ,ceil(pow(c1,2)-0.5) from {dbname}.ct4 where c1=5 ")
        tdSql.checkRows(1)
        tdSql.checkData(0,0,5)
        tdSql.checkData(0,1,5.000000000)
        tdSql.checkData(0,2,5.000000000)
        tdSql.checkData(0,3,4.900000000)
        tdSql.checkData(0,4,25.000000000)

        tdSql.query(f"select c1,c2 , abs(c1) -0 ,ceil(c1-0.1)-0 ,floor(c1+0.1)-0.1 ,ceil(pow(c1,2)-0.5) from {dbname}.ct4 where c1<pow(c1,2) limit 1 ")
        tdSql.checkRows(1)
        tdSql.checkData(0,0,8)
        tdSql.checkData(0,1,88888)
        tdSql.checkData(0,2,8.000000000)
        tdSql.checkData(0,3,8.000000000)
        tdSql.checkData(0,4,7.900000000)
        tdSql.checkData(0,5,64.000000000)


    def check_boundary_values_pow(self, dbname="bound_test"):

        tdSql.execute(f"drop database if exists {dbname}")
        tdSql.execute(f"create database if not exists {dbname}")
        time.sleep(3)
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
        self.check_result_auto_pow(2, f"select c1,  c3 , c4, c5 from {dbname}.sub1_bound ", f"select pow(c1,2), pow(c3,2), pow(c4,2), pow(c5,2) from {dbname}.sub1_bound")
        self.check_result_auto_pow(3, f"select c1, c3 , c4, c5  from {dbname}.sub1_bound ", f"select pow(c1,3), pow(c3,3), pow(c4,3), pow(c5,3) from {dbname}.sub1_bound")

        self.check_result_auto_pow(2, f"select c1, c3 , c3, c2 ,c1 from {dbname}.sub1_bound ", f"select pow(c1,2), pow(c3,2), pow(c3,2), pow(c2,2) ,pow(c1,2) from {dbname}.sub1_bound")

        self.check_result_auto_pow(2, f"select abs(abs(abs(abs(abs(abs(abs(abs(abs(c1)))))))))  nest_col_func from {dbname}.sub1_bound" , f"select pow(abs(c1) ,2) from {dbname}.sub1_bound" )

        # check basic elem for table per row
        tdSql.query(f"select pow(abs(c1),2) ,pow(abs(c2),2) , pow(abs(c3),2) , pow(abs(c4),2), pow(abs(c5),2), pow(abs(c6),2) from {dbname}.sub1_bound ")
        tdSql.checkData(0,0,math.pow(2147483647,2))
        tdSql.checkData(0,1,math.pow(9223372036854775807 ,2))
        tdSql.checkData(0,2,math.pow(32767,2))
        tdSql.checkData(0,3,math.pow(127 ,2))
        tdSql.checkData(0,4,math.pow(339999995214436424907732413799364296704.00000,2))
        tdSql.checkData(1,0,math.pow(2147483647 ,2))
        tdSql.checkData(1,1,math.pow(9223372036854775807 ,2))
        tdSql.checkData(1,2,math.pow(32767 ,2))
        tdSql.checkData(1,3,math.pow(127,2))
        tdSql.checkData(1,4,math.pow(339999995214436424907732413799364296704.00000 ,2))
        tdSql.checkData(3,0,math.pow(2147483646,2))
        tdSql.checkData(3,1,math.pow(9223372036854775806,2))
        tdSql.checkData(3,2,math.pow(32766,2))
        tdSql.checkData(3,3,math.pow(126 ,2))
        tdSql.checkData(3,4,math.pow(339999995214436424907732413799364296704.00000,2))

        # check  + - * / in functions
        tdSql.query(f"select pow(abs(c1+1) ,2) ,pow(abs(c2),2) , pow(abs(c3*1),2) , pow(abs(c4/2),2), pow(abs(c5) ,2)/2, pow(abs(c6) ,2) from {dbname}.sub1_bound ")
        tdSql.checkData(0,0,math.pow(2147483648.000000000,2))
        tdSql.checkData(0,1,math.pow(9223372036854775807,2))
        tdSql.checkData(0,2,math.pow(32767.000000000,2))
        tdSql.checkData(0,3,math.pow(63.500000000,2))
        tdSql.checkData(0,5,None)


    def support_super_table_test_pow(self, dbname="db"):
        self.check_result_auto_pow(2, f"select c5 from {dbname}.stb1 order by ts " , f"select pow(c5,2) from {dbname}.stb1 order by ts" )
        self.check_result_auto_pow(2, f"select c5 from {dbname}.stb1 order by tbname " , f"select pow(c5,2) from {dbname}.stb1 order by tbname" )
        self.check_result_auto_pow(2, f"select c5 from {dbname}.stb1 where c1 > 0 order by tbname  " , f"select pow(c5,2) from {dbname}.stb1 where c1 > 0 order by tbname" )
        self.check_result_auto_pow(2, f"select c5 from {dbname}.stb1 where c1 > 0 order by tbname  " , f"select pow(c5,2) from {dbname}.stb1 where c1 > 0 order by tbname" )

        self.check_result_auto_pow(2, f"select t1,c5 from {dbname}.stb1 order by ts " , f"select pow(t1,2), pow(c5,2) from {dbname}.stb1 order by ts" )
        self.check_result_auto_pow(2, f"select t1,c5 from {dbname}.stb1 order by tbname " , f"select pow(t1,2) ,pow(c5,2) from {dbname}.stb1 order by tbname" )
        self.check_result_auto_pow(2, f"select t1,c5 from {dbname}.stb1 where c1 > 0 order by tbname  " , f"select pow(t1,2) ,pow(c5,2) from {dbname}.stb1 where c1 > 0 order by tbname" )
        self.check_result_auto_pow(2, f"select t1,c5 from {dbname}.stb1 where c1 > 0 order by tbname  " , f"select pow(t1,2) , pow(c5,2) from {dbname}.stb1 where c1 > 0 order by tbname" )


    def test_pow(self):
        """ Fun: pow()

        1. Support types
        2. Basic query
        3. Big number query
        4. Boundary query
        5. Filter query
        6. Super/child/normal table query
        7. Query with partition by
        8. Nest query
        9. Mix with other functions
        10. Input invalid parameter

        Since: v3.0.0.0

        Labels: common,ci,integration,functional

        Jira: None

        History:
            - 2025-10-13 Alex Duan Migrated from uncatalog/system-test/2-query/test_pow.py
            - 2026-11-20 Alex Merged into test_fun_sca_math_pow.py so the methods share one taosd deployment (CI deploys once per test class)
        """
        tdSql.prepare()

        tdLog.printNoPrefix("==========step1:create table ==============")

        self.prepare_datas_pow()

        tdLog.printNoPrefix("==========step2:test errors ==============")

        self.check_errors_pow()

        tdLog.printNoPrefix("==========step3:support types ============")

        self.support_types_pow()

        tdLog.printNoPrefix("==========step4: pow basic query ============")

        self.basic_pow_function()

        tdLog.printNoPrefix("==========step5: big number pow query ============")

        self.check_big_number_pow()

        tdLog.printNoPrefix("==========step6: base  number for pow query ============")

        self.pow_base_test_pow()

        tdLog.printNoPrefix("==========step7: pow boundary query ============")

        self.check_boundary_values_pow()

        tdLog.printNoPrefix("==========step8: pow filter query ============")

        self.abs_func_filter_pow()

        tdLog.printNoPrefix("==========step9: check pow result of  stable query ============")

        self.support_super_table_test_pow()

        # tdSql.init(conn.cursor())

    def prepare_datas_sqrt(self, dbname="db"):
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
        tdSql.execute(f"insert into {dbname}.ct1 values (now()-45s, 0, 0, 0, 0, 0, 0, 0, 'binary0', 'nchar0', now()+8a )")
        tdSql.execute(f"insert into {dbname}.ct1 values (now()+10s, 9, -99999, -999, -99, -9.99, -99.99, 1, 'binary9', 'nchar9', now()+9a )")
        tdSql.execute(f"insert into {dbname}.ct1 values (now()+15s, 9, -99999, -999, -99, -9.99, NULL, 1, 'binary9', 'nchar9', now()+9a )")
        tdSql.execute(f"insert into {dbname}.ct1 values (now()+20s, 9, -99999, -999, NULL, -9.99, -99.99, 1, 'binary9', 'nchar9', now()+9a )")

        tdSql.execute(f"insert into {dbname}.ct4 values (now()-810d, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL ) ")
        tdSql.execute(f"insert into {dbname}.ct4 values (now()-400d, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL ) ")
        tdSql.execute(f"insert into {dbname}.ct4 values (now()+90d, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL  ) ")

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


    def check_result_auto_sqrt(self ,origin_query , pow_query):

        pow_result = tdSql.getResult(pow_query)
        origin_result = tdSql.getResult(origin_query)

        auto_result =[]

        for row in origin_result:
            row_check = []
            for elem in row:
                if elem == None:
                    elem = None
                elif elem < 0:
                    elem = None
                else:
                    elem = math.sqrt(elem)
                row_check.append(elem)
            auto_result.append(row_check)

        tdSql.query(pow_query)
        for row_index , row in enumerate(pow_result):
            for col_index , elem in enumerate(row):
                tdSql.checkData(row_index ,col_index ,auto_result[row_index][col_index])


    def check_errors_sqrt(self, dbname="db"):
        error_sql_lists = [
            f"select sqrt from {dbname}.t1",
            # f"select sqrt(-+--+c1 ) from {dbname}.t1",
            # f"select +-sqrt(c1) from {dbname}.t1",
            # f"select ++-sqrt(c1) from {dbname}.t1",
            # f"select ++--sqrt(c1) from {dbname}.t1",
            # f"select - -sqrt(c1)*0 from {dbname}.t1",
            # f"select sqrt(tbname+1) from {dbname}.t1 ",
            f"select sqrt(123--123)==1 from {dbname}.t1",
            f"select sqrt(c1) as 'd1' from {dbname}.t1",
            f"select sqrt(c1 ,c2) from {dbname}.t1",
            f"select sqrt(c1 ,NULL ) from {dbname}.t1",
            f"select sqrt(,) from {dbname}.t1;",
            f"select sqrt(sqrt(c1) ab from {dbname}.t1)",
            f"select sqrt(c1 ) as int from {dbname}.t1",
            f"select sqrt from {dbname}.stb1",
            # f"select sqrt(-+--+c1) from {dbname}.stb1",
            # f"select +-sqrt(c1) from {dbname}.stb1",
            # f"select ++-sqrt(c1) from {dbname}.stb1",
            # f"select ++--sqrt(c1) from {dbname}.stb1",
            # f"select - -sqrt(c1)*0 from {dbname}.stb1",
            # f"select sqrt(tbname+1) from {dbname}.stb1 ",
            f"select sqrt(123--123)==1 from {dbname}.stb1",
            f"select sqrt(c1) as 'd1' from {dbname}.stb1",
            f"select sqrt(c1 ,c2 ) from {dbname}.stb1",
            f"select sqrt(c1 ,NULL) from {dbname}.stb1",
            f"select sqrt(,) from {dbname}.stb1;",
            f"select sqrt(sqrt(c1) ab from {dbname}.stb1)",
            f"select sqrt(c1) as int from {dbname}.stb1"
        ]
        for error_sql in error_sql_lists:
            tdSql.error(error_sql)


    def support_types_sqrt(self, dbname="db"):
        type_error_sql_lists = [
            f"select sqrt(ts) from {dbname}.t1" ,
            f"select sqrt(c7) from {dbname}.t1",
            f"select sqrt(c8) from {dbname}.t1",
            f"select sqrt(c9) from {dbname}.t1",
            f"select sqrt(ts) from {dbname}.ct1" ,
            f"select sqrt(c7) from {dbname}.ct1",
            f"select sqrt(c8) from {dbname}.ct1",
            f"select sqrt(c9) from {dbname}.ct1",
            f"select sqrt(ts) from {dbname}.ct3" ,
            f"select sqrt(c7) from {dbname}.ct3",
            f"select sqrt(c8) from {dbname}.ct3",
            f"select sqrt(c9) from {dbname}.ct3",
            f"select sqrt(ts) from {dbname}.ct4" ,
            f"select sqrt(c7) from {dbname}.ct4",
            f"select sqrt(c8) from {dbname}.ct4",
            f"select sqrt(c9) from {dbname}.ct4",
            f"select sqrt(ts) from {dbname}.stb1" ,
            f"select sqrt(c7) from {dbname}.stb1",
            f"select sqrt(c8) from {dbname}.stb1",
            f"select sqrt(c9) from {dbname}.stb1" ,

            f"select sqrt(ts) from {dbname}.stbbb1" ,
            f"select sqrt(c7) from {dbname}.stbbb1",

            f"select sqrt(ts) from {dbname}.tbname",
            f"select sqrt(c9) from {dbname}.tbname"

        ]

        for type_sql in type_error_sql_lists:
            tdSql.error(type_sql)

        type_sql_lists = [
            f"select sqrt(c1) from {dbname}.t1",
            f"select sqrt(c2) from {dbname}.t1",
            f"select sqrt(c3) from {dbname}.t1",
            f"select sqrt(c4) from {dbname}.t1",
            f"select sqrt(c5) from {dbname}.t1",
            f"select sqrt(c6) from {dbname}.t1",

            f"select sqrt(c1) from {dbname}.ct1",
            f"select sqrt(c2) from {dbname}.ct1",
            f"select sqrt(c3) from {dbname}.ct1",
            f"select sqrt(c4) from {dbname}.ct1",
            f"select sqrt(c5) from {dbname}.ct1",
            f"select sqrt(c6) from {dbname}.ct1",

            f"select sqrt(c1) from {dbname}.ct3",
            f"select sqrt(c2) from {dbname}.ct3",
            f"select sqrt(c3) from {dbname}.ct3",
            f"select sqrt(c4) from {dbname}.ct3",
            f"select sqrt(c5) from {dbname}.ct3",
            f"select sqrt(c6) from {dbname}.ct3",

            f"select sqrt(c1) from {dbname}.stb1",
            f"select sqrt(c2) from {dbname}.stb1",
            f"select sqrt(c3) from {dbname}.stb1",
            f"select sqrt(c4) from {dbname}.stb1",
            f"select sqrt(c5) from {dbname}.stb1",
            f"select sqrt(c6) from {dbname}.stb1",

            f"select sqrt(c6) as alisb from {dbname}.stb1",
            f"select sqrt(c6) alisb from {dbname}.stb1",
        ]

        for type_sql in type_sql_lists:
            tdSql.query(type_sql)


    def basic_sqrt_function(self, dbname="db"):

        # basic query
        tdSql.query(f"select c1 from {dbname}.ct3")
        tdSql.checkRows(0)
        tdSql.query(f"select c1 from {dbname}.t1")
        tdSql.checkRows(12)
        tdSql.query(f"select c1 from {dbname}.stb1")
        tdSql.checkRows(25)

        # used for empty table  , ct3 is empty
        tdSql.query(f"select sqrt(c1) from {dbname}.ct3")
        tdSql.checkRows(0)
        tdSql.query(f"select sqrt(c2) from {dbname}.ct3")
        tdSql.checkRows(0)
        tdSql.query(f"select sqrt(c3) from {dbname}.ct3")
        tdSql.checkRows(0)
        tdSql.query(f"select sqrt(c4) from {dbname}.ct3")
        tdSql.checkRows(0)
        tdSql.query(f"select sqrt(c5) from {dbname}.ct3")
        tdSql.checkRows(0)
        tdSql.query(f"select sqrt(c6) from {dbname}.ct3")
        tdSql.checkRows(0)

        # # used for regular table
        tdSql.query(f"select sqrt(c1) from {dbname}.t1")
        tdSql.checkData(0, 0, None)
        tdSql.checkData(1 , 0, 1.000000000)
        tdSql.checkData(3 , 0, 1.732050808)
        tdSql.checkData(5 , 0, None)

        tdSql.query(f"select c1, c2, c3 , c4, c5 from {dbname}.t1")
        tdSql.checkData(1, 4, 1.11000)
        tdSql.checkData(3, 3, 33)
        tdSql.checkData(5, 4, None)

        tdSql.query(f"select ts,c1, c2, c3 , c4, c5 from {dbname}.t1")
        tdSql.checkData(1, 5, 1.11000)
        tdSql.checkData(3, 4, 33)
        tdSql.checkData(5, 5, None)

        self.check_result_auto_sqrt( f"select abs(c1), abs(c2), abs(c3) , abs(c4), abs(c5) from {dbname}.t1", f"select sqrt(abs(c1)), sqrt(abs(c2)) ,sqrt(abs(c3)), sqrt(abs(c4)), sqrt(abs(c5)) from {dbname}.t1")

        # used for sub table
        tdSql.query(f"select c2 ,sqrt(c2) from {dbname}.ct1")
        tdSql.checkData(0, 1, 298.140906284)
        tdSql.checkData(1 , 1, 278.885281074)
        tdSql.checkData(3 , 1, 235.701081881)
        tdSql.checkData(4 , 1, 0.000000000)

        tdSql.query(f"select c1, c5 ,sqrt(c5) from {dbname}.ct4")
        tdSql.checkData(0 , 2, None)
        tdSql.checkData(1 , 2, 2.979932904)
        tdSql.checkData(2 , 2, 2.787471970)
        tdSql.checkData(3 , 2, 2.580697551)
        tdSql.checkData(5 , 2, None)

        self.check_result_auto_sqrt( f"select c1, c2, c3 , c4, c5 from {dbname}.ct1", f"select sqrt(c1), sqrt(c2) ,sqrt(c3), sqrt(c4), sqrt(c5) from {dbname}.ct1")

        # nest query for sqrt functions
        tdSql.query(f"select c4  , sqrt(c4) ,sqrt(sqrt(c4)) , sqrt(sqrt(sqrt(c4))) from {dbname}.ct1;")
        tdSql.checkData(0 , 0 , 88)
        tdSql.checkData(0 , 1 , 9.380831520)
        tdSql.checkData(0 , 2 , 3.062814314)
        tdSql.checkData(0 , 3 , 1.750089802)

        tdSql.checkData(1 , 0 , 77)
        tdSql.checkData(1 , 1 , 8.774964387)
        tdSql.checkData(1 , 2 , 2.962256638)
        tdSql.checkData(1 , 3 , 1.721120750)

        tdSql.checkData(11 , 0 , -99)
        tdSql.checkData(11 , 1 , None)
        tdSql.checkData(11 , 2 , None)
        tdSql.checkData(11 , 3 , None)

        # used for stable table

        tdSql.query(f"select sqrt(c1) from {dbname}.stb1")
        tdSql.checkRows(25)

        # used for not exists table
        tdSql.error(f"select sqrt(c1) from {dbname}.stbbb1")
        tdSql.error(f"select sqrt(c1) from {dbname}.tbname")
        tdSql.error(f"select sqrt(c1) from {dbname}.ct5")

        # mix with common col
        tdSql.query(f"select c1, sqrt(c1) from {dbname}.ct1")
        tdSql.checkData(0 , 0 ,8)
        tdSql.checkData(0 , 1 ,2.828427125)
        tdSql.checkData(4 , 0 ,0)
        tdSql.checkData(4 , 1 ,0.000000000)
        tdSql.query(f"select c2, sqrt(c2) from {dbname}.ct4")
        tdSql.checkData(0 , 0 , None)
        tdSql.checkData(0 , 1 ,None)
        tdSql.checkData(4 , 0 ,55555)
        tdSql.checkData(4 , 1 ,235.701081881)
        tdSql.checkData(5 , 0 ,None)
        tdSql.checkData(5 , 1 ,None)

        # mix with common functions
        tdSql.query(f"select c1, sqrt(c1),sqrt(c1), sqrt(sqrt(c1)) from {dbname}.ct4 ")
        tdSql.checkData(0 , 0 ,None)
        tdSql.checkData(0 , 1 ,None)
        tdSql.checkData(0 , 2 ,None)
        tdSql.checkData(0 , 3 ,None)

        tdSql.checkData(3 , 0 , 6)
        tdSql.checkData(3 , 1 ,2.449489743)
        tdSql.checkData(3 , 2 ,2.449489743)
        tdSql.checkData(3 , 3 ,1.565084580)

        tdSql.query(f"select c1, sqrt(c1),c5, floor(c5) from {dbname}.stb1 ")

        # # mix with agg functions , not support
        tdSql.error(f"select c1, sqrt(c1),c5, count(c5) from {dbname}.stb1 ")
        tdSql.error(f"select c1, sqrt(c1),c5, count(c5) from {dbname}.ct1 ")
        tdSql.error(f"select sqrt(c1), count(c5) from {dbname}.stb1 ")
        tdSql.error(f"select sqrt(c1), count(c5) from {dbname}.ct1 ")
        tdSql.error(f"select c1, count(c5) from {dbname}.ct1 ")
        tdSql.error(f"select c1, count(c5) from {dbname}.stb1 ")

        # agg functions mix with agg functions

        tdSql.query(f"select max(c5), count(c5) from {dbname}.stb1")
        tdSql.query(f"select max(c5), count(c5) from {dbname}.ct1")

        # bug fix for count
        tdSql.query(f"select count(c1) from {dbname}.ct4 ")
        tdSql.checkData(0,0,9)
        tdSql.query(f"select count(*) from {dbname}.ct4 ")
        tdSql.checkData(0,0,12)
        tdSql.query(f"select count(c1) from {dbname}.stb1 ")
        tdSql.checkData(0,0,22)
        tdSql.query(f"select count(*) from {dbname}.stb1 ")
        tdSql.checkData(0,0,25)

        # # bug fix for compute
        tdSql.query(f"select c1, sqrt(c1) -0 ,sqrt(c1-4)-0 from {dbname}.ct4 ")
        tdSql.checkData(0, 0, None)
        tdSql.checkData(0, 1, None)
        tdSql.checkData(0, 2, None)
        tdSql.checkData(1, 0, 8)
        tdSql.checkData(1, 1, 2.828427125)
        tdSql.checkData(1, 2, 2.000000000)

        tdSql.query(f"select c1, sqrt(c1) -0 ,sqrt(c1-0.1)-0.1 from {dbname}.ct4")
        tdSql.checkData(0, 0, None)
        tdSql.checkData(0, 1, None)
        tdSql.checkData(0, 2, None)
        tdSql.checkData(1, 0, 8)
        tdSql.checkData(1, 1, 2.828427125)
        tdSql.checkData(1, 2, 2.710693865)

        tdSql.query(f"select c1, sqrt(c1), c2, sqrt(c2), c3, sqrt(c3) from {dbname}.ct1")


    def check_big_number_sqrt(self, dbname="db"):

        tdSql.query(f"select c1, sqrt(100000000) from {dbname}.ct1")  # bigint to double data overflow
        tdSql.checkData(4, 1, 10000.000000000)

        tdSql.query(f"select c1, sqrt(10000000000000) from {dbname}.ct1")  # bigint to double data overflow
        tdSql.checkData(4, 1, 3162277.660168380)

        tdSql.query(f"select c1, sqrt(c1) + sqrt(10000000000000000000000000) from {dbname}.ct1")  # bigint to double data overflow
        tdSql.query(f"select c1, sqrt(c1) + sqrt(10000000000000000000000000.0) from {dbname}.ct1") # 10000000000000000000000000.0 is a double value
        tdSql.checkData(1, 1, 3162277660171.025390625)

        tdSql.query(f"select c1, sqrt(10000000000000000000000000000000000) from {dbname}.ct1")  # bigint to double data overflow
        tdSql.query(f"select c1, sqrt(10000000000000000000000000000000000.0) from {dbname}.ct1") # 10000000000000000000000000.0 is a double value
        tdSql.checkData(4, 1, 100000000000000000.000000000)

        tdSql.query(f"select c1, sqrt(10000000000000000000000000000000000000000) from {dbname}.ct1")  # bigint to double data overflow
        tdSql.query(f"select c1, sqrt(10000000000000000000000000000000000000000.0) from {dbname}.ct1") # 10000000000000000000000000.0 is a double value

        tdSql.checkData(4, 1, 100000000000000000000.000000000)

        tdSql.query(f"select c1, sqrt(10000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000) from {dbname}.ct1")  # bigint to double data overflow


    def pow_base_test_sqrt(self, dbname="db"):

        # base is an regular number ,int or double
        tdSql.query(f"select c1, sqrt(c1) from {dbname}.ct1")
        tdSql.checkData(0, 1,2.828427125)
        tdSql.checkRows(13)

        # # bug for compute in functions
        # tdSql.query(f"select c1, abs(1/0) from {dbname}.ct1")
        # tdSql.checkData(0, 0, 8)
        # tdSql.checkData(0, 1, 1)

        tdSql.query(f"select c1, sqrt(1) from {dbname}.ct1")
        tdSql.checkData(0, 1, 1.000000000)
        tdSql.checkRows(13)

        # two cols start sqrt(x,y)
        tdSql.query(f"select c1,c2, sqrt(c2) from {dbname}.ct1")
        tdSql.checkData(0, 2, 298.140906284)
        tdSql.checkData(1, 2, 278.885281074)
        tdSql.checkData(4, 2, 0.000000000)


    def abs_func_filter_sqrt(self, dbname="db"):
        tdSql.query(f"select c1, abs(c1) -0 ,ceil(c1-0.1)-0 ,floor(c1+0.1)-0.1 ,ceil(sqrt(c1)-0.5) from {dbname}.ct4 where c1>5 ")
        tdSql.checkRows(3)
        tdSql.checkData(0,0,8)
        tdSql.checkData(0,1,8.000000000)
        tdSql.checkData(0,2,8.000000000)
        tdSql.checkData(0,3,7.900000000)
        tdSql.checkData(0,4,3.000000000)

        tdSql.query(f"select c1, abs(c1) -0 ,ceil(c1-0.1)-0 ,floor(c1+0.1)-0.1 ,ceil(sqrt(c1)-0.5) from {dbname}.ct4 where c1=5 ")
        tdSql.checkRows(1)
        tdSql.checkData(0,0,5)
        tdSql.checkData(0,1,5.000000000)
        tdSql.checkData(0,2,5.000000000)
        tdSql.checkData(0,3,4.900000000)
        tdSql.checkData(0,4,2.000000000)

        tdSql.query(f"select c1, abs(c1) -0 ,ceil(c1-0.1)-0 ,floor(c1+0.1)-0.1 ,ceil(sqrt(c1)-0.5) from {dbname}.ct4 where c1=5 ")
        tdSql.checkRows(1)
        tdSql.checkData(0,0,5)
        tdSql.checkData(0,1,5.000000000)
        tdSql.checkData(0,2,5.000000000)
        tdSql.checkData(0,3,4.900000000)
        tdSql.checkData(0,4,2.000000000)

        tdSql.query(f"select c1,c2 , abs(c1) -0 ,ceil(c1-0.1)-0 ,floor(c1+0.1)-0.1 ,ceil(sqrt(c1)-0.5) from {dbname}.ct4 where c1=sqrt(c1) limit 1 ")
        tdSql.checkRows(1)
        tdSql.checkData(0,0,1)
        tdSql.checkData(0,1,11111)
        tdSql.checkData(0,2,1.000000000)
        tdSql.checkData(0,3,1.000000000)
        tdSql.checkData(0,4,0.900000000)
        tdSql.checkData(0,5,1.000000000)


    def check_boundary_values_sqrt(self, dbname="bound_test"):

        tdSql.execute(f"drop database if exists {dbname}")
        tdSql.execute(f"create database if not exists {dbname}")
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
        self.check_result_auto_sqrt( f"select abs(c1), abs(c2), abs(c3) , abs(c4), abs(c5) from {dbname}.sub1_bound ", f"select sqrt(abs(c1)), sqrt(abs(c2)) ,sqrt(abs(c3)), sqrt(abs(c4)), sqrt(abs(c5)) from {dbname}.sub1_bound")

        self.check_result_auto_sqrt( f"select c1, c2, c3 , c3, c2 ,c1 from {dbname}.sub1_bound ", f"select sqrt(c1), sqrt(c2) ,sqrt(c3), sqrt(c3), sqrt(c2) ,sqrt(c1) from {dbname}.sub1_bound")

        self.check_result_auto_sqrt(f"select abs(abs(abs(abs(abs(abs(abs(abs(abs(c1)))))))))  nest_col_func from {dbname}.sub1_bound" , f"select sqrt(abs(c1)) from {dbname}.sub1_bound" )

        # check basic elem for table per row
        tdSql.query(f"select sqrt(abs(c1)) ,sqrt(abs(c2)) , sqrt(abs(c3)) , sqrt(abs(c4)), sqrt(abs(c5)), sqrt(abs(c6)) from {dbname}.sub1_bound ")
        tdSql.checkData(0,0,math.sqrt(2147483647))
        tdSql.checkData(0,1,math.sqrt(9223372036854775807))
        tdSql.checkData(0,2,math.sqrt(32767))
        tdSql.checkData(0,3,math.sqrt(127))
        tdSql.checkData(0,4,math.sqrt(339999995214436424907732413799364296704.00000))
        tdSql.checkData(1,0,math.sqrt(2147483647))
        tdSql.checkData(1,1,math.sqrt(9223372036854775807))
        tdSql.checkData(1,2,math.sqrt(32767))
        tdSql.checkData(1,3,math.sqrt(127))
        tdSql.checkData(1,4,math.sqrt(339999995214436424907732413799364296704.00000))
        tdSql.checkData(3,0,math.sqrt(2147483646))
        tdSql.checkData(3,1,math.sqrt(9223372036854775806))
        tdSql.checkData(3,2,math.sqrt(32766))
        tdSql.checkData(3,3,math.sqrt(126))
        tdSql.checkData(3,4,math.sqrt(339999995214436424907732413799364296704.00000))

        # check  + - * / in functions
        tdSql.query(f"select sqrt(abs(c1+1)) ,sqrt(abs(c2)) , sqrt(abs(c3*1)) , sqrt(abs(c4/2)), sqrt(abs(c5))/2, sqrt(abs(c6)) from {dbname}.sub1_bound ")
        tdSql.checkData(0,0,math.sqrt(2147483648.000000000))
        tdSql.checkData(0,1,math.sqrt(9223372036854775807))
        tdSql.checkData(0,2,math.sqrt(32767.000000000))
        tdSql.checkData(0,3,math.sqrt(63.500000000))


    def support_super_table_test_sqrt(self, dbname="db"):
        self.check_result_auto_sqrt( f"select c5 from {dbname}.stb1 order by ts " , f"select sqrt(c5) from {dbname}.stb1 order by ts" )
        self.check_result_auto_sqrt( f"select c5 from {dbname}.stb1 order by tbname " , f"select sqrt(c5) from {dbname}.stb1 order by tbname" )
        self.check_result_auto_sqrt( f"select c5 from {dbname}.stb1 where c1 > 0 order by tbname  " , f"select sqrt(c5) from {dbname}.stb1 where c1 > 0 order by tbname" )
        self.check_result_auto_sqrt( f"select c5 from {dbname}.stb1 where c1 > 0 order by tbname  " , f"select sqrt(c5) from {dbname}.stb1 where c1 > 0 order by tbname" )

        self.check_result_auto_sqrt( f"select t1,c5 from {dbname}.stb1 order by ts " , f"select sqrt(t1), sqrt(c5) from {dbname}.stb1 order by ts" )
        self.check_result_auto_sqrt( f"select t1,c5 from {dbname}.stb1 order by tbname " , f"select sqrt(t1) ,sqrt(c5) from {dbname}.stb1 order by tbname" )
        self.check_result_auto_sqrt( f"select t1,c5 from {dbname}.stb1 where c1 > 0 order by tbname  " , f"select sqrt(t1) ,sqrt(c5) from {dbname}.stb1 where c1 > 0 order by tbname" )
        self.check_result_auto_sqrt( f"select t1,c5 from {dbname}.stb1 where c1 > 0 order by tbname  " , f"select sqrt(t1) , sqrt(c5) from {dbname}.stb1 where c1 > 0 order by tbname" )
        pass


    def test_fun_sca_sqrt(self):
        """ Fun: sqrt()

        1. Support types
        2. Basic query
        3. Big number query
        4. Boundary query
        5. Filter query
        6. Stable table query
        7. Error query

        Since: v3.0.0.0

        Labels: common,ci,integration,functional

        Jira: None

        History:
            - 2025-9-23 Alex Duan Migrated from uncatalog/system-test/2-query/test_sqrt.py
            - 2026-11-20 Alex Merged into test_fun_sca_math_pow.py so the methods share one taosd deployment (CI deploys once per test class)
        """
        tdSql.prepare()

        tdLog.printNoPrefix("==========step1:create table ==============")

        self.prepare_datas_sqrt()

        tdLog.printNoPrefix("==========step2:test errors ==============")

        self.check_errors_sqrt()

        tdLog.printNoPrefix("==========step3:support types ============")

        self.support_types_sqrt()

        tdLog.printNoPrefix("==========step4: sqrt basic query ============")

        self.basic_sqrt_function()

        tdLog.printNoPrefix("==========step5: big number sqrt query ============")

        self.check_big_number_sqrt()

        tdLog.printNoPrefix("==========step6: base  number for sqrt query ============")

        self.pow_base_test_sqrt()

        tdLog.printNoPrefix("==========step7: sqrt boundary query ============")

        self.check_boundary_values_sqrt()

        tdLog.printNoPrefix("==========step8: sqrt filter query ============")

        self.abs_func_filter_sqrt()

        tdLog.printNoPrefix("==========step9: check sqrt result of  stable query ============")

        self.support_super_table_test_sqrt()


    def prepare_datas_log(self, dbname="db"):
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
        tdSql.execute(f"insert into {dbname}.ct1 values (now()-45s, 0, 0, 0, 0, 0, 0, 0, 'binary0', 'nchar0', now()+8a )")
        tdSql.execute(f"insert into {dbname}.ct1 values (now()+10s, 9, -99999, -999, -99, -9.99, -99.99, 1, 'binary9', 'nchar9', now()+9a )")
        tdSql.execute(f"insert into {dbname}.ct1 values (now()+15s, 9, -99999, -999, -99, -9.99, NULL, 1, 'binary9', 'nchar9', now()+9a )")
        tdSql.execute(f"insert into {dbname}.ct1 values (now()+20s, 9, -99999, -999, NULL, -9.99, -99.99, 1, 'binary9', 'nchar9', now()+9a )")

        tdSql.execute(f"insert into {dbname}.ct4 values (now()-810d, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL ) ")
        tdSql.execute(f"insert into {dbname}.ct4 values (now()-400d, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL ) ")
        tdSql.execute(f"insert into {dbname}.ct4 values (now()+90d, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL  ) ")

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


    def check_result_auto_log(self ,base , origin_query , log_query):

        log_result = tdSql.getResult(log_query)
        origin_result = tdSql.getResult(origin_query)

        auto_result =[]

        for row in origin_result:
            row_check = []
            for elem in row:
                if base ==1:
                    elem = None
                else:
                    if elem == None:
                        elem = None
                    elif elem ==1:
                        elem = 0.0
                    elif elem >0 and elem !=1 :
                        if  base==None :
                            elem = math.log(elem )
                        else:
                            print(base , elem)
                            elem = math.log(elem , base)
                    elif elem <=0:
                        elem = None
                row_check.append(elem)
            auto_result.append(row_check)

        tdSql.query(log_query)
        for row_index , row in enumerate(log_result):
            for col_index , elem in enumerate(row):
                tdSql.checkData(row_index , col_index ,auto_result[row_index][col_index])

               
    def check_errors_log(self, dbname="db"):
        error_sql_lists = [
            f"select log from {dbname}.t1",
            # f"select log(-+--+c1 ,2) from {dbname}.t1",
            # f"select +-log(c1,2) from {dbname}.t1",
            # f"select ++-log(c1,2) from {dbname}.t1",
            # f"select ++--log(c1,2) from {dbname}.t1",
            # f"select - -log(c1,2)*0 from {dbname}.t1",
            # f"select log(tbname+1,2) from {dbname}.t1 ",
            f"select log(123--123,2)==1 from {dbname}.t1",
            f"select log(c1,2) as 'd1' from {dbname}.t1",
            f"select log(c1 ,c2 ,2) from {dbname}.t1",
            f"select log(c1 ,NULL ,2) from {dbname}.t1",
            f"select log(, 2) from {dbname}.t1;",
            f"select log(log(c1, 2) ab from {dbname}.t1)",
            f"select log(c1 ,2 ) as int from {dbname}.t1",
            f"select log from {dbname}.stb1",
            # f"select log(-+--+c1) from {dbname}.stb1",
            # f"select +-log(c1) from {dbname}.stb1",
            # f"select ++-log(c1) from {dbname}.stb1",
            # f"select ++--log(c1) from {dbname}.stb1",
            # f"select - -log(c1)*0 from {dbname}.stb1",
            # f"select log(tbname+1) from {dbname}.stb1 ",
            f"select log(123--123 ,2)==1 from {dbname}.stb1",
            f"select log(c1 ,2) as 'd1' from {dbname}.stb1",
            f"select log(c1 ,c2 ,2 ) from {dbname}.stb1",
            f"select log(c1 ,NULL,2) from {dbname}.stb1",
            f"select log(,) from {dbname}.stb1;",
            f"select log(log(c1 , 2) ab from {dbname}.stb1)",
            f"select log(c1 , 2) as int from {dbname}.stb1"
        ]
        for error_sql in error_sql_lists:
            tdSql.error(error_sql)


    def support_types_log(self, dbname="db"):
        type_error_sql_lists = [
            f"select log(ts ,2 ) from {dbname}.t1" ,
            f"select log(c7,c2 ) from {dbname}.t1",
            f"select log(c8,c1 ) from {dbname}.t1",
            f"select log(c9,c2 ) from {dbname}.t1",
            f"select log(ts,c7 ) from {dbname}.ct1" ,
            f"select log(c7,c9 ) from {dbname}.ct1",
            f"select log(c8,c2 ) from {dbname}.ct1",
            f"select log(c9,c1 ) from {dbname}.ct1",
            f"select log(ts,2 ) from {dbname}.ct3" ,
            f"select log(c7,2 ) from {dbname}.ct3",
            f"select log(c8,2 ) from {dbname}.ct3",
            f"select log(c9,2 ) from {dbname}.ct3",
            f"select log(ts,2 ) from {dbname}.ct4" ,
            f"select log(c7,2 ) from {dbname}.ct4",
            f"select log(c8,2 ) from {dbname}.ct4",
            f"select log(c9,2 ) from {dbname}.ct4",
            f"select log(ts,2 ) from {dbname}.stb1" ,
            f"select log(c7,2 ) from {dbname}.stb1",
            f"select log(c8,2 ) from {dbname}.stb1",
            f"select log(c9,2 ) from {dbname}.stb1" ,

            f"select log(ts,2 ) from {dbname}.stbbb1" ,
            f"select log(c7,2 ) from {dbname}.stbbb1",

            f"select log(ts,2 ) from {dbname}.tbname",
            f"select log(c9,2 ) from {dbname}.tbname"

        ]

        for type_sql in type_error_sql_lists:
            tdSql.error(type_sql)

        type_sql_lists = [
            f"select log(c1,2 ) from {dbname}.t1",
            f"select log(c2,2 ) from {dbname}.t1",
            f"select log(c3,2 ) from {dbname}.t1",
            f"select log(c4,2 ) from {dbname}.t1",
            f"select log(c5,2 ) from {dbname}.t1",
            f"select log(c6,2 ) from {dbname}.t1",

            f"select log(c1,2 ) from {dbname}.ct1",
            f"select log(c2,2 ) from {dbname}.ct1",
            f"select log(c3,2 ) from {dbname}.ct1",
            f"select log(c4,2 ) from {dbname}.ct1",
            f"select log(c5,2 ) from {dbname}.ct1",
            f"select log(c6,2 ) from {dbname}.ct1",

            f"select log(c1,2 ) from {dbname}.ct3",
            f"select log(c2,2 ) from {dbname}.ct3",
            f"select log(c3,2 ) from {dbname}.ct3",
            f"select log(c4,2 ) from {dbname}.ct3",
            f"select log(c5,2 ) from {dbname}.ct3",
            f"select log(c6,2 ) from {dbname}.ct3",

            f"select log(c1,2 ) from {dbname}.stb1",
            f"select log(c2,2 ) from {dbname}.stb1",
            f"select log(c3,2 ) from {dbname}.stb1",
            f"select log(c4,2 ) from {dbname}.stb1",
            f"select log(c5,2 ) from {dbname}.stb1",
            f"select log(c6,2 ) from {dbname}.stb1",

            f"select log(c6,2) as alisb from {dbname}.stb1",
            f"select log(c6,2) alisb from {dbname}.stb1",
        ]

        for type_sql in type_sql_lists:
            tdSql.query(type_sql)


    def basic_log_function(self, dbname="db"):

        # basic query
        tdSql.query(f"select c1 from {dbname}.ct3")
        tdSql.checkRows(0)
        tdSql.query(f"select c1 from {dbname}.t1")
        tdSql.checkRows(12)
        tdSql.query(f"select c1 from {dbname}.stb1")
        tdSql.checkRows(25)

        # used for empty table  , ct3 is empty

        tdSql.query(f"select log(c1 ,2) from {dbname}.ct3")
        tdSql.checkRows(0)
        tdSql.query(f"select log(c2 ,2) from {dbname}.ct3")
        tdSql.checkRows(0)
        tdSql.query(f"select log(c3 ,2) from {dbname}.ct3")
        tdSql.checkRows(0)
        tdSql.query(f"select log(c4 ,2) from {dbname}.ct3")
        tdSql.checkRows(0)
        tdSql.query(f"select log(c5 ,2) from {dbname}.ct3")
        tdSql.checkRows(0)
        tdSql.query(f"select log(c6 ,2) from {dbname}.ct3")
        tdSql.checkRows(0)

        # log used for different param types

        tdSql.query(f"select log(c1,c2) from {dbname}.ct1;")
        tdSql.query(f"select log(c1,c2) from {dbname}.stb1 partition by tbname order by tbname;")

        tdSql.query(f"select log(c1,2) from {dbname}.ct1;")
        tdSql.query(f"select log(c1,2) from {dbname}.stb1 partition by tbname order by tbname;")

        tdSql.query(f"select log(2,c2) from {dbname}.ct1;")
        tdSql.query(f"select log(2,c2) from {dbname}.stb1 partition by tbname order by tbname;")

        tdSql.query(f"select log(2,1) from {dbname}.ct1;")
        tdSql.query(f"select log(2,2) from {dbname}.stb1 partition by tbname order by tbname;")

        tdSql.query(f"select log(2,floor(1)) from {dbname}.ct1;")
        tdSql.query(f"select log(2,floor(2)) from {dbname}.stb1 partition by tbname order by tbname;")

        tdSql.query(f"select log(abs(2),floor(1)) from {dbname}.ct1;")
        tdSql.query(f"select log(abs(2),floor(2)) from {dbname}.stb1 partition by tbname order by tbname;")

        tdSql.query(f"select log(abs(c2),c1) from {dbname}.ct1;")
        tdSql.query(f"select log(abs(c2),c1) from {dbname}.stb1 partition by tbname order by tbname;")

        tdSql.query(f"select log(c2,abs(c1)) from {dbname}.ct1;")
        tdSql.query(f"select log(c2,abs(c1)) from {dbname}.stb1 partition by tbname order by tbname;")

        tdSql.query(f"select log(abs(c2),2) from {dbname}.ct1;")
        tdSql.query(f"select log(abs(c2),2) from {dbname}.stb1 partition by tbname order by tbname;")

        # # used for regular table
        tdSql.query(f"select log(c1 ,2) from {dbname}.t1")
        tdSql.checkData(0, 0, None)
        tdSql.checkData(1 , 0, 0.000000000)
        tdSql.checkData(3 , 0, 1.584962501)
        tdSql.checkData(5 , 0, None)

        tdSql.query(f"select log(c1) from {dbname}.t1")
        tdSql.checkData(0, 0, None)
        tdSql.checkData(1 , 0, 0.000000000)
        tdSql.checkData(2 , 0, 0.693147181)
        tdSql.checkData(3 , 0, 1.098612289)
        tdSql.checkData(4 , 0, 1.386294361)

        self.check_result_auto_log( None , f"select c1, c2, c3 , c4, c5 from {dbname}.t1", f"select log(c1), log(c2) ,log(c3), log(c4), log(c5) from {dbname}.t1")
        self.check_result_auto_log( 2 ,  f"select c1, c2, c3 , c4, c5 from {dbname}.t1", f"select log(c1 ,2), log(c2 ,2) ,log(c3, 2), log(c4 ,2), log(c5 ,2) from {dbname}.t1")
        self.check_result_auto_log( 1, f"select c1, c2, c3 , c4, c5 from {dbname}.t1", f"select log(c1 ,1), log(c2 ,1) ,log(c3, 1), log(c4 ,1), log(c5 ,1) from {dbname}.t1")
        self.check_result_auto_log( 10 ,f"select c1, c2, c3 , c4, c5 from {dbname}.t1", f"select log(c1 ,10), log(c2 ,10) ,log(c3, 10), log(c4 ,10), log(c5 ,10) from {dbname}.t1")

        # used for sub table
        tdSql.query(f"select c1 ,log(c1 ,3) from {dbname}.ct1")
        tdSql.checkData(0, 1, 1.892789261)
        tdSql.checkData(1 , 1, 1.771243749)
        tdSql.checkData(3 , 1, 1.464973521)
        tdSql.checkData(4 , 1, None)

        # test bug fix for log(c1,c2)

        tdSql.query(f"select c1, c2 ,log(c1,c2) from {dbname}.ct1")
        tdSql.checkData(0 , 2, 0.182485070)
        tdSql.checkData(1 , 2, 0.172791608)
        tdSql.checkData(2 , 2, 0.161311499)
        tdSql.checkData(3 , 2, 0.147315235)
        tdSql.checkData(4 , 2, None)

        self.check_result_auto_log( None ,f"select c1, c2, c3 , c4, c5 from {dbname}.ct1", f"select log(c1), log(c2) ,log(c3), log(c4), log(c5) from {dbname}.ct1")
        self.check_result_auto_log( 2, f"select c1, c2, c3 , c4, c5 from {dbname}.ct1", f"select log(c1,2), log(c2,2) ,log(c3,2), log(c4,2), log(c5,2) from {dbname}.ct1")
        self.check_result_auto_log( 10 , f"select c1, c2, c3 , c4, c5 from {dbname}.ct1", f"select log(c1,10), log(c2,10) ,log(c3,10), log(c4,10), log(c5,10) from {dbname}.ct1")

        # nest query for log functions
        tdSql.query(f"select c1  , log(c1,3) ,log(log(c1,3),3) , log(log(log(c1,3),3),3) from {dbname}.ct1;")
        tdSql.checkData(0 , 0 , 8)
        tdSql.checkData(0 , 1 , 1.892789261)
        tdSql.checkData(0 , 2 , 0.580779541)
        tdSql.checkData(0 , 3 , -0.494609470)

        tdSql.checkData(1 , 0 , 7)
        tdSql.checkData(1 , 1 , 1.771243749)
        tdSql.checkData(1 , 2 , 0.520367366)
        tdSql.checkData(1 , 3 , -0.594586689)

        tdSql.checkData(4 , 0 , 0)
        tdSql.checkData(4 , 1 , None)
        tdSql.checkData(4 , 2 , None)
        tdSql.checkData(4 , 3 , None)

        # # used for stable table

        tdSql.query(f"select log(c1, 2) from {dbname}.stb1")
        tdSql.checkRows(25)

        # used for not exists table
        tdSql.error(f"select log(c1, 2) from {dbname}.stbbb1")
        tdSql.error(f"select log(c1, 2) from {dbname}tbname")
        tdSql.error(f"select log(c1, 2) from {dbname}.ct5")

        # mix with common col
        tdSql.query(f"select c1, log(c1 ,2) from {dbname}.ct1")
        tdSql.checkData(0 , 0 ,8)
        tdSql.checkData(0 , 1 ,3.000000000)
        tdSql.checkData(4 , 0 ,0)
        tdSql.checkData(4 , 1 ,None)
        tdSql.query(f"select c1, log(c1,2) from {dbname}.ct4")
        tdSql.checkData(0 , 0 , None)
        tdSql.checkData(0 , 1 ,None)
        tdSql.checkData(4 , 0 ,5)
        tdSql.checkData(4 , 1 ,2.321928095)
        tdSql.checkData(5 , 0 ,None)
        tdSql.checkData(5 , 1 ,None)
        tdSql.query(f"select c1, log(c1 ,2 ) from {dbname}.ct4 ")
        tdSql.checkData(0 , 0 ,None)
        tdSql.checkData(0 , 1 ,None)
        tdSql.checkData(4 , 0 ,5)
        tdSql.checkData(4 , 1 ,2.321928095)

        # mix with common functions
        tdSql.query(f"select c1, log(c1 ,2),c5, log(c5 ,2) from {dbname}.ct4 ")
        tdSql.checkData(0 , 0 ,None)
        tdSql.checkData(0 , 1 ,None)
        tdSql.checkData(0 , 2 ,None)
        tdSql.checkData(0 , 3 ,None)

        tdSql.checkData(3 , 0 , 6)
        tdSql.checkData(3 , 1 , 2.584962501)
        tdSql.checkData(3 , 2 ,6.66000)
        tdSql.checkData(3 , 3 ,2.735522144)

        tdSql.query(f"select c1, log(c1,1),c5, floor(c5 ) from {dbname}.stb1 ")

        # # mix with agg functions , not support
        tdSql.error(f"select c1, log(c1 ,2),c5, count(c5) from {dbname}.stb1 ")
        tdSql.error(f"select c1, log(c1 ,2),c5, count(c5) from {dbname}.ct1 ")
        tdSql.error(f"select log(c1 ,2), count(c5) from {dbname}.stb1 ")
        tdSql.error(f"select log(c1 ,2), count(c5) from {dbname}.ct1 ")
        tdSql.error(f"select c1, count(c5) from {dbname}.ct1 ")
        tdSql.error(f"select c1, count(c5) from {dbname}.stb1 ")

        # agg functions mix with agg functions

        tdSql.query(f"select max(c5), count(c5) from {dbname}.stb1")
        tdSql.query(f"select max(c5), count(c5) from {dbname}.ct1")

        # bug fix for count
        tdSql.query(f"select count(c1) from {dbname}.ct4 ")
        tdSql.checkData(0,0,9)
        tdSql.query(f"select count(*) from {dbname}.ct4 ")
        tdSql.checkData(0,0,12)
        tdSql.query(f"select count(c1) from {dbname}.stb1 ")
        tdSql.checkData(0,0,22)
        tdSql.query(f"select count(*) from {dbname}.stb1 ")
        tdSql.checkData(0,0,25)

        # # bug fix for compute
        tdSql.query(f"select c1, log(c1 ,2) -0 ,log(c1-4 ,2)-0 from {dbname}.ct4 ")
        tdSql.checkData(0, 0, None)
        tdSql.checkData(0, 1, None)
        tdSql.checkData(0, 2, None)
        tdSql.checkData(1, 0, 8)
        tdSql.checkData(1, 1, 3.000000000)
        tdSql.checkData(1, 2, 2.000000000)

        tdSql.query(f"select c1, log(c1 ,2) -0 ,log(c1-0.1 ,2)-0.1 from {dbname}.ct4")
        tdSql.checkData(0, 0, None)
        tdSql.checkData(0, 1, None)
        tdSql.checkData(0, 2, None)
        tdSql.checkData(1, 0, 8)
        tdSql.checkData(1, 1, 3.000000000)
        tdSql.checkData(1, 2, 2.881852653)

        tdSql.query(f"select c1, log(c1, -10), c2, log(c2, -10), c3, log(c3, -10) from {dbname}.ct1")


    def check_big_number_log(self, dbname="db"):

        tdSql.query(f"select c1, log(c1, 100000000) from {dbname}.ct1")  # bigint to double data overflow
        tdSql.checkData(0, 1, 0.112886248)
        tdSql.checkData(1, 1, 0.105637255)
        tdSql.checkData(4, 1, None)

        tdSql.query(f"select c1, log(c1, 10000000000000) from {dbname}.ct1")  # bigint to double data overflow
        tdSql.checkData(0, 1, 0.069468461)
        tdSql.checkData(1, 1, 0.065007542)
        tdSql.checkData(4, 1, None)

        tdSql.query(f"select c1, log(c1, 10000000000000000000000000) from {dbname}.ct1")  # bigint to double data overflow
        tdSql.query(f"select c1, log(c1, 10000000000000000000000000.0) from {dbname}.ct1") # 10000000000000000000000000.0 is a double value
        tdSql.checkData(0, 1, 0.036123599)
        tdSql.checkData(1, 1, 0.033803922)
        tdSql.checkData(4, 1, None)

        tdSql.query(f"select c1, log(c1, 10000000000000000000000000000000000) from {dbname}.ct1")  # bigint to double data overflow
        tdSql.query(f"select c1, log(c1, 10000000000000000000000000000000000.0) from {dbname}.ct1") # 10000000000000000000000000.0 is a double value
        tdSql.checkData(0, 1, 0.026561470)
        tdSql.checkData(1, 1, 0.024855825)
        tdSql.checkData(4, 1, None)

        tdSql.query(f"select c1, log(c1, 10000000000000000000000000000000000000000) from {dbname}.ct1")  # bigint to double data overflow
        tdSql.query(f"select c1, log(c1, 10000000000000000000000000000000000000000.0) from {dbname}.ct1") # 10000000000000000000000000.0 is a double value
        tdSql.checkData(0, 1, 0.022577250)
        tdSql.checkData(1, 1, 0.021127451)
        tdSql.checkData(4, 1, None)

        tdSql.query(f"select c1, log(c1, 10000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000) from {dbname}.ct1")  # bigint to double data overflow


    def log_base_test(self, dbname="db"):

        # base is an regular number ,int or double
        tdSql.query(f"select c1, log(c1, 2) from {dbname}.ct1")
        tdSql.checkData(0, 1,3.000000000)
        tdSql.query(f"select c1, log(c1, 2.0) from {dbname}.ct1")
        tdSql.checkData(0, 1, 3.000000000)

        tdSql.query(f"select c1, log(1, 2.0) from {dbname}.ct1")
        tdSql.checkData(0, 1, 0.000000000)
        tdSql.checkRows(13)

        # # bug for compute in functions
        # tdSql.query(f"select c1, abs(1/0) from {dbname}.ct1")
        # tdSql.checkData(0, 0, 8)
        # tdSql.checkData(0, 1, 1)

        tdSql.query(f"select c1, log(1, 2.0) from {dbname}.ct1")
        tdSql.checkData(0, 1, 0.000000000)
        tdSql.checkRows(13)

        # two cols start log(x,y)
        tdSql.query(f"select c1,c2, log(c1,c2) from {dbname}.ct1")
        tdSql.checkData(0, 2, 0.182485070)
        tdSql.checkData(1, 2, 0.172791608)
        tdSql.checkData(4, 2, None)

        tdSql.query(f"select c1,c2, log(c2,c1) from {dbname}.ct1")
        tdSql.checkData(0, 2, 5.479900349)
        tdSql.checkData(1, 2, 5.787318105)
        tdSql.checkData(4, 2, None)

        tdSql.query(f"select c1, log(2.0 , c1) from {dbname}.ct1")
        tdSql.checkData(0, 1, 0.333333333)
        tdSql.checkData(1, 1, 0.356207187)
        tdSql.checkData(4, 1, None)

        tdSql.query(f"select c1, log(2.0 , ceil(abs(c1))) from {dbname}.ct1")
        tdSql.checkData(0, 1, 0.333333333)
        tdSql.checkData(1, 1, 0.356207187)
        tdSql.checkData(4, 1, None)


    def abs_func_filter_log(self, dbname="db"):
        tdSql.query(f"select c1, abs(c1) -0 ,ceil(c1-0.1)-0 ,floor(c1+0.1)-0.1 ,ceil(log(c1,2)-0.5) from {dbname}.ct4 where c1>5 ")
        tdSql.checkRows(3)
        tdSql.checkData(0,0,8)
        tdSql.checkData(0,1,8.000000000)
        tdSql.checkData(0,2,8.000000000)
        tdSql.checkData(0,3,7.900000000)
        tdSql.checkData(0,4,3.000000000)

        tdSql.query(f"select c1, abs(c1) -0 ,ceil(c1-0.1)-0 ,floor(c1+0.1)-0.1 ,ceil(log(c1,2)-0.5) from {dbname}.ct4 where c1=5 ")
        tdSql.checkRows(1)
        tdSql.checkData(0,0,5)
        tdSql.checkData(0,1,5.000000000)
        tdSql.checkData(0,2,5.000000000)
        tdSql.checkData(0,3,4.900000000)
        tdSql.checkData(0,4,2.000000000)

        tdSql.query(f"select c1,c2 , abs(c1) -0 ,ceil(c1-0.1)-0 ,floor(c1+0.1)-0.1 ,ceil(log(c1,2)-0.5) from {dbname}.ct4 where c1>log(c1,2) limit 1 ")
        tdSql.checkRows(1)
        tdSql.checkData(0,0,8)
        tdSql.checkData(0,1,88888)
        tdSql.checkData(0,2,8.000000000)
        tdSql.checkData(0,3,8.000000000)
        tdSql.checkData(0,4,7.900000000)
        tdSql.checkData(0,5,3.000000000)


    def check_boundary_values_log(self, dbname="bound_test"):

        tdSql.execute(f"drop database if exists {dbname}")
        tdSql.execute(f"create database if not exists {dbname}")
        time.sleep(3)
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
        self.check_result_auto_log(None ,  f"select c1, c2, c3 , c4, c5 ,c6 from {dbname}.sub1_bound ", f"select log(c1), log(c2) ,log(c3), log(c4), log(c5) ,log(c6) from {dbname}.sub1_bound")
        self.check_result_auto_log( 2 ,  f"select c1, c2, c3 , c4, c5 ,c6 from {dbname}.sub1_bound ", f"select log(c1,2), log(c2,2) ,log(c3,2), log(c4,2), log(c5,2) ,log(c6,2) from {dbname}.sub1_bound")
        self.check_result_auto_log( 10 , f"select c1, c2, c3 , c4, c5 ,c6 from {dbname}.sub1_bound ", f"select log(c1,10), log(c2,10) ,log(c3,10), log(c4,10), log(c5,10) ,log(c6,10) from {dbname}.sub1_bound")

        self.check_result_auto_log( 2 , f"select c1, c2, c3 , c3, c2 ,c1 from {dbname}.sub1_bound ", f"select log(c1,2), log(c2,2) ,log(c3,2), log(c3,2), log(c2,2) ,log(c1,2) from {dbname}.sub1_bound")
        self.check_result_auto_log( None ,  f"select c1, c2, c3 , c3, c2 ,c1 from {dbname}.sub1_bound ", f"select log(c1), log(c2) ,log(c3), log(c3), log(c2) ,log(c1) from {dbname}.sub1_bound")

        self.check_result_auto_log(2 , f"select abs(abs(abs(abs(abs(abs(abs(abs(abs(c1)))))))))  nest_col_func from {dbname}.sub1_bound" , f"select log(abs(c1) ,2) from {dbname}.sub1_bound" )

        # check basic elem for table per row
        tdSql.query(f"select log(abs(c1),2) ,log(abs(c2),2) , log(abs(c3),2) , log(abs(c4),2), log(abs(c5),2), log(abs(c6),2) from {dbname}.sub1_bound ")
        tdSql.checkData(0,0,math.log(2147483647,2))
        tdSql.checkData(0,1,math.log(9223372036854775807 ,2))
        tdSql.checkData(0,2,math.log(32767,2))
        tdSql.checkData(0,3,math.log(127 ,2))
        tdSql.checkData(0,4,math.log(339999995214436424907732413799364296704.00000,2))
        tdSql.checkData(0,5,math.log(169999999999999993883079578865998174333346074304075874502773119193537729178160565864330091787584707988572262467983188919169916105593357174268369962062473635296474636515660464935663040684957844303524367815028553272712298986386310828644513212353921123253311675499856875650512437415429217994623324794855339589632.000000000 ,2))
        tdSql.checkData(1,0,math.log(2147483647 ,2))
        tdSql.checkData(1,1,math.log(9223372036854775807 ,2))
        tdSql.checkData(1,2,math.log(32767 ,2))
        tdSql.checkData(1,3,math.log(127,2))
        tdSql.checkData(1,4,math.log(339999995214436424907732413799364296704.00000 ,2))
        tdSql.checkData(1,5,math.log(169999999999999993883079578865998174333346074304075874502773119193537729178160565864330091787584707988572262467983188919169916105593357174268369962062473635296474636515660464935663040684957844303524367815028553272712298986386310828644513212353921123253311675499856875650512437415429217994623324794855339589632.000000000 ,2))
        tdSql.checkData(3,0,math.log(2147483646,2))
        tdSql.checkData(3,1,math.log(9223372036854775806,2))
        tdSql.checkData(3,2,math.log(32766,2))
        tdSql.checkData(3,3,math.log(126 ,2))
        tdSql.checkData(3,4,math.log(339999995214436424907732413799364296704.00000,2))
        tdSql.checkData(3,5,math.log(169999999999999993883079578865998174333346074304075874502773119193537729178160565864330091787584707988572262467983188919169916105593357174268369962062473635296474636515660464935663040684957844303524367815028553272712298986386310828644513212353921123253311675499856875650512437415429217994623324794855339589632.000000000,2))

        # check basic elem for table per row
        tdSql.query(f"select log(abs(c1)) ,log(abs(c2)) , log(abs(c3)) , log(abs(c4)), log(abs(c5)), log(abs(c6)) from {dbname}.sub1_bound ")
        tdSql.checkData(0,0,math.log(2147483647))
        tdSql.checkData(0,1,math.log(9223372036854775807))
        tdSql.checkData(0,2,math.log(32767))
        tdSql.checkData(0,3,math.log(127))
        tdSql.checkData(0,4,math.log(339999995214436424907732413799364296704.00000))
        tdSql.checkData(0,5,math.log(169999999999999993883079578865998174333346074304075874502773119193537729178160565864330091787584707988572262467983188919169916105593357174268369962062473635296474636515660464935663040684957844303524367815028553272712298986386310828644513212353921123253311675499856875650512437415429217994623324794855339589632.000000000 ))
        tdSql.checkData(1,0,math.log(2147483647))
        tdSql.checkData(1,1,math.log(9223372036854775807))
        tdSql.checkData(1,2,math.log(32767))
        tdSql.checkData(1,3,math.log(127))
        tdSql.checkData(1,4,math.log(339999995214436424907732413799364296704.00000 ))
        tdSql.checkData(1,5,math.log(169999999999999993883079578865998174333346074304075874502773119193537729178160565864330091787584707988572262467983188919169916105593357174268369962062473635296474636515660464935663040684957844303524367815028553272712298986386310828644513212353921123253311675499856875650512437415429217994623324794855339589632.000000000))
        tdSql.checkData(3,0,math.log(2147483646))
        tdSql.checkData(3,1,math.log(9223372036854775806))
        tdSql.checkData(3,2,math.log(32766))
        tdSql.checkData(3,3,math.log(126))
        tdSql.checkData(3,4,math.log(339999995214436424907732413799364296704.00000))
        tdSql.checkData(3,5,math.log(169999999999999993883079578865998174333346074304075874502773119193537729178160565864330091787584707988572262467983188919169916105593357174268369962062473635296474636515660464935663040684957844303524367815028553272712298986386310828644513212353921123253311675499856875650512437415429217994623324794855339589632.000000000))

        # check  + - * / in functions
        tdSql.query(f"select log(abs(c1+1) ,2) ,log(abs(c2),2) , log(abs(c3*1),2) , log(abs(c4/2),2), log(abs(c5) ,2)/2, log(abs(c6) ,2) from {dbname}.sub1_bound ")
        tdSql.checkData(0,0,math.log(2147483648.000000000,2))
        tdSql.checkData(0,1,math.log(9223372036854775807,2))
        tdSql.checkData(0,2,math.log(32767.000000000,2))
        tdSql.checkData(0,3,math.log(63.500000000,2))
        tdSql.checkData(0,4,63.999401166)


    def support_super_table_test_log(self, dbname="db"):

        self.check_result_auto_log( 2 ,  f"select c5 from {dbname}.stb1 order by ts " , f"select log(c5,2) from {dbname}.stb1 order by ts" )
        self.check_result_auto_log( 2 ,f"select c5 from {dbname}.stb1 order by tbname " , f"select log(c5,2) from {dbname}.stb1 order by tbname" )
        self.check_result_auto_log( 2 ,f"select c5 from {dbname}.stb1 where c1 > 0 order by tbname  " , f"select log(c5,2) from {dbname}.stb1 where c1 > 0 order by tbname" )
        self.check_result_auto_log( 2 , f"select c5 from {dbname}.stb1 where c1 > 0 order by tbname  " , f"select log(c5,2) from {dbname}.stb1 where c1 > 0 order by tbname" )

        self.check_result_auto_log( 2 , f"select t1,c5 from {dbname}.stb1 order by ts " , f"select log(t1,2), log(c5,2) from {dbname}.stb1 order by ts" )
        self.check_result_auto_log( 2 , f"select t1,c5 from {dbname}.stb1 order by tbname " , f"select log(t1,2) ,log(c5,2) from {dbname}.stb1 order by tbname" )
        self.check_result_auto_log( 2 , f"select t1,c5 from {dbname}.stb1 where c1 > 0 order by tbname  " , f"select log(t1,2) ,log(c5,2) from {dbname}.stb1 where c1 > 0 order by tbname" )
        self.check_result_auto_log( 2 ,f"select t1,c5 from {dbname}.stb1 where c1 > 0 order by tbname  " , f"select log(t1,2) , log(c5,2) from {dbname}.stb1 where c1 > 0 order by tbname" )


    def test_fun_sca_log(self):
        """ Fun: log()

        1. Support types
        2. Basic query
        3. Big number query
        4. Boundary query
        5. Filter query
        6. Stable table query
        7. Error query

        Since: v3.0.0.0

        Labels: common,ci,integration,functional

        Jira: None

        History:
            - 2025-9-23 Alex Duan Migrated from uncatalog/system-test/2-query/test_log.py
            - 2026-11-20 Alex Merged into test_fun_sca_math_pow.py so the methods share one taosd deployment (CI deploys once per test class)
        """
  # sourcery skip: extract-duplicate-method, remove-redundant-fstring
        tdSql.prepare()

        tdLog.printNoPrefix("==========step1:create table ==============")

        self.prepare_datas_log()

        tdLog.printNoPrefix("==========step2:test errors ==============")

        self.check_errors_log()

        tdLog.printNoPrefix("==========step3:support types ============")

        self.support_types_log()

        tdLog.printNoPrefix("==========step4: log basic query ============")

        self.basic_log_function()

        tdLog.printNoPrefix("==========step5: big number log query ============")

        self.check_big_number_log()

        tdLog.printNoPrefix("==========step6: base  number for log query ============")

        self.log_base_test()

        tdLog.printNoPrefix("==========step7: log boundary query ============")

        self.check_boundary_values_log()

        tdLog.printNoPrefix("==========step8: log filter query ============")

        self.abs_func_filter_log()

        tdLog.printNoPrefix("==========step9: check log result of  stable query ============")

        self.support_super_table_test_log()

    def test_fun_sca_math_power(self):
        """ Fun: power() - synonym of pow()

        1. Basic query (positive and negative exponent)
        2. NULL propagation
        3. Negative base with fractional exponent (NaN -> NULL)
        4. Overflow (Inf -> NULL)
        5. Consistency with pow() for identical inputs
        6. Error parameters (wrong count / wrong type)
        7. Table column query

        Since: v3.5.0.0

        Labels: common,ci,integration,functional

        Jira: None

        History:
            - 2026-12-01 Added POWER synonym test
        """
        tdSql.prepare()

        # Reuse the existing data preparation helper so POWER and POW tests share the
        # same schema and dataset. CI deploys once per test class, so all test methods
        # must drop and recreate their databases via prepare_datas_pow().
        tdLog.printNoPrefix("==========step1:create table ==============")
        self.prepare_datas_pow()

        tdLog.printNoPrefix("==========step2:basic power query ==============")
        tdSql.query("select power(2, 3)")
        tdSql.checkData(0, 0, 8.0)
        tdSql.query("select power(2, -2)")
        tdSql.checkData(0, 0, 0.25)
        tdSql.query("select power(-2, 3)")
        tdSql.checkData(0, 0, -8.0)

        tdLog.printNoPrefix("==========step3:NULL propagation ==============")
        # NULL in either argument must propagate to NULL, matching MySQL and POW.
        tdSql.query("select power(NULL, 2)")
        tdSql.checkData(0, 0, None)
        tdSql.query("select power(2, NULL)")
        tdSql.checkData(0, 0, None)
        tdSql.query("select power(NULL, NULL)")
        tdSql.checkData(0, 0, None)

        tdLog.printNoPrefix("==========step4:negative base with fractional exponent ==============")
        # libm pow(-2, 0.5) returns NaN; powFunction converts NaN to NULL.
        tdSql.query("select power(-2, 0.5)")
        tdSql.checkData(0, 0, None)

        tdLog.printNoPrefix("==========step5:overflow ==============")
        # libm pow(1e308, 2) overflows to Inf; powFunction converts Inf to NULL.
        tdSql.query("select power(1e308, 2)")
        tdSql.checkData(0, 0, None)

        tdLog.printNoPrefix("==========step6:consistency with pow() ==============")
        # Compare POWER and POW row by row on table columns using the same inputs.
        tdSql.query(
            "select power(c1, 2), pow(c1, 2) from db.t1 order by ts"
        )
        rows = tdSql.queryRows
        # Guard against a silent false positive when the comparison query returns no rows.
        assert rows > 0, "POWER/POW table column comparison should return rows"
        for i in range(rows):
            power_val = tdSql.getData(i, 0)
            pow_val = tdSql.getData(i, 1)
            if power_val is None:
                assert pow_val is None, f"Row {i}: POWER is NULL but POW is {pow_val}"
            else:
                assert pow_val is not None, f"Row {i}: POWER is {power_val} but POW is NULL"
                assert abs(power_val - pow_val) < 1e-9, (
                    f"Row {i}: POWER={power_val} differs from POW={pow_val}"
                )

        # Compare constant expressions covering normal values, NULL, NaN and Inf.
        for expr in [
            "power(2, 3)",
            "power(NULL, 2)",
            "power(2, NULL)",
            "power(-2, 0.5)",
            "power(1e308, 2)",
            "power(2, -2)",
        ]:
            pow_expr = expr.replace("power(", "pow(")
            # tdSql.query() executes the SQL verbatim; a bare expression is not a
            # valid statement, so prepend SELECT for both POWER and POW queries.
            tdSql.query(f"select {expr}")
            power_result = tdSql.getData(0, 0)
            tdSql.query(f"select {pow_expr}")
            pow_result = tdSql.getData(0, 0)
            if power_result is None:
                assert pow_result is None, f"{expr} is NULL but {pow_expr} is {pow_result}"
            else:
                assert pow_result is not None, (
                    f"{expr} is {power_result} but {pow_expr} is NULL"
                )
                assert abs(power_result - pow_result) < 1e-9, (
                    f"{expr}={power_result} differs from {pow_expr}={pow_result}"
                )

        tdLog.printNoPrefix("==========step7:error parameters ==============")
        tdSql.error("select power(2)")
        tdSql.error("select power(2, 3, 4)")
        tdSql.error("select power('abc', 2)")

        tdLog.printNoPrefix("==========step8:table column query ==============")
        tdSql.query("select power(c5, 2) from db.ct1 order by ts")
        assert tdSql.queryRows > 0, "Table column query should return rows"

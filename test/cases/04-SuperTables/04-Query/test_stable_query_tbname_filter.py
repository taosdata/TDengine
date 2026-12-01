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

import time
from new_test_framework.utils import tdLog, tdSql, sc, clusterComCheck


class TestStableQueryTbnameFilter:

    def setup_class(cls):
        tdLog.debug(f"start to execute {__file__}")

    def test_stable_query_tbname_filter(self):
        """Query: tbname filter

        1. Create a super table
        2. Create child tables and insert data
        3. Execute the following query operations on the super table using tbname INconditions:• Projection queries (column selection)• Aggregate queries (COUNT/SUM/AVG/MIN/MAX)• Grouping queries (GROUP BY with HAVING)
        4. Explain and execute grouped queries with timestamp and tbname predicates joined by OR

        Catalog:
            - SuperTable:Query

        Since: v3.0.0.0

        Labels: common,ci,integration,functional

        Jira: None

        History:
            - 2025-8-11 Simon Guan Migrated from tsim/tag/tbNameIn.sim
            - 2026-11-30 Joey Sima Added grouped scan coverage for mixed tbname filters

        """

        tdLog.info(f"======================== dnode1 start")

        tdLog.info(f"======== step1")
        time.sleep(3)

        tdSql.execute(f"create database db1 vgroups 1")
        tdSql.execute(f"use db1;")
        tdSql.execute(f"create stable st1 (ts timestamp, f1 int) tags(tg1 int);")
        tdSql.execute(f"create table tb1 using st1 tags(1);")
        tdSql.execute(f"create table tb2 using st1 tags(2);")
        tdSql.execute(f"create table tb3 using st1 tags(3);")
        tdSql.execute(f"create table tb4 using st1 tags(4);")
        tdSql.execute(f"create table tb5 using st1 tags(5);")
        tdSql.execute(f"create table tb6 using st1 tags(6);")
        tdSql.execute(f"create table tb7 using st1 tags(7);")
        tdSql.execute(f"create table tb8 using st1 tags(8);")

        tdSql.execute(f"insert into tb1 values ('2022-07-10 16:31:01', 1);")
        tdSql.execute(f"insert into tb2 values ('2022-07-10 16:31:02', 2);")
        tdSql.execute(f"insert into tb3 values ('2022-07-10 16:31:03', 3);")
        tdSql.execute(f"insert into tb4 values ('2022-07-10 16:31:04', 4);")
        tdSql.execute(f"insert into tb5 values ('2022-07-10 16:31:05', 5);")
        tdSql.execute(f"insert into tb6 values ('2022-07-10 16:31:06', 6);")
        tdSql.execute(f"insert into tb7 values ('2022-07-10 16:31:07', 7);")
        tdSql.execute(f"insert into tb8 values ('2022-07-10 16:31:08', 8);")

        tdSql.execute(f"create stable vst1 (ts timestamp, f1 int) tags(tg1 int, tg2 binary(20)) VIRTUAL 1;")
        tdSql.execute(f"create vtable vtb1(f1 from tb1.f1) using vst1 tags(1, 'tag1');")
        tdSql.execute(f"create vtable vtb2(f1 from tb2.f1) using vst1 tags(2, 'tag2');")

        tdSql.query(f"select * from vst1 where tbname in ('vtb1');")
        tdSql.checkRows(1)

        tdSql.query(f"select * from tb1 where tbname in ('tb1');")
        tdSql.checkRows(1)

        tdSql.checkData(0, 1, 1)

        tdSql.query(f"select * from tb1 where tbname in ('tb1','tb1');")
        tdSql.checkRows(1)

        tdSql.checkData(0, 1, 1)

        tdSql.query(f"select * from tb1 where tbname in ('tb1','tb2','tb1');")
        tdSql.checkRows(1)

        tdSql.checkData(0, 1, 1)

        tdSql.query(f"select * from tb1 where tbname in ('tb1','tb2','st1');")
        tdSql.checkRows(1)

        tdSql.checkData(0, 1, 1)

        tdSql.query(f"select * from tb1 where tbname = 'tb1';")
        tdSql.checkRows(1)

        tdSql.checkData(0, 1, 1)

        tdSql.query(f"select * from tb1 where tbname > 'tb1';")
        tdSql.checkRows(0)

        tdSql.query(f"select * from st1 where tbname in ('tb1');")
        tdSql.checkRows(1)

        tdSql.checkData(0, 1, 1)

        tdSql.query(f"select * from st1 where tbname in ('tb1') or f1 > 4;")
        tdSql.checkRows(5)

        tdSql.query(f"select * from st1 where tbname in ('tb1') or f1 > 4 or tg1 > 2;")
        tdSql.checkRows(7)

        tdSql.query(f"select * from st1 where tbname in ('tb1') and tg1 > 2;")
        tdSql.checkRows(0)

        tdSql.query(f"select * from st1 where tbname in ('tb8') and tg1 > 2;")
        tdSql.checkRows(1)

        tdSql.query(f"select * from st1 where tbname in ('tb1') or tg1 > 7;")
        tdSql.checkRows(2)

        tdSql.query(f"select * from st1 where tbname in ('tb99','tb1');")
        tdSql.checkRows(1)

        tdSql.query(f"select * from st1 where tbname in ('tb99','tb100');")
        tdSql.checkRows(0)

        tdSql.query(f"select * from st1 where tbname in ('tb99','tb1','tb2');")
        tdSql.checkRows(2)

        tdSql.query(f"select * from st1 where tbname in ('tb1','tb1');")
        tdSql.checkRows(1)

        tdSql.checkData(0, 1, 1)

        tdSql.query(f"select * from st1 where tbname in ('tb1','tb2','tb1');")
        tdSql.checkRows(2)

        tdSql.query(f"select * from st1 where tbname in ('tb1','tb2','st1');")
        tdSql.checkRows(2)

        tdSql.query(f"select * from st1 where tbname = 'tb1';")
        tdSql.checkRows(1)

        tdSql.checkData(0, 1, 1)

        tdSql.query(f"select * from st1 where tbname > 'tb1';")
        tdSql.checkRows(7)

        tdSql.query(f"select * from st1 where tbname in('tb1') and tbname in ('tb2');")
        tdSql.checkRows(0)

        tdSql.query(f"select * from st1 where tbname in ('tb1') and tbname != 'tb1';")
        tdSql.checkRows(0)

        for sql, expected in (
            ("select avg(f1) from st1 where ts >= '2022-07-10 16:31:07' or tbname = 'tb1' "
             "group by tg1, tbname", [1, 7, 8]),
            ("select avg(f1) from st1 s where ts between '2022-07-10 16:31:04' and '2022-07-10 16:31:05' "
             "or (s.tbname like '%2' and tg1 < 4) group by tg1, tg1", [2, 4, 5]),
        ):
            tdSql.query(f"explain verbose true {sql}", queryTimes=1)
            tdSql.checkAssert(tdSql.queryRows > 0)
            tdSql.query(sql, queryTimes=1)
            tdSql.checkEqual(sorted(row[0] for row in tdSql.queryResult), expected)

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
from new_test_framework.utils import tdLog, tdSql, etool

class TestVTableSchemaIsOld:

    def run_unorderd_vtable_column_and_origin_table_column(self):
        tdLog.info(f"run test_unorderd_vtable_column_and_origin_table_column")

        tdSql.execute("drop database if exists test_vtable_schema_is_old_origin;")
        tdSql.execute("create database test_vtable_schema_is_old_origin;")
        tdSql.execute("use test_vtable_schema_is_old_origin;")

        tdSql.execute("create stable meters(ts timestamp, current float, voltage int, phase float) tags (groupid int, location varchar(24));")
        tdSql.execute("create table d0 using meters tags (1, 'chengdu');")
        tdSql.execute("insert into d0 values (now, 0, 0, 0);")

        tdLog.info(f"prepare virtual tables.")
        tdSql.execute("drop database if exists test_vtable_schema_is_old_vtb;")
        tdSql.execute("create database test_vtable_schema_is_old_vtb;")
        tdSql.execute("use test_vtable_schema_is_old_vtb;")

        tdSql.execute("create stable meters_vtb(ts timestamp, voltage int, current float, phase float) tags (groupid int, location varchar(24)) virtual 1;")
        tdSql.execute("create vtable d0_vtb("
                      "voltage from test_vtable_schema_is_old_origin.d0.voltage, "
                      "current from test_vtable_schema_is_old_origin.d0.current,"
                      "phase from test_vtable_schema_is_old_origin.d0.phase)"
                      "USING meters_vtb "
                      "TAGS (1, 'v_chegndu');")

        tdSql.query("select * from meters_vtb;")
        tdSql.checkRows(1)
        tdSql.query("select * from d0_vtb;")
        tdSql.checkRows(1)

    def run_vtable_multi_columns_use_ts_column(self):
        tdLog.info(f"run test_vtable_multi_columns_use_ts_column")

        tdSql.execute("drop database if exists test_vtable_schema_is_old_origin_1;")
        tdSql.execute("create database test_vtable_schema_is_old_origin_1;")
        tdSql.execute("use test_vtable_schema_is_old_origin_1;")

        tdSql.execute("create stable meters(ts timestamp, current float, voltage int, phase float) tags (groupid int, location varchar(24));")
        tdSql.execute("create table d0 using meters tags (1, 'chengdu');")
        tdSql.execute("insert into d0 values ('2020-10-10 11:11:11', 0, 0, 0);")

        tdSql.execute("drop database if exists test_vtable_schema_is_old_vtb_2;")
        tdSql.execute("create database test_vtable_schema_is_old_vtb_2;")
        tdSql.execute("use test_vtable_schema_is_old_vtb_2;")

        tdSql.execute("create vtable d0_vtb("
                      "ts timestamp,"
                      "ts1 timestamp from test_vtable_schema_is_old_origin_1.d0.ts, "
                      "ts2 timestamp from test_vtable_schema_is_old_origin_1.d0.ts,"
                      "ts3 timestamp from test_vtable_schema_is_old_origin_1.d0.ts);")

        tdSql.query("select * from d0_vtb;")
        tdSql.checkRows(1)
        tdSql.checkData(0, 0, '2020-10-10 11:11:11')
        tdSql.checkData(0, 1, '2020-10-10 11:11:11')
        tdSql.checkData(0, 2, '2020-10-10 11:11:11')
        tdSql.checkData(0, 3, '2020-10-10 11:11:11')

    def run_vstable_origin_table_column_has_same_prefix(self):
        # TS-6448
        tdLog.info(f"run test_vstable_origin_table_column_has_same_prefix")

        tdSql.execute("drop database if exists test_vtable_schema_is_old_origin_2;")
        tdSql.execute("create database test_vtable_schema_is_old_origin_2;")
        tdSql.execute("use test_vtable_schema_is_old_origin_2;")

        tdSql.execute("create stable th0(t timestamp,th float,w bool)tags(location varchar(64));")
        tdSql.execute("create table t117 using th0 tags('t117');")
        tdSql.execute("insert into t117 values(now,25.9,0)(now+1a,25.9,0);")

        tdSql.execute("create table h117 using th0 tags('h117');")
        tdSql.execute("insert into h117 values(now,50.2,0)(now+1a,50.2,0);")

        tdSql.execute("create table warning6(ts timestamp, warning bool);")

        tdSql.execute("create stable history(ts timestamp,t float,h float,tw bool,hw bool,w bool)tags(locations varchar(128)) virtual 1")

        tdSql.execute("create vtable history0("
                      "t from t117.th,"
                      "h from h117.th,"
                      "tw from t117.w,"
                      "hw from h117.w,"
                      "w from warning6.warning) "
                      "using history "
                      "tags('0');")

        tdSql.query("select * from history;")
        tdSql.checkRows(4)

    def test_vtable_schema_is_old(self):
        """Query: old schema (bugfix)

        schema is old when origin table's column has same prefix during virtual supertable query

        Catalog:
            - VirtualTable

        Since: v3.0.0.0

        Labels: common,ci,integration,functional

        Jira: TS-6448

        History:
            - 2025-5-12 Jing Sima Created

        """

        tdLog.debug(f"start to excute {__file__}")

        self.run_unorderd_vtable_column_and_origin_table_column()
        self.run_vtable_multi_columns_use_ts_column()
        self.run_vstable_origin_table_column_has_same_prefix()




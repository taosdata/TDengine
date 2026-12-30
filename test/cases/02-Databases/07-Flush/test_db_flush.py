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
from new_test_framework.utils import tdLog, tdSql, sc, clusterComCheck, clusterComCheck


class TestDbFlush:

    def setup_class(cls):
        tdLog.debug(f"start to execute {__file__}")

    def test_db_flush(self):
        """Flush database

        1. Create a database with sst_trigger = 1.
        2. Insert string-typed data.
        3. Flush the database.
        4. Continue inserting data (including duplicates).
        5. Verify the query results for correctness.

        Catalog:
            - Database:Flush

        Since: v3.0.0.0

        Labels: common,ci,integration,functional

        Jira: None

        History:
            - 2025-5-8 Simon Guan Migrated from tsim/parser/ts-6314.sim

        """

        dbPrefix = "test"
        tbPrefix = "test"
        tbNum = 1
        rowNum = 9000

        totalNum = tbNum * rowNum

        ts0 = 1685959190000
        delta = 1
        tdLog.info(f"========== ts-6314")

        tdSql.execute(f"drop database if exists test")
        tdSql.execute(f"create database test vgroups 1 stt_trigger 1")

        tdLog.info(f"====== create tables")
        tdSql.execute(f"use test")
        tdSql.execute(
            f"create table t1 (ts timestamp, v1 varchar(20) primary key, v2 int)"
        )

        tdLog.info(f"============ insert 8192 rows")

        ts = ts0
        val = 0

        tdLog.info(f"============ {val}")

        x = 0

        while x < 8191:
            xs = x * delta
            ts = ts0 + xs
            tdSql.execute(f"insert into t1 values ( {ts} , 'abcdefghijklmn' , {val} )")
            x = x + 1
            val = val + 1

        tdLog.info(f"====== 8192 rows inserted ,  flush database")
        tdSql.execute(f"flush database test")

        tdLog.info(f"====== insert remain 809 rows")
        x = x - 1

        while x < 9000:
            xs = x * delta
            ts = ts0 + xs

            tdSql.execute(f"insert into t1 values ( {ts} , 'abcdefghijklmn' , {val} )")
            x = x + 1
            val = val + 1

        tdSql.execute(f"flush database test")

        tdLog.info(
            f"================== flush database, total insert 9001 rows, with one duplicate ts, start query"
        )
        tdSql.query(f"select * from test.t1")

        tdSql.checkRows(9000)

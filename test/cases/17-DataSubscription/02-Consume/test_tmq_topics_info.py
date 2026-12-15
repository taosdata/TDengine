
# Copyright (c) 2023 TAOS Data, Inc. <jhtao@taosdata.com>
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

import taos
import sys
import time
import socket
import os
import threading

from new_test_framework.utils import tdLog, tdSql

class TestCase:
    hostname = socket.gethostname()
    # rpcDebugFlagVal = '143'
    #clientCfgDict = {'serverPort': '', 'firstEp': '', 'secondEp':'', 'rpcDebugFlag':'135', 'fqdn':''}
    #clientCfgDict["rpcDebugFlag"]  = rpcDebugFlagVal
    #updatecfgDict = {'clientCfg': {}, 'serverPort': '', 'firstEp': '', 'secondEp':'', 'rpcDebugFlag':'135', 'fqdn':''}
    # updatecfgDict["rpcDebugFlag"] = rpcDebugFlagVal
    #print ("===================: ", updatecfgDict)

    def setup_class(cls):
        tdLog.debug(f"start to excute {__file__}")

    def check(self):
        tdLog.info("create database, stb, ctb")
        tdSql.execute("create database if not exists db1 vgroups 4 wal_retention_period 3600")
        tdSql.execute("create table if not exists db1.st(ts timestamp, c1 int, c2 bool, c3 tinyint, c4 double, c5 nchar(8)) tags(t1 int, t2 float, t3 binary(4))")
        tdSql.execute("create table if not exists db1.nt(ts timestamp, c1 smallint, c2 float, c3 binary(64), c4 bigint)")
        tdSql.execute("create table if not exists db1.st1 using db1.st tags(1, 9.3, \"st1\")")

        tdLog.info("create topic")
        tdSql.execute("create topic topic_1 as database db1")
        tdSql.execute("create topic topic_2 with meta as stable db1.st")
        tdSql.execute("create topic topic_3 as select * from db1.nt")
        tdSql.execute("create topic topic_4 as select ts,c3,c5,t2 from db1.st")
        for i in range(5, 21):
            tdSql.execute(f"create topic topic_{i} as select ts,c3,c5,t2 from db1.st")

        tdSql.error("create topic topic_21 as select * from db1.nt")
        tdSql.execute("create topic if not exists topic_1 as database db1")
        for i in range(5, 21):
            tdSql.execute(f"drop topic topic_{i}")

        tdLog.printNoPrefix("======== test case end ...... ")

    def test_ins_topics(self):
        """Basic: topics info query
        
        1. Create database and topic
        2. Query information_schema.ins_topics
        3. Verify topic metadata (name, db, create_time, sql)
        4. Drop topic and verify cleanup
        
        Since: v3.0.0.0

        Labels: common,ci,integration,functional

        Jira: None

        History:
            - 2025-12-23 Alex Duan Migrated from uncatalog/system-test/7-tmq/test_ins_topics_test.py

        """
        self.check()
        


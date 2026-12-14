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
from new_test_framework.utils import tdLog, tdSql, sc, clusterComCheck
import os

from new_test_framework.utils import (
    tdLog,
    tdSql,
    cluster,
)

class TestSelectDuringLeaderElection:

    def setup_class(cls):
        tdLog.debug(f"start to execute {__file__}")

    def test_select_during_leader_election(self):
        """Query: during leader election

        1. Create 3 dnodes
        2. Create db with 10 vgroups 3 replications
        2. Create supper table and sub table
        3. Stop one of the dnodes with leader vnode on it
        4. Select data from super table, it should be success
    
        Catalog:
            - Select

        Since: v3.0.0.0

        Labels: common,ci,integration,functional

        Jira: TS-7003

        History:
            - 2025-8-15 Ethan liu adds test for select during leader election
        """

        tdLog.info(f"========== start select during leader election test")
        clusterComCheck.checkDnodes(3)

        tdSql.query(f"select * from information_schema.ins_dnodes")
        tdSql.checkRows(3)
        tdSql.checkKeyData(1, 4, "ready")
        tdSql.checkKeyData(2, 4, "ready")
        tdSql.checkKeyData(3, 4, "ready")

        tdSql.execute(f"drop database if exists test")
        tdSql.execute(f"create database test vgroups 10 replica 3")
        tdSql.execute(f"use test")

        # create super table and sub table
        tdSql.execute(f"create table stb (ts timestamp, flag int) tags (t1 VARCHAR(10))")

        # create sub table
        tdLog.info(f"begin create sub table")
        for i in range(0,10,1):
            tdSql.execute(f"create table sub_t{i} using stb tags('t{i}')")
        
        tdLog.info(f"finish create 10 sub table")
        
        # insert data to sub table
        tdLog.info(f"begin insert data")
        deta = 1
        for i in range(0,10,1):
            for j in range(0,100,1):
                deta += j
                tdSql.execute(f"insert into sub_t{i} values (now+{deta}s,{j})")

        tdLog.info(f"finish insert data")

        tdSql.query(f"select last_row(*) from test.stb")
        tdLog.info(f"select last row from stb successfully(before leader stopped)")
        # stop one dnode
        tdDnodes = cluster.dnodes
        tdDnodes[0].stoptaosd()

        for i in range(0, 10):
            tdSql.query(f"select last_row(*) from test.stb")
            tdSql.checkRows(1)
            tdSql.checkData(0, 1, 99)
            tdLog.info(f"select last row from stb successfully(after leader stopped), {i} times.")
            time.sleep(1)

        tdLog.info(f"end select during leader election test successfully")
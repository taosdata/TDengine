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


class TestBalance3:

    def setup_class(cls):
        tdLog.debug(f"start to execute {__file__}")

    def test_balance_3(self):
        """Scale-up: repica-1 db-2

        1. Start a 4-dnode cluster
        2. Create two 1-vgroup, 3-replica databases d1 and d2; insert data and verify vnode distribution & data integrity
        3. Remove dnode2; verify vnode re-distribution & data integrity
        4. Start dnode5 and join it to the cluster; run BALANCE VGROUP; verify distribution & integrity
        5. Create one more 1-vgroup, 3-replica database d3; insert data and verify
        6. Start dnode6 and join the cluster; run BALANCE VGROUP; verify distribution & integrity
        7. Remove dnode3; verify final vnode distribution & data integrity

        Catalog:
            - Database:Sync

        Since: v3.0.0.0

        Labels: common,ci,integration,functional

        Jira: None

        History:
            - 2025-5-6 Simon Guan Migrated from tsim/dnode/balance3.sim

        """

        clusterComCheck.checkDnodes(4)
        tdSql.execute(f"alter dnode 1 'supportVnodes' '4'")
        tdSql.execute(f"alter dnode 2 'supportVnodes' '4'")
        tdSql.execute(f"alter dnode 3 'supportVnodes' '4'")
        tdSql.execute(f"alter dnode 4 'supportVnodes' '4'")
        clusterComCheck.checkDnodeSupportVnodes(1, 4)
        clusterComCheck.checkDnodeSupportVnodes(2, 4)
        clusterComCheck.checkDnodeSupportVnodes(3, 4)
        clusterComCheck.checkDnodeSupportVnodes(4, 4)

        tdLog.info(f"========== step1")
        tdSql.query(f"select * from information_schema.ins_dnodes")
        tdSql.checkRows(4)
        tdSql.checkKeyData(1, 4, "ready")
        tdSql.checkKeyData(2, 4, "ready")
        tdSql.checkKeyData(3, 4, "ready")
        tdSql.checkKeyData(4, 4, "ready")

        tdSql.execute(f"create database d1 replica 3 vgroups 1")
        clusterComCheck.checkDbReady("d1")

        tdSql.execute(f"create database d2 replica 3 vgroups 1")
        clusterComCheck.checkDbReady("d2")

        tdSql.execute(f"create table d1.t1 (t timestamp, i int)")
        tdSql.execute(f"insert into d1.t1 values(now+1s, 15)")
        tdSql.execute(f"insert into d1.t1 values(now+2s, 14)")
        tdSql.execute(f"insert into d1.t1 values(now+3s, 13)")
        tdSql.execute(f"insert into d1.t1 values(now+4s, 12)")
        tdSql.execute(f"insert into d1.t1 values(now+5s, 11)")

        tdSql.execute(f"create table d2.t2 (t timestamp, i int)")
        tdSql.execute(f"insert into d2.t2 values(now+1s, 25)")
        tdSql.execute(f"insert into d2.t2 values(now+2s, 24)")
        tdSql.execute(f"insert into d2.t2 values(now+3s, 23)")
        tdSql.execute(f"insert into d2.t2 values(now+4s, 22)")
        tdSql.execute(f"insert into d2.t2 values(now+5s, 21)")

        tdSql.query(f"select * from information_schema.ins_dnodes")
        tdSql.checkKeyData(1, 2, 1)
        tdSql.checkKeyData(2, 2, 2)
        tdSql.checkKeyData(3, 2, 2)
        tdSql.checkKeyData(4, 2, 1)

        tdLog.info(f"========== step2")
        tdSql.execute(f"drop dnode 2")
        tdSql.query(f"select * from information_schema.ins_dnodes")
        tdSql.checkKeyData(1, 2, 2)
        tdSql.checkKeyData(3, 2, 2)
        tdSql.checkKeyData(4, 2, 2)

        sc.dnodeStop(2)
        clusterComCheck.checkDnodes(3)

        tdLog.info(f"========== step3")
        tdSql.execute(f"create dnode localhost port 6430")
        clusterComCheck.checkDnodes(4)
        tdSql.execute(f"alter dnode 5 'supportVnodes' '4'")
        clusterComCheck.checkDnodeSupportVnodes(5, 4)

        tdSql.query(f"select * from information_schema.ins_dnodes")
        tdSql.checkRows(4)
        tdSql.checkKeyData(1, 4, "ready")
        tdSql.checkKeyData(3, 4, "ready")
        tdSql.checkKeyData(4, 4, "ready")
        tdSql.checkKeyData(5, 4, "ready")

        tdSql.execute(f"balance vgroup")
        tdSql.query(f"select * from information_schema.ins_dnodes")
        tdSql.checkKeyData(1, 2, 1)
        tdSql.checkKeyData(3, 2, 2)
        tdSql.checkKeyData(4, 2, 2)
        tdSql.checkKeyData(5, 2, 1)

        tdLog.info(f"========== step4")
        tdSql.execute(f"create database d3 replica 3 vgroups 1")
        tdSql.execute(f"create table d3.t3 (t timestamp, i int)")
        tdSql.execute(f"insert into d3.t3 values(now+1s, 35)")
        tdSql.execute(f"insert into d3.t3 values(now+2s, 34)")
        tdSql.execute(f"insert into d3.t3 values(now+3s, 33)")
        tdSql.execute(f"insert into d3.t3 values(now+4s, 32)")
        tdSql.execute(f"insert into d3.t3 values(now+5s, 31)")

        tdSql.query(f"select * from information_schema.ins_dnodes")
        tdSql.checkKeyData(1, 2, 2)
        tdSql.checkKeyData(3, 2, 3)
        tdSql.checkKeyData(4, 2, 2)
        tdSql.checkKeyData(5, 2, 2)

        tdLog.info(f"========== step5")
        tdSql.execute(f"create dnode localhost port 6530")
        clusterComCheck.checkDnodes(5)
        tdSql.execute(f"alter dnode 6 'supportVnodes' '4'")
        clusterComCheck.checkDnodeSupportVnodes(6, 4)

        tdSql.query(f"select * from information_schema.ins_dnodes")
        tdSql.checkRows(5)
        tdSql.checkKeyData(1, 4, "ready")
        tdSql.checkKeyData(3, 4, "ready")
        tdSql.checkKeyData(4, 4, "ready")
        tdSql.checkKeyData(5, 4, "ready")
        tdSql.checkKeyData(6, 4, "ready")

        tdSql.execute(f"balance vgroup")
        tdSql.query(f"select * from information_schema.ins_dnodes")
        tdSql.checkKeyData(1, 2, 1)
        tdSql.checkKeyData(3, 2, 2)
        tdSql.checkKeyData(4, 2, 2)
        tdSql.checkKeyData(5, 2, 2)
        tdSql.checkKeyData(6, 2, 2)

        tdLog.info(f"========== step6")
        tdSql.execute(f"drop dnode 3")
        tdSql.query(f"select * from information_schema.ins_dnodes")
        tdSql.checkKeyData(1, 2, 2)
        tdSql.checkKeyData(4, 2, 3)
        tdSql.checkKeyData(5, 2, 2)
        tdSql.checkKeyData(6, 2, 2)

        sc.dnodeStop(3)
        clusterComCheck.checkDnodes(4)
        tdSql.execute(f"reset query cache")

        tdLog.info(f"========== step7")
        tdSql.query(f"select * from d1.t1 order by t desc")
        tdSql.checkData(0, 1, 11)
        tdSql.checkData(1, 1, 12)
        tdSql.checkData(2, 1, 13)
        tdSql.checkData(3, 1, 14)
        tdSql.checkData(4, 1, 15)

        tdSql.query(f"select * from d2.t2 order by t desc")
        tdSql.checkData(0, 1, 21)
        tdSql.checkData(1, 1, 22)
        tdSql.checkData(2, 1, 23)
        tdSql.checkData(3, 1, 24)
        tdSql.checkData(4, 1, 25)

        tdSql.query(f"select * from d3.t3 order by t desc")
        tdSql.checkData(0, 1, 31)
        tdSql.checkData(1, 1, 32)
        tdSql.checkData(2, 1, 33)
        tdSql.checkData(3, 1, 34)
        tdSql.checkData(4, 1, 35)

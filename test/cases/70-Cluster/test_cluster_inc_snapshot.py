# Copyright (c) 2024 TAOS Data, Inc. <jhtao@taosdata.com>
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

from new_test_framework.utils import tdLog, tdSql, epath, sc, AutoGen, clusterDnodes, clusterComCheck
import time
import os
import glob
import shutil

class TestIncSnapshot:
    updatecfgDict = {
        'slowLogScope':"query"
    }

    def setup_class(cls):
        cls.init(cls, replicaVar=3, db="snapshot", checkColName="c1")
        cls.valgrind = 0
        cls.childtable_count = 10

    def test_inc_snapshot(self):
        """Check data correct after remove wal

        1. Create 3 dnode cluster environment
        2. Create database with 2 vgroups and 3 replicas
        3. Create stable and child tables
        4. Insert initial data and flush
        5. Stop one dnode and insert more data
        6. Take incremental snapshot
        7. Stop all dnodes and remove wal directories
        8. Restart all dnodes and check vgroup status
        9. Check data correctness and aggregation correctness
        
        Since: v3.0.0.0

        Labels: common,ci,integration,functional

        Jira: None

        History:
            - 2025-10-23 Alex Duan Migrated from test/cases/uncatalog/army/cluster/test_inc_snapshot.py

        """
        tdSql.prepare()
        autoGen = AutoGen()
        autoGen.create_db(self.db, 2, 3)
        tdSql.execute(f"use {self.db}")
        autoGen.create_stable(self.stb, 5, 10, 8, 8)
        autoGen.create_child(self.stb, "d", self.childtable_count)
        autoGen.insert_data(1000)
        tdSql.execute(f"flush database {self.db}")
        sc.dnodeStop(3)
        autoGen.insert_data(5000, True)
        self.flushDb(True)
        # wait flush operation over
        time.sleep(5)

        self.snapshotAgg()       
        sc.dnodeStopAll()
        for i in range(1, 4):
            path = clusterDnodes.getDnodeDir(i)
            dnodesRootDir = os.path.join(path,"data","vnode", "vnode*")
            dirs = glob.glob(dnodesRootDir)
            for dir in dirs:
                if os.path.isdir(dir):
                    self.remove_directory(os.path.join(dir, "wal"))

        sc.dnodeStart(1)
        sc.dnodeStart(2)
        sc.dnodeStart(3)
        sql = "show vnodes;"
        clusterComCheck.check_vgroups_status(vgroup_numbers=2,db_replica=3,db_name=f"{self.db}",count_number=60)

        self.timestamp_step = 1000
        self.insert_rows = 6000
        self.checkInsertCorrect()
        self.checkAggCorrect()



    def remove_directory(self, directory):
        try:
            shutil.rmtree(directory)
            tdLog.debug("delete dir: %s " % (directory))
        except OSError as e:
            tdLog.exit("delete fail dir: %s " % (directory))
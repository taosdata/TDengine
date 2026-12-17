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

import glob
import os
import time
import json

from new_test_framework.utils import tdLog, tdSql, sc, tdDnodes,clusterComCheck, ci_scaled_retry


class TestWalKeepVersionTrim:
    def setup_class(cls):
        tdLog.debug(f"start to execute {__file__}")


    def test_wal_keep_version_and_trim(self):
        """Wal keep trim
        
        This test verifies:
        1. prepare data
        2. set keep version 0
        3. check wal keep version
        4. trim database wal
        5. check wal log dropped after trim

        Catalog:
            - Database:WAL

        Since: v3.3.6.31

        Labels: common,ci,integration,functional

        Jira: TS-7567

        History:
            - 2025-11-06 beryl bao created
        """
        clusterComCheck.checkDnodes(3)

        # Create database with 1 vgroup and short WAL roll period to quickly generate multiple WAL files
        tdSql.execute("drop database if exists test")
        tdSql.execute("create database test replica 3 vgroups 1 wal_level 1 wal_roll_period 1")
        tdSql.execute("create table test.t1 (ts timestamp, v int)")
        _wal_dir = os.path.join(tdDnodes.getDnodeDir(1), "data", "vnode", "vnode2", "wal")
        _ts = int(time.time() * 1000)
        for _ in range(30):
            for _i in range(200):
                tdSql.execute(f"insert into test.t1 values ({_ts}, {_i})")
                _ts += 1
            time.sleep(1.2)
            if len(glob.glob(os.path.join(_wal_dir, "*.log"))) >= 3:
                break

        tdSql.execute("alter database test WAL_RETENTION_PERIOD 0")

        # set keep version 0
        tdSql.execute("alter vgroup 2 set keep 0")
        tdSql.execute("flush database test")

        tdSql.query("show test.vgroups")
        tdSql.checkData(0, 20, 0)

        max_retry = ci_scaled_retry(240)
        # check wal vgId 2 firstVer is 0
        for dnode_id in [1,2,3]:
            check_ver = False
            for _ in range(max_retry):
                ver = self.get_wal_file_first_version(dnode_id, 2)
                tdLog.info(f"dnode{dnode_id} vg2 firstVer: {ver}")
                if ver == 0:
                    check_ver = True
                    break
                time.sleep(1)
            assert check_ver, f"dnode{dnode_id} vg2 firstVer is not greater than 0 after {max_retry} seconds"
        

        # trim database wal
        tdSql.execute("trim database test wal")
        # duplicate exec trim database test wal to test the core from feishu project 6686737748
        tdSql.execute("trim database test wal")

        # check wal vgId 2 firstVer is greater than 0 after trim.
        # Each replica computes its own trim point from its own applied/committed
        # index at the moment it processes the trim request (see walEndSnapshot).
        # A replica that is momentarily lagging on raft apply when the two trims
        # above are processed will legitimately compute a no-op trim, so re-issue
        # trim periodically here to catch it once it has caught up, instead of
        # relying solely on the two calls above.
        trim_retry_period = 5
        for dnode_id in [1,2,3]:
            check_ver = False
            for i in range(max_retry):
                ver = self.get_wal_file_first_version(dnode_id, 2)
                tdLog.info(f"dnode{dnode_id} vg2 firstVer: {ver}")
                if ver > 0:
                    check_ver = True
                    break
                if i > 0 and i % trim_retry_period == 0:
                    tdSql.execute("trim database test wal")
                time.sleep(1)
            assert check_ver, f"dnode{dnode_id} vg2 firstVer is not greater than 0 after {max_retry} seconds after trim"


    def get_wal_file_first_version(self, dnode_id, vgId):
        """Get firstVer from WAL meta-ver file
        
        Args:
            dnode_id: dnode ID
            vgId: vgroup ID
            
        Returns:
            int: firstVer value from meta-ver file
        """
        rootDir = tdDnodes.getDnodeDir(dnode_id)
        walPath = os.path.join(rootDir, "data", "vnode", f"vnode{vgId}", "wal")
        
        tdLog.info(f"walPath: {walPath}")
        
        # Find meta-ver file (exclude .tmp files, match pattern meta-ver or meta-ver*)
        meta_ver_file = None
        if os.path.exists(walPath):
            for filename in os.listdir(walPath):
                # Match meta-ver or meta-ver<number>, but not meta-ver.tmp
                if filename.startswith("meta-ver") and not filename.endswith(".tmp"):
                    meta_ver_file = os.path.join(walPath, filename)
                    tdLog.info(f"Found meta-ver file: {filename}")
                    break
        
        if not meta_ver_file:
            tdLog.exit(f"meta-ver file not found in {walPath}")
        

        with open(meta_ver_file, 'r') as f:
            meta_data = json.load(f)
            first_ver = int(meta_data['meta']['firstVer'])
            tdLog.info(f"firstVer from {os.path.basename(meta_ver_file)}: {first_ver}")
            return first_ver

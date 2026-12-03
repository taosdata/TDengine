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

import json
import os
import time
from new_test_framework.utils import tdLog, tdSql, tdDnodes, clusterComCheck


class TestMnodePromoteKeepFlag:

    def setup_class(cls):
        tdLog.debug(f"start to execute {__file__}")

    def _mnode_json(self, idx):
        path = os.path.join(tdDnodes.dnodes[idx - 1].dataDir, "mnode", "mnode.json")
        with open(path) as f:
            return json.load(f)

    def test_mnode_promote_keep_flag(self):
        """Mnode promotion keeps local sdb format flag

        1. Create mnode on dnode2 and dnode3 (learner -> voter promotion path)
        2. Check mnode.json encrypted flag matches the real (plaintext) sdb.data format
        3. Restart dnode2 and check the mnode reopens successfully

        Catalog:
            - ManageNodes:Mnode

        Since: v3.4.0.0

        Labels: common,ci

        History:
            - 2026-11-26 Added for defect 7177610029

        """
        clusterComCheck.checkDnodes(3)
        tdSql.execute("create mnode on dnode 2")
        tdSql.execute("create mnode on dnode 3")
        for _ in range(30):
            tdSql.query("select * from information_schema.ins_mnodes")
            if tdSql.queryRows == 3 and all(
                r[2] in ("leader", "follower") for r in tdSql.queryResult
            ):
                break
            time.sleep(1)
        tdSql.checkRows(3)

        for idx in (1, 2, 3):
            info = self._mnode_json(idx)
            assert info.get("deployed") == 1
            assert info.get("encrypted", 0) == 0, f"dnode{idx} mnode.json flag mismatches plaintext sdb.data"

        tdDnodes.stop(2)
        tdDnodes.start(2)
        clusterComCheck.checkMnodeStatus(3)

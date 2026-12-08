# Copyright (c) 2026 TAOS Data, Inc. <jhtao@taosdata.com>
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

from new_test_framework.utils import tdLog, tdSql, clusterComCheck


class TestMnodeEncryptRoleSwitch:

    encryptConfig = {
        "svrKey": "1234567890",
        "dbKey": "1234567890",
        "dataKey": "1234567890",
        "generateConfig": True,
        "generateMeta": True,
        "generateData": True
    }

    def setup_class(cls):
        tdLog.debug(f"start to execute {__file__}")

    def wait_mnodes(self, expected, timeout=180):
        deadline = time.monotonic() + timeout
        last_state = None
        while time.monotonic() < deadline:
            if not tdSql.query("select `id`, `role`, `status` from information_schema.ins_mnodes", exit=False):
                time.sleep(1)
                continue
            last_state = tdSql.queryResult
            if (len(last_state) == expected
                    and sum(row[1] == "leader" for row in last_state) == 1
                    and all(row[1] in ("leader", "follower") and row[2] == "ready" for row in last_state)):
                return
            time.sleep(1)
        tdLog.exit(f"expected {expected} ready mnodes, last state: {last_state}")

    def follower_dnode(self):
        tdSql.query("select `id`, `role` from information_schema.ins_mnodes")
        for row in tdSql.queryResult:
            if row[1] == "follower":
                return row[0]
        tdLog.exit(f"no follower mnode found: {tdSql.queryResult}")

    def do_initial_state(self):
        clusterComCheck.checkDnodes(3)
        self.wait_mnodes(1)
        print("initial single mnode cluster ......... [ passed ]")

    def do_add_mnodes(self):
        # The encrypted mnode.json rewrite during this role switch used to fail
        # with a spurious ENOENT and leave the new mnode half-open.
        tdSql.execute("create mnode on dnode 2")
        self.wait_mnodes(2)

        tdSql.execute("create mnode on dnode 3")
        self.wait_mnodes(3)
        print("create mnode on dnode 2 and 3 ....... [ passed ]")

    def do_role_switch_cycles(self):
        for _ in range(2):
            dnode_id = self.follower_dnode()
            tdSql.execute(f"drop mnode on dnode {dnode_id}")
            self.wait_mnodes(2)

            tdSql.execute(f"create mnode on dnode {dnode_id}")
            self.wait_mnodes(3)
        print("drop and recreate follower mnode .... [ passed ]")

    def do_encrypted_database(self):
        tdSql.execute("create database if not exists enc_role_switch ENCRYPT_ALGORITHM 'SM4-CBC'")
        tdSql.query("select `name` from information_schema.ins_databases where `name` = 'enc_role_switch'")
        tdSql.checkRows(1)
        print("encrypted database after switches ... [ passed ]")

    def test_mnode_encrypt_role_switch(self):
        """Encrypted cluster mnode creation and role switch

        1. Verify three dnodes start with a single mnode
        2. Create mnodes on dnode 2 and dnode 3 and wait until they are ready
        3. Drop and recreate a follower mnode twice
        4. Create an encrypted database after the role switches

        Catalog:
            - ManageNodes:Mnode

        Since: v3.0.0.0

        Labels: common,ci,integration,functional,security

        Jira: 7187472745

        History:
            - 2026-12-01 Beryl Bao Add regression coverage for encrypted mnode role switch
        """
        self.do_initial_state()
        self.do_add_mnodes()
        self.do_role_switch_cycles()
        self.do_encrypted_database()

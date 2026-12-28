# Copyright (c) 2025 TAOS Data, Inc. <jhtao@taosdata.com>
#
# SPDX-License-Identifier: AGPL-3.0-or-later
#
# This program is free software: you can use, redistribute, and/or modify
# it under the terms of the GNU Affero General Public License, version 3
# or later ("AGPL"), as published by the Free Software Foundation.
#
# This program is distributed in the hope that it will be useful, but
# WITHOUT ANY WARRANTY; without even the implied warranty of MERCHANTABILITY
# or FITNESS FOR A PARTICULAR PURPOSE. See the GNU Affero General Public License
# for more details.
#
# You should have received a copy of the GNU Affero General Public License
# along with this program. If not, see <http://www.gnu.org/licenses/>.

import time
from new_test_framework.utils import tdLog, tdSql


class TestDropDnodeVgroupArbgroups:

    def setup_class(cls):
        tdLog.debug(f"start to execute {__file__}")

    def test_drop_dnode_vgroup_arbgroups(self):
        """Verify show arbgroups realigns member dnodeId after DROP DNODE migrates a vgroup.

        1. Create a database (1 vgroup, replica 2) so an arbgroup exists
        2. Wait for the arbgroup to become in sync
        3. Capture the arbgroup member dnodeIds and pick a member dnode that can be dropped
        4. DROP DNODE, which migrates the vnode to the remaining dnode
        5. Verify show arbgroups no longer reports the dropped dnode and matches the
           migrated vgroup layout, and that the remaining dnode still accepts writes

        This is a regression guard: previously the DROP DNODE vgroup migration only
        committed the SVgObj change and never synced SArbGroup.members[].info.dnodeId,
        so vnode heartbeats from the new dnode never matched the arbgroup and the
        arbitrator could no longer assign a leader on failover.

        Since: v3.3.7.0

        Labels: common,ci,integration,functional

        Jira: None

        History:
            - 2026-12-23 Created (regression test for drop-dnode -> arbgroup realign)

        """
        tdLog.info("=============== create db (replica 2) so an arbgroup exists")
        tdSql.execute('CREATE DATABASE db vgroups 1 replica 2;')
        tdSql.execute('CREATE STABLE db.meters (ts timestamp, c1 int) TAGS (gid int);')
        tdSql.execute('CREATE TABLE db.m0 USING db.meters TAGS (0);')
        time.sleep(2)

        tdLog.info("=============== wait for arbgroup to become in sync")
        count = 0
        while count < 100:
            tdSql.query("show arbgroups;")
            if tdSql.getRows() > 0 and tdSql.getData(0, 4) == 1:
                break
            tdLog.info(f"wait {count}s for arbgroup isSync")
            time.sleep(1)
            count += 1
        if count == 100:
            tdLog.exit("arbgroup not created or never in sync")

        tdSql.query("show arbgroups;")
        before0 = tdSql.getData(0, 2)
        before1 = tdSql.getData(0, 3)
        before = {int(before0), int(before1)}
        tdLog.info(f"arbgroup before drop dnode: members=({before0}, {before1})")

        # Pick the member dnode to drop. In the default -N 3 cluster only dnode 1 hosts an
        # mnode, so prefer a non-1 member; the vnode then migrates to the remaining dnode.
        nonMnode = sorted(d for d in before if d != 1)
        drop_dnode = nonMnode[0] if nonMnode else sorted(before)[0]
        survivor = next(d for d in before if d != drop_dnode)
        replacement = next(d for d in (1, 2, 3) if d not in before)
        expected = {survivor, replacement}
        tdLog.info(
            f"=============== drop dnode {drop_dnode}; expect arbgroup members {sorted(expected)}"
        )

        tdSql.execute(f"drop dnode {drop_dnode};")

        tdLog.info("=============== wait for show arbgroups to reflect the migrated layout")
        count = 0
        ok = False
        while count < 100:
            tdSql.query("show arbgroups;")
            after0 = tdSql.getData(0, 2)
            after1 = tdSql.getData(0, 3)
            if {int(after0), int(after1)} == expected:
                ok = True
                break
            tdLog.info(
                f"wait {count}s: members=({after0}, {after1}) expect={sorted(expected)}"
            )
            time.sleep(1)
            count += 1
        if not ok:
            tdLog.exit(
                f"arbgroup member dnodeId not realigned after drop dnode {drop_dnode}: "
                f"got ({after0}, {after1}), expect ({sorted(expected)}), before ({sorted(before)})"
            )
        tdLog.info(f"arbgroup after drop dnode: members=({after0}, {after1}) -> realigned OK")

        tdLog.info("=============== verify the migrated vgroup is writable")
        count = 0
        written = False
        while count < 100:
            tdSql.execute("INSERT INTO db.m0 VALUES (NOW, 1);")
            tdSql.query("SELECT COUNT(*) FROM db.m0;")
            if tdSql.getData(0, 0) >= 1:
                written = True
                break
            tdLog.info(f"wait {count}s for migrated vgroup to accept writes")
            time.sleep(1)
            count += 1
        if not written:
            tdLog.exit("migrated vgroup did not accept writes after drop dnode")

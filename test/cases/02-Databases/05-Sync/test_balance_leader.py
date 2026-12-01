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


class TestBalanceLeader:

    def setup_class(cls):
        tdLog.debug(f"start to execute {__file__}")

    def check_balance_leader(self):
        tdSql.query(f"show d1.vgroups", show = True)
        c1 = 0
        if tdSql.checkDataV2(0, 4, "leader", True) == True:
            c1 = c1 + 1
        if tdSql.checkDataV2(1, 4, "leader", True) == True:
            c1 = c1 + 1
        if tdSql.checkDataV2(2, 4, "leader", True) == True:
            c1 = c1 + 1
        if c1 != 1:
            return 1

        c2 = 0
        if tdSql.checkDataV2(0, 7, "leader", True) == True:
            c2 = c2 + 1
        if tdSql.checkDataV2(1, 7, "leader", True) == True:
            c2 = c2 + 1
        if tdSql.checkDataV2(2, 7, "leader", True) == True:
            c2 = c2 + 1
        if c2 != 1:
            return 2

        c3 = 0
        if tdSql.checkDataV2(0, 10, "leader", True) == True:
            c3 = c3 + 1
        if tdSql.checkDataV2(1, 10, "leader", True) == True:
            c3 = c3 + 1
        if tdSql.checkDataV2(2, 10, "leader", True) == True:
            c3 = c3 + 1
        if c3 != 1:
            return 3

        # success
        return 0

    def execute_balance_leader_force(self, timeout=20, max_attempts=3):
        """Run "balance vgroup leader force" and recover from a stuck transaction.

        The client call only creates the transaction on the mnode and returns
        before it commits.  A stuck transaction would otherwise only be caught
        much later by checkTransactions() (100s timeout), so watch it here:
        if it is still alive after ``timeout`` seconds, kill it and re-issue
        the statement.

        Args:
            timeout (int): Seconds to wait for the transaction on each attempt.
            max_attempts (int): Upper bound on kill-and-retry cycles.

        Returns:
            bool: True once the transaction has finished.
        """
        sql = "balance vgroup leader force"
        for attempt in range(1, max_attempts + 1):
            # Execute once.  The poll below, not the client call, decides
            # whether the transaction actually completed.
            tdLog.info(f"attempt {attempt}/{max_attempts}: execute {sql}")
            tdSql.execute(sql)

            # Poll "show transactions" until it is empty or the timeout
            # expires.  queryTimes=1 keeps a transient query error from
            # stretching this 20s observation window.
            deadline = time.monotonic() + timeout
            while time.monotonic() < deadline:
                rows = tdSql.query("show transactions", queryTimes=1)
                if rows == 0:
                    tdLog.info(
                        f"{sql} transaction finished on attempt {attempt}"
                    )
                    return True
                tdLog.info(
                    f"{sql} transaction still running on attempt {attempt}, "
                    f"rows={rows}, remaining={int(deadline - time.monotonic())}s"
                )
                time.sleep(1)

            # Timeout: re-read the transaction IDs and kill them.  Killing is
            # required before retrying, otherwise the new statement fails with
            # a "Conflict transaction not completed" error.
            tdSql.query("show transactions", queryTimes=1)
            transaction_ids = [row[0] for row in tdSql.queryResult]
            tdLog.info(
                f"{sql} did not finish within {timeout}s on attempt {attempt}, "
                f"kill transactions: {transaction_ids}"
            )
            for transaction_id in transaction_ids:
                tdSql.execute(f"kill transaction {transaction_id}", queryTimes=1)

            # Wait until the killed transactions disappear from the mnode so
            # that the next attempt starts from a clean state.
            kill_deadline = time.monotonic() + timeout
            while time.monotonic() < kill_deadline:
                if tdSql.query("show transactions", queryTimes=1) == 0:
                    tdLog.info("killed transactions have been cleared")
                    break
                time.sleep(1)

        tdLog.exit(
            f"{sql} transaction still running after {max_attempts} attempts; "
            "give up"
        )

    def test_balance_leader(self):
        """balance leader

        1. -

        Catalog:
            - Database:Sync

        Since: v3.3.7.0

        Labels: common,ci,integration,functional

        Jira: TS-6480

        History:
            - 2025-9-24 dmchen init

        """

        clusterComCheck.checkDnodes(4)
        tdSql.execute(f"alter dnode 1 'supportVnodes' '0'")
        tdSql.execute(f"alter dnode 2 'supportVnodes' '4'")
        tdSql.execute(f"alter dnode 3 'supportVnodes' '4'")
        tdSql.execute(f"alter dnode 4 'supportVnodes' '4'")
        clusterComCheck.checkDnodeSupportVnodes(1, 0)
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

        tdSql.execute(f"create database d1 replica 3 vgroups 3")
        clusterComCheck.checkDbReady("d1")

        self.execute_balance_leader_force()

        clusterComCheck.checkTransactions()
        tdSql.query(f"show transactions")
        tdSql.checkRows(0)

        clusterComCheck.checkDbReady("d1")

        tdLog.info(f"========== step2")
        idx = -1
        for i in range(20):
            idx = self.check_balance_leader()
            if idx == 0:
                break
            time.sleep(1)
        if idx != 0:
            tdLog.exit(f"balance leader failed, dnode {idx} not found leader.")

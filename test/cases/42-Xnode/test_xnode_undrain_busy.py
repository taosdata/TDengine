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

"""
UNDRAIN busy-path coverage.

The taosd test harness installs test/ci/mock_xnoded.c before taosd starts.
In busy mode the mock rejects /xnode/undrain/<id> with HTTP 409, which lets
the test verify the SQL-level retryable error and that drain state is kept.
"""

import os
import uuid

import pytest

from new_test_framework.utils import tdLog, tdSql

XNODED_CI_MOCK_MODE = "busy"


class TestXnodeUndrainBusy:
    replicaVar = 1

    @classmethod
    def setup_class(cls):
        tdLog.debug(f"start to execute {__file__}")
        cls.suffix = uuid.uuid4().hex[:6]
        tdSql.prepare(
            dbname=f"xnode_undrain_busy_db_{cls.suffix}",
            drop=True,
            replica=cls.replicaVar,
        )

    def test_undrain_busy_keeps_drain(self):
        """UNDRAIN returns the retryable busy error and keeps drain state

        1. Create an xnode and drain it
        2. Call UNDRAIN while the mock returns busy
        3. Verify TSDB_CODE_MND_XNODE_BUSY and the persisted drain state

        Since: v3.4.4.6

        Labels: common,ci,integration,functional

        Jira: None

        History:
            - 2026-12-10 Created
        """
        if os.environ.get("XNODED_TEST_MOCK_MODE") != "busy":
            pytest.skip("requires XNODED_TEST_MOCK_MODE=busy")

        ep = f"xn-busy-{self.suffix}:6055"
        tdSql.execute(f"CREATE XNODE '{ep}' USER root PASS 'taosdata'", queryTimes=1)

        rs = tdSql.query("SHOW XNODES WHERE url = '{}'".format(ep), row_tag=True)
        assert len(rs) == 1, f"created xnode not found: {ep}"
        xnode_id = rs[0][0]

        tdSql.execute(f"DRAIN XNODE {xnode_id}", queryTimes=1)
        rs = tdSql.query(f"SHOW XNODES WHERE id = {xnode_id}", row_tag=True)
        assert rs[0][2] == "drain"

        tdSql.error(f"UNDRAIN XNODE {xnode_id}", expectedErrno=0x8000802E)

        rs = tdSql.query(f"SHOW XNODES WHERE id = {xnode_id}", row_tag=True)
        assert rs[0][2] == "drain", "busy undrain must not clear drain state"

        tdSql.execute(f"DROP XNODE FORCE {xnode_id}", queryTimes=1)

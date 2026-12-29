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
In busy mode the mock returns a sequence of business errors and malformed
responses before accepting the undrain request.
"""

import os
import time
import uuid

import pytest

from new_test_framework.utils import tdDnodes, tdLog, tdSql
from new_test_framework.utils.log_reader import LogReader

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

    @staticmethod
    def check_oversized_error_log(reader, xnode_id):
        prefix = f"xnoded undrain failed, node:{xnode_id}, HTTP status:409,"
        deadline = time.monotonic() + 5
        while time.monotonic() < deadline:
            for line in reader.read().splitlines():
                if prefix in line and "reason:error body exceeds 4096 bytes" in line:
                    assert "code:0x8000800c" in line.lower()
                    assert "XNODE_BUSY" not in line and '"error_id"' not in line
                    return
            time.sleep(0.1)
        pytest.fail(f"Missing oversized error diagnostic for {prefix}")

    def do_undrain_errors(self):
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

        tdSql.error(f"DRAIN XNODE {xnode_id}", expectedErrno=0x8000802E)
        for scenario, code in [
            ("busy", 0x8000802E),
            ("remaining jobs", 0x80008030),
            ("wrong media type", 0x8000800C),
            ("plain text", 0x8000800C),
            ("error in success response", 0x8000800C),
            ("HTTP gateway timeout", 0x8000800C),
            ("oversized error body", 0x8000800C),
        ]:
            reader = None
            if scenario == "oversized error body":
                reader = LogReader([os.path.join(tdDnodes.dnodes[0].logDir, "taosdlog.*")])
            detail = tdSql.error(f"UNDRAIN XNODE {xnode_id}", expectedErrno=code)
            if reader is not None:
                self.check_oversized_error_log(reader, xnode_id)
            if code == 0x80008030:
                assert f"Xnode {xnode_id} still has 3 job(s)" in detail, detail
            assert "error_id" not in detail, detail
            rs = tdSql.query(f"SHOW XNODES WHERE id = {xnode_id}", row_tag=True)
            assert rs[0][2] == "drain", f"{scenario} must not clear drain state"

        for _ in range(2):
            tdSql.execute(f"UNDRAIN XNODE {xnode_id}", queryTimes=1)
            tdSql.query(f"SHOW XNODES WHERE id = {xnode_id}")
            tdSql.checkRows(1)
            tdSql.checkData(0, 2, "unknown")
        tdSql.execute(f"DROP XNODE FORCE {xnode_id}", queryTimes=1)

    def test_undrain_busy_keeps_drain(self):
        """Preserve drain state until xnoded accepts UNDRAIN

        1. Reject repeated DRAIN and distinguish busy from remaining jobs
        2. Reject invalid responses without changing the persisted state
        3. Check that the 4097-byte response logs the limit without its body
        4. Verify UNDRAIN and its retry show unknown without a controller confirmation

        Catalog:
            - Xnode

        Since: v3.4.4.6

        Labels: common,ci,integration,functional

        Jira: None

        History:
            - 2026-12-10 Created
            - 2026-12-21 Cover structured errors and invalid responses
            - 2026-12-22 Check the oversized response diagnostic
            - 2026-12-23 sheyanjie Check the status after each successful UNDRAIN
        """
        self.do_undrain_errors()

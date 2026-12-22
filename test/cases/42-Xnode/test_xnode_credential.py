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
XNode daemon credential consistency tests.

Verifies that CREATE XNODE does not silently ignore a credential that differs
from the credential already stored for the xnoded daemon, while identical or
omitted credentials keep the previous behavior.
"""

import glob
import os
import re
import time
import uuid
from pathlib import Path

from new_test_framework.utils import tdDnodes, tdLog, tdSql

XNODED_CI_MOCK_MODE = "syntax"

TSDB_CODE_MND_XNODE_CREDENTIAL_MISMATCH = 0x802C
TSDB_CODE_MND_XNODE_URL_CANT_ACCESS = 0x8009
TOKEN = "vcUTCJ6spXeIVPFBvyuHlqgd9XgJHAFVoSqO6HLS4rUDLT2OgQxN96WMWBZpExJ"


class TestXnodeCredential:
    """CREATE XNODE credential consistency coverage"""

    replicaVar = 1

    @classmethod
    def setup_class(cls):
        tdLog.debug(f"start to execute {__file__}")
        cls.suffix = uuid.uuid4().hex[:6]
        tdSql.prepare(
            dbname=f"xnode_credential_db_{cls.suffix}",
            drop=True,
            replica=cls.replicaVar,
        )

    def wait_transaction_to_commit(self):
        cnt = 0
        while cnt < 3:
            cnt += 1
            rs = tdSql.query("show transactions", row_tag=True)
            if len(rs) <= 0:
                break
            tdLog.info(f"wait {cnt} times {rs} transactions to finish")
            time.sleep(3)

    def show_xnode(self, endpoint):
        return tdSql.query(f"SHOW XNODES WHERE url = '{endpoint}'", row_tag=True)

    def check_rotation_timeout(self):
        data_dir = tdDnodes.dnodes[0].dataDir
        if isinstance(data_dir, list):
            data_dir = data_dir[0].split()[0]
        configured_delay = os.environ.get("XNODED_TEST_MOCK_DELAY_FILE")
        delay_file = (
            Path(configured_delay)
            if configured_delay
            else Path(data_dir) / ".taosxnoded.sock.listen-delay"
        )
        rotation_sql = f"ALTER XNODE SET TOKEN '{TOKEN}'"
        endpoint = f"mock-rotated-credential-{self.suffix}-timeout:6055"
        create_sql = f"CREATE XNODE '{endpoint}' TOKEN '{TOKEN}'"
        try:
            delay_file.write_text("1500", encoding="ascii")
            tdSql.execute(rotation_sql, queryTimes=1)
            tdSql.execute(create_sql, queryTimes=1)
            tdSql.execute(f"DROP XNODE FORCE '{endpoint}'", queryTimes=1)

            delay_file.write_text("12000", encoding="ascii")
            tdSql.execute(rotation_sql, queryTimes=1)
            tdSql.error(create_sql, expectedErrno=TSDB_CODE_MND_XNODE_URL_CANT_ACCESS)
            assert not self.show_xnode(endpoint)
        finally:
            delay_file.unlink(missing_ok=True)
        tdSql.execute("RESTART XNODE", queryTimes=1)
        tdSql.execute(create_sql, queryTimes=1)
        tdSql.execute(f"DROP XNODE FORCE '{endpoint}'", queryTimes=1)

    def read_taosd_logs(self):
        """Return the current taosd log text from the first dnode."""
        log_dir = tdDnodes.dnodes[0].logDir
        chunks = []
        for path in sorted(glob.glob(os.path.join(log_dir, "taosdlog.*"))):
            with open(path, "rb") as log_file:
                chunks.append(log_file.read().decode("utf-8", "ignore"))
        return "\n".join(chunks)

    def log_match_count(self, pattern):
        return len(re.findall(pattern, self.read_taosd_logs()))

    def wait_new_log_match(self, pattern, previous_count, timeout=10.0):
        """Wait until the taosd log contains a new match for pattern and return the last match."""
        deadline = time.time() + timeout
        while time.time() < deadline:
            matches = re.findall(pattern, self.read_taosd_logs())
            if len(matches) > previous_count:
                return matches[-1]
            time.sleep(0.2)
        raise AssertionError(f"timed out waiting for taosd log pattern: {pattern}")

    def test_create_xnode_credential_mismatch(self):
        """CREATE XNODE rejects a credential that differs from the stored one

        1. Create the first XNode with USER/PASS to seed the daemon credential
        2. Create with a different password and verify 0x802C, no XNode row
        3. Create with the identical USER/PASS and verify success
        4. Create with a token while USER/PASS is stored and verify 0x802C
        5. Switch to a token and immediately create against xnoded using the new credential
        6. Create with the identical token (success) and a different token (0x802C)
        7. Create without a credential and verify the stored credential is reused
        8. Delay the replacement daemon and verify successful waiting, timeout without metadata, and recovery
        9. Drop the created XNodes

        Since: v3.4.4.2

        Labels: common,ci,integration,functional

        Jira: 7184724552

        History:
            - 2026-11-30 She Yanjie Created
        """
        created = []
        ep_seed = f"cred-{self.suffix}-1:6055"
        create_log_count = self.log_match_count(r"create xnode user pass, id:\d+")
        tdSql.execute(f"CREATE XNODE '{ep_seed}' USER root PASS 'taosdata'", queryTimes=1)
        self.wait_transaction_to_commit()
        created.append(ep_seed)
        assert len(self.show_xnode(ep_seed)) == 1
        create_id = self.wait_new_log_match(r"create xnode user pass, id:(\d+)", create_log_count)

        ep_mismatch = f"cred-{self.suffix}-2:6055"
        tdSql.error(
            f"CREATE XNODE '{ep_mismatch}' USER root PASS 'taosdata1'",
            expectedErrno=TSDB_CODE_MND_XNODE_CREDENTIAL_MISMATCH,
            expectErrInfo="does not match",
            fullMatched=False,
        )
        assert len(self.show_xnode(ep_mismatch)) == 0

        ep_same = f"cred-{self.suffix}-3:6055"
        tdSql.execute(f"CREATE XNODE '{ep_same}' USER root PASS 'taosdata'", queryTimes=1)
        self.wait_transaction_to_commit()
        created.append(ep_same)
        assert len(self.show_xnode(ep_same)) == 1

        ep_token_mismatch = f"cred-{self.suffix}-4:6055"
        tdSql.error(
            f"CREATE XNODE '{ep_token_mismatch}' TOKEN '{TOKEN}'",
            expectedErrno=TSDB_CODE_MND_XNODE_CREDENTIAL_MISMATCH,
            expectErrInfo="does not match",
            fullMatched=False,
        )
        assert len(self.show_xnode(ep_token_mismatch)) == 0

        alter_log_count = self.log_match_count(r"alter xnode user pass, target id:\d+")
        ep_token_same = f"mock-rotated-credential-{self.suffix}-6:6055"
        tdSql.execute(f"ALTER XNODE SET TOKEN '{TOKEN}'", queryTimes=1)
        tdSql.execute(f"CREATE XNODE '{ep_token_same}' TOKEN '{TOKEN}'", queryTimes=1)
        created.append(ep_token_same)
        self.wait_transaction_to_commit()
        assert len(self.show_xnode(ep_token_same)) == 1
        alter_id = self.wait_new_log_match(r"alter xnode user pass, target id:(\d+)", alter_log_count)
        assert alter_id == create_id, (
            f"ALTER XNODE must update credential row {create_id}, but targeted row {alter_id}"
        )

        ep_user_after_token = f"cred-{self.suffix}-5:6055"
        tdSql.error(
            f"CREATE XNODE '{ep_user_after_token}' USER root PASS 'taosdata'",
            expectedErrno=TSDB_CODE_MND_XNODE_CREDENTIAL_MISMATCH,
            expectErrInfo="does not match",
            fullMatched=False,
        )
        assert len(self.show_xnode(ep_user_after_token)) == 0

        ep_token_diff = f"cred-{self.suffix}-7:6055"
        tdSql.error(
            f"CREATE XNODE '{ep_token_diff}' TOKEN '{TOKEN}x'",
            expectedErrno=TSDB_CODE_MND_XNODE_CREDENTIAL_MISMATCH,
            expectErrInfo="does not match",
            fullMatched=False,
        )
        assert len(self.show_xnode(ep_token_diff)) == 0

        ep_no_credential = f"cred-{self.suffix}-8:6055"
        tdSql.execute(f"CREATE XNODE '{ep_no_credential}'", queryTimes=1)
        self.wait_transaction_to_commit()
        created.append(ep_no_credential)
        assert len(self.show_xnode(ep_no_credential)) == 1

        if os.getenv("XNODED_TEST_MOCK_MODE") == XNODED_CI_MOCK_MODE:
            self.check_rotation_timeout()

        for endpoint in created:
            tdSql.execute(f"DROP XNODE FORCE '{endpoint}'", queryTimes=1)
        self.wait_transaction_to_commit()
        tdLog.success("CREATE XNODE credential consistency tests passed")

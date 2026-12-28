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

import os
import subprocess

from new_test_framework.utils import tdCom, tdLog


class TestTmqCommitCursor:
    def setup_class(cls):
        tdLog.debug(f"start to execute {__file__}")

    def do_detached_cursor_commit(self):
        binary = os.path.join(tdCom.taos_bin_path,
                              "tmq_commit_cursor_test")
        tdLog.info(f"run {binary}")
        completed = subprocess.run(
            [binary],
            stdout=subprocess.PIPE,
            stderr=subprocess.STDOUT,
            text=True,
            timeout=300,
            check=False,
        )
        tdLog.info(completed.stdout)
        assert completed.returncode == 0, (
            f"tmq_commit_cursor_test failed with code "
            f"{completed.returncode}")
        print("tmq commit cursor integration ................ [ passed ]")

    def test_tmq_commit_cursor(self):
        """Detached TMQ commit cursor checkpoints

        1. Commit WAL cursors forward and backward without moving poll state
        2. Rebuild a consumer from the older checkpoint and reject stale cursors
        3. Commit snapshot cursors with a variable-length primary key
        4. Reject malformed cursors without changing checkpoints

        Catalog:
            - DataSubscription

        Since: v3.5.0.0

        Labels: common,ci,integration,functional

        Jira: None

        History:
            - 2026-12-02 WangMingming Add detached commit cursor coverage
        """
        self.do_detached_cursor_commit()

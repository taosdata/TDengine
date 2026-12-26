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

import json
import os
import time

from new_test_framework.utils import tdLog, tdSql, tdDnodes


class TestLogDirPersistedRestart:
    """logDir must follow taos.cfg across restarts.

    logDir is CFG_DYN_NONE: it can never be changed with ALTER, so the value
    taos.cfg/environment/default resolved at this boot is the only source of
    truth. The dnode still persists every local config item to
    data/dnode/config/local.json, and cfgDeserialize() used to restore that
    snapshot over the freshly-loaded value on the next boot. The effect
    (TD-7203825675) was that moving logDir in taos.cfg took effect for the log
    files themselves but kept reporting the previous boot's path through
    information_schema.ins_dnode_variables / SHOW DNODE VARIABLES.
    """

    def setup_class(cls):
        tdLog.debug(f"start to execute {__file__}")

    def _log_dir_candidates(self, index):
        """Two log dirs next to the fixture's own one, both on the same disk."""
        dnode = tdDnodes.dnodes[index - 1]
        base = os.path.dirname(dnode.logDir.rstrip("/\\"))
        return dnode, [os.path.join(base, name) for name in ("log", "log-alt")]

    def _set_log_dir(self, dnode, value):
        """Point taos.cfg at ``value`` and keep the fixture's own view in sync.

        dnode.cfg() only appends, and cfgLoadFromCfgFile applies every line in
        file order, so appending a second logDir would be the value that wins
        and would keep working even for a build without the fix. Rewriting the
        single line keeps the case honest about what it changes.

        dnode.logDir is what tdDnodes.start() tails for the "from offline to
        online" marker, so it has to follow the configured directory; otherwise
        the readiness wait looks at a file the dnode no longer writes.
        """
        with open(dnode.cfgPath) as f:
            lines = f.readlines()
        kept = [ln for ln in lines
                if not ln.split() or ln.split()[0].lower() != "logdir"]
        kept.append(f"logDir {value}\n")
        with open(dnode.cfgPath, "w") as f:
            f.writelines(kept)
        dnode.logDir = value

    @staticmethod
    def _same_path(reported, expected):
        """Compare two directory paths the way the platform names them.

        taosSetClientLogCfg() runs the configured value through taosExpandDir(),
        so the reported string is the expanded form: absolute, but otherwise the
        operator's spelling. normcase handles the Windows drive-letter case and
        separator differences, normpath the redundant separators or '.' segments.
        """
        def norm(path):
            return os.path.normcase(os.path.normpath(str(path)))
        return norm(reported) == norm(expected)

    @staticmethod
    def _reported_log_dir():
        """logDir as reported by ins_dnode_variables for dnode 1."""
        tdSql.query("select `value` from information_schema.ins_dnode_variables "
                    "where name = 'logDir' and dnode_id = 1")
        tdSql.checkRows(1)
        return str(tdSql.getData(0, 0))

    @staticmethod
    def _persisted_log_dir(index):
        """logDir as persisted in the dnode's local.json."""
        data_dir = tdDnodes.dnodes[index - 1].dataDir[0].split(" ")[0]
        path = os.path.join(data_dir, "dnode", "config", "local.json")
        with open(path) as f:
            return json.load(f)["configs"].get("logDir")

    def _wait_persisted_log_dir(self, index, expected, timeout=60.0):
        """Poll local.json until it holds ``expected``.

        The dnode rewrites local.json from the live SConfig values once its
        startup config sync with the mnode succeeds, which happens shortly
        after the dnode reports online rather than at the same instant.
        """
        deadline = time.monotonic() + timeout
        while True:
            persisted = self._persisted_log_dir(index)
            if persisted is not None and self._same_path(persisted, expected):
                return persisted
            if time.monotonic() >= deadline:
                raise AssertionError(
                    f"local.json still persists logDir={persisted!r} after {timeout:.0f}s, "
                    f"expected {expected!r}")
            time.sleep(0.5)

    @staticmethod
    def _restart(index):
        tdDnodes.stop(index)
        time.sleep(2)
        tdDnodes.start(index)
        time.sleep(5)

    def do_logdir_follows_config_file(self):
        dnode, (dir_first, dir_second) = self._log_dir_candidates(1)
        original = dnode.logDir
        tdLog.info(f"original logDir: {original}")

        for path in (dir_first, dir_second):
            os.makedirs(path, exist_ok=True)

        try:
            # --- baseline: the fixture's own logDir, persisted on first boot ---
            first = self._reported_log_dir()
            tdLog.info(f"baseline reported logDir: {first}")
            assert self._same_path(first, original), (
                f"baseline logDir mismatch: {first} != {original}")

            # --- move logDir and restart: the reported value must move too ---
            tdLog.info(f"restart with logDir changed to {dir_second}")
            self._set_log_dir(dnode, dir_second)
            self._restart(1)

            reported = self._reported_log_dir()
            tdLog.info(f"reported logDir after restart: {reported}")
            assert self._same_path(reported, dir_second), (
                "logDir from taos.cfg was not reported after restart; "
                f"reported {reported!r}, expected {dir_second!r}")

            # The value must also be the one actually in effect: the dnode's log
            # files are created under the configured directory at startup.
            logs = os.listdir(dir_second)
            tdLog.info(f"files under new logDir: {sorted(logs)[:5]}")
            assert any(name.startswith("taosdlog") for name in logs), (
                f"no taosd log files under {dir_second}, got {sorted(logs)[:5]}")

            # And the stale path must no longer be persisted, so a later boot
            # cannot resurrect it.
            persisted = self._wait_persisted_log_dir(1, dir_second)
            tdLog.info(f"persisted logDir: {persisted}")

            # --- move it a second time, to prove the first restart was not a one-off ---
            tdLog.info(f"restart with logDir changed to {dir_first}")
            self._set_log_dir(dnode, dir_first)
            self._restart(1)
            reported = self._reported_log_dir()
            tdLog.info(f"reported logDir after second restart: {reported}")
            assert self._same_path(reported, dir_first), (
                f"logDir did not follow the second taos.cfg change; reported {reported!r}, "
                f"expected {dir_first!r}")
        finally:
            # Put the fixture's logDir back and restart, so later cases in the
            # same session see the cluster it expects.
            tdLog.info(f"restore logDir to {original}")
            self._set_log_dir(dnode, original)
            self._restart(1)

        print("logDir follows taos.cfg across restarts ..... [ passed ]")

    def test_logdir_persisted_restart(self):
        """logDir change in taos.cfg must be reported after restart

        1. Read logDir from information_schema.ins_dnode_variables on a fresh dnode
        2. Restart the dnode with a different logDir in taos.cfg and verify the
           reported value, the actual log files and the persisted local.json all
           reflect the new directory
        3. Move logDir again and restart, to rule out a single-restart artifact

        Catalog:
            - ManageNodes:Dnode

        Since: v3.5.0.0

        Labels: common,ci,integration,functional

        Jira: TD-7203825675

        History:
            - 2026-12-10 Beryl Reproduce the stale logDir reported by
              ins_dnode_variables after a config-file change and restart
        """
        self.do_logdir_follows_config_file()

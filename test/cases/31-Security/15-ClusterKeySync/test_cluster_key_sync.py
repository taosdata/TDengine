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

"""Cluster key sync for taosk (see docs FS 2026-11-30-taosk-key-sync).

Each test builds its own tiny cluster of real taosd processes (no shared framework cluster), because
the scenarios need per-node control over key generation, stop and restart.
"""

import glob
import os
import shutil
import signal
import subprocess
import tempfile
import time
from pathlib import Path

import pytest

BASE_PORT = 6930
MARKER = "keysync.confirmed"


def _find_bin(name):
    root = Path(__file__).resolve().parents[4]
    for c in (os.environ.get(name.upper() + "_BIN"),
              root.parents[1] / "debug/build/bin" / name,
              root / "debug/build/bin" / name,
              shutil.which(name)):
        if c and Path(c).is_file():
            return str(c)
    return None


class Node:
    def __init__(self, base, idx, extra_cfg=""):
        self.idx = idx
        self.port = BASE_PORT + (idx - 1) * 100
        self.dir = os.path.join(base, f"n{idx}")
        self.cfg = os.path.join(self.dir, "cfg")
        self.data = os.path.join(self.dir, "data")
        self.log = os.path.join(self.dir, "log")
        for d in (self.cfg, self.data, self.log):
            os.makedirs(d, exist_ok=True)
        with open(os.path.join(self.cfg, "taos.cfg"), "w") as f:
            f.write(f"firstEp localhost:{BASE_PORT}\nfqdn localhost\nserverPort {self.port}\n"
                    f"dataDir {self.data}\nlogDir {self.log}\ndDebugFlag 143\nmDebugFlag 143\n"
                    f"{extra_cfg}")
        self.proc = None

    @property
    def keydir(self):
        return os.path.join(self.data, "dnode", "config")

    def gen_keys(self):
        subprocess.run([TAOSK, "-c", self.cfg, "--encrypt-server", "--encrypt-database", "--encrypt-config",
                        "--encrypt-metadata", "--encrypt-data"], check=True, capture_output=True, timeout=60)

    def start(self):
        self.proc = subprocess.Popen([TAOSD, "-c", self.cfg], stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)

    def alive(self):
        return self.proc is not None and self.proc.poll() is None

    def stop(self):
        if self.alive():
            self.proc.send_signal(signal.SIGINT)
            try:
                self.proc.wait(30)
            except subprocess.TimeoutExpired:
                self.proc.kill()

    def marker(self):
        p = os.path.join(self.keydir, MARKER)
        return open(p).read().split()[0] if os.path.exists(p) else None

    def backups(self):
        return sorted(glob.glob(os.path.join(self.keydir, "master.bin.bak.*")))

    def logtext(self):
        out = ""
        for f in glob.glob(os.path.join(self.log, "taosdlog*")):
            out += open(f, errors="ignore").read()
        return out

    def wait_log(self, needle, timeout=60):
        end = time.time() + timeout
        while time.time() < end:
            if needle in self.logtext():
                return True
            time.sleep(1)
        return False

    def wait_exit(self, timeout=60):
        try:
            self.proc.wait(timeout)
            return True
        except subprocess.TimeoutExpired:
            return False


TAOSD = _find_bin("taosd")
TAOSK = _find_bin("taosk")
TAOS = _find_bin("taos")
pytestmark = pytest.mark.skipif(not (TAOSD and TAOSK and TAOS), reason="taosd/taosk/taos binaries not found")


def _sql(node, sql):
    return subprocess.run([TAOS, "-c", node.cfg, "-s", sql], capture_output=True, text=True, timeout=60).stdout


def _wait_ready(node, count, timeout=90):
    end = time.time() + timeout
    while time.time() < end:
        if _sql(node, "select count(*) from information_schema.ins_dnodes where status='ready'").count(str(count)):
            return True
        time.sleep(2)
    return False


@pytest.fixture
def work():
    d = tempfile.mkdtemp(prefix="keysync_")
    nodes = []
    yield d, nodes
    for n in nodes:
        n.stop()
    shutil.rmtree(d, ignore_errors=True)


def _three_nodes_with_own_keys(d, nodes):
    for i in (1, 2, 3):
        n = Node(d, i)
        n.gen_keys()
        nodes.append(n)
    nodes[0].start()
    assert nodes[0].wait_log("this dnode is the key authority"), "dnode1 must confirm its own keys"
    for n in nodes[1:]:
        n.start()
    for n in nodes[1:]:
        _sql(nodes[0], f"create dnode 'localhost:{n.port}'")
    assert _wait_ready(nodes[0], 3)


class TestClusterKeySync:
    def test_independent_keys_converge_to_authority(self, work):
        """Three nodes with independently generated keys converge to the authority's keys on startup.

        Each node runs taosk separately, producing the same keyVersion but different key content.
        After all three start, dnode 2 and 3 hold the authority's (dnode 1's) keys, the overwritten
        nodes each keep one backup set, and the authority itself has no backup.

        Catalog:
            - Security

        Since: v3.5.0.0

        Labels: common

        Jira: None

        History:
            - 2026-11-30 xiao-77 Created for taosk startup key sync

        """
        d, nodes = work
        _three_nodes_with_own_keys(d, nodes)
        fp = nodes[0].marker()
        assert fp and len(fp) == 64
        assert nodes[1].marker() == fp
        assert nodes[2].marker() == fp
        assert nodes[0].backups() == []
        assert len(nodes[1].backups()) == 1 and len(nodes[2].backups()) == 1

    def test_restart_forces_sync_even_if_version_equal(self, work):
        """A node with replaced keys is overwritten again on restart even when keyVersion matches.

        The old logic only compared keyVersion and left a same-version but different-content key
        alone, allowing a persistent split. After replacing dnode 2's key files and restarting,
        it must receive the authority's keys and produce a new backup.

        Catalog:
            - Security

        Since: v3.5.0.0

        Labels: common

        Jira: None

        History:
            - 2026-11-30 xiao-77 Created for taosk startup key sync

        """
        d, nodes = work
        _three_nodes_with_own_keys(d, nodes)
        fp = nodes[0].marker()
        assert fp and len(fp) == 64
        n2 = nodes[1]
        n2.stop()
        n2.proc.wait()
        # The config snapshot written by the previous run is encrypted with the cluster keys;
        # the freshly generated keys are loaded before startup key sync runs, so the old
        # global/local/stype files would fail to decrypt during dmMain's config load.
        for f in ("master.bin", "derived.bin", MARKER, "global.json", "local.json", "stype.json"):
            p = os.path.join(n2.keydir, f)
            if os.path.exists(p):
                os.remove(p)
        n2.gen_keys()
        assert n2.marker() is None
        before = len(n2.backups())
        # Keep earlier logs for diagnostics without matching a previous startup.
        shutil.move(n2.log, n2.log + ".before_restart")
        os.makedirs(n2.log)
        n2.start()
        # A marker alone can precede a startup failure or be repaired in the background.
        started = "The daemon initialized successfully"
        marker_error = "failed to write key confirmed marker"
        deadline = time.monotonic() + 60
        while time.monotonic() < deadline:
            logs = n2.logtext()
            if not n2.alive() or started in logs or marker_error in logs:
                break
            time.sleep(1)
        logs = n2.logtext()
        assert started in logs and marker_error not in logs, (
            f"dnode2 did not complete startup with confirmed keys: "
            f"returncode={n2.proc.poll()}, logs:\n{logs}"
        )
        assert n2.marker() == fp, (
            f"dnode2 did not confirm the authority's keys after restart: "
            f"marker={n2.marker()!r}, returncode={n2.proc.poll()}, logs:\n{n2.logtext()}"
        )
        assert len(n2.backups()) == before + 1
        assert n2.alive()

    def test_authority_is_not_mnode_leader_dependent(self, work):
        """Cluster fingerprint stays stable across full restarts regardless of which node leads mnode.

        After all three nodes are stopped and restarted one by one, every node must still hold the
        original authority fingerprint, and no node accumulates more than one backup set.

        Catalog:
            - Security

        Since: v3.5.0.0

        Labels: common

        Jira: None

        History:
            - 2026-11-30 xiao-77 Created for taosk startup key sync

        """
        d, nodes = work
        _three_nodes_with_own_keys(d, nodes)
        fp = nodes[0].marker()
        for n in reversed(nodes):
            n.stop()
        for n in nodes:
            n.start()
            time.sleep(5)
        assert _wait_ready(nodes[0], 3)
        assert [n.marker() for n in nodes] == [fp] * 3
        assert all(len(n.backups()) <= 1 for n in nodes)

    def test_authority_down_confirmed_node_still_starts(self, work):
        """A confirmed node restarts with its local keys while the authority is down.

        With dnode 1 stopped, a node holding a confirmed marker matching its local keys must
        restart, keep its marker, and stay alive, logging that it starts with previously
        confirmed local keys.

        Catalog:
            - Security

        Since: v3.5.0.0

        Labels: common

        Jira: None

        History:
            - 2026-11-30 xiao-77 Created for taosk startup key sync

        """
        d, nodes = work
        _three_nodes_with_own_keys(d, nodes)
        fp = nodes[1].marker()
        for n in nodes:
            n.stop()
        nodes[1].start()
        assert nodes[1].wait_log("start with the previously confirmed local keys", 90)
        time.sleep(3)
        assert nodes[1].alive()
        assert nodes[1].marker() == fp

    def test_authority_down_unconfirmed_node_times_out(self, work):
        """An unconfirmed node refuses to start when no key source is reachable within the timeout.

        A node whose keys were never confirmed by the cluster must not start if the authority is
        unreachable. It retries for keySyncStartupTimeout seconds, then exits with a non-zero
        return code, and must not leave a confirmed marker behind.

        Catalog:
            - Security

        Since: v3.5.0.0

        Labels: common

        Jira: None

        History:
            - 2026-11-30 xiao-77 Created for taosk startup key sync

        """
        d, _ = work
        n = Node(d, 2, extra_cfg="keySyncStartupTimeout 3\n")
        n.gen_keys()
        n.start()
        assert n.wait_exit(60), "taosd should exit after keySyncStartupTimeout"
        assert n.proc.returncode != 0
        assert "startup key sync failed" in n.logtext()
        assert n.marker() is None

    def test_tampered_keys_refuse_to_start(self, work):
        """A node whose confirmed marker no longer matches its key files refuses to start.

        When all sources are unreachable and the confirmed marker fingerprint does not match the
        local key files (simulating an accidental or malicious replacement), taosd must exit
        with a non-zero return code and log that the keys differ from the confirmed ones.

        Catalog:
            - Security

        Since: v3.5.0.0

        Labels: common

        Jira: None

        History:
            - 2026-11-30 xiao-77 Created for taosk startup key sync

        """
        d, nodes = work
        _three_nodes_with_own_keys(d, nodes)
        n2 = nodes[1]
        for n in nodes:
            n.stop()
        with open(os.path.join(n2.keydir, MARKER), "w") as f:
            f.write("0" * 64 + " 0\n")
        n2.start()
        assert n2.wait_exit(90)
        assert n2.proc.returncode != 0
        assert "differ from the confirmed ones" in n2.logtext()

    def test_backup_retention(self, work):
        """keySyncBackupKeep limits the number of backup sets left by repeated key overwrites.

        With keySyncBackupKeep set to 2, after four cycles of overwrite the number of backup
        sets on disk must not exceed 2, confirming that the oldest backups are pruned.

        Catalog:
            - Security

        Since: v3.5.0.0

        Labels: common

        Jira: None

        History:
            - 2026-11-30 xiao-77 Created for taosk startup key sync

        """
        d, nodes = work
        for i in (1, 2):
            n = Node(d, i, extra_cfg="keySyncBackupKeep 2\n" if i == 2 else "")
            n.gen_keys()
            nodes.append(n)
        nodes[0].start()
        assert nodes[0].wait_log("this dnode is the key authority")
        n2 = nodes[1]
        for _ in range(4):
            n2.start()
            assert n2.wait_log("startup key sync", 60)
            n2.stop()
            n2.proc.wait()
            for f in ("master.bin", "derived.bin", MARKER):
                p = os.path.join(n2.keydir, f)
                if os.path.exists(p):
                    os.remove(p)
            n2.gen_keys()
            time.sleep(1.1)  # backup names carry a one-second timestamp
        assert len(n2.backups()) <= 2

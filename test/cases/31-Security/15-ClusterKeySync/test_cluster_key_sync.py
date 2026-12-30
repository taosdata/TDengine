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
import hashlib
import json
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
    def __init__(self, base, idx, extra_cfg="", encrypt_config=True):
        self.idx = idx
        self.encrypt_config = encrypt_config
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
        args = [TAOSK, "-c", self.cfg, "--encrypt-server", "--encrypt-database",
                "--encrypt-metadata", "--encrypt-data"]
        if self.encrypt_config:
            args.append("--encrypt-config")
        subprocess.run(args, check=True, capture_output=True, timeout=60)

    def replace_keys(self):
        assert not self.alive(), "stop the node before replacing keys"
        # Preserve identity and config snapshots; replacement scenarios keep CFG_KEY disabled.
        assert not self.encrypt_config, "key replacement requires readable startup metadata"
        for name in ("master.bin", "derived.bin", MARKER):
            path = Path(self.keydir) / name
            if path.exists():
                path.unlink()
        self.gen_keys()

    def start(self):
        self.proc = subprocess.Popen(
            [TAOSD, "-c", self.cfg],
            stdout=subprocess.DEVNULL,
            stderr=subprocess.DEVNULL,
            creationflags=(
                subprocess.CREATE_NEW_PROCESS_GROUP if os.name == "nt" else 0
            ),
        )

    def alive(self):
        return self.proc is not None and self.proc.poll() is None

    def stop(self):
        if self.alive():
            try:
                # Windows cannot deliver POSIX SIGINT through Popen.send_signal.
                # Start the node in its own process group and ask it to stop
                # with CTRL_BREAK_EVENT instead.
                self.proc.send_signal(
                    signal.CTRL_BREAK_EVENT if os.name == "nt" else signal.SIGINT
                )
            except (OSError, ValueError):
                self.proc.terminate()
            try:
                self.proc.wait(30)
            except subprocess.TimeoutExpired:
                self.proc.kill()
                self.proc.wait()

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

    def wait_identity(self, require_dnode_info=False, timeout=90):
        dnode_dir = Path(self.data) / "dnode"
        deadline = time.monotonic() + timeout
        while time.monotonic() < deadline:
            assert self.alive(), f"dnode{self.idx} exited before persisting its identity"
            try:
                identity = json.loads((dnode_dir / "dnode.json").read_text())
                info_ready = not require_dnode_info or (dnode_dir / "dnode.info").stat().st_size > 0
                if identity.get("dnodeId") == self.idx and identity.get("clusterId") and info_ready:
                    return identity
            except (FileNotFoundError, json.JSONDecodeError):
                # Status responses may still be creating the local identity.
                pass
            time.sleep(1)
        raise AssertionError(f"dnode{self.idx} did not persist its startup metadata")


TAOSD = _find_bin("taosd")
TAOSK = _find_bin("taosk")
TAOS = _find_bin("taos")
pytestmark = pytest.mark.skipif(not (TAOSD and TAOSK and TAOS), reason="taosd/taosk/taos binaries not found")


def _sql(node, sql):
    return subprocess.run([TAOS, "-c", node.cfg, "-s", sql], capture_output=True, text=True, timeout=60).stdout


def _wait_ready(node, count, timeout=90):
    end = time.time() + timeout
    while time.time() < end:
        output = _sql(node, "select count(*) from information_schema.ins_dnodes where status='ready'")
        # Match the complete single-column result, excluding the query timing.
        if any(line.strip().strip("|").strip() == str(count) for line in output.splitlines()):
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


def _three_nodes_with_own_keys(d, nodes, encrypt_config=True):
    for i in (1, 2, 3):
        n = Node(d, i, encrypt_config=encrypt_config)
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
        it must receive the authority's keys and produce a new backup. Config encryption is
        disabled from the first start so retained node metadata is readable before key sync.

        Catalog:
            - Security

        Since: v3.5.0.0

        Labels: common

        Jira: None

        History:
            - 2026-11-30 xiao-77 Created for taosk startup key sync

        """
        self.do_restart_forces_sync_even_if_version_equal(work)

    def do_restart_forces_sync_even_if_version_equal(self, work):
        d, nodes = work
        # All nodes must omit CFG_KEY: startup sync also copies the authority's config key.
        _three_nodes_with_own_keys(d, nodes, encrypt_config=False)
        fp = nodes[0].marker()
        assert fp and len(fp) == 64
        n2 = nodes[1]
        authority_identity = nodes[0].wait_identity()
        # The same binary creates dnode.info before dnode.json unless its build skips it.
        require_dnode_info = (Path(nodes[0].data) / "dnode" / "dnode.info").is_file()
        persisted_identity = n2.wait_identity(require_dnode_info=require_dnode_info)
        assert persisted_identity["clusterId"] == authority_identity["clusterId"]
        n2.stop()
        n2.proc.wait()
        dnode_dir = Path(n2.data) / "dnode"
        identity_path = dnode_dir / "dnode.json"
        identity = json.loads(identity_path.read_text())
        for field in ("dnodeId", "clusterId"):
            assert identity[field] == persisted_identity[field], f"shutdown changed {field}"
        # Config snapshots depend on which config responses arrived before shutdown.
        metadata_paths = [identity_path]
        info_path = dnode_dir / "dnode.info"
        if require_dnode_info or info_path.exists():
            metadata_paths.append(info_path)
        metadata_paths.extend(path for path in Path(n2.keydir).glob("*.json"))
        # Keep non-sensitive digests so failures never dump persisted config contents.
        metadata = {}
        for path in metadata_paths:
            assert path.stat().st_size > 0, f"empty startup metadata: {path.name}"
            metadata[path] = hashlib.sha256(path.read_bytes()).digest()
        n2.replace_keys()
        for path, digest in metadata.items():
            assert hashlib.sha256(path.read_bytes()).digest() == digest, f"key replacement changed {path.name}"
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
        restarted_identity = json.loads(identity_path.read_text())
        for field in ("dnodeId", "clusterId"):
            assert restarted_identity[field] == identity[field], f"restart changed {field}"
        print("same-version key replacement ......................... [ passed ]")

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
        Config encryption stays disabled so each replacement can reach startup key sync.

        Catalog:
            - Security

        Since: v3.5.0.0

        Labels: common

        Jira: None

        History:
            - 2026-11-30 xiao-77 Created for taosk startup key sync

        """
        self.do_backup_retention(work)

    def do_backup_retention(self, work):
        d, nodes = work
        for i in (1, 2):
            n = Node(d, i, extra_cfg="keySyncBackupKeep 2\n" if i == 2 else "", encrypt_config=False)
            n.gen_keys()
            nodes.append(n)
        nodes[0].start()
        assert nodes[0].wait_log("this dnode is the key authority")
        n2 = nodes[1]
        fp = nodes[0].marker()
        assert fp and len(fp) == 64
        for cycle in range(4):
            n2.start()
            assert n2.wait_log("The daemon initialized successfully", 60)
            assert n2.alive()
            assert n2.marker() == fp
            assert len(n2.backups()) == min(cycle + 1, 2)
            n2.stop()
            n2.proc.wait()
            n2.replace_keys()
            shutil.move(n2.log, n2.log + f".cycle{cycle}")
            os.makedirs(n2.log)
            time.sleep(1.1)  # backup names carry a one-second timestamp
        assert len(n2.backups()) <= 2
        print("key backup retention ......................... [ passed ]")

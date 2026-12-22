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

"""Key-confirmed marker write and backup file creation on taosd startup.

Each test manages its own taosd process so that startup key-confirmation and
backup logic can be exercised in isolation without touching a shared cluster.
"""

import glob
import os
import re
import shutil
import signal
import subprocess
import tempfile
import time
from pathlib import Path

import pytest

BASE_PORT = 7120
KEY_FINGERPRINT_HEX_LEN = 64
MARKER = "keysync.confirmed"


def _find_bin(name):
    root = Path(__file__).resolve().parents[4]
    for c in (
        os.environ.get(name.upper() + "_BIN"),
        root.parents[1] / "debug/build/bin" / name,
        root / "debug/build/bin" / name,
        shutil.which(name),
    ):
        if c and Path(c).is_file():
            return str(c)
    return None


TAOSD = _find_bin("taosd")
TAOSK = _find_bin("taosk")
pytestmark = pytest.mark.skipif(
    not (TAOSD and TAOSK), reason="taosd/taosk binaries not found"
)


# --- node helper ---


class _Node:
    def __init__(self, base, idx, first_ep_port=None):
        self.port = BASE_PORT + (idx - 1) * 100
        self.first_ep_port = first_ep_port if first_ep_port else self.port
        self.dir = os.path.join(base, f"n{idx}")
        self.cfg = os.path.join(self.dir, "cfg")
        self.data = os.path.join(self.dir, "data")
        self.log = os.path.join(self.dir, "log")
        for d in (self.cfg, self.data, self.log):
            os.makedirs(d, exist_ok=True)
        with open(os.path.join(self.cfg, "taos.cfg"), "w") as f:
            f.write(
                f"firstEp localhost:{self.first_ep_port}\n"
                f"fqdn localhost\n"
                f"serverPort {self.port}\n"
                f"dataDir {self.data}\n"
                f"logDir {self.log}\n"
                f"dDebugFlag 143\n"
                f"mDebugFlag 143\n"
            )
        self.proc = None

    @property
    def keydir(self):
        return os.path.join(self.data, "dnode", "config")

    def gen_keys(self):
        subprocess.run(
            [TAOSK, "-c", self.cfg,
             "--encrypt-server", "--encrypt-database",
             "--encrypt-config", "--encrypt-metadata", "--encrypt-data"],
            check=True,
            capture_output=True,
            timeout=60,
        )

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

    def marker_path(self):
        return os.path.join(self.keydir, MARKER)

    def marker_fingerprint(self):
        p = self.marker_path()
        if not os.path.exists(p):
            return None
        content = open(p).read().split()
        return content[0] if content else None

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


@pytest.fixture
def work():
    d = tempfile.mkdtemp(prefix="keymrk_")
    nodes = []
    yield d, nodes
    for n in nodes:
        n.stop()
    shutil.rmtree(d, ignore_errors=True)


# --- tests ---


class TestKeyConfirmedMarker:
    def test_marker_written_on_startup(self, work):
        """taosd writes the key-confirmed marker after startup key confirmation.

        1. Single-node: generate keys, start taosd, verify marker is created
           with a 64-hex-character fingerprint matching the expected format.

        Catalog:
            - Security

        Since: v3.5.0.0

        Labels: common

        Jira: None

        History:
            - 2026-12-07 Beryl Created to cover taosWriteKeyConfirmed called via taosFchmodFile
        """
        d, nodes = work
        n = _Node(d, 1)
        n.gen_keys()
        n.start()
        nodes.append(n)

        assert n.wait_log("this dnode is the key authority", 90), (
            "taosd did not log key authority confirmation in time"
        )
        time.sleep(2)

        fp = n.marker_fingerprint()
        assert fp is not None, "confirmed marker file was not created"
        assert len(fp) == KEY_FINGERPRINT_HEX_LEN, (
            f"fingerprint length {len(fp)} != {KEY_FINGERPRINT_HEX_LEN}"
        )
        assert re.fullmatch(r"[0-9a-f]{64}", fp), (
            f"fingerprint is not lowercase hex: {fp!r}"
        )
        assert n.alive(), "taosd exited unexpectedly after writing marker"

    def test_backup_files_created_on_key_overwrite(self, work):
        """taosd creates backup files for master.bin and derived.bin when keys are overwritten.

        1. Two-node: node 1 is the authority; node 2 starts, receives overwritten
           keys, and must have exactly one master.bin backup on disk.
        2. The backup filename follows the master.bin.bak.<yyyyMMddHHmmss> pattern,
           confirming taosBackupKeyFiles ran (which calls taosFchmodFile on the copy).

        Catalog:
            - Security

        Since: v3.5.0.0

        Labels: common

        Jira: None

        History:
            - 2026-12-07 Beryl Created to cover taosBackupKeyFiles called via taosFchmodFile
        """
        d, nodes = work
        n1 = _Node(d, 1)
        n1.gen_keys()
        nodes.append(n1)
        n2 = _Node(d, 2, first_ep_port=n1.port)
        n2.gen_keys()
        nodes.append(n2)

        n1.start()
        assert n1.wait_log("this dnode is the key authority", 90), (
            "dnode1 did not confirm authority in time"
        )

        n2.start()
        assert n2.wait_log("overwriting local encryption keys", 90), (
            "dnode2 did not log key overwrite in time"
        )
        time.sleep(2)

        backups = n2.backups()
        assert len(backups) == 1, (
            f"expected 1 master.bin backup on dnode2, got {len(backups)}: {backups}"
        )
        bak_name = os.path.basename(backups[0])
        assert re.fullmatch(r"master\.bin\.bak\.\d{14}", bak_name), (
            f"backup filename has unexpected format: {bak_name!r}"
        )
        assert n2.alive(), "taosd dnode2 exited unexpectedly after key overwrite"

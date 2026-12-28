import os
import subprocess
from pathlib import Path

import pytest


TAOSD = Path(os.environ.get("TAOSD_BIN", "build/build/bin/taosd")).resolve()


@pytest.mark.parametrize("arguments", [
    ["--split"],
    ["--split", "vgroup"],
    ["--split", "database", "3"],
    ["--split", "vgroup", "0"],
    ["--split", "vgroup", "-1"],
    ["--split", "vgroup", "2147483648"],
    ["--split", "vgroup", "3x"],
    ["--split", "vgroup", "3", "-fMnode"],
    ["-fMnode", "--split", "vgroup", "3"],
    ["--split", "vgroup", "3", "--split", "vgroup", "4"],
])
def test_offline_split_rejects_invalid_arguments(arguments):
    result = subprocess.run([str(TAOSD), *arguments], capture_output=True,
                            text=True, timeout=15)
    assert result.returncode != 0
    assert "split" in result.stdout.lower()
    assert "invalid" in result.stdout.lower()


@pytest.mark.parametrize("arguments", [
    ["-c", "{config}", "--split", "vgroup", "3"],
    ["--split", "vgroup", "2147483647", "-c", "{config}"],
])
def test_offline_split_accepts_valid_arguments(tmp_path, arguments):
    data = tmp_path / "data"
    log = tmp_path / "log"
    data.mkdir()
    log.mkdir()
    (tmp_path / "taos.cfg").write_text(
        f"dataDir {data}\nlogDir {log}\ntelemetryReporting 0\n"
    )
    result = subprocess.run(
        [str(TAOSD), *[argument.format(config=tmp_path) for argument in arguments]],
        capture_output=True, text=True, timeout=30,
    )
    assert result.returncode != 0
    assert "offline split" in result.stdout.lower()


def test_offline_split_rejects_locked_data_directory(tmp_path):
    fcntl = pytest.importorskip("fcntl")
    data = tmp_path / "data"
    log = tmp_path / "log"
    data.mkdir()
    log.mkdir()
    (tmp_path / "taos.cfg").write_text(
        f"dataDir {data}\nlogDir {log}\ntelemetryReporting 0\n"
    )
    sentinel = data / "vnode-data"
    sentinel.write_bytes(b"unchanged vnode data")
    with (data / ".running").open("w") as lock:
        fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
        result = subprocess.run(
            [str(TAOSD), "-c", str(tmp_path), "--split", "vgroup", "3"],
            capture_output=True, text=True, timeout=30,
        )
    assert result.returncode != 0
    assert "stop taosd first" in result.stdout.lower()
    assert sentinel.read_bytes() == b"unchanged vnode data"


def test_interrupted_split_blocks_daemon_start(tmp_path):
    data = tmp_path / "data"
    log = tmp_path / "log"
    data.mkdir()
    log.mkdir()
    (tmp_path / "taos.cfg").write_text(
        f"dataDir {data}\nlogDir {log}\ntelemetryReporting 0\n"
    )
    marker = data / ".offline-split-in-progress"
    marker.write_text("interrupted split\n")
    result = subprocess.run(
        [str(TAOSD), "-c", str(tmp_path)], capture_output=True,
        text=True, timeout=30,
    )
    assert result.returncode != 0
    assert "restore the complete backup" in (result.stdout + result.stderr).lower()
    assert marker.read_text() == "interrupted split\n"

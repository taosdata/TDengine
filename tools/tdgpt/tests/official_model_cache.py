# Copyright (c) 2026 TAOS Data, Inc. <jhtao@taosdata.com>
# SPDX-License-Identifier: AGPL-3.0-or-later

import hashlib
import http.client
import json
import os
import subprocess
import sys
import tempfile
import time
from pathlib import Path
from urllib.request import urlopen

MANIFEST = Path(__file__).resolve().parents[1] / "packaging/tdengine-tdgpt-tsfm-release-1.0.1.json"
NAS = Path("/pkgs/TDengine/tdgpt-resource-pkg/3.4.4.0-candidate-20261120")
PYTHON = "deps/tdengine-python-runtime-3.12.16-linux-x64.tar.xz"
PYTHON_SHA = "5293792cbf63df22f7506ddc550a0255312572b081c4679de76e8850ae374c88"


def sha256(path):
    digest = hashlib.sha256()
    with path.open("rb") as stream:
        for chunk in iter(lambda: stream.read(1024 * 1024), b""):
            digest.update(chunk)
    return digest.hexdigest()


def copy_verified(open_source, target, expected):
    # Catch only source errors. A full cache disk must fail immediately.
    try:
        stream = open_source()
    except (OSError, http.client.HTTPException) as error:
        print(error, file=sys.stderr)
        return False
    with stream, target.open("wb") as output:
        while True:
            try:
                chunk = stream.read(1024 * 1024)
            except (OSError, http.client.HTTPException) as error:
                print(error, file=sys.stderr)
                return False
            if not chunk:
                break
            output.write(chunk)
    if sha256(target) != expected:
        print(f"SHA-256 mismatch: {target.name}", file=sys.stderr)
        return False
    return True


def fetch(source, url, target, expected):
    print(f"Copying from NAS: {source}", file=sys.stderr)
    if copy_verified(lambda: source.open("rb"), target, expected):
        return
    for attempt in range(3):
        if attempt:
            time.sleep(2 ** (attempt - 1))
        print(f"Downloading {url} (attempt {attempt + 1}/3)", file=sys.stderr)
        if copy_verified(lambda: urlopen(f"https://release.tdengine.net/{url}", timeout=60), target, expected):
            return
    raise RuntimeError(f"Failed to download and verify {url}")


def python_digest(root):
    digest = hashlib.sha256()
    for path in sorted(root.rglob("*")):
        if path.is_file():
            digest.update(str(path.relative_to(root)).encode())
            digest.update(sha256(path).encode())
    return digest.hexdigest()


def cache_valid(current, items):
    ready = current / ".ready"
    if not ready.is_file() or not os.access(current / "python/bin/python3", os.X_OK):
        return False
    for item, _ in items:
        path = current / item["file"]
        if not path.is_file() or sha256(path) != item["sha256"]:
            return False
    return python_digest(current / "python").encode() == ready.read_bytes()


def prepare(cache, nas=NAS):
    data = MANIFEST.read_bytes()
    release = json.loads(data)
    version = release["release"]
    runtime = next(item for item in release["runtimes"] if (item["platform"], item["arch"]) == ("linux", "x64"))
    base = "tdengine-tdgpt-enterprise/tsfm"
    items = [(runtime, f"{base}/{version}/{runtime['file']}")]
    items.extend((item, f"{base}/{item['path']}") for item in release["models"])
    key = hashlib.sha256(data + PYTHON.encode() + PYTHON_SHA.encode()).hexdigest()
    current = cache / key
    if cache_valid(current, items):
        print(f"TDgpt model cache hit: {current}", file=sys.stderr)
        return current.resolve()

    # Publish a new generation under the caller's lock. Existing containers keep their original mount.
    with tempfile.TemporaryDirectory(dir=cache) as tmp:
        stage = Path(tmp) / "payload"
        stage.mkdir()
        for item, url in items:
            name = item["file"]
            fetch(nas / "tsfm" / version / name, url, stage / name, item["sha256"])
        archive = Path(tmp) / Path(PYTHON).name
        fetch(nas / PYTHON, PYTHON, archive, PYTHON_SHA)
        python = stage / "python"
        python.mkdir()
        subprocess.run(["tar", "-xJf", str(archive), "-C", str(python)], check=True)
        if not os.access(python / "bin/python3", os.X_OK):
            raise ValueError("Missing executable python/bin/python3")
        (stage / ".ready").write_text(python_digest(python))
        generation = cache / f"{key}-{Path(tmp).name}"
        stage.rename(generation)
        link = Path(tmp) / "current"
        link.symlink_to(generation.name)
        link.replace(current)
        return generation.resolve()


if __name__ == "__main__":
    print(prepare(*map(Path, sys.argv[1:])))

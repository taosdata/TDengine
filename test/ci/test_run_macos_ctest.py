# Copyright (c) 2019 TAOS Data, Inc. <jhtao@taosdata.com>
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
from pathlib import Path
import shutil
import stat
import tempfile
from tempfile import TemporaryDirectory
from types import SimpleNamespace
import unittest
from unittest.mock import patch

import run_macos_ctest as runner


class TestCtestEvidence(unittest.TestCase):
    def test_preserves_last_test_log_for_both_groups(self):
        with TemporaryDirectory() as directory:
            debug = Path(directory) / "debug"
            artifacts = Path(directory) / "artifacts"
            last_test = debug / "Testing/Temporary/LastTest.log"
            last_test.parent.mkdir(parents=True)
            artifacts.mkdir()
            last_test.write_text("stale")
            for group in ("parallel", "serial"):
                def run(*args, **kwargs):
                    self.assertFalse(last_test.exists())
                    last_test.write_text(f"{group} evidence")
                    kwargs["stdout"].write("1/1 Test #1: Example .... Passed 0.01 sec\n")
                    return SimpleNamespace(returncode=0)
                with patch.object(runner.subprocess, "run", side_effect=run):
                    rc, _ = runner.run_group(debug, artifacts, group, {})
                self.assertEqual(rc, 0)
            for group in ("parallel", "serial"):
                self.assertEqual((artifacts / f"LastTest-{group}.log").read_text(), f"{group} evidence")


class TestTempDirectory(unittest.TestCase):
    def test_creates_private_directory(self):
        with TemporaryDirectory() as directory:
            path = Path(directory) / "tmp"
            runner.prepare_temp_dir(path)
            self.assertTrue(path.is_dir())
            self.assertEqual(stat.S_IMODE(path.stat().st_mode), 0o700 & ~self.current_umask())

    @staticmethod
    def current_umask():
        mask = os.umask(0)
        os.umask(mask)
        return mask

    def test_clears_stale_directory_without_following_inner_link(self):
        with TemporaryDirectory() as directory:
            root = Path(directory)
            target = root / "target"
            target.mkdir()
            (target / "keep").write_text("keep")
            path = root / "tmp"
            path.mkdir()
            (path / "stale").write_text("stale")
            (path / "link").symlink_to(target, target_is_directory=True)
            runner.prepare_temp_dir(path)
            self.assertEqual(list(path.iterdir()), [])
            self.assertEqual((target / "keep").read_text(), "keep")

    def test_replaces_symlink_and_preserves_target(self):
        with TemporaryDirectory() as directory:
            root = Path(directory)
            target = root / "target"
            target.mkdir()
            (target / "keep").write_text("keep")
            path = root / "tmp"
            path.symlink_to(target, target_is_directory=True)
            runner.prepare_temp_dir(path)
            self.assertFalse(path.is_symlink())
            self.assertTrue(path.is_dir())
            self.assertEqual((target / "keep").read_text(), "keep")

    def test_replaces_dangling_symlink(self):
        with TemporaryDirectory() as directory:
            root = Path(directory)
            path = root / "tmp"
            path.symlink_to(root / "missing", target_is_directory=True)
            runner.prepare_temp_dir(path)
            self.assertFalse(path.is_symlink())
            self.assertTrue(path.is_dir())
            self.assertFalse((root / "missing").exists())

    def test_replaces_stale_regular_file(self):
        with TemporaryDirectory() as directory:
            path = Path(directory) / "tmp"
            path.write_text("stale")
            runner.prepare_temp_dir(path)
            self.assertTrue(path.is_dir())

    def test_start_writes_isolated_temp_dir_to_config(self):
        with TemporaryDirectory() as directory:
            root = Path(directory)
            artifacts = root / "artifacts"
            artifacts.mkdir()
            long_temp = root / ("long-macos-temp-" + "x" * 70)
            long_temp.mkdir()
            process = SimpleNamespace(poll=lambda: None)
            with patch.object(runner.subprocess, "Popen", return_value=process), patch.object(
                runner.subprocess, "run", return_value=SimpleNamespace(returncode=0)
            ), patch.dict(os.environ, {"TMPDIR": str(long_temp)}), patch.object(
                tempfile, "tempdir", str(long_temp)
            ):
                _, log, _, data_dir = runner.start_taosd(root / "debug", artifacts)
                try:
                    self.assertLessEqual(len(os.fsencode(data_dir.resolve())), 66)
                    self.assertTrue(data_dir.is_dir())
                    self.assertEqual(stat.S_IMODE(data_dir.stat().st_mode), 0o700)
                    config = (artifacts / "taos-config" / "taos.cfg").read_text()
                    self.assertIn(f"dataDir {data_dir}\n", config)
                finally:
                    log.close()
                    shutil.rmtree(data_dir, ignore_errors=True)
            temp_dir = artifacts / "taos-config" / "tmp"
            config = (artifacts / "taos-config" / "taos.cfg").read_text()
            self.assertIn(f"tempDir {temp_dir}\n", config)
            self.assertTrue(temp_dir.is_dir())


if __name__ == "__main__":
    unittest.main()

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

"""Compile the Xnode CI helper without loading TDengine or deploying a cluster."""

import os
from pathlib import Path
import shutil
import subprocess
import tempfile
import unittest


@unittest.skipUnless(shutil.which("gcc"), "mock xnoded requires gcc")
class MockXnodedBuildTests(unittest.TestCase):
    def compile_mock(self, extra_flags=()):
        source = Path(__file__).resolve().with_name("mock_xnoded.c")
        with tempfile.TemporaryDirectory(prefix="xnoded-build-test-") as directory:
            target = Path(directory) / ("xnoded.exe" if os.name == "nt" else "xnoded")
            command = [
                "gcc", "-std=c11", "-O2", "-Wall", "-Wextra", "-Werror",
                *extra_flags, str(source), "-o", str(target), "-lcrypto",
            ]
            if os.name == "nt":
                command.append("-lws2_32")
            result = subprocess.run(command, capture_output=True, text=True, timeout=30)
            self.assertEqual(result.returncode, 0, result.stdout + result.stderr)
            self.assertTrue(target.is_file())

    def test_build_with_ci_flags(self):
        self.compile_mock()

    @unittest.skipIf(os.name == "nt", "POSIX feature macros do not apply to Windows")
    def test_build_with_predefined_posix_feature_level(self):
        for level in ("200112L", "200809L"):
            with self.subTest(posix_c_source=level):
                self.compile_mock((f"-D_POSIX_C_SOURCE={level}",))


if __name__ == "__main__":
    unittest.main()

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

"""OEM icon installation paths and renamed server payload contracts."""
from pathlib import Path, PureWindowsPath
import re

import unittest

ISS_DIR = Path(__file__).parent / "windows/iss"


def check_oem_icons_reference_the_installed_basename(role, icon_source):
    text = (ISS_DIR / f"oem-{role}.iss").read_text(encoding="utf-8-sig")
    entries = [line for line in text.splitlines() if line.startswith("Source:")]
    assert 'SetupIconFile={#MyAppIco}' in text
    assert any(line.startswith('Source: {#MyAppIco}; DestDir: "{app}\\include";')
               for line in entries)
    runtime_icons = re.findall(r'IconFilename: "([^"\n]+)"', text)
    runtime_icons += re.findall(r'^UninstallDisplayIcon=(.+)$', text, re.MULTILINE)
    assert runtime_icons
    for value in runtime_icons:
        expanded = value.replace("{#ExtractFileName(MyAppIco)}", PureWindowsPath(icon_source).name)
        expanded = expanded.replace("{#MyAppIco}", icon_source).replace("{app}", r"C:\客户产品")
        assert expanded == str(PureWindowsPath(r"C:\客户产品\include") / PureWindowsPath(icon_source).name)


def check_oem_server_benchmark_uses_only_the_renamed_payload():
    text = (ISS_DIR / "oem-server.iss").read_text(encoding="utf-8-sig")
    entries = [line for line in text.splitlines() if line.startswith("Source:")]
    assert any(line.startswith(r"Source: {#MyAppSourceDir}\{#CusPrompt}Benchmark.exe;")
               for line in entries)
    # The brand rename removes taosBenchmark.exe before compiling the server.
    for line in entries:
        assert "taosBenchmark.exe" not in line
        assert "{#MyAppTaosdemoExeName}" not in line


class WindowsOemPayloadTest(unittest.TestCase):
    def test_icons_use_installed_basename(self):
        for role in ("client", "server"):
            for source in ("customer.ico", r"D:\release resources\客户品牌.ico"):
                with self.subTest(role=role, source=source):
                    check_oem_icons_reference_the_installed_basename(role, source)

    def test_server_benchmark_uses_renamed_payload(self):
        check_oem_server_benchmark_uses_only_the_renamed_payload()


if __name__ == "__main__":
    unittest.main()

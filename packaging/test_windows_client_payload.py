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

"""Client SDK files and edition-specific federated runtime contracts."""
from pathlib import Path
import pytest

ROOT = Path(__file__).resolve().parents[2]


@pytest.mark.parametrize("template", [ROOT / "taos-community/packaging/windows/iss/client.iss",
                                      ROOT / "taos-community/packaging/windows/iss/community-client.iss"])
def test_client_native_runtime_is_explicit(template):
    text = template.read_text(encoding="utf-8-sig")
    entries = [line for line in text.splitlines() if line.startswith("Source:")]
    dlls = {"taos.dll", "taosnative.dll", "taosws.dll", "pthreadVC3.dll"}
    libs = {"taos.lib", "taos_static.lib", "taosnative.lib", "taosnative_static.lib", "taosws.lib"}
    for dest in ('"{win}\\System32"', '"{app}\\driver"'):
        selected = [line for line in entries if f"DestDir: {dest};" in line]
        actual_dlls = set()
        for line in selected:
            source = line.split(";", 1)[0].split("Source: ", 1)[1]
            assert "*" not in source, line
            if source.endswith(".dll"):
                actual_dlls.add(source.rsplit("\\", 1)[-1])
        assert actual_dlls == dlls
    actual_libs = {line.split(";", 1)[0].rsplit("\\", 1)[-1] for line in entries
                   if "\\driver\\" in line and line.split(";", 1)[0].endswith(".lib")}
    assert actual_libs == libs
    assert any("\\taos_odbc\\*" in line and "recursesubdirs" in line for line in entries)
    for tool in ("taos.exe", "taosBenchmark.exe", "taosdump.exe"):
        assert any(f"\\{tool};" in line for line in entries)
    assert any("{#MyAppIncludeName}" in line for line in entries)
    assert any("{#MyAppCfgName}" in line for line in entries)
    assert not any("{#MyAppExeName}" in line for line in entries)


def test_enterprise_client_preserves_fq_without_server_programs():
    directory = ROOT / "taos-community/packaging/windows/iss"
    text = (directory / "client.iss").read_text()
    runtime = (directory / "client_fq_files.issinc").read_text()
    for include in ("client_fq_files.issinc", "fq_runtime_files.issinc", "fq_runtime_code.issinc"):
        assert f'#include "{include}"' in text
    for function in ("EnsureFQRuntime(NeedsRestart)", "RegisterOracleFQRuntime;", "UnregisterOracleFQRuntime;"):
        assert function in text
    for name in ("libpq", "libmariadb", "taos_ext_influx_arrow", "driver\\oracle", "caching_sha2_password"):
        assert name in runtime
    assert "System32" not in "\n".join(line for line in runtime.splitlines() if line.startswith("Source:"))
    assert "taospyudf" not in runtime
    community = (directory / "community-client.iss").read_text()
    assert 'include "client_fq_files.issinc"' not in community
    assert 'include "fq_runtime_code.issinc"' not in community


def test_client_validates_install_directory_before_fq_runtime():
    text = (ROOT / "taos-community/packaging/windows/iss/client.iss").read_text()
    prepare = text.split("function PrepareToInstall", 1)[1].split("procedure InitializeWizard", 1)[0]
    assert prepare.index("CompareText(WizardDirValue(), ExistingInstallDir)") < prepare.index("EnsureFQRuntime(NeedsRestart)")

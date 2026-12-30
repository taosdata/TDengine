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

import importlib.util
import io
import platform
import sys
import tarfile
import zipfile
from pathlib import Path
from unittest import mock

import pytest


def test_windows_package_contains_complete_runtime_library(tmp_path):
    """A clean checkout must package loaders, analytics and model runtimes."""
    root = Path(__file__).parents[1]
    spec = importlib.util.spec_from_file_location(
        "tdgpt_win_release", root / "packaging" / "win_release.py"
    )
    release = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(release)
    release.install_info.source_dir = str(root)
    release.install_info.install_dir = str(tmp_path)
    release.copy_python_files()
    for name in (
        "app.py", "conf.py", "service_registry.py", "custom_algorithms.py",
        "taosanalytics/algo/envelop/batch_algorithms.py",
        "taosanalytics/__init__.py", "dynamic/model_loader.py",
        "tsfm/service/moirai_server.py",
    ):
        assert (tmp_path / "lib" / name).is_file(), name
    assert not (tmp_path / "lib/taosanalytics/algo/custom").exists()
    assert not list((tmp_path / "lib").rglob("__pycache__"))


@pytest.fixture(scope="module")
def install_module():
    module_path = Path(__file__).parents[1] / "script" / "install.py"
    spec = importlib.util.spec_from_file_location("tdgpt_windows_install", module_path)
    module = importlib.util.module_from_spec(spec)
    with mock.patch.object(platform, "system", return_value="Windows"), mock.patch.dict(
        sys.modules, {"winreg": mock.MagicMock()}
    ):
        spec.loader.exec_module(module)
    return module


def make_installer(install_module, tmp_path):
    installer = install_module.WindowsInstaller.__new__(
        install_module.WindowsInstaller
    )
    installer.install_dir = tmp_path
    installer._archive_member_cache = {}
    installer.print_error = mock.Mock()
    installer.print_info = mock.Mock()
    installer.print_success = mock.Mock()
    installer.print_warning = mock.Mock()
    return installer


def test_migration_failure_is_reported_in_installer_log(install_module, tmp_path):
    installer = make_installer(install_module, tmp_path)
    result = mock.Mock(returncode=1, stdout="", stderr="migration conflicts: first.py, second.py")
    with mock.patch.object(install_module.subprocess, "run", return_value=result) as run:
        assert installer.migrate_custom_algorithms(check_only=True) is False
    assert "--check-only" in run.call_args.args[0]
    assert "first.py, second.py" in installer.print_error.call_args.args[0]


def test_migration_launch_failure_is_reported(install_module, tmp_path):
    installer = make_installer(install_module, tmp_path)
    with mock.patch.object(install_module.subprocess, "run", side_effect=OSError("python unavailable")):
        assert installer.migrate_custom_algorithms() is False
    assert "python unavailable" in installer.print_error.call_args.args[0]


@pytest.mark.parametrize(
    "member_name", ["/absolute.txt", "C:/absolute.txt", "..\\escape.txt"]
)
def test_archive_member_validation_rejects_unsafe_paths(install_module, member_name):
    with pytest.raises(ValueError, match="Unsafe"):
        install_module.validate_archive_member_path(member_name)


def test_safe_extract_tar_rejects_parent_traversal_without_escaping(
    install_module, tmp_path
):
    archive_path = tmp_path / "malicious.tar"
    with tarfile.open(archive_path, "w") as archive:
        safe_data = b"safe"
        safe_member = tarfile.TarInfo("model/safe.txt")
        safe_member.size = len(safe_data)
        archive.addfile(safe_member, io.BytesIO(safe_data))

        escaped_data = b"escaped"
        escaped_member = tarfile.TarInfo("../outside-tar.txt")
        escaped_member.size = len(escaped_data)
        archive.addfile(escaped_member, io.BytesIO(escaped_data))

    destination = tmp_path / "tar-output"
    installer = make_installer(install_module, tmp_path)
    with mock.patch.object(install_module.shutil, "which", return_value=None):
        assert installer.extract_archive_to_dir(archive_path, destination) is False

    assert not (tmp_path / "outside-tar.txt").exists()
    assert (destination / "model" / "safe.txt").read_text() == "safe"
    assert "outside" in installer.print_error.call_args.args[0]


def test_safe_extract_zip_rejects_parent_traversal_before_writing(
    install_module, tmp_path
):
    archive_path = tmp_path / "malicious.zip"
    with zipfile.ZipFile(archive_path, "w") as archive:
        archive.writestr("model/safe.txt", "safe")
        archive.writestr("../outside-zip.txt", "escaped")

    destination = tmp_path / "zip-output"
    installer = make_installer(install_module, tmp_path)
    assert installer.extract_archive_to_dir(archive_path, destination) is False

    assert not (tmp_path / "outside-zip.txt").exists()
    assert not (destination / "model" / "safe.txt").exists()
    assert "parent traversal" in installer.print_error.call_args.args[0]


def test_safe_extract_allows_normal_tar_and_zip_members(install_module, tmp_path):
    tar_path = tmp_path / "normal.tar"
    with tarfile.open(tar_path, "w") as archive:
        data = b"tar"
        member = tarfile.TarInfo("model/tar.txt")
        member.size = len(data)
        archive.addfile(member, io.BytesIO(data))

    tar_destination = tmp_path / "normal-tar"
    installer = make_installer(install_module, tmp_path)
    with mock.patch.object(install_module.shutil, "which", return_value=None):
        assert installer.extract_archive_to_dir(tar_path, tar_destination) is True

    zip_path = tmp_path / "normal.zip"
    with zipfile.ZipFile(zip_path, "w") as archive:
        archive.writestr("model/zip.txt", "zip")

    zip_destination = tmp_path / "normal-zip"
    assert installer.extract_archive_to_dir(zip_path, zip_destination) is True

    assert (tar_destination / "model" / "tar.txt").read_text() == "tar"
    assert (zip_destination / "model" / "zip.txt").read_text() == "zip"


def test_tar_fast_path_does_not_prescan_archive(install_module, tmp_path):
    archive_path = tmp_path / "model.tar.gz"
    archive_path.touch()
    destination = tmp_path / "output"
    installer = make_installer(install_module, tmp_path)
    installer.get_archive_member_names = mock.Mock(
        side_effect=AssertionError("archive must not be pre-scanned")
    )

    completed = mock.Mock(returncode=0, stdout="", stderr="")
    with mock.patch.object(
        install_module.shutil, "which", return_value="C:/Windows/System32/tar.exe"
    ), mock.patch.object(
        install_module.subprocess, "run", return_value=completed
    ) as run:
        assert installer.extract_archive_to_dir(archive_path, destination) is True

    installer.get_archive_member_names.assert_not_called()
    run.assert_called_once()
    assert run.call_args.args[0][1] == "-xf"


def test_remove_legacy_resource_directory_preserves_dynamic_resources(
    install_module, tmp_path
):
    installer = make_installer(install_module, tmp_path)
    dynamic_root = tmp_path / "data" / "resource"
    dynamic_files = {
        "state/models/moment.json": "model-state",
        "state/tasks/digest.json": "task-state",
        "cache/digest.part": "partial-download",
    }
    for relative_path, content in dynamic_files.items():
        path = dynamic_root / relative_path
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_text(content, encoding="utf-8")
    legacy_root = tmp_path / "resource"
    (legacy_root / "nested").mkdir(parents=True)
    (legacy_root / "foundation_models.db").write_bytes(b"old")
    (legacy_root / "nested" / "obsolete.txt").write_text("old", encoding="utf-8")

    installer.remove_legacy_resource_directory()

    for relative_path, content in dynamic_files.items():
        assert (dynamic_root / relative_path).read_text(encoding="utf-8") == content
    assert not legacy_root.exists()


def test_remove_legacy_resource_directory_warns_on_failure(install_module, tmp_path):
    installer = make_installer(install_module, tmp_path)
    legacy_root = tmp_path / "resource"
    legacy_root.mkdir()

    with mock.patch.object(
        install_module.shutil, "rmtree", side_effect=OSError("blocked")
    ):
        installer.remove_legacy_resource_directory()

    assert legacy_root.exists()
    installer.print_warning.assert_called_once()


def test_install_cleans_legacy_resource_after_service_setup(install_module):
    source = Path(install_module.__file__).read_text(encoding="utf-8")

    service_setup = source.index("if not self.install_service():")
    legacy_cleanup = source.index(
        "self.remove_legacy_resource_directory()", service_setup
    )
    successful_return = source.index("return True", legacy_cleanup)

    assert service_setup < legacy_cleanup < successful_return


def test_migrate_legacy_windows_config_uses_data_resource(install_module, tmp_path):
    installer = make_installer(install_module, tmp_path)
    config_path = tmp_path / "cfg" / "taosanode.config.py"
    config_path.parent.mkdir(parents=True)
    config_path.write_text(
        "resource_dir = _os.path.join(base_dir, 'resource', '') if "
        "(on_windows or on_github_actions) else _os.path.join(data_dir, 'resource', '')\n"
        "resource_base_url = 'https://example.invalid'\n",
        encoding="utf-8",
    )

    installer.migrate_legacy_windows_config_paths()

    updated = config_path.read_text(encoding="utf-8")
    assert "resource_dir = _os.path.join(data_dir, 'resource', '')" in updated
    assert "resource_base_url = 'https://example.invalid'" in updated


def make_venv_installer(install_module, tmp_path):
    installer = make_installer(install_module, tmp_path)
    installer.venvs_dir = tmp_path / "venvs"
    installer.model_dir = tmp_path / "model"
    installer.model_source = "none"
    installer.reused_venvs = {}
    installer.repair_pyvenv_cfg = mock.Mock(return_value=True)
    installer.validate_venv_integrity = mock.Mock(return_value=True)
    installer.validate_venv_imports = mock.Mock(return_value=True)
    installer.write_venv_completion_marker = mock.Mock(return_value=True)
    installer.has_matching_venv_package_marker = mock.Mock(return_value=False)
    if sys.platform != "win32":
        def payload(private, parent):
            result = private / "payload"
            result.mkdir()
            return result
        installer.create_staged_payload = payload
    return installer


def make_direct_venv_package(tmp_path):
    package = tmp_path / "venv.zip"
    with zipfile.ZipFile(package, "w") as archive:
        archive.writestr("venvs/venv/pyvenv.cfg", "new-config")
        archive.writestr("venvs/venv/Scripts/python.exe", "new-python")
    return package


def test_staged_validation_failure_restores_previous_venv(install_module, tmp_path):
    installer = make_venv_installer(install_module, tmp_path)
    package = make_direct_venv_package(tmp_path)
    target = installer.get_venv_path("venv")
    target.mkdir(parents=True)
    (target / "previous.txt").write_text("working")
    with mock.patch.object(install_module.shutil, "which", return_value=None), mock.patch.object(
        installer, "finalize_imported_venv", return_value=False
    ):
        assert installer.try_prepare_direct_offline_import(package) is False
    assert (target / "previous.txt").read_text() == "working"
    assert not target.with_name("venv.tdgpt-backup").exists()


@pytest.mark.skipif(sys.platform != "win32", reason="requires native Windows ACLs")
def test_staged_venv_keeps_destination_acl_after_move(install_module, tmp_path):
    installer = make_venv_installer(install_module, tmp_path)
    package = make_direct_venv_package(tmp_path)
    installer.venvs_dir.mkdir()
    install_module.subprocess.run([
        "icacls.exe", str(installer.venvs_dir), "/grant", "*S-1-1-0:(OI)(CI)M"
    ], check=True, capture_output=True)
    with mock.patch.object(install_module.shutil, "which", return_value=None):
        assert installer.try_prepare_direct_offline_import(package)
    target = installer.get_venv_path("venv") / "Scripts/python.exe"
    escaped = str(target).replace("'", "''")
    install_module.subprocess.run([
        "powershell.exe", "-NoProfile", "-Command",
        f"$acl = Get-Acl -LiteralPath '{escaped}'; "
        "$rules = @($acl.Access | Where-Object { "
        "$_.IdentityReference.Translate([Security.Principal.SecurityIdentifier]).Value "
        "-eq 'S-1-1-0' -and $_.IsInherited -and $_.AccessControlType -eq 'Allow' -and "
        "($_.FileSystemRights -band [Security.AccessControl.FileSystemRights]::Modify) "
        "-eq [Security.AccessControl.FileSystemRights]::Modify }); "
        "if ($rules.Count -eq 0 -or $acl.AreAccessRulesProtected) { exit 1 }",
    ], check=True)

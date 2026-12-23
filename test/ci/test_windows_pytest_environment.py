# Copyright (c) 2026 TAOS Data, Inc. <jhtao@taosdata.com>
#
# SPDX-License-Identifier: AGPL-3.0-or-later

from contextlib import nullcontext
import hashlib
import importlib.util
import os
import subprocess
import tempfile
import unittest
import zipfile
from pathlib import Path
from unittest import mock


spec = importlib.util.spec_from_file_location(
    "windows_ci", Path(__file__).with_name("run_windows_ci.py"),
)
ci = importlib.util.module_from_spec(spec)
spec.loader.exec_module(ci)


class WindowsPytestEnvironmentTest(unittest.TestCase):
    def test_openssl_command_is_appended_without_reordering_build_tools(self):
        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary)
            openssl = root / "git" / "usr" / "bin" / "openssl.exe"
            openssl.parent.mkdir(parents=True)
            openssl.write_bytes(b"openssl")
            environment = {"PATH": os.pathsep.join(("visual-studio", "windows"))}
            with mock.patch.dict(
                ci.os.environ, {"WIN_OPENSSL_EXECUTABLE": str(openssl)},
            ):
                self.assertEqual(ci.ensure_openssl_cli(environment), openssl)
            self.assertEqual(
                environment["PATH"].split(os.pathsep),
                ["visual-studio", "windows", str(openssl.parent)],
            )

    def test_innoextract_is_downloaded_verified_unpacked_and_reused(self):
        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary)
            remote = root / "remote.zip"
            with zipfile.ZipFile(remote, "w") as bundle:
                bundle.writestr("innoextract.exe", b"binary")
                bundle.writestr("VERSION.txt", "1.9")
            digest = hashlib.sha256(remote.read_bytes()).hexdigest()
            cache = root / "cache"

            def retrieve(_url, destination):
                Path(destination).write_bytes(remote.read_bytes())

            with mock.patch.dict(
                ci.os.environ, {"WIN_INNOEXTRACT_CACHE": str(cache)},
            ), mock.patch.object(ci, "INNOEXTRACT_SHA256", digest), \
                    mock.patch.object(
                        ci.urllib.request, "urlretrieve", side_effect=retrieve,
                    ) as download:
                executable = ci.install_innoextract(root / "tsdb")
                self.assertEqual(
                    ci.install_innoextract(root / "tsdb"), executable,
                )
            download.assert_called_once()
            self.assertEqual(download.call_args.args[0], ci.INNOEXTRACT_URL)
            self.assertEqual(executable, cache / "1.9" / "innoextract.exe")
            self.assertEqual(executable.read_bytes(), b"binary")

    def test_python_udf_runtime_is_placed_before_the_service_python(self):
        with tempfile.TemporaryDirectory() as temporary:
            source = Path(temporary) / "tsdb"
            runtime = (
                source / ".externals" / "install" / "ext_cpython_3_15"
                / "Debug" / "python"
            )
            (runtime / "Lib" / "encodings").mkdir(parents=True)
            (runtime / "python3.dll").write_bytes(b"forwarder")
            (runtime / "python315.dll").write_bytes(b"runtime")
            environment = {"PATH": os.pathsep.join(("bin", "ci-python"))}

            self.assertEqual(ci.ensure_pyudf_runtime(source, environment), runtime)
            self.assertEqual(
                environment["PATH"].split(os.pathsep),
                [str(runtime), "bin", "ci-python"],
            )

    def test_visual_studio_environment_exports_resolved_vcvars(self):
        with tempfile.TemporaryDirectory() as temporary:
            vcvars = (
                Path(temporary) / "BuildTools" / "VC" / "Auxiliary"
                / "Build" / "vcvarsall.bat"
            )
            vcvars.parent.mkdir(parents=True)
            vcvars.write_text("@echo off\n", encoding="utf-8")
            completed = subprocess.CompletedProcess(
                args=[],
                returncode=0,
                stdout=(
                    '__TSDB_VS_ENV__{"Path": "visual-studio-tools", '
                    '"INCLUDE": "visual-studio-headers"}\n'
                ),
            )

            with mock.patch.dict(ci.os.environ, {}, clear=True), mock.patch.object(
                ci, "find_visual_studio_vcvars", return_value=vcvars,
            ), mock.patch.object(ci.subprocess, "run", return_value=completed):
                environment = ci.visual_studio_environment()

            self.assertEqual(environment["WIN_VCVARS"], str(vcvars))
            self.assertEqual(environment["PATH"], "visual-studio-tools")
            self.assertEqual(environment["INCLUDE"], "visual-studio-headers")

    def test_run_pytest_keeps_the_visual_studio_environment(self):
        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary)
            source = root / "tsdb"
            debug = root / "debug"
            log_dir = root / "logs"
            (debug / "build" / "bin").mkdir(parents=True)
            base_environment = {
                "PATH": "visual-studio-tools",
                "INCLUDE": "visual-studio-headers",
            }

            with mock.patch.object(ci, "stop_processes"), \
                    mock.patch.object(ci, "time") as clock, \
                    mock.patch.object(ci, "ensure_pyudf_runtime"), \
                    mock.patch.object(ci, "ensure_innoextract"), \
                    mock.patch.object(ci, "ensure_openssl_cli"), \
                    mock.patch.object(ci, "require_command"), \
                    mock.patch.object(
                        ci, "managed_fq_services", return_value=nullcontext(),
                    ), mock.patch.object(
                        ci, "run_pytest_cases", return_value=0,
                    ) as run_cases:
                result = ci.run_pytest(
                    source,
                    debug,
                    log_dir,
                    suite="full",
                    base_environment=base_environment,
                )

            clock.sleep.assert_called_once_with(3)
            self.assertEqual(result, 0)
            environment = run_cases.call_args.args[1]
            self.assertEqual(environment["INCLUDE"], "visual-studio-headers")
            self.assertEqual(environment["WIN_WS_PROFILE"], "debug")
            self.assertTrue(
                environment["PATH"].startswith(str(debug / "build" / "bin")),
            )
            self.assertEqual(base_environment["PATH"], "visual-studio-tools")


if __name__ == "__main__":
    unittest.main()

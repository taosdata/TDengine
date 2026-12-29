# Copyright (c) 2026 TAOS Data, Inc. <jhtao@taosdata.com>
#
# SPDX-License-Identifier: AGPL-3.0-or-later

import ast
from contextlib import nullcontext
import hashlib
import importlib.util
import os
import re
import shutil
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


class WindowsColocatedFixtureTest(unittest.TestCase):
    def load_constants(self):
        source = (
            Path(__file__).parents[1] / "cases/50-Others"
            / "test_wrapper_colocated_windows.py"
        )
        tree = ast.parse(source.read_text(encoding="utf-8"))
        return {
            node.targets[0].id: ast.literal_eval(node.value)
            for node in tree.body
            if isinstance(node, ast.Assign)
            and isinstance(node.targets[0], ast.Name)
            and node.targets[0].id in {
                "DEPENDENT_DRIVER_FIXTURE_DIR",
                "DEPENDENT_DRIVER_NAME",
                "DEPENDENT_DRIVER_DEPENDENCY_NAME",
            }
        }

    def load_stager(self):
        source = (
            Path(__file__).parents[1] / "cases/50-Others"
            / "test_wrapper_colocated_windows.py"
        )
        tree = ast.parse(source.read_text(encoding="utf-8"))
        function = next(
            node for node in tree.body
            if isinstance(node, ast.FunctionDef)
            and node.name == "stage_dependent_driver_fixture"
        )
        constants = self.load_constants()
        namespace = {
            "Path": Path,
            "shutil": shutil,
            **constants,
        }
        exec(
            compile(
                ast.Module(body=[function], type_ignores=[]),
                str(source),
                "exec",
            ),
            namespace,
        )
        return namespace["stage_dependent_driver_fixture"]

    def test_fixture_names_match_cmake_targets(self):
        constants = self.load_constants()
        cmake_path = (
            Path(__file__).resolve().parents[2]
            / "source" / "client" / "test" / "CMakeLists.txt"
        )
        cmake = cmake_path.read_text(encoding="utf-8")
        output_names = re.findall(
            r'^\s*OUTPUT_NAME\s+"([^"]+)"\s*$', cmake, flags=re.MULTILINE,
        )
        expected_names = [
            Path(constants["DEPENDENT_DRIVER_NAME"]).stem,
            Path(constants["DEPENDENT_DRIVER_DEPENDENCY_NAME"]).stem,
        ]
        self.assertEqual(sorted(output_names), sorted(expected_names))

        fixture_dir = re.search(
            r'set\(TD_COLOCATED_FIXTURE_DIR\s+'
            r'"\$\{CMAKE_RUNTIME_OUTPUT_DIRECTORY\}/([^"]+)"\)',
            cmake,
        )
        self.assertIsNotNone(fixture_dir)
        self.assertEqual(
            fixture_dir.group(1), constants["DEPENDENT_DRIVER_FIXTURE_DIR"],
        )

    def test_dependent_driver_fixture_is_staged_from_build_output(self):
        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary)
            constants = self.load_constants()
            wrapper_dir = root / "wrapper"
            wrapper_dir.mkdir()
            fixture_dir = root / constants["DEPENDENT_DRIVER_FIXTURE_DIR"]
            fixture_dir.mkdir()
            fixtures = {
                constants["DEPENDENT_DRIVER_NAME"]: b"driver",
                constants["DEPENDENT_DRIVER_DEPENDENCY_NAME"]: b"dependency",
            }
            for name, contents in fixtures.items():
                (fixture_dir / name).write_bytes(contents)

            stager = self.load_stager()
            stager(wrapper_dir, fixture_dir)

            for name, contents in fixtures.items():
                self.assertEqual((wrapper_dir / name).read_bytes(), contents)


if __name__ == "__main__":
    unittest.main()

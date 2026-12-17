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

import importlib.util
import io
import os
from pathlib import Path
import subprocess
import sys
import tempfile
from types import SimpleNamespace
import unittest
from unittest.mock import Mock, patch
from contextlib import redirect_stdout

spec = importlib.util.spec_from_file_location("windows_ci", Path(__file__).with_name("run_windows_ci.py"))
ci = importlib.util.module_from_spec(spec)
spec.loader.exec_module(ci)


class CTestRuntimeTest(unittest.TestCase):
    def test_windows_cleanup_waits_for_owned_descendants(self):
        for still_alive in (False, True):
            with self.subTest(still_alive=still_alive):
                server = Mock(pid=123)
                server.poll.side_effect = [None, None, 0]
                child = Mock(pid=456)
                psutil = Mock()
                psutil.Process.return_value.children.return_value = [child]
                psutil.wait_procs.return_value = ([], [child]) if still_alive else ([child], [])
                health = io.StringIO()
                with patch.object(ci, "os", SimpleNamespace(name="nt")), \
                     patch.dict(sys.modules, psutil=psutil), \
                     patch.object(ci.subprocess, "run", return_value=subprocess.CompletedProcess([], 0)) as taskkill:
                    if still_alive:
                        with self.assertRaisesRegex(RuntimeError, "456.*preserving runtime"):
                            ci.stop_ctest_server(server, health)
                    else:
                        ci.stop_ctest_server(server, health)
                psutil.Process.assert_called_once_with(123)
                psutil.Process.return_value.children.assert_called_once_with(recursive=True)
                taskkill.assert_called_once_with(["taskkill", "/f", "/t", "/pid", "123"],
                                                 stdout=health, stderr=subprocess.STDOUT, timeout=15, check=False)
                server.wait.assert_called_once_with(timeout=15)
                psutil.wait_procs.assert_called_once_with([child], timeout=15)

    def test_runtime_removal_retries_transient_windows_deletion_errors(self):
        for winerror, clears in ((32, True), (145, True), (32, False), (145, False), (5, False)):
            with self.subTest(winerror=winerror, clears=clears), tempfile.TemporaryDirectory() as directory:
                runtime = Path(directory) / "runtime"
                runtime.mkdir()
                health = Path(directory) / "health.log"
                error = PermissionError("WAL file in use")
                error.winerror = winerror
                remove = ci.shutil.rmtree

                def retry_once(path):
                    if delete.call_count == 1 or not clears:
                        raise error
                    remove(path)

                with patch.object(ci.shutil, "rmtree", side_effect=retry_once) as delete, \
                     patch.object(ci.time, "sleep") as sleep:
                    if clears:
                        ci.remove_ctest_runtime(runtime, health)
                    elif winerror in (32, 145):
                        with self.assertRaisesRegex(RuntimeError, "remaining files retained"):
                            ci.remove_ctest_runtime(runtime, health)
                    else:
                        with self.assertRaises(PermissionError):
                            ci.remove_ctest_runtime(runtime, health)
                self.assertEqual(delete.call_count, 2 if clears else (12 if winerror in (32, 145) else 1))
                self.assertEqual(sleep.call_count, delete.call_count - 1)
                self.assertEqual(runtime.exists(), not clears)
                if winerror in (32, 145):
                    self.assertIn("WAL file in use", health.read_text())

    def test_sharing_violation_then_nonempty_directory_can_recover(self):
        with tempfile.TemporaryDirectory() as directory:
            runtime = Path(directory) / "runtime"
            runtime.mkdir()
            (runtime / "pending.idx").touch()
            health = Path(directory) / "health.log"
            sharing = OSError("pending WAL handle")
            sharing.winerror = 32
            nonempty = OSError("pending cache.rdb deletion")
            nonempty.winerror = 145
            real_remove = ci.shutil.rmtree

            def remove(path):
                if delete.call_count < 3:
                    raise sharing if delete.call_count == 1 else nonempty
                real_remove(path)

            with patch.object(ci.shutil, "rmtree", side_effect=remove) as delete, \
                 patch.object(ci.time, "sleep"):
                ci.remove_ctest_runtime(runtime, health)
            self.assertFalse(runtime.exists())
            self.assertIn("pending WAL handle", health.read_text())
            self.assertIn("pending cache.rdb deletion", health.read_text())

    def test_cleanup_failure_keeps_passed_tests_and_runs_serial_group(self):
        from xml.etree import ElementTree

        with tempfile.TemporaryDirectory() as directory:
            debug = Path(directory)
            stopped = []

            def run_group(ctest_dir, debug_dir, group, **kwargs):
                suite = ElementTree.Element("testsuite", name=group, tests="1", failures="0")
                ElementTree.SubElement(suite, "testcase", name=f"{group}-passed")
                ElementTree.ElementTree(suite).write(debug / f"junit-windows-{group}.xml")
                return 0

            def remove(runtime, health):
                self.assertTrue(stopped)
                raise RuntimeError(f"remaining files retained at {runtime}")

            server = Mock(pid=123)
            server.poll.return_value = None
            with patch.object(ci.subprocess, "Popen", return_value=server), \
                 patch.object(ci, "ctest_port_owned_by", return_value=True), \
                 patch.object(ci, "ctest_readiness_error", return_value=None), \
                 patch.object(ci, "stop_ctest_server", side_effect=lambda *args: stopped.append(True)), \
                 patch.object(ci, "remove_ctest_runtime", side_effect=remove), \
                 patch.object(ci, "run_ctest_command", side_effect=run_group) as run:
                result, failures = ci.run_ctest(debug, debug, {})
            self.assertEqual(result, 1)
            self.assertEqual([call.args[2] for call in run.call_args_list], ["parallel", "serial"])
            report = ElementTree.parse(debug / "junit-windows.xml").getroot()
            names = [case.get("name") for case in report.iter("testcase")]
            self.assertIn("parallel-passed", names)
            self.assertIn("serial-passed", names)
            self.assertIn("windows-ctest-cleanup", names)
            self.assertEqual(len(list(report.iter("failure"))), 1)
            self.assertEqual(len(failures), 1)
            self.assertTrue(list(debug.glob("ctest-taosd-*")))

    def test_taskkill_nonzero_verifies_processes_instead_of_parsing_message(self):
        for alive in (False, True):
            with self.subTest(alive=alive):
                process = Mock(pid=123, info={"name": "taosd.exe"})
                psutil = Mock()
                psutil.Error = RuntimeError
                psutil.process_iter.return_value = [process]
                psutil.wait_procs.return_value = ([], [process]) if alive else ([process], [])
                with patch.dict(sys.modules, psutil=psutil), \
                     patch.object(ci.subprocess, "run", return_value=subprocess.CompletedProcess([], 255, "localized error")):
                    if alive:
                        with self.assertRaisesRegex(RuntimeError, "remaining PIDs: 123"):
                            ci.stop_process_images(("taosd",))
                    else:
                        ci.stop_process_images(("taosd",))

    def test_readiness_requires_write_and_readback(self):
        replies = ["Create OK,", "Create OK,", "Insert OK,", "  42 |\nQuery OK, 1 row(s)", "Drop OK,"]
        health = io.StringIO()
        with patch.object(ci, "ctest_listener_pids", return_value={123}) as listeners, \
             patch.object(ci.subprocess, "run", side_effect=[subprocess.CompletedProcess([], 0, reply) for reply in replies]) as shell, \
             patch.object(ci.subprocess, "Popen") as process:
            server = process.return_value
            server.pid = 123
            server.poll.return_value = None
            self.assertIsNone(ci.ctest_readiness_error(server, ["taos.exe"], health, cwd="runtime", env={}))
        self.assertEqual(listeners.call_count, 5)
        self.assertEqual(shell.call_count, 5)
        database = shell.call_args_list[0].args[0][-1].split()[5]
        self.assertRegex(database, r"^ci_ctest_probe_[0-9a-f]{32}$")
        self.assertEqual(shell.call_args_list[2].args[0][-1], f"insert into {database}.probe values (now, 42)")
        self.assertEqual(shell.call_args_list[-1].args[0][-1], f"drop database {database}")
        self.assertEqual(shell.call_args.kwargs["cwd"], "runtime")
        self.assertEqual(shell.call_args.kwargs["env"], {})
        self.assertIn("42", health.getvalue())

    def test_readiness_does_not_accept_cli_zero_on_license_expiry(self):
        health = io.StringIO()
        with patch.object(ci, "ctest_listener_pids", return_value={123}), \
             patch.object(ci.subprocess, "run", return_value=subprocess.CompletedProcess([], 0, "DB error: License expired [0x80000800]")) as shell, \
             patch.object(ci.subprocess, "Popen") as process:
            server = process.return_value
            server.pid = 123
            server.poll.return_value = None
            self.assertIn("license expired", ci.ctest_readiness_error(server, ["taos.exe"], health, cwd="runtime", env={}))
        shell.assert_called_once()
        self.assertIn("0x80000800", health.getvalue())

    def test_readiness_stops_before_next_sql_if_listener_changes(self):
        with patch.object(ci, "ctest_listener_pids", side_effect=[set(), {123}, {123, None}]), \
             patch.object(ci.time, "sleep"), \
             patch.object(ci.subprocess, "run", return_value=subprocess.CompletedProcess([], 0, "Create OK,")) as shell, \
             patch.object(ci.subprocess, "Popen") as process:
            server = process.return_value
            server.pid = 123
            server.poll.return_value = None
            with self.assertRaisesRegex(ci.CTestPortError, "unexpected listener"):
                ci.ctest_readiness_error(server, ["taos.exe"], io.StringIO(), cwd="runtime", env={})
        shell.assert_called_once()

    def test_reused_debug_reports_are_not_included_in_startup_failure(self):
        for stale in ('<testsuite tests="1"><testcase name="previous-run-passed"/></testsuite>',
                      'malformed previous report'):
            with self.subTest(stale=stale), tempfile.TemporaryDirectory() as directory:
                debug = Path(directory)
                for group in ("parallel", "serial"):
                    (debug / f"junit-windows-{group}.xml").write_text(stale)
                (debug / "junit-windows.xml").write_text(stale)
                with patch.object(ci, "ctest_listener_pids", return_value={444}), \
                     redirect_stdout(io.StringIO()):
                    with self.assertRaisesRegex(ci.CTestPortError, "unexpected listener"):
                        ci.run_ctest(debug, debug)
                report = (debug / "junit-windows.xml").read_text()
                self.assertNotIn("previous-run-passed", report)
                self.assertNotIn("malformed", report)
                self.assertIn("unexpected listener", report)
                self.assertIn("serial CTest not run", report)

    def test_preexisting_listener_blocks_ctest_without_starting_or_stopping_tdengine(self):
        for owners in ({444}, {None}):
            with self.subTest(owners=owners), tempfile.TemporaryDirectory() as directory, \
                 patch.object(ci, "ctest_listener_pids", return_value=owners), \
                 patch.object(ci.subprocess, "Popen") as spawn, patch.object(ci.subprocess, "run") as shell, \
                 patch.object(ci, "run_ctest_command") as ctest, patch.object(ci, "stop_processes") as stop, \
                 redirect_stdout(io.StringIO()):
                debug = Path(directory)
                with self.assertRaisesRegex(ci.CTestPortError, "unexpected listener"):
                    ci.run_ctest(debug, debug)
                self.assertIn("unexpected listener", (debug / "junit-windows.xml").read_text())
                self.assertFalse(list(debug.glob("ctest-taosd-*")))
                for operation in (spawn, shell, ctest, stop):
                    operation.assert_not_called()

    def test_runtime_is_removed_after_server_stop_but_logs_and_existing_data_remain(self):
        for readiness in (None, "expired", RuntimeError("readiness interrupted")):
            with self.subTest(readiness=readiness), tempfile.TemporaryDirectory() as directory:
                debug = Path(directory)
                existing = debug / "ctest-taosd-1039705-existing"
                existing.mkdir()
                (debug / ".env").write_text("TAOS_DATA_DIR=existing\n")
                overrides = {"TaOs_DaTa_DiR": "existing", "TAOS_LOGDIR": "elsewhere", "TAOS_TEMP_DIR": "shared",
                             "TAOS_FIRST_EP": "foreign:6031", "TAOS_SECOND_EP": "foreign:6032",
                             "TAOS_SERVER_PORT": "6031", "TDENGINE_DRIVER": "websocket"}
                environment = dict(overrides, PATH="tools")
                runtimes = []

                def start(command, **kwargs):
                    runtime = Path(command[2])
                    runtimes.append(runtime)
                    self.assertEqual(command[1], "-c")
                    self.assertTrue(runtime.name.startswith("ctest-taosd-1039705-"))
                    self.assertNotEqual(runtime, existing)
                    self.assertEqual(command[3:], ["-E", str(runtime / ".env")])
                    self.assertEqual(kwargs["cwd"], runtime)
                    self.assertEqual(kwargs["env"], {"PATH": "tools"})
                    self.assertEqual((runtime / ".env").read_text(), "")
                    config = (runtime / "taos.cfg").read_text()
                    self.assertIn(f"dataDir @{runtime / 'data'}@", config)
                    self.assertIn("firstEp localhost:6030", config)
                    (runtime / "data").mkdir()
                    return server

                def stop():
                    self.assertTrue((runtimes[0] / "data").is_dir())
                    server.poll.return_value = 1

                psutil = Mock()
                psutil.Process.return_value.children.return_value = []
                with patch.dict(os.environ, CI_JOB_ID="1039705"), \
                     patch.object(ci.subprocess, "Popen") as process, \
                     patch.object(ci, "ctest_readiness_error") as probe, \
                     patch.object(ci, "ctest_listener_pids", side_effect=[set(), {123}, set()] if readiness is None else [set(), set()]), \
                     patch.object(ci, "run_ctest_command", return_value=0) as ctest, \
                     patch.object(ci, "stop_processes") as stop_all, \
                     patch.dict(sys.modules, psutil=psutil), \
                     patch.object(ci.subprocess, "run", return_value=subprocess.CompletedProcess([], 0)) as taskkill, \
                     patch.object(ci, "merge_ctest_junit"), patch.object(ci, "write_ctest_failure_logs", return_value=[]):
                    server = process.return_value
                    server.pid = 123
                    server.poll.return_value = None
                    server.kill.side_effect = stop
                    process.side_effect = start
                    if isinstance(readiness, Exception):
                        probe.side_effect = readiness
                        with self.assertRaisesRegex(RuntimeError, "readiness interrupted"):
                            ci.run_ctest(debug, debug, env=environment)
                        ctest.assert_not_called()
                    else:
                        probe.return_value = readiness
                        self.assertEqual(ci.run_ctest(debug, debug, env=environment), (int(bool(readiness)), []))
                        self.assertEqual([call.args[2] for call in ctest.call_args_list],
                                         ["serial"] if readiness else ["parallel", "serial"])
                        if readiness is None:
                            parallel_env = ctest.call_args_list[0].kwargs["env"]
                            self.assertEqual(parallel_env, dict(PATH="tools", TDENGINE_DRIVER="native",
                                TAOS_TEST_CONFIG_DIR=str(runtimes[0]), TAOS_STMT2_TEST_CFG_DIR=str(runtimes[0])))
                    self.assertEqual(probe.call_args.args[1][-6:], ["-h", "localhost", "-P", "6030", "-Z", "native"])
                    self.assertEqual(probe.call_args.kwargs, {"cwd": runtimes[0], "env": {"PATH": "tools"}})
                    self.assertEqual(environment, dict(overrides, PATH="tools"))
                    stop_all.assert_not_called()
                    if os.name == "nt":
                        self.assertEqual(taskkill.call_args.args[0], ["taskkill", "/f", "/t", "/pid", "123"])
                    server.kill.assert_called_once()
                    server.wait.assert_called_once_with(timeout=15)
                    self.assertFalse(runtimes[0].exists())
                    self.assertTrue(existing.is_dir())
                    self.assertTrue((debug / "taosd-ctest-health.log").is_file())


class SourceSyncTest(unittest.TestCase):
    def git(self, directory, *args):
        result = subprocess.run(["git", "-C", str(directory), *args], capture_output=True, text=True)
        self.assertEqual(result.returncode, 0, result.stderr)
        return result.stdout.strip()

    def test_changing_shallow_runner_and_broken_workspace(self):
        with tempfile.TemporaryDirectory() as temporary, \
             patch.object(ci, "stop_build_processes"), patch.object(ci, "stop_processes"), \
             patch.object(ci, "stop_processes_under"):
            base = Path(temporary)
            upstream, runner, workspace = (base / name for name in ("upstream", "runner", "workspace"))
            upstream.mkdir()
            self.git(upstream, "init")
            self.git(upstream, "config", "user.name", "Fixture")
            self.git(upstream, "config", "user.email", "fixture@example.invalid")
            (upstream / ".gitignore").write_text(".externals/\ndebug/\n")
            commits = []
            for value in ("main", "3.0", "new MR"):
                (upstream / "source.txt").write_text(value)
                self.git(upstream, "add", ".")
                self.git(upstream, "commit", "-m", value)
                commits.append(self.git(upstream, "rev-parse", "HEAD"))
            subprocess.run(["git", "clone", "--depth=1", upstream.as_uri(), str(runner)], check=True,
                           stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
            workspace.mkdir()
            cache = workspace / ".externals" / "retained"
            cache.parent.mkdir()
            cache.write_text("cache")
            # An incomplete directory left by a previous interrupted cleanup.
            (workspace / "source").mkdir()
            for index in (0, 1, 2, 0):
                sha = commits[index]
                self.git(runner, "fetch", "--depth=1", upstream.as_uri(), sha)
                self.git(runner, "checkout", "--detach", "-f", sha)
                with patch.dict(os.environ, CI_PROJECT_DIR=str(runner), CI_COMMIT_SHA=sha):
                    ci.sync_source(workspace)
                self.assertEqual(self.git(workspace, "rev-parse", "HEAD"), sha)
                self.assertEqual((workspace / "source.txt").read_text(), ("main", "3.0", "new MR")[index])
                self.assertEqual(cache.read_text(), "cache")
                self.git(workspace, "fsck", "--connectivity-only")
                # Corrupt the persistent metadata: next sync must replace it.
                (workspace / ".git" / "shallow").unlink(missing_ok=True)
            before = self.git(workspace, "rev-parse", "HEAD")
            with patch.dict(os.environ, CI_PROJECT_DIR=str(runner), CI_COMMIT_SHA="f" * 40):
                with self.assertRaises(RuntimeError):
                    ci.sync_source(workspace)
            self.assertEqual(self.git(workspace, "rev-parse", "HEAD"), before)
            self.assertEqual(cache.read_text(), "cache")

    def test_config_snapshot_overrides_source_identity(self):
        with tempfile.TemporaryDirectory() as temporary, \
             patch.object(ci, "stop_build_processes"), patch.object(ci, "stop_processes"), \
             patch.object(ci, "stop_processes_under"):
            base = Path(temporary)
            runner, workspace = base / "runner", base / "workspace"
            runner.mkdir()
            self.git(runner, "init")
            self.git(runner, "config", "user.name", "Fixture")
            self.git(runner, "config", "user.email", "fixture@example.invalid")
            (runner / "source.txt").write_text("source")
            self.git(runner, "add", ".")
            self.git(runner, "commit", "-m", "source")
            source = self.git(runner, "rev-parse", "HEAD")
            (runner / "source.txt").write_text("merged tree")
            self.git(runner, "commit", "-am", "merge snapshot")
            merge = self.git(runner, "rev-parse", "HEAD")
            with patch.dict(os.environ, CI_PROJECT_DIR=str(runner), CI_COMMIT_SHA=source,
                            TSDB_CI_CONFIG_SHA=merge, MR_MERGE_REF_SHA=merge):
                ci.sync_source(workspace)
                self.assertEqual(self.git(workspace, "rev-parse", "HEAD"), merge)
                self.assertEqual((workspace / "source.txt").read_text(), "merged tree")
                self.git(runner, "checkout", "--detach", "-f", source)
                with self.assertRaisesRegex(RuntimeError, "runner checkout"):
                    ci.sync_source(workspace)
                self.assertEqual(self.git(workspace, "rev-parse", "HEAD"), merge)

    def test_invalid_config_pin_fails_before_workspace_or_cleanup(self):
        for config, merge in (("", ""), ("a" * 40, "b" * 40)):
            with tempfile.TemporaryDirectory() as temporary, \
                 patch.dict(os.environ, CI_PROJECT_DIR=temporary, CI_COMMIT_SHA="c" * 40,
                            TSDB_CI_CONFIG_SHA=config, MR_MERGE_REF_SHA=merge), \
                 patch.object(ci, "stop_build_processes") as stop:
                workspace = Path(temporary) / "workspace"
                with self.assertRaises(RuntimeError):
                    ci.sync_source(workspace)
                self.assertFalse(workspace.exists())
                stop.assert_not_called()

    def test_preparation_failure_does_not_collect_old_reports(self):
        with patch.object(sys, "argv", ["run_windows_ci.py"]), \
             patch.object(ci, "print_host_identity"), \
             patch.object(ci, "build", side_effect=RuntimeError("checkout failed")), \
             patch.object(ci, "stop_processes"), patch.object(ci, "stop_build_processes"), \
             patch.object(ci, "collect_artifacts") as collect:
            self.assertEqual(ci.main(), 1)
            collect.assert_not_called()

    def test_failed_jom_publishes_only_current_build_log(self):
        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary)
            debug_dir = root / "debug"
            artifact_dir = root / "artifacts"
            debug_dir.mkdir()
            (debug_dir / "build.log").write_text("old build output")
            (debug_dir / "junit-windows.xml").write_text("old test report")

            def failed_jom(*args, stdout, **kwargs):
                stdout.write("first compiler error\n" + "progress\n" * 400)
                return subprocess.CompletedProcess(args, 2)

            with patch.object(ci, "run", side_effect=failed_jom):
                result = ci.run_logged_build("jom", debug_dir, {}, artifact_dir)
            self.assertEqual(result.returncode, 2)
            self.assertEqual(list(artifact_dir.iterdir()), [artifact_dir / "build.log"])
            self.assertEqual((artifact_dir / "build.log").read_text(), "first compiler error\n" + "progress\n" * 400)

    def test_build_failure_stops_tests_and_prints_errors_after_cleanup(self):
        with tempfile.TemporaryDirectory() as temporary:
            debug_dir = Path(temporary)
            diagnostic = "nodesCodeFuncs.c(1300): error C2440: invalid cast"
            (debug_dir / "build.log").write_text(diagnostic + "\n" + "progress\n" * 400)
            output = io.StringIO()
            with patch.object(sys, "argv", ["run_windows_ci.py", "--debug-dir", temporary]), \
                 patch.dict(os.environ, WIN_SKIP_BUILD="false"), \
                 patch.object(ci, "print_host_identity"), \
                 patch.object(ci, "build", side_effect=RuntimeError("jom build failed with exit code 2")), \
                 patch.object(ci, "stop_processes"), patch.object(ci, "stop_build_processes"), \
                 patch.object(ci, "run_ctest") as ctest, patch.object(ci, "run_pytest") as pytest, \
                 patch.object(ci, "collect_artifacts") as collect, redirect_stdout(output):
                self.assertEqual(ci.main(), 1)
            ctest.assert_not_called()
            pytest.assert_not_called()
            collect.assert_not_called()
            text = output.getvalue()
            self.assertIn("\x1b[31m" + diagnostic, text)
            self.assertGreater(text.index("BUILD FAILED:"), text.index("finalization end: stop_build_processes"))

    def test_ctest_failure_still_runs_pytest_and_preserves_combined_failure(self):
        with patch.object(sys, "argv", ["run_windows_ci.py"]), \
             patch.dict(os.environ, WIN_SKIP_BUILD="false", WIN_SKIP_CTEST="false", WIN_SKIP_PYTEST="false"), \
             patch.object(ci, "print_host_identity"), patch.object(ci, "build"), \
             patch.object(ci, "visual_studio_environment", return_value={"PATH": "tools"}), \
             patch.object(ci, "require_command"), \
             patch.object(ci, "run", return_value=subprocess.CompletedProcess([], 0)), \
             patch.object(ci, "run_ctest", return_value=(1, [])), \
             patch.object(ci, "run_pytest", return_value=0) as pytest, \
             patch.object(ci, "print_pytest_failure_logs", return_value=[]), \
             patch.object(ci, "print_pytest_failure_reports"), \
             patch.object(ci, "print_ctest_failure_logs"), \
             patch.object(ci, "stop_processes"), patch.object(ci, "stop_build_processes"), \
             patch.object(ci, "collect_artifacts", side_effect=RuntimeError("secondary artifact failure")), \
             patch.object(ci, "print_failure_summary") as summary:
            self.assertEqual(ci.main(), 1)
            pytest.assert_called_once()
            self.assertEqual(summary.call_args.args[:2], ("tests", "ctest=1, pytest=0; see failure logs above"))

    def test_runner_checkout_is_not_modified(self):
        with tempfile.TemporaryDirectory() as temporary, \
             patch.dict(os.environ, CI_PROJECT_DIR=temporary, CI_COMMIT_SHA="a" * 40):
            with self.assertRaisesRegex(RuntimeError, "separate"):
                ci.sync_source(Path(temporary))


    def test_ctest_port_conflict_aborts_pytest_and_preserves_existing_processes(self):
        with patch.object(sys, "argv", ["run_windows_ci.py"]), \
             patch.dict(os.environ, WIN_SKIP_BUILD="false", WIN_SKIP_CTEST="false", WIN_SKIP_PYTEST="false"), \
             patch.object(ci, "print_host_identity"), patch.object(ci, "build"), \
             patch.object(ci, "visual_studio_environment", return_value={"PATH": "tools"}), \
             patch.object(ci, "require_command"), patch.object(ci, "run", return_value=subprocess.CompletedProcess([], 0)), \
             patch.object(ci, "run_ctest", side_effect=ci.CTestPortError("unexpected listener")), \
             patch.object(ci, "run_pytest") as pytest, patch.object(ci, "stop_processes") as stop, \
             patch.object(ci, "stop_build_processes"), patch.object(ci, "collect_artifacts") as collect, \
             redirect_stdout(io.StringIO()):
            self.assertEqual(ci.main(), 1)
        pytest.assert_not_called()
        stop.assert_not_called()
        collect.assert_called_once()


if __name__ == "__main__":
    unittest.main()

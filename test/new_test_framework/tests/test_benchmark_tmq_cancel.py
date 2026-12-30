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
import json
import os
import shutil
import signal
import subprocess
import tempfile
import textwrap
import types
import unittest
from pathlib import Path
from unittest.mock import Mock, patch


class TestBenchmarkTmqCancel(unittest.TestCase):
    def setUp(self):
        utils = types.ModuleType("new_test_framework.utils")
        for name in ("tdLog", "tdSql", "etool", "sc"):
            setattr(utils, name, Mock())
        psutil = types.ModuleType("psutil")
        psutil.pid_exists = Mock(return_value=False)
        path = Path(__file__).resolve().parents[2] / (
            "cases/81-Tools/03-Benchmark/test_benchmark_tmq.py"
        )
        spec = importlib.util.spec_from_file_location("tmq_cancel_case", path)
        self.module = importlib.util.module_from_spec(spec)
        with patch.dict("sys.modules", {
            "new_test_framework": types.ModuleType("new_test_framework"),
            "new_test_framework.utils": utils,
            "psutil": psutil,
        }):
            spec.loader.exec_module(self.module)
        self.case = self.module.TestBenchmarkTmq()
        self.sim_directory = tempfile.TemporaryDirectory()
        self.addCleanup(self.sim_directory.cleanup)
        self.module.sc.clusterRootPath.return_value = self.sim_directory.name

    @unittest.skipUnless(os.name == "posix" and shutil.which("cc"), "POSIX C compiler required")
    def test_native_notice_survives_teardown_cancellation(self):
        source = Path(__file__).resolve().parents[3] / "tools/taosBenchmark/src/benchMain.c"
        text = source.read_text()
        # Compile the actual cancellation code without the client library. The
        # flush hook holds it between publishing terminate and writing notice.
        cancellation = text[text.index("enum {\n    BENCH_CANCEL_GRACE_MS"):
                            text.index("\n#endif\n\nint checkArgumentValid")]
        prelude = textwrap.dedent(r"""
            #define _POSIX_C_SOURCE 200809L
            #include <errno.h>
            #include <pthread.h>
            #include <semaphore.h>
            #include <signal.h>
            #include <stdbool.h>
            #include <stdint.h>
            #include <stdio.h>
            #include <string.h>
            #include <unistd.h>

            static struct Arguments { sem_t cancelSem; bool terminate; } arguments;
            static struct Arguments* g_arguments = &arguments;
            static volatile sig_atomic_t g_stopping = 1, g_forceStopping = 0;
            static pthread_mutex_t mutex = PTHREAD_MUTEX_INITIALIZER;
            static pthread_cond_t condition = PTHREAD_COND_INITIALIZER;
            static bool outputReached, cleanupRequested, blockOutput;

            static void toolsMsleep(int32_t ms) {
                (void)ms;
                // Advance the deadline only in the blocked-output scenario,
                // after main requests cancellation. No wall-clock race.
                pthread_mutex_lock(&mutex);
                while (!cleanupRequested || !blockOutput) {
                    pthread_cond_wait(&condition, &mutex);
                }
                pthread_mutex_unlock(&mutex);
            }
            static int bsem_wait(sem_t* sem) { return sem_wait(sem); }
            static int heldFlush(FILE* stream) {
                pthread_mutex_lock(&mutex);
                outputReached = true;
                pthread_cond_broadcast(&condition);
                while (!cleanupRequested || blockOutput) {
                    pthread_cond_wait(&condition, &mutex);
                }
                pthread_mutex_unlock(&mutex);
                pthread_testcancel();
                return fflush(stream);
            }
            #define fflush heldFlush
        """)
        driver = textwrap.dedent(r"""
            #undef fflush
            int main(int argc, char** argv) {
                (void)argv;
                blockOutput = argc > 1;
                pthread_t handler;
                if (pthread_create(&handler, NULL, benchCancelHandler, NULL)) return 2;
                pthread_mutex_lock(&mutex);
                while (!outputReached) pthread_cond_wait(&condition, &mutex);
                if (!g_arguments->terminate) return 3;
                pthread_cancel(handler);
                cleanupRequested = true;
                pthread_cond_broadcast(&condition);
                pthread_mutex_unlock(&mutex);
                pthread_join(handler, NULL);
                const char done[] = "main teardown completed\n";
                (void)write(STDOUT_FILENO, done, sizeof(done) - 1);
                return 0;
            }
        """)
        with tempfile.TemporaryDirectory(prefix="benchmark-cancel-native-") as directory:
            path = Path(directory)
            (path / "cancel.c").write_text(prelude + cancellation + driver)
            binary = path / "cancel"
            subprocess.run(
                [shutil.which("cc"), "-std=c11", "-Wall", "-Werror", "-pthread",
                 str(path / "cancel.c"), "-o", str(binary)],
                check=True, capture_output=True, text=True,
            )
            for blocked in (False, True):
                with self.subTest(blocked_output=blocked):
                    result = subprocess.run(
                        [str(binary)] + (["block"] if blocked else []),
                        capture_output=True, text=True, timeout=10,
                    )
                    if blocked:
                        # The independent deadline must still end the process
                        # when output cannot complete.
                        self.assertEqual(result.returncode, 1, result.stderr)
                        self.assertNotIn("main teardown completed", result.stdout)
                    else:
                        self.assertEqual(result.returncode, 0, result.stderr)
                        self.assertEqual(result.stdout.splitlines(), [
                            "Receive SIGINT or other signal, quit benchmark",
                            "main teardown completed",
                        ])

    @unittest.skipUnless(hasattr(os, "pread"), "POSIX diagnostics")
    def test_snapshot_preserves_live_writer_offset(self):
        with tempfile.TemporaryDirectory() as directory:
            self.module.sc.clusterRootPath.return_value = directory
            with tempfile.TemporaryFile(mode="w+t", encoding="utf-8") as output:
                # dup shares the offset just as Popen stdout does.
                writer = os.dup(output.fileno())
                try:
                    os.write(writer, b"before signal\n")
                    with patch.object(self.module.shutil, "which", return_value=None):
                        self.case.collectCancelDiagnostics(
                            types.SimpleNamespace(pid=os.getpid(), args=["benchmark"]), output
                        )
                    log_dir = Path(directory) / "psim" / "log"
                    diagnostics, = log_dir.glob("benchmark-tmq-cancel-*")
                    self.assertIn(
                        f"CI failure files: sim/psim/log/{diagnostics.name}/",
                        self.module.tdLog.info.call_args.args[0],
                    )
                    self.assertEqual(os.lseek(writer, 0, os.SEEK_CUR), len(b"before signal\n"))
                    os.write(writer, b"after snapshot\n")
                    output.seek(0)
                    self.assertEqual(output.read(), "before signal\nafter snapshot\n")
                    self.assertEqual((diagnostics / "benchmark.log").read_bytes(), b"before signal\n")
                    self.assertIn("gdb is unavailable", (diagnostics / "threads.txt").read_text())
                    self.assertIn(f"PID: {os.getpid()}", (diagnostics / "process.txt").read_text())
                finally:
                    os.close(writer)

    @unittest.skipUnless(hasattr(os, "pread"), "POSIX diagnostics")
    def test_gdb_captures_cancel_state_and_records_failure(self):
        for failure in (None, subprocess.TimeoutExpired(["gdb"], 15), OSError("attach failed")):
            with self.subTest(failure=failure), tempfile.TemporaryDirectory() as directory:
                with tempfile.TemporaryFile(mode="w+t", encoding="utf-8") as output:
                    def run(command, **kwargs):
                        self.assertIn("thread apply all bt", command)
                        for expression in ("g_stopping", "g_forceStopping",
                                           "g_arguments->terminate", "g_arguments->cancelSem"):
                            self.assertIn(f"p {expression}", command)
                        self.assertEqual(kwargs["timeout"], 15)
                        self.assertFalse(kwargs["check"])
                        if failure is not None:
                            raise failure
                        kwargs["stdout"].write("native thread stacks\n")
                        return types.SimpleNamespace(returncode=1)

                    self.module.sc.clusterRootPath.return_value = directory
                    with patch.object(self.module.shutil, "which", return_value="/usr/bin/gdb"), \
                         patch.object(self.module.subprocess, "run", side_effect=run):
                        self.case.collectCancelDiagnostics(
                            types.SimpleNamespace(pid=os.getpid(), args=["benchmark"]), output
                        )
                    log_dir = Path(directory) / "psim" / "log"
                    diagnostics, = log_dir.glob("benchmark-tmq-cancel-*")
                    report = (diagnostics / "threads.txt").read_text()
                    if failure is None:
                        self.assertIn("native thread stacks", report)
                        self.assertIn("gdb return code: 1", report)
                    else:
                        self.assertIn("Cannot complete native thread stack collection", report)

    def test_timeout_still_fails_and_reaps_after_diagnostic_failure(self):
        process = Mock(pid=123, args=["benchmark"])
        process.poll.return_value = None
        process.wait.side_effect = [
            subprocess.TimeoutExpired(["benchmark"], 60),
            subprocess.TimeoutExpired(["benchmark"], 10), None,
        ]
        events = []
        def collect(*_):
            events.append("diagnostics")
            raise OSError("diagnostic storage unavailable")
        self.case.collectCancelDiagnostics = collect
        process.terminate.side_effect = lambda: events.append("terminate")
        process.kill.side_effect = lambda: events.append("kill")
        with patch.object(self.module.subprocess, "Popen", return_value=process), \
             patch.object(self.module.time, "sleep"):
            with self.assertRaisesRegex(AssertionError, "did not exit within 60s"):
                self.case.cancelBenchmark(["benchmark"])
        process.send_signal.assert_called_once_with(signal.SIGINT)
        self.assertEqual(events, ["diagnostics", "terminate", "kill"])
        self.assertEqual([call.kwargs["timeout"] for call in process.wait.call_args_list], [60, 10, 10])

    def test_normal_cancellation_checks_marker_without_cleanup_signal(self):
        process = Mock(pid=123, args=["benchmark"])
        process.poll.side_effect = [None, 1]
        process.returncode = 1
        def launch(*args, **kwargs):
            kwargs["stdout"].write("Receive SIGINT or other signal, quit benchmark\n")
            kwargs["stdout"].flush()
            return process
        self.case.checkListString = Mock()
        self.case.collectCancelDiagnostics = Mock()
        with patch.object(self.module.subprocess, "Popen", side_effect=launch), \
             patch.object(self.module.time, "sleep"):
            self.case.cancelBenchmark(["benchmark"])
        process.send_signal.assert_called_once_with(signal.SIGINT)
        process.wait.assert_called_once_with(timeout=60)
        self.case.checkListString.assert_called_once_with(
            ["Receive SIGINT or other signal, quit benchmark"],
            "Receive SIGINT or other signal, quit benchmark",
        )
        self.case.collectCancelDiagnostics.assert_not_called()
        process.terminate.assert_not_called()
        process.kill.assert_not_called()
        self.module.psutil.pid_exists.assert_called_once_with(123)

    def test_signal_termination_is_not_accepted_as_clean_cancel(self):
        process = Mock(pid=123, args=["benchmark"])
        process.poll.side_effect = [None, -signal.SIGABRT]
        process.returncode = -signal.SIGABRT
        def launch(*args, **kwargs):
            kwargs["stdout"].write("Receive SIGINT or other signal, quit benchmark\n")
            kwargs["stdout"].flush()
            return process
        self.case.checkListString = Mock()
        with patch.object(self.module.subprocess, "Popen", side_effect=launch), \
             patch.object(self.module.time, "sleep"):
            with self.assertRaisesRegex(AssertionError, "terminated by signal"):
                self.case.cancelBenchmark(["benchmark"])
        process.terminate.assert_not_called()
        process.kill.assert_not_called()

    @unittest.skipUnless(os.name == "posix", "POSIX cancellation stage signals required")
    def test_forbidden_stage_markers_accept_multiple_values(self):
        # Exercise the actual scenario's markers, including every consumer ID.
        scenarios = []
        def record_stage(*args, **kwargs):
            scenarios.append(kwargs)

        with patch.object(self.case, "dbInsert"), \
             patch.object(self.case, "cancelBenchmark", side_effect=record_stage):
            self.case.do_tmq_cancel()
        active = scenarios[1]
        for consumer_id in range(5):
            for reason in ("no poll more msg when time over", "get error msg type", "consumed rows:"):
                with self.subTest(consumer_id=consumer_id, reason=reason):
                    process = Mock(pid=123, args=["benchmark"])
                    process.poll.return_value = None
                    snapshot = "\n".join(active["start_marker"]) + (
                        f"\nconsumer id {consumer_id} {reason} 10\n"
                    )
                    with patch.object(self.module.shutil, "which", return_value="/usr/bin/stdbuf"), \
                         patch.object(self.case, "waitForOutput"), \
                         patch.object(self.case, "waitForProcessStopped"), \
                         patch.object(self.case, "readProcessOutput", return_value=snapshot), \
                         patch.object(self.module.subprocess, "Popen", return_value=process):
                        with self.assertRaisesRegex(AssertionError, reason):
                            self.case.cancelBenchmark(["benchmark"], **active)
                    self.assertEqual(
                        process.send_signal.call_args_list,
                        [unittest.mock.call(signal.SIGSTOP), unittest.mock.call(signal.SIGCONT)],
                    )

    @unittest.skipUnless(os.name == "posix", "POSIX cancellation stage signals required")
    def test_active_cancellation_preserves_five_consumers(self):
        scenarios = []
        def cancel(command, **kwargs):
            config = json.loads(Path(command[-1]).read_text())
            scenarios.append((config["tmq_info"], kwargs))

        with patch.object(self.case, "dbInsert"), \
             patch.object(self.case, "cancelBenchmark", side_effect=cancel):
            self.case.do_tmq_cancel()
        self.assertEqual(len(scenarios), 2)
        config, active = scenarios[1]
        self.assertEqual(config["concurrent"], 5)
        self.assertEqual(config["group_mode"], "independent")
        self.assertEqual(config["create_mode"], "parallel")
        self.assertEqual(config["poll_delay"], 3000)
        self.assertEqual(config["expect_rows"], -1)
        self.assertEqual(config["experimental.snapshot.enable"], "true")
        self.assertEqual(config["rows_file"], "./rows_file_sequ")
        self.assertNotIn("rows_files", active)
        self.assertEqual(
            set(active["start_marker"]),
            {f"consumer id {i} start to loop pull msg" for i in range(5)},
        )

    def test_wait_for_output_requires_every_consumer(self):
        process = Mock()
        process.poll.return_value = None
        markers = tuple(f"consumer id {i} start to loop pull msg" for i in range(5))
        partial = "\n".join(markers[:4])
        complete = "\n".join(markers)
        with patch.object(self.case, "readProcessOutput", side_effect=[partial, complete]), \
             patch.object(self.module.time, "sleep") as sleep:
            self.assertEqual(self.case.waitForOutput(process, None, markers), complete)
        sleep.assert_called_once()

        with patch.object(self.case, "readProcessOutput", return_value=partial), \
             patch.object(self.module.time, "monotonic", side_effect=[0, 0, 31]), \
             patch.object(self.module.time, "sleep"):
            with self.assertRaisesRegex(AssertionError, "did not reach cancel stage"):
                self.case.waitForOutput(process, None, markers)

    @unittest.skipUnless(os.name == "posix", "POSIX cancellation stage signals required")
    def test_active_consumer_snapshot_allows_cancellation(self):
        process = Mock(pid=123, args=["benchmark"])
        process.poll.side_effect = [None, 1]
        process.returncode = 1
        markers = tuple(f"consumer id {i} start to loop pull msg" for i in range(5))
        events = []
        process.send_signal.side_effect = lambda sig: events.append(sig)
        self.case.checkListString = Mock()
        with patch.object(self.module.shutil, "which", return_value="/usr/bin/stdbuf"), \
             patch.object(self.case, "waitForOutput"), \
             patch.object(self.case, "waitForProcessStopped"), \
             patch.object(self.case, "readProcessOutput", return_value="\n".join(markers)), \
             patch.object(self.module.subprocess, "Popen", return_value=process):
            self.case.cancelBenchmark(["benchmark"], start_marker=markers)
        self.assertEqual(events, [signal.SIGSTOP, signal.SIGINT, signal.SIGCONT])
        self.assertEqual(
            process.send_signal.call_args_list,
            [unittest.mock.call(signal.SIGSTOP), unittest.mock.call(signal.SIGINT),
             unittest.mock.call(signal.SIGCONT)],
        )
        process.wait.assert_called_once_with(timeout=60)
        process.terminate.assert_not_called()
        process.kill.assert_not_called()

    @unittest.skipUnless(os.name == "posix", "POSIX cancellation stage signals required")
    def test_stage_marker_limit_rejects_completed_initialization(self):
        process = Mock(pid=123, args=["benchmark"])
        process.poll.return_value = None
        topic_output = "successfully create topic\n" * 64
        with patch.object(self.module.shutil, "which", return_value="/usr/bin/stdbuf"), \
             patch.object(self.case, "waitForOutput"), \
             patch.object(self.case, "waitForProcessStopped"), \
             patch.object(self.case, "readProcessOutput", return_value=topic_output), \
             patch.object(self.module.subprocess, "Popen", return_value=process), \
             patch.object(self.module.time, "sleep"):
            with self.assertRaisesRegex(AssertionError, r"\(64/64\)"):
                self.case.cancelBenchmark(
                    ["benchmark"],
                    start_marker="successfully create topic",
                    stage="initialization before consumer poll",
                    max_marker_count=63,
                )
        self.assertEqual(
            process.send_signal.call_args_list,
            [unittest.mock.call(signal.SIGSTOP), unittest.mock.call(signal.SIGCONT)],
        )


if __name__ == "__main__":
    unittest.main()

# Copyright (c) 2016 TAOS Data, Inc. <jhtao@taosdata.com>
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

# -*- coding: utf-8 -*-
# import os, signal
from new_test_framework.utils import tdLog, tdSql, etool, sc
import os
import time
import subprocess
import threading
import tempfile
import json
import signal
import psutil
import shutil
from pathlib import Path

class TestBenchmarkTmq:
    updatecfgDict = {
        'slowLogScope' : "others"
    }    
    #
    # ------------------- test_tmp_basic.py ----------------
    #
    def do_tmq_basic(self):
        # insert data
        json = f"{os.path.dirname(__file__)}/json/tmqBasicInsert.json"
        db, stb, child_count, insert_rows = self.insertBenchJson(json, checkStep = True)

        # tmq Sequ
        json = f"{os.path.dirname(__file__)}/json/tmqBasicSequ.json"
        self.tmqBenchJson(json)

        # tmq Parallel
        json = f"{os.path.dirname(__file__)}/json/tmqBasicPara.json"
        self.tmqBenchJson(json)

        print("do tmq basic .......................... [passed]")

    #
    # ------------------- test_tmq_case.py ----------------
    #
    def do_tmq_case(self):
        tdSql.execute("drop topic if exists tmq_topic_0")
        tdSql.execute("drop topic if exists tmq_topic_1")
        binPath = etool.benchMarkFile()
        cmd = "%s -f %s/json/default.json" % (binPath, os.path.dirname(__file__))
        tdLog.info("%s" % cmd)
        os.system("%s" % cmd)
        tdSql.execute("alter database db WAL_RETENTION_PERIOD 3600000")
        tdSql.execute("reset query cache")
        cmd = "%s -f %s/json/tmq_basic.json " % (binPath, os.path.dirname(__file__))
        tdLog.info("%s" % cmd)
        os.system("%s" % cmd)
        time.sleep(5)
                
        cmd = "%s -f %s/json/tmq_basic2.json " % (binPath, os.path.dirname(__file__))
        tdLog.info("%s" % cmd)
        os.system("%s" % cmd)
        time.sleep(5)
        cmd = "%s -f %s/json/tmq_basic3.json " % (binPath, os.path.dirname(__file__))
        tdLog.info("%s" % cmd)
        os.system("%s" % cmd)
        time.sleep(5)
#        try:
#            for line in os.popen("ps ax | grep taosBenchmark | grep -v grep"):
#                fields = line.split()

#                pid = fields[0]

#                os.kill(int(pid), signal.SIGINT)
#                time.sleep(3)
#            print("taosBenchmark be killed on purpose")
#        except:
#            tdLog.exit("failed to kill taosBenchmark")
   
        print("do tmq case .......................... [passed]")

    #
    # ------------------- test_tmq_cancle.py ----------------
    #
    def get_pids_by_name(self, process_name):
        pids = []
        for proc in psutil.process_iter(['name']):
            if proc.info['name'] == process_name:
                pids.append(proc.pid)
        return pids

    def stopThread(self, isForceExit):
        tdLog.info("dnodeNodeStopThread start")
        time.sleep(10)
        pids = self.get_pids_by_name("taosBenchmark")
        if pids:
            tdLog.info(f"Find a process named taosBbenchmark with PID: {pids}")
        else:
            tdLog.exit("No process named taosBbenchmark was found.")

        os.kill(pids[0], signal.SIGINT)
        time.sleep(10)
        
        if self._rlist:
            tdLog.info(self._rlist)   
            self.checkListString(self._rlist, "Receive SIGINT or other signal, quit benchmark")
        else:
            tdLog.exit("The benchmark process has not stopped!")

    def dbInsert(self):
        tdLog.info(f"dbInsert start")
        # taosBenchmark run
        cmd = "-d dbcancel -t 1000 -n 1000 -T 4 -I stmt -y"
        self.benchmark(cmd, checkRun=True)

    def dbTmqThread(self):
        binPath = etool.benchMarkFile()
        cmd = f"-f {os.path.dirname(__file__)}/json/tmq_cancel.json"
        self._rlist = self.benchmark(cmd, checkRun=False)
        tdLog.info(self._rlist)

    def collectCancelDiagnostics(self, process, output):
        # Preserve evidence before SIGTERM changes the state of the stuck process.
        # Workers retain psim/log recursively, including on the first failed
        # attempt before a retry clears the slot's sim directory.
        log_dir = Path(sc.clusterRootPath()) / "psim" / "log"
        log_dir.mkdir(parents=True, exist_ok=True)
        diagnostics = Path(tempfile.mkdtemp(prefix="benchmark-tmq-cancel-", dir=log_dir))
        tdLog.info(
            f"Cancellation diagnostics: {diagnostics}; "
            f"CI failure files: sim/psim/log/{diagnostics.name}/"
        )
        # The child shares this file offset. pread preserves it while the child
        # can still write, and the initial size bounds this diagnostic snapshot.
        with (diagnostics / "benchmark.log").open("wb") as snapshot:
            size = os.fstat(output.fileno()).st_size
            offset = 0
            while offset < size:
                chunk = os.pread(output.fileno(), min(65536, size - offset), offset)
                if not chunk:
                    break
                snapshot.write(chunk)
                offset += len(chunk)
        proc = Path(f"/proc/{process.pid}")
        with (diagnostics / "process.txt").open("w", encoding="utf-8") as report:
            report.write(f"PID: {process.pid}\nCommand: {process.args!r}\n")
            try:
                threads = sorted((proc / "task").iterdir())
            except OSError as error:
                report.write(f"Cannot list threads: {error}\n")
                threads = []
            for owner in [proc, *threads]:
                for name in ("status", "wchan", "syscall", "stack"):
                    path = owner / name
                    report.write(f"\n--- {path} ---\n")
                    try:
                        report.write(path.read_text())
                    except OSError as error:
                        report.write(f"Cannot read: {error}\n")
        gdb = shutil.which("gdb")
        with (diagnostics / "threads.txt").open("w", encoding="utf-8") as report:
            if gdb is None:
                report.write("gdb is unavailable; native thread stacks were not collected\n")
                return
            try:
                result = subprocess.run(
                    [gdb, "-nx", "-batch", "-iex", "set auto-load off",
                     "-ex", "set pagination off",
                     "-ex", "info threads",
                     "-ex", "thread apply all bt",
                     "-ex", "p g_stopping",
                     "-ex", "p g_forceStopping",
                     "-ex", "p g_arguments->terminate",
                     "-ex", "p g_arguments->cancelSem",
                     "-ex", "detach",
                     "-p", str(process.pid)],
                    stdin=subprocess.DEVNULL, stdout=report,
                    stderr=subprocess.STDOUT, timeout=15, check=False,
                )
                report.write(f"\ngdb return code: {result.returncode}\n")
            except (OSError, subprocess.TimeoutExpired) as error:
                report.write(f"\nCannot complete native thread stack collection: {error}\n")

    def readProcessOutput(self, output):
        """Read the shared regular file without moving the child's write offset."""
        size = os.fstat(output.fileno()).st_size
        chunks = []
        offset = 0
        while offset < size:
            chunk = os.pread(output.fileno(), min(65536, size - offset), offset)
            if not chunk:
                break
            chunks.append(chunk)
            offset += len(chunk)
        return b"".join(chunks).decode("utf-8", errors="replace")

    def waitForOutput(self, process, output, marker, timeout=30, interval=0.001):
        markers = (marker,) if isinstance(marker, str) else marker
        deadline = time.monotonic() + timeout
        while time.monotonic() < deadline:
            if process.poll() is not None:
                raise AssertionError(
                    f"taosBenchmark exited before reaching cancel stage {marker!r}"
                )
            content = self.readProcessOutput(output)
            if all(item in content for item in markers):
                return content
            time.sleep(interval)
        raise AssertionError(
            f"taosBenchmark did not reach cancel stage {marker!r} within {timeout}s"
        )

    def waitForProcessStopped(self, process, timeout=5):
        deadline = time.monotonic() + timeout
        while time.monotonic() < deadline:
            if process.poll() is not None:
                raise AssertionError("taosBenchmark exited before its stage was frozen")
            try:
                if psutil.Process(process.pid).status() == psutil.STATUS_STOPPED:
                    return
            except psutil.NoSuchProcess:
                break
            time.sleep(0.001)
        raise AssertionError(f"taosBenchmark PID {process.pid} did not stop for stage check")

    def cancelBenchmark(self, command, start_delay=10, exit_timeout=60, cleanup_timeout=10,
                        start_marker=None, stage="after startup delay",
                        forbidden_before_signal=None, max_marker_count=None):
        # Signal only the benchmark started by this case and bound every wait.
        launch_command = command
        if start_marker is not None:
            # Redirected C stdio is fully buffered. Line buffering makes the
            # pre-signal snapshot identify the actual cancellation stage.
            stdbuf = shutil.which("stdbuf")
            if stdbuf is None:
                raise AssertionError("stdbuf is required to verify cancellation stage")
            launch_command = [stdbuf, "-oL", *command]
        with tempfile.TemporaryFile(mode="w+t", encoding="utf-8") as output:
            process = subprocess.Popen(launch_command, stdout=output, stderr=subprocess.STDOUT)
            try:
                if start_marker is None:
                    time.sleep(start_delay)
                else:
                    self.waitForOutput(process, output, start_marker)
                    # Freeze the exact stage before sending SIGINT. While stopped,
                    # no additional topic or consumer output can race the check.
                    process.send_signal(signal.SIGSTOP)
                    self.waitForProcessStopped(process)
                    before_signal = self.readProcessOutput(output)
                    if max_marker_count is not None:
                        marker_count = before_signal.count(start_marker)
                        if marker_count > max_marker_count:
                            process.send_signal(signal.SIGCONT)
                            raise AssertionError(
                                f"taosBenchmark had already completed {stage} "
                                f"({marker_count}/{max_marker_count + 1})"
                            )
                    forbidden_markers = (
                        (forbidden_before_signal,)
                        if isinstance(forbidden_before_signal, str)
                        else tuple(forbidden_before_signal or ())
                    )
                    entered_stage = next(
                        (marker for marker in forbidden_markers if marker in before_signal),
                        None,
                    )
                    if entered_stage is not None:
                        process.send_signal(signal.SIGCONT)
                        raise AssertionError(
                            f"taosBenchmark had already entered {entered_stage!r} "
                            f"before {stage} cancellation"
                        )
                    tdLog.info(
                        f"taosBenchmark reached {stage}; output before SIGINT:\n"
                        f"{before_signal[-2000:]}"
                    )
                if process.poll() is not None:
                    raise AssertionError("taosBenchmark exited before cancellation was tested")
                tdLog.info(
                    f"send cancellation signal to taosBenchmark PID {process.pid} "
                    f"during {stage}"
                )
                process.send_signal(signal.SIGINT)
                if start_marker is not None:
                    process.send_signal(signal.SIGCONT)
                try:
                    process.wait(timeout=exit_timeout)
                except subprocess.TimeoutExpired as error:
                    try:
                        self.collectCancelDiagnostics(process, output)
                    except Exception as diagnostic_error:
                        tdLog.info(f"Cannot collect cancellation diagnostics: {diagnostic_error}")
                    raise AssertionError(
                        f"taosBenchmark did not exit within {exit_timeout}s after cancellation"
                    ) from error
                output.seek(0)
                self.checkListString(
                    output.read().splitlines(), "Receive SIGINT or other signal, quit benchmark"
                )
                if process.returncode < 0:
                    raise AssertionError(
                        f"taosBenchmark was terminated by signal {-process.returncode} "
                        f"during {stage}"
                    )
                if psutil.pid_exists(process.pid):
                    raise AssertionError(
                        f"taosBenchmark PID {process.pid} remained after {stage} cancellation"
                    )
            finally:
                try:
                    if process.poll() is None:
                        process.terminate()
                        try:
                            process.wait(timeout=cleanup_timeout)
                        except subprocess.TimeoutExpired:
                            process.kill()
                            process.wait(timeout=cleanup_timeout)
                finally:
                    output.seek(0)
                    tdLog.info(output.read())

    def prepareCancelConfig(self, topic_repeat=1):
        source_path = Path(f"{os.path.dirname(__file__)}/json/tmq_cancel.json")
        with source_path.open(encoding="utf-8") as source:
            config = json.load(source)
        config["tmq_info"]["topic_list"] *= topic_repeat
        with tempfile.NamedTemporaryFile(
            mode="w", encoding="utf-8", suffix=".json", delete=False
        ) as generated:
            json.dump(config, generated)
            return Path(generated.name)

    # run
    def do_tmq_cancel(self):
        tdLog.info(f"start to excute {__file__}")
        tdSql.execute("drop topic if exists topic_benchmark_meters")
        self.dbInsert()
        tdLog.info(f"dbInsert finish！")   

        if os.name != "nt":
            # Repetition keeps the process in topic initialization after the
            # first success marker. Consumers are not created until this loop ends.
            init_config_path = self.prepareCancelConfig(topic_repeat=64)
            try:
                self.cancelBenchmark(
                    [
                        etool.benchMarkFile(),
                        "-f",
                        str(init_config_path),
                    ],
                    start_marker="successfully create topic",
                    stage="initialization before consumer poll",
                    forbidden_before_signal="start to loop pull msg",
                    max_marker_count=63,
                )
            finally:
                init_config_path.unlink(missing_ok=True)

            active_config_path = self.prepareCancelConfig()
            try:
                with active_config_path.open(encoding="utf-8") as source:
                    concurrent = json.load(source)["tmq_info"]["concurrent"]
                # Independent consumer groups may distribute all messages to a
                # subset of consumers. Wait for every consumer to enter its
                # polling loop, but do not require each one to receive a message.
                self.cancelBenchmark(
                    [
                        etool.benchMarkFile(),
                        "-f",
                        str(active_config_path),
                    ],
                    start_marker=tuple(
                        f"consumer id {i} start to loop pull msg" for i in range(concurrent)
                    ),
                    stage="active consumer poll",
                    forbidden_before_signal=tuple(
                        f"consumer id {i} {reason}"
                        for i in range(concurrent)
                        for reason in (
                            "no poll more msg when time over",
                            "get error msg type",
                            "consumed rows:",
                        )
                    ) + ("user cancel , so exit testing",),
                )
            finally:
                active_config_path.unlink(missing_ok=True)
            print("do tmq cancel ......................... [passed]")
            return

        self._rlist = None
        t1 = threading.Thread(target=self.dbTmqThread)
        t2 = threading.Thread(target=self.stopThread, args=(False,))
        t1.start()
        t2.start()
        # wait for threads to complete
        t1.join()
        t2.join()    
    
        print("do tmq cancel ......................... [passed]")

    #
    # ------------------- main ----------------
    #
    def test_benchmark_tmq(self):
        """taosBenchmark tmq

        1. Check tmq basic insert data, tmq sequ, tmq parallel
        2. Check tmq case for different options
        3. Check SIGINT during initialization and active consumption with exact child reaping
        4. Preserve thread and signal diagnostics before cleaning up a stuck child

        Since: v3.0.0.0

        Labels: common,ci,integration,functional

        Jira: None

        History:
            - 2025-10-29 Alex Duan Migrated from uncatalog/army/tools/benchmark/basic/test_tmp_basic.py
            - 2025-10-29 Alex Duan Migrated from uncatalog/army/tools/benchmark/basic/test_tmq_case.py
            - 2025-10-29 Alex Duan Migrated from uncatalog/army/tools/benchmark/basic/test_tmq_cancle.py

        """
        self.do_tmq_basic()
        self.do_tmq_case()
        self.do_tmq_cancel()

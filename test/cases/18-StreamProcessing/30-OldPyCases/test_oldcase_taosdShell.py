# Copyright (c) 2025 TAOS Data, Inc. <jhtao@taosdata.com>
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

# pytest --clean --skip_stop cases/18-StreamProcessing/31-OldTsimCases/test_oldcase_lihui_taosdShell_new.py -N 5

import time
from datetime import datetime
import os
import sys
import shlex
import signal
import subprocess
import io
import tempfile
from unittest.mock import Mock, patch

import pytest
import platform
if platform.system().lower() == 'windows':
    import wexpect as taosExpect
else:
    import pexpect as taosExpect
    
from new_test_framework.utils import (
    tdLog,
    tdSql,
    tdStream,
    tdDnodes
)

class TestOthersOldCaseTaosdshell:

    def setup_class(cls):
        tdLog.debug(f"start to execute {__file__}")

    def test_others_oldcase_taosdShell(self):
        """OldPy: shell create stream

        test taosd shell command

        Catalog:
            - Streams:OldPyCases

        Since: v3.3.3.7

        Labels: common,ci,integration,functional

        Jira: None

        History:
            - 2025-6-16 lihui from old cases

        """
        if platform.system().lower() == 'windows':
            tdLog.info("windows skip create snode")
        else:
            tdStream.createSnode()

        # streams = []
        # streams.append(self.Basic0())

        # tdStream.checkAll(streams)
        self.runCase()


    def waitForReady(self, process, startAction, output, timeout=30):
        deadline = time.monotonic() + timeout
        pending = ""
        while True:
            returncode = process.poll()
            if returncode is not None:
                tdLog.exit(
                    f"taosd {startAction} exited before ready: "
                    f"pid={process.pid}, returncode={returncode}, cfg={self.cfg_path}"
                )
            # This stream belongs only to the child launched with self.cfg_path.
            pending += output.read()
            if "The daemon initialized successfully" in pending:
                return
            pending = pending[-64:]
            if time.monotonic() >= deadline:
                tdLog.exit(
                    f"taosd {startAction} readiness timeout: "
                    f"pid={process.pid}, cfg={self.cfg_path}"
                )
            time.sleep(0.1)

    def checkAndstopPro(self, process, startAction, output, count=10):
        self.waitForReady(process, startAction, output)
        tdLog.info(f"stop taosd {startAction}, pid={process.pid}")
        stop_requested = False
        try:
            process.kill()
            stop_requested = True
        except ProcessLookupError:
            # The observed child can exit between poll() and kill().
            pass
        try:
            returncode = process.wait(timeout=count)
        except subprocess.TimeoutExpired:
            tdLog.exit(f"taosd {startAction} did not stop: pid={process.pid}")
        if not stop_requested:
            tdLog.exit(
                f"taosd {startAction} exited before stop: "
                f"pid={process.pid}, returncode={returncode}"
            )
        killed_returncode = 1 if os.name == "nt" else -signal.SIGKILL
        if returncode != killed_returncode:
            tdLog.exit(
                f"taosd {startAction} failed during stop: "
                f"pid={process.pid}, returncode={returncode}"
            )
        tdLog.info(f"taosd stopped: pid={process.pid}, returncode={returncode}")

    def taosdCommandStop(self,startAction,taosdCmdRun):
        taosdCmd = taosdCmdRun + startAction
        tdLog.printNoPrefix(taosdCmd)
        if platform.system().lower() == 'windows':
            cmd = f"mintty -h never {taosdCmd}"
            os.system(cmd)
        else:
            logTime = datetime.now().strftime('%Y%m%d_%H%M%S_%f')
            logPath = f"{logTime}.log"
            command = [taosdCmdRun] + shlex.split(startAction)
            if platform.system().lower() == 'linux':
                command += ["-o", "stdout"]
            else:
                # INFO | SCREEN | FILE: macOS has no -o option.
                command += ["-e", "TAOS_D_DEBUG_FLAG=199"]
            try:
                with open(logPath, "w") as output:
                    with subprocess.Popen(
                        command,
                        stdout=output, stderr=subprocess.STDOUT,
                    ) as process:
                        tdLog.info(f"started pid={process.pid}, command={taosdCmd}")
                        try:
                            with open(logPath) as startup_output:
                                self.checkAndstopPro(process, startAction, startup_output)
                        finally:
                            if process.poll() is None:
                                process.kill()
                            process.wait(timeout=10)
            except BaseException:
                with open(logPath) as output:
                    tdLog.info(f"taosd command failed; output retained at {logPath}:\n{output.read()}")
                raise
            else:
                os.remove(logPath)

    def do_process_lifecycle(self):
        with patch.object(self, "waitForReady"):
            # A delayed exit is reaped by wait(), without another startup loop.
            process = Mock(pid=761)
            process.poll.return_value = None
            process.wait.return_value = 1 if os.name == "nt" else -signal.SIGKILL
            self.checkAndstopPro(process, "delayed stop", None, count=1)
            process.kill.assert_called_once_with()
            process.wait.assert_called_once_with(timeout=1)

            # A clean exit racing with kill is still an early command exit.
            for kill_error in (None, ProcessLookupError):
                process = Mock(pid=762)
                process.poll.return_value = None
                process.kill.side_effect = kill_error
                process.wait.return_value = 0
                with pytest.raises(SystemExit):
                    self.checkAndstopPro(process, "exit before signal", None)
                process.kill.assert_called_once_with()
                process.wait.assert_called_once_with(timeout=10)

            for kill_error in (None, ProcessLookupError):
                process = Mock(pid=762)
                process.poll.return_value = None
                process.kill.side_effect = kill_error
                process.wait.return_value = 2
                with pytest.raises(SystemExit):
                    self.checkAndstopPro(process, "failed during stop", None)
                process.kill.assert_called_once_with()
                process.wait.assert_called_once_with(timeout=10)

            # An absent child must not be credited with a successful kill.
            process = Mock(pid=762)
            process.poll.return_value = None
            process.kill.side_effect = ProcessLookupError
            process.wait.return_value = 1 if os.name == "nt" else -signal.SIGKILL
            with pytest.raises(SystemExit):
                self.checkAndstopPro(process, "exited before signal", None)

            process = Mock(pid=764)
            process.poll.return_value = None
            process.wait.side_effect = subprocess.TimeoutExpired("taosd", 1)
            with pytest.raises(SystemExit):
                self.checkAndstopPro(process, "stop timeout", None, count=1)

        # Identical command lines must not cause the unrelated child to be killed.
        command = [sys.executable, "-c", "import time; time.sleep(60)"]
        with subprocess.Popen(command) as unrelated, subprocess.Popen(command) as target, patch.object(
            self, "waitForReady"
        ):
            try:
                self.checkAndstopPro(target, "owned child", None)
                assert target.returncode is not None
                assert unrelated.poll() is None
            finally:
                for child in (target, unrelated):
                    if child.poll() is None:
                        child.kill()
                    child.wait(timeout=10)

        for returncode in (0, 1):
            with subprocess.Popen(
                [sys.executable, "-c", f"raise SystemExit({returncode})"]
            ) as process:
                process.wait(timeout=10)
                with pytest.raises(SystemExit):
                    self.checkAndstopPro(process, "exited child", io.StringIO())
        print("process lifecycle ......................... [ passed ]")

    def do_startup_readiness(self):
        case = type(self)()
        case.cfg_path = "/deployed node/cfg"
        # Keep startup pending beyond the previous fixed one-second delay.
        script = (
            "import time; time.sleep(1.2); "
            "print('The daemon initialized successfully', flush=True); "
            "time.sleep(60)"
        )
        # Popen.wait() can return before Windows releases a duplicated stdout
        # handle to this temporary file.  The child has already exited and
        # been asserted above, so a delayed temp-directory cleanup must not turn
        # a successful lifecycle check into a product failure.
        with tempfile.TemporaryDirectory(ignore_cleanup_errors=True) as directory:
            path = os.path.join(directory, "startup.log")
            with open(path, "w") as output, open(path) as reader:
                with subprocess.Popen([sys.executable, "-c", script], stdout=output) as child:
                    try:
                        started = time.monotonic()
                        case.checkAndstopPro(child, "slow startup", reader)
                        assert time.monotonic() - started >= 1.2
                        assert child.returncode is not None
                    finally:
                        if child.poll() is None:
                            child.kill()
                        child.wait(timeout=10)

        process = Mock(pid=765)
        process.poll.return_value = None
        with patch("time.monotonic", side_effect=[0, 0, 31]), patch("time.sleep"):
            with patch.object(tdLog, "exit", side_effect=SystemExit) as fail, pytest.raises(SystemExit):
                case.checkAndstopPro(process, "stalled startup", io.StringIO())
        assert "readiness timeout" in fail.call_args.args[0]
        process.kill.assert_not_called()

        process = Mock(pid=767)
        process.poll.return_value = None
        output = Mock()
        output.read.side_effect = ["The daemon initialized ", "successfully"]
        with patch("time.sleep"):
            case.waitForReady(process, "split readiness log", output)
        assert output.read.call_count == 2

        for returncode in (0, 2):
            process = Mock(pid=766)
            process.poll.side_effect = [None, returncode]
            with patch("time.sleep"), patch.object(
                tdLog, "exit", side_effect=SystemExit
            ) as fail, pytest.raises(SystemExit):
                case.checkAndstopPro(process, "startup failure", io.StringIO())
            assert "exited before ready" in fail.call_args.args[0]
            process.kill.assert_not_called()
            process.wait.assert_not_called()

        # Exercise platform options and cleanup through the command launcher.
        popen = subprocess.Popen
        for system in ("Linux", "Darwin"):
            for ready in (True, False):
                children = []
                def launch(command, **kwargs):
                    options = (["-o", "stdout"] if system == "Linux" else
                               ["-e", "TAOS_D_DEBUG_FLAG=199"])
                    assert command == ["/test build/bin/taosd", "-e", "TAOS_QUERY_POLICY=2",
                                       "-c", case.cfg_path] + options
                    child_script = script if ready else "raise SystemExit(2)"
                    child = popen([sys.executable, "-c", child_script], **kwargs)
                    children.append(child)
                    return child

                with tempfile.TemporaryDirectory() as directory, patch(
                    "platform.system", return_value=system
                ), patch("subprocess.Popen", side_effect=launch), patch(
                    f"{__name__}.datetime"
                ) as clock:
                    log_prefix = os.path.join(directory, "startup")
                    clock.now.return_value.strftime.return_value = log_prefix
                    action = f' -e TAOS_QUERY_POLICY=2 -c "{case.cfg_path}"'
                    if ready:
                        case.taosdCommandStop(action, "/test build/bin/taosd")
                        assert not os.path.exists(log_prefix + ".log")
                    else:
                        with patch.object(tdLog, "exit", side_effect=SystemExit) as fail:
                            with pytest.raises(SystemExit):
                                case.taosdCommandStop(action, "/test build/bin/taosd")
                        assert "exited before ready" in fail.call_args.args[0]
                        assert os.path.exists(log_prefix + ".log")
                    assert len(children) == 1
                    killed_returncode = 1 if os.name == "nt" else -signal.SIGKILL
                    assert children[0].returncode == (killed_returncode if ready else 2)
        print("startup readiness ......................... [ passed ]")

    def test_startup_readiness(self):
        """Confirm child readiness before stopping

        1. Wait for slow startup using the owned child's output.
        2. Reject startup failures and bounded readiness timeouts.
        3. Use supported Linux and macOS logging options and reap launched children.

        Catalog:
            - Streams:OldPyCases

        Since: v3.3.3.7

        Labels: common,ci

        Jira: None

        History:
            - 2026-12-01 TDengine Cover bounded child startup readiness
        """
        self.do_startup_readiness()

    def test_process_lifecycle(self):
        """Shell child process lifecycle

        1. Reap delayed exits after a successful stop request.
        2. Reject early command exits, failures racing with stop, and stop timeouts.
        3. Stop only the owned child when identical processes coexist.

        Catalog:
            - Streams:OldPyCases

        Since: v3.3.3.7

        Labels: common,ci

        Jira: None

        History:
            - 2026-12-01 TDengine Cover shell child process lifecycle
            - 2026-12-01 TDengine Reject clean exits racing with the stop signal
        """
        self.do_process_lifecycle()

    def do_command_configuration(self):
        # Use paths unrelated to the build tree, including shell-sensitive spaces.
        case = type(self)()
        case.taos_bin_path = "/test build/bin"
        case.cfg_path = "/test work/dnode1/cfg"
        case.dnode_nums = 1
        node = Mock()
        with patch(f"{__name__}.tdSql"), patch(
            f"{__name__}.tdDnodes", dnodes=[node]
        ), patch("os.system"), patch.object(
            case, "taosdCommandStop"
        ) as stop_command, patch.object(case, "taosdCommandExe") as execute_command:
            case.runCase()

        node.stoptaosd.assert_called_once_with()
        expected_options = [
            ["-a", "jsonFile:./taosdCaseTmp.json"],
            [],
            ["-e", "TAOS_QUERY_POLICY=2"],
            ["-E", f"taosdCaseTmp{os.sep}.env"],
        ]
        assert stop_command.call_count == len(expected_options)
        for call, options in zip(stop_command.call_args_list, expected_options):
            action, binary = call.args
            assert binary == os.path.join(case.taos_bin_path, "taosd")
            assert shlex.split(action) == options + ["-c", case.cfg_path]
        for call in execute_command.call_args_list:
            action, _ = call.args
            args = shlex.split(action)
            if "-s" in args or "-a" in args:
                assert args[-2:] == ["-c", case.cfg_path]
        print("command configuration ......................... [ passed ]")

    def test_command_configuration(self):
        """Shell commands use the deployed node configuration

        1. Stop the deployed single node before starting parameter checks.
        2. Keep JSON and environment options with explicit deployment configuration.

        Catalog:
            - Streams:OldPyCases

        Since: v3.3.3.7

        Labels: common,ci

        Jira: None

        History:
            - 2026-12-01 TDengine Cover shell configuration isolation
        """
        self.do_command_configuration()


    def taosdCommandExe(self,startAction,taosdCmdRun):
        taosdCmd = taosdCmdRun + startAction
        tdLog.printNoPrefix("%s"%taosdCmd)
        os.system(f"{taosdCmd}")

    # def create(self):
    def runCase(self):
        
        self.db = "db0"
        self.sdb = "source_db"
        
        # database\stb\tb\chiild-tb\rows\topics
        tdSql.execute(f"create user testpy pass 'testpy243#@'")
        tdSql.execute(f"drop database if exists {self.db};")
        tdSql.execute(f"create database {self.db} wal_retention_period 3600;")
        tdSql.execute(f"use {self.db};")
        tdSql.execute(f"create table if not exists {self.db}.stb (ts timestamp, c1 int, c2 float, c3 double) tags (t1 int unsigned);")
        tdSql.execute(f"create table {self.db}.ct1 using {self.db}.stb tags(1000);")
        tdSql.execute(f"create table {self.db}.ct2 using {self.db}.stb tags(2000);")
        tdSql.execute(f"create table if not exists {self.db}.ntb (ts timestamp, c1 int, c2 float, c3 double) ;")
        tdSql.query(f"show {self.db}.stables;")
        tdSql.execute(f"insert into {self.db}.ct1 values(now+0s, 10, 2.0, 3.0);")
        tdSql.execute(f"insert into {self.db}.ct1 values(now+1s, 11, 2.1, 3.1)(now+2s, 12, 2.2, 3.2)(now+3s, 13, 2.3, 3.3);")
        tdSql.execute(f"insert into {self.db}.ntb values(now+2s, 10, 2.0, 3.0);")
        tdSql.execute(f"create topic tpc1 as select * from {self.db}.ct2; ")

        #stream
        if platform.system().lower() != 'windows':
            tdSql.execute(f"drop database if exists {self.sdb};")
            tdSql.query(f"create database {self.sdb} vgroups 3 wal_retention_period 3600;")
            tdSql.query(f"use {self.sdb}")
            tdSql.query(f"create table if not exists {self.sdb}.stb (ts timestamp, k int) tags (a int);")
            tdSql.query(f"create table {self.sdb}.ct1 using {self.sdb}.stb tags(1000);create table {self.sdb}.ct2 using {self.sdb}.stb tags(2000);create table {self.sdb}.ct3 using {self.sdb}.stb tags(3000);")
            tdSql.query(f"create stream s1 interval(10m) sliding(10m) from {self.sdb}.stb partition by tbname into {self.sdb}.output_stb as select _twstart AS startts, min(k), max(k), sum(k) from %%trows;")
        
            #TD-19944 -Q=3
            # tdsqlN=tdCom.newTdSql()

            tdSql.query(f"select * from {self.sdb}.stb")
            tdSql.query(f"select * from {self.db}.stb")

    # def insert1(self):
    #     pass

    # def check1(self):

        taosdCmdRun = os.path.join(self.taos_bin_path, 'taosd')
        configOption = f' -c "{self.cfg_path}"'
        tdLog.info(f"taosd configuration: {self.cfg_path}")
        # The compatibility cluster list is empty for a single-node deployment.
        # Stop the deployed nodes before reusing their configuration and ports.
        for i in range(self.dnode_nums):
            tdDnodes.dnodes[i].stoptaosd()
        
        startAction = " -s" + configOption
        tdLog.printNoPrefix("================================ parameter: %s"%startAction)
        self.taosdCommandExe(startAction,taosdCmdRun)
        os.system(" rm -rf sdb.json ") 

        startAction = " --help"
        tdLog.printNoPrefix("================================ parameter: %s"%startAction)
        self.taosdCommandExe(startAction,taosdCmdRun)

        startAction = " -h"
        tdLog.printNoPrefix("================================ parameter: %s"%startAction)
        self.taosdCommandExe(startAction,taosdCmdRun)

        startAction = " -a  jsonFile:./taosdCaseTmp.json" + configOption
        tdLog.printNoPrefix("================================ parameter: %s"%startAction)

        if platform.system().lower() == 'windows':
            os.system("echo {\"queryPolicy\":\"3\"} > taosdCaseTmp.json")
        else:
            os.system("echo \'{\"queryPolicy\":\"3\"}\' > taosdCaseTmp.json")
        self.taosdCommandStop(startAction,taosdCmdRun)

        startAction = " -a  jsonFile:./taosdCaseTmp.json -C " + configOption
        tdLog.printNoPrefix("================================ parameter: %s"%startAction)
        self.taosdCommandExe(startAction,taosdCmdRun)

        os.system("rm -rf  taosdCaseTmp.json") 

        startAction = configOption
        tdLog.printNoPrefix("================================ parameter: %s"%startAction)
        self.taosdCommandStop(startAction,taosdCmdRun)



        startAction = " -e  TAOS_QUERY_POLICY=2 " + configOption
        tdLog.printNoPrefix("================================ parameter: %s"%startAction)
        self.taosdCommandStop(startAction,taosdCmdRun)


        startAction = f' -E "taosdCaseTmp{os.sep}.env"' + configOption
        tdLog.printNoPrefix("================================ parameter: %s"%startAction)
        os.system(" mkdir -p taosdCaseTmp ")
        os.system("echo TAOS_QUERY_POLICY=3 > taosdCaseTmp/.env ")
        self.taosdCommandStop(startAction,taosdCmdRun)
        os.system(" rm -rf taosdCaseTmp ")

        startAction = " -V"
        tdLog.printNoPrefix("================================ parameter: %s"%startAction)
        self.taosdCommandExe(startAction,taosdCmdRun)

        startAction = " -k"
        tdLog.printNoPrefix("================================ parameter: %s"%startAction)
        self.taosdCommandExe(startAction,taosdCmdRun)
        return

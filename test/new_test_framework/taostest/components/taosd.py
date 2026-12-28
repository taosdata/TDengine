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

from ..util.file import dict2file
from ..util.remote import Remote
from ..util.common import TDCom
from ..frame import *
from threading import Thread
import winrm
import ctypes
import psutil
import os
import time
import re
import platform
import subprocess
import socket
import shlex
from new_test_framework.utils.server.win_process import start_taosd_windows, stop_taosd_windows
try:
    import fcntl
except ImportError:
    fcntl = None
try:
    import taos
except:
    pass


class TaosD:
    
    def __init__(self, remote: Remote, run_log_dir=None, opts=None):
        self._remote = remote
        self._run_log_dir = run_log_dir
        self._opts = opts
        self.taosd_valgrind = False
        self.taosc_valgrind = False
        self.reserve_dnode_list = None
        self.record_dnode = None
        self.logger = remote._logger
        if self._opts is not None:
            if self._opts.taosd_valgrind:
                self.taosd_valgrind = True
            if self._opts.taosc_valgrind:
                self.taosc_valgrind = True
        self.run_time = time.strftime("%Y%m%d%H%M%S", time.localtime(time.time()))
        self._local_host = platform.node()

    def _tail_file(self, path, line_count=20):
        try:
            with open(path, "r", encoding="utf-8", errors="replace") as f:
                lines = f.readlines()[-line_count:]
            return " | ".join(line.rstrip() for line in lines if line.rstrip())
        except OSError as err:
            return f"failed to read {path}: {err}"

    def _taosd_env_cmds(self, taosd_path):
        if platform.system().lower() == "windows":
            return []

        lib_dir = os.path.normpath(os.path.join(os.path.dirname(taosd_path), os.pardir, "lib"))
        return [f'export LD_LIBRARY_PATH="{lib_dir}:$LD_LIBRARY_PATH"']

    def _taosd_screen_cmd(self, taosd_path, config_dir, error_output=None):
        cmds = self._taosd_env_cmds(taosd_path)
        if error_output:
            cmds.extend([
                'export LD_PRELOAD="$(realpath $(gcc -print-file-name=libasan.so)) '
                '$(realpath $(gcc -print-file-name=libstdc++.so))"',
                'export ASAN_OPTIONS="detect_odr_violation=0"',
                f'{taosd_path} -c {config_dir} 2>{error_output}',
            ])
            return f"screen -d -m bash -c '{' && '.join(cmds)}'"

        cmds.append(f'{taosd_path} -c {config_dir}')
        return f"screen -L -d -m bash -c '{' && '.join(cmds)}'"

    def _taosd_start_with_nofile_limit(self, start_cmd):
        if platform.system().lower() == "windows":
            return start_cmd
        return f"limit=$(ulimit -Hn); [ \"$limit\" = unlimited ] || [ \"$limit\" -gt 1048576 ] && limit=1048576; ulimit -n \"$limit\" && {start_cmd}"

    def check_status(self):
        pass

    def install(self, host, version):
        """
        1. check whether installed correct version.
        2. if not, install new one.
        3. else uninstall old one and install new one.
        """
        installFlag = False
        result = self._remote.cmd(host, ["which taosd"])
        if result == "":
            installFlag = True
        else:
            result = self._remote.cmd(host, ["taos --version"])
            if not result is None:
                result = result.strip()
                if re.match(f'.* {version}$', result) == None:
                    installFlag = True
            else:
                installFlag = True
        if installFlag == True:
            TDCom.download_pkg(version, self._remote, host)
        return

    def install_pkg(self, host, pkg):
        TDCom.install_with_pkg(self._remote, host, pkg)

    def _configure_and_start_windows(self, tmp_dir, dnode, common_cfg):
        cfg = common_cfg.copy()
        cfg["fqdn"], cfg["serverPort"] = dnode["endpoint"].split(":")
        cfg.update(dnode["config"])
        win=winrm.Session(f'http://{cfg["fqdn"]}:5985/wsman',auth=('administrator','tbase125!'))
        tmp_dir=os.path.join(tmp_dir, cfg["fqdn"] + "_" + cfg["serverPort"])
        dict2file(tmp_dir, "taos.cfg", cfg)
        config_dir_win = dnode['config_dir'].replace('/','\\')
        win.run_cmd(f"md {config_dir_win}")
        if "dataDir" in cfg:
            data_dir_win = cfg['dataDir'].replace('/','\\')
            win.run_cmd(f"md {data_dir_win}")
        if "logDir" in cfg:
            log_dir_win = cfg['logDir'].replace('/','\\')
            win.run_cmd(f"md {log_dir_win}")
        self._remote.cmd(self._local_host,f'scp {os.path.join(tmp_dir, "taos.cfg")} administrator@{cfg["fqdn"]}:/{dnode["config_dir"]}/')
        win.run_cmd('sc create taosd binpath= C:/TDengine/taosd.exe type= own start= auto displayname= taosd')
        win.run_cmd('net start taosd')
        
    def _taosd_process_running(self, config_dir):
        needle = config_dir.rstrip("/")
        for proc in psutil.process_iter(["cmdline"]):
            try:
                cmdline = proc.info.get("cmdline") or []
                joined = " ".join(cmdline)
                if "taosd" in joined and needle in joined:
                    return True
            except (psutil.NoSuchProcess, psutil.AccessDenied):
                pass
        return False

    def _taosd_ps_count_cmd(self, config_dir):
        return (
            "ps -efww | grep -wi taosd | grep -F -- {needle} | "
            "grep -v grep | grep -v defunct | wc -l"
        ).format(needle=shlex.quote(config_dir))

    def _taosd_wait_exit(self, fqdn, config_dir, timeout=15, poll_interval=0.2):
        deadline = time.time() + timeout
        if fqdn == "localhost" or fqdn == self._local_host:
            while time.time() < deadline:
                if not self._taosd_process_running(config_dir):
                    return True
                time.sleep(poll_interval)
            return False

        check_cmd = self._taosd_ps_count_cmd(config_dir)
        while time.time() < deadline:
            result = self._remote.cmd(fqdn, [check_cmd])
            if result is None:
                time.sleep(poll_interval)
                continue
            try:
                if int(str(result).strip() or "0") == 0:
                    return True
            except ValueError:
                self.logger.debug(
                    "unexpected taosd process count while waiting for exit: %r", result
                )
            time.sleep(poll_interval)
        return False

    def _get_running_lock_files(self, dnode):
        cfg = dnode.get("config", {})
        data_dirs = cfg.get("dataDir")
        if not data_dirs:
            return []
        if not isinstance(data_dirs, list):
            data_dirs = [data_dirs]

        lock_files = []
        for entry in data_dirs:
            data_dir = entry.split(" ", 1)[0] if isinstance(entry, str) else str(entry)
            data_dir = data_dir.strip()
            if data_dir:
                lock_files.append(os.path.join(data_dir, ".running"))
        return lock_files

    def _running_lock_released_local(self, lock_file):
        if not lock_file or not os.path.exists(lock_file):
            return True
        if fcntl is None:
            return True

        fd = None
        try:
            fd = os.open(lock_file, os.O_RDWR | os.O_CREAT, 0o666)
            try:
                fcntl.flock(fd, fcntl.LOCK_EX | fcntl.LOCK_NB)
                fcntl.flock(fd, fcntl.LOCK_UN)
                return True
            except BlockingIOError:
                return False
            except OSError as err:
                self.logger.debug("probe running lock failed for %s: %s", lock_file, err)
                return False
        except OSError as err:
            self.logger.debug("open running lock failed for %s: %s", lock_file, err)
            return False
        finally:
            if fd is not None:
                os.close(fd)

    def _taosd_wait_running_lock_release(self, fqdn, dnode, timeout=5, poll_interval=0.2):
        lock_files = self._get_running_lock_files(dnode)
        if not lock_files:
            return True
        if not (fqdn == "localhost" or fqdn == self._local_host):
            return True

        deadline = time.time() + timeout
        while time.time() < deadline:
            if all(self._running_lock_released_local(lock_file) for lock_file in lock_files):
                return True
            time.sleep(poll_interval)
        return False

    def _dump_startup_diagnostics(self, log_file, asan_file):
        for label, path in (("taosdlog", log_file), ("asan", asan_file)):
            if not path or not os.path.exists(path):
                continue
            try:
                with open(path, "r", errors="replace") as f:
                    lines = f.readlines()
                tail = "".join(lines[-40:])
                self.logger.error(
                    "[startup-diag] last lines of %s (%s):\n%s" % (label, path, tail)
                )
            except OSError as exc:
                self.logger.error("[startup-diag] cannot read %s: %s" % (path, exc))

    def _configure_and_start(self, tmp_dir, dnode, common_cfg, index):
        cfg = common_cfg.copy()
        cfg["fqdn"], cfg["serverPort"] = dnode["endpoint"].split(":")
        cfg.update(dnode["config"])
        tmp_dir=os.path.join(tmp_dir, cfg["fqdn"] + "_" + cfg["serverPort"])
        dict2file(tmp_dir, "taos.cfg", cfg)
        self._remote.mkdir(cfg["fqdn"], dnode["config_dir"])
        if self.taosd_valgrind:
            self._remote.mkdir(cfg["fqdn"], "/var/log/valgrind")
        taosd_path = dnode["taosdPath"] if "taosdPath" in dnode else "/usr/bin/taosd"
        error_output = dnode["asanDir"] if "asanDir" in dnode else None
        if "dataDir" in cfg:
            if type(cfg["dataDir"]) == list:
                for dataDir_i in cfg["dataDir"]:
                    self._remote.mkdir(cfg["fqdn"], dataDir_i.split(" ")[0])
            else:
                self._remote.mkdir(cfg["fqdn"], cfg["dataDir"])
        if "logDir" in cfg:
            self._remote.mkdir(cfg["fqdn"], cfg["logDir"])
            self._run_log_dir = cfg["logDir"]
        cfgPath = os.path.join(tmp_dir, "taos.cfg")
        self._remote.put(cfg["fqdn"], cfgPath, dnode["config_dir"])
        createDnode = "show dnodes"
        
        # Generate encryption keys on remote server (after config uploaded, before taosd starts)
        if index == 0:
            self.logger.debug(f"dnode {dnode['endpoint']} is the first dnode, generate encryption keys")
            self._generate_encrypt_keys_on_remote(dnode, cfg)
        else:
            self.logger.debug(f"dnode {dnode['endpoint']} is not the first dnode, skip generating encryption keys")
        
        # valgrind_cmdline = f"valgrind --log-file=/var/log/valgrind/valgrind_{self.run_time}/valgrind.log --tool=memcheck --leak-check=full --show-reachable=no --track-origins=yes --show-leak-kinds=all -v --workaround-gcc296-bugs=yes"
        valgrind_cmdline = f"valgrind --log-file={self._run_log_dir}/valgrind_taosd.log --tool=memcheck --leak-check=full --show-reachable=no --track-origins=yes --show-leak-kinds=all -v --workaround-gcc296-bugs=yes"
        if dnode["endpoint"] != cfg["firstEP"]:
            createDnode = "create dnode '{0}'".format(dnode["endpoint"])
        if self.taosd_valgrind:
            cmds = self._taosd_env_cmds(taosd_path)
            cmds.append(f"{valgrind_cmdline} {taosd_path} -c {dnode['config_dir']}")
            start_cmd = f"screen -L -d -m bash -c '{' && '.join(cmds)}'"
        else:
            if not self._taosd_wait_running_lock_release(cfg["fqdn"], dnode, timeout=10):
                self.logger.error(
                    "running lock is still held before starting taosd: %s",
                    ", ".join(self._get_running_lock_files(dnode)),
                )
            if error_output:
                # do NOT set abort_on_error=1: it causes taosd to crash immediately on any ASAN
                # error, making tmq_sim / polling loops hang forever waiting for a dead taosd.
                # ASAN errors are still written to error_output and caught by checkAsan.sh.
                start_cmd = self._taosd_screen_cmd(taosd_path, dnode["config_dir"], error_output)
                self._remote.cmd(cfg["fqdn"], [self._taosd_start_with_nofile_limit(start_cmd)])
            else:
                if platform.system().lower() == "windows":
                    start_taosd_windows(taosd_path, dnode['config_dir'], log=self.logger)
                else:
                    start_cmd = self._taosd_screen_cmd(taosd_path, dnode["config_dir"])
                    self._remote.cmd(cfg["fqdn"], [self._taosd_start_with_nofile_limit(start_cmd)])
        
        if self.taosd_valgrind == 0:
            time.sleep(0.1)
            if index == 0:
                _asan_build = os.environ.get("CI_ASAN_BUILD", "0") == "1"
                key = 'from offline to online'
                bkey = bytes(key, encoding="utf8")
                logFile = os.path.join(self._run_log_dir, "taosdlog.0")
                _start_timeout = 180 if _asan_build else 60
                _start_deadline = time.time() + _start_timeout
                while not os.path.exists(logFile) and time.time() < _start_deadline:
                    time.sleep(0.1)
                if not os.path.exists(logFile):
                    detail = ""
                    if error_output:
                        detail = f"; stderr tail: {self._tail_file(error_output)}"
                    msg = (
                        f"wait too long for taosd log file (dnode:{index}, "
                        f"log:{logFile}, timeout:{_start_timeout}s){detail}"
                    )
                    self.logger.error(msg)
                    raise RuntimeError(msg)

                timeout = time.time() + _start_timeout
                while True:
                    # Startup can replace/truncate the log after it first
                    # appears. Reopen it instead of following an obsolete inode
                    # forever (observed with the FQ timezone fixture).
                    try:
                        with open(logFile, "rb") as startup_log:
                            ready = any(bkey in line for line in startup_log)
                    except FileNotFoundError:
                        ready = False
                    if ready:
                        break
                    if time.time() > timeout:
                        msg = (
                            f"wait too long for taosd start (dnode:{index}, "
                            f"log:{logFile}); abort to avoid connecting to stale taosd"
                        )
                        self.logger.error(msg)
                        self._dump_startup_diagnostics(logFile, error_output)
                        raise RuntimeError(msg)
                    time.sleep(0.1)
                self.logger.debug("the dnode:%d has been started." % (index))
                # Probe the TCP port until taosd is truly ready to serve connections.
                # "from offline to online" only means the dnode joined the cluster;
                # the mnode Raft leader may still be restoring (0x0914) for several
                # more seconds, especially under CI pressure load or with multi-node
                # clusters.  Keep retrying until the connection succeeds or timeout.
                _probe_host = cfg.get("fqdn", "localhost")
                _probe_port = int(cfg.get("serverPort", 6030))
                _probe_timeout = 180 if _asan_build else 60
                _probe_deadline = time.time() + _probe_timeout
                _last_probe_err = None
                while time.time() < _probe_deadline:
                    if not self._taosd_process_running(dnode["config_dir"]):
                        msg = "taosd process died during probe dnode:%d" % index
                        self.logger.error(msg)
                        self._dump_startup_diagnostics(logFile, error_output)
                        raise RuntimeError(msg)
                    try:
                        _s = socket.create_connection((_probe_host, _probe_port), timeout=2)
                        _s.close()
                        self.logger.debug("taosd ready (TCP probe OK) dnode:%d" % index)
                        break
                    except OSError as _probe_err:
                        _last_probe_err = _probe_err
                        self.logger.debug(
                            "taosd not ready yet dnode:%d (%s), retrying in 1s ..." % (index, _probe_err)
                        )
                        time.sleep(1)
                else:
                    msg = "taosd connection probe timed out after %ds for dnode:%d" % (_probe_timeout, index)
                    self.logger.error(msg)
                    self._dump_startup_diagnostics(logFile, error_output)
                    raise RuntimeError(msg)
        else:
            self.logger.debug(
                "wait 10 seconds for the dnode:%d to start." %(index))
            time.sleep(10)

    def _generate_encrypt_keys_on_remote(self, dnode, cfg):
        print(f"Generating encryption keys on remote server for dnode")
        """
        Generate encryption keys on remote server before starting taosd
        
        This method executes taosk on the remote server to generate encryption keys.
        Called after config directory is created and taos.cfg is uploaded,
        but before taosd starts.
        
        All keys are optional and will be auto-generated by taosk if not specified.
        """
        try:
            # Check if encryption is needed
            need_encrypt = False
            svr_key = None
            db_key = None
            data_key = None
            generate_config = True
            generate_meta = True
            generate_data = True
            
            # Check dnode config for encryption settings
            if "encrypt" in dnode.get("config", {}):
                need_encrypt = True
                encrypt_cfg = dnode["config"]["encrypt"]
                if isinstance(encrypt_cfg, dict):
                    svr_key = encrypt_cfg.get("svrKey")
                    db_key = encrypt_cfg.get("dbKey")
                    data_key = encrypt_cfg.get("dataKey")
                    generate_config = encrypt_cfg.get("generateConfig", True)
                    generate_meta = encrypt_cfg.get("generateMeta", True)
                    generate_data = encrypt_cfg.get("generateData", True)
            
            # Alternative: check for individual key settings
            if "svrKey" in dnode.get("config", {}):
                need_encrypt = True
                svr_key = dnode["config"]["svrKey"]
                db_key = dnode["config"].get("dbKey")
                data_key = dnode["config"].get("dataKey")
            
            if not need_encrypt:
                return
            
            config_dir = dnode["config_dir"]
            fqdn = cfg["fqdn"]
            
            # Find taosk binary path on remote server
            print(f"taosd path: {dnode['taosdPath']}")
            taosdPath = dnode['taosdPath']
            parentPath = os.path.dirname(taosdPath)
            taosk_name = "taosk.exe" if platform.system().lower() == "windows" else "taosk"
            taosk_path = os.path.join(parentPath, taosk_name)
            system_platform = dnode.get("system", "Linux").lower()

            if not os.path.exists(taosk_path):
                if system_platform == "windows":
                    self.logger.warning("Skip encryption key generation: "
                        f"taosk is not supported on {system_platform} system")
                else:
                    self.logger.error(f"taosk not found at: {taosk_path}, "
                        f"system platform: {system_platform}")
                return
            
            # Build taosk command to execute on remote server
            cmd_parts = [taosk_path, '-c', config_dir]
            
            # Add server key (optional, auto-generated if not provided)
            if svr_key:
                cmd_parts.extend(['--encrypt-server', svr_key])
            else:
                cmd_parts.append('--encrypt-server')
            
            # Add database key (optional, auto-generated if not provided)
            if db_key:
                cmd_parts.extend(['--encrypt-database', db_key])
            else:
                cmd_parts.append('--encrypt-database')
            
            # Add optional flags
            if generate_config:
                cmd_parts.append('--encrypt-config')
            
            if generate_meta:
                cmd_parts.append('--encrypt-metadata')
            
            if generate_data:
                if data_key:
                    cmd_parts.extend(['--encrypt-data', data_key])
                else:
                    cmd_parts.append('--encrypt-data')
            
            taosk_cmd = ' '.join(cmd_parts)
            
            self.logger.info(f"Generating encryption keys on {fqdn}: {taosk_cmd}")
            
            # Execute taosk on remote server
            result = self._remote.cmd(fqdn, [taosk_cmd])
            
            if result is not None:
                self.logger.info(f"Encryption keys generated on {fqdn}: {result}")
            else:
                self.logger.error(f"Failed to generate encryption keys on {fqdn}")
                
        except Exception as e:
            self.logger.warning(f"Error generating encryption keys on {fqdn}: {e}")

    def configure_and_start(self, tmp_dir, nodeDict):
        # 调试信息，检查 nodeDict["spec"]["dnodes"] 的内容
        self.logger.debug(f"nodeDict['spec']['dnodes']: {nodeDict['spec']['dnodes']}")

        for index, dnode in enumerate(nodeDict["spec"]["dnodes"]):
            common_cfg: dict = nodeDict["spec"]["config"] if 'config' in nodeDict['spec'] else {
            }
            self._configure_and_start(tmp_dir, dnode, common_cfg, index)

    def update_taosd(self, nodeDict):
        for dnode in nodeDict["spec"]["dnodes"]:
            if "update_branch" in dnode and "code_dir" in dnode:
                self._remote.cmd(dnode["endpoint"].split(":")[0],
                                [f'cd {dnode["code_dir"]}',
                                "git reset --hard FETCH_HEAD",
                                f'git checkout {dnode["update_branch"]}',
                                f'git pull origin {dnode["update_branch"]}',
                                "mkdir -p debug",
                                "cd debug",
                                "rm -rf *", "cmake .. && make -j 16 && make install"])

    def configure_and_start_reserve_dnode(self, tmp_dir, nodeDict):
        common_cfg: dict = nodeDict["spec"]["config"] if 'config' in nodeDict['spec'] else {}
        self.reserve_dnode_list = nodeDict["spec"]["reserve_dnodes"]
        self.record_dnode = self.reserve_dnode_list[0]
        self.reserve_dnode_list.pop(0)

        self._configure_and_start(tmp_dir, self.record_dnode, common_cfg)

    def configure_and_start_specified_dnode(self, tmp_dir, nodeDict, specified_dnode):
        common_cfg: dict = nodeDict["spec"]["config"] if 'config' in nodeDict['spec'] else {}
        self._configure_and_start(tmp_dir, specified_dnode, common_cfg)

    def init_node(self, nodeDict):
        # read /proc/sys/kernel/core_pattern and create dir
        # mkdir -p $(( cat /proc/sys/kernel/core_pattern ))
        # rm -rf coredump files
        nodeDictList = [nodeDict["spec"]["dnodes"], nodeDict["spec"]["reserve_dnodes"]] if "reserve_dnodes" in nodeDict["spec"] else [nodeDict["spec"]["dnodes"]]
        for dnodeList in nodeDictList:
            for dnode in dnodeList:
                system_platform = dnode["system"] if "system" in dnode.keys() else "linux"
                if system_platform.lower() == "linux":
                    host, port = dnode["endpoint"].split(":")
                    corePattern = self._remote.cmd(host, ["cat /proc/sys/kernel/core_pattern"])
                    if not corePattern is None:
                        dirName = os.path.dirname(corePattern)
                        if dirName.startswith("/"):
                            self._remote.cmd(host, ["mkdir -p {} ".format(dirName)])

    def collect(self, nodeDict, logDir):
        nodeDictList = [nodeDict["spec"]["dnodes"], nodeDict["spec"]["reserve_dnodes"]] if "reserve_dnodes" in nodeDict["spec"] else [nodeDict["spec"]["dnodes"]]
        for dnodeList in nodeDictList:
            for dnode in dnodeList:
                host, port = dnode["endpoint"].split(":")
                if "system" in dnode.keys() and dnode["system"].lower() == "windows":
                    host, port = dnode["endpoint"].split(":")
                    win=winrm.Session(f'http://{host}:5985/wsman',auth=('administrator','tbase125!'))
                    core_dir = f"{logDir}/data/{host}/coredump"
                    os.makedirs(core_dir, exist_ok=True)
                    # because the Windows environment executes test cases concurrently, taosd is shared, so when an error occurs, taosd cannot be stopped;  The log files will be occupied by the taosd process when collecting(copy)  logs, so taos and taosd log can't be collected at the same time;
                    # self._remote.cmd_windows(host, ["taskkill -f /im taosd.exe"])         
                    corePattern = self._remote.cmd_windows(host,["ls /C:/TDengine/taosd.dmp"])
                    print(corePattern)
                    if corePattern == "cmd failed code:2":                           
                        self._remote.cmd_windows(host, f"scp -r /C:/TDengine/taosd.dmp root@{self._local_host}:{core_dir}/")
                    # log_dir = f"{logDir}/data/{host}/log"
                    # os.system(f"mkdir -p {log_dir}")
                    # data_dir = f"{logDir}/data/{host}/data"
                    # os.system(f"mkdir -p {data_dir}")
                    # self._remote.cmd_windows(host, f"scp -r /C:/TDengine/log/ root@{self._local_host}:{log_dir}/")
                    # # winrm session that are too fast will failed, so sleep 2s
                    # time.sleep(2)
                    # self._remote.cmd_windows(host, f"scp -r /C:/TDengine/data/ root@{self._local_host}:{data_dir}/")
                else:
                    cfg: dict = dnode["config"] if 'config' in dnode else {}
                    # cat /proc/sys/kernel/core_pattern
                    # scp coredump files to logDir/data/{fqdn}/coredump
                    system_platform = dnode["system"] if "system" in dnode.keys() else "linux"
                    if system_platform.lower() == "linux":
                        coreDir = "{}/data/{}/coredump".format(logDir, host)
                        os.system("mkdir -p {}".format(coreDir))
                        corePattern = self._remote.cmd(host, ["cat /proc/sys/kernel/core_pattern"])
                        if not corePattern is None:
                            dirName = os.path.dirname(corePattern)
                            if dirName.startswith("/"):
                                self._remote.get(host, dirName, coreDir)
                    # default data dir & log dir
                    remoteDataDir = "/var/lib/taos"
                    remoteLogDir = "/var/log/taos"
                    if "dataDir" in cfg:
                        remoteDataDir = cfg["dataDir"]
                    if "logDir" in cfg:
                        remoteLogDir = cfg["logDir"]
                    localLogDir = "{}/data/{}/log".format(logDir, host)
                    os.system("mkdir -p {}".format(localLogDir))
                    localDataDir = "{}/data/{}/data".format(logDir, host)
                    os.system("mkdir -p {}".format(localDataDir))
                    self._remote.cmd(host, ["tar -czf /tmp/log.tar.gz {}".format(remoteLogDir)])
                    self._remote.get(host, "/tmp/log.tar.gz", localLogDir)
                    if self._opts is None:
                        self._remote.cmd(host, ["tar -czf /tmp/data.tar.gz {}".format(remoteDataDir)])
                        self._remote.get(host, "/tmp/data.tar.gz", localDataDir)
                    else:
                        if not self._opts.disable_data_collection:
                            self._remote.cmd(host, ["tar -czf /tmp/data.tar.gz {}".format(remoteDataDir)])
                            self._remote.get(host, "/tmp/data.tar.gz", localDataDir)

    def configure_extra_dnodes(self, tmp_dir, dnodeDict, component):
        '''
        this function support add dnode for a spec component
        '''
        dnode = dnodeDict
        cfg = {}
        cfg["firstEP"] = component['spec']['config']["firstEP"]
        cfg["fqdn"], cfg["serverPort"] = dnode["endpoint"].split(":")
        cfg.update(dnode["config"])
        dict2file(tmp_dir, "taos.cfg", cfg)
        # clean new run_dir of this dnode
        self._remote.delete(cfg["fqdn"], dnode["config_dir"])
        self._remote.mkdir(cfg["fqdn"], dnode["config_dir"])
        if "dataDir" in cfg:
            self._remote.delete(cfg["fqdn"], cfg["dataDir"])
            self._remote.mkdir(cfg["fqdn"], cfg["dataDir"])
        if "logDir" in cfg:
            self._remote.delete(cfg["fqdn"], cfg["logDir"])
            self._remote.mkdir(cfg["fqdn"], cfg["logDir"])
        cfgPath = os.path.join(tmp_dir, "taos.cfg")
        self._remote.put(cfg["fqdn"], cfgPath, dnode["config_dir"])

    def uninstall(self):
        pass

    def reset(self, nodeDict):
        """
        reset log and data
        """
        first_ep = nodeDict["spec"]["config"]["firstEP"]
        host, port = first_ep.split(":")
        conn = taos.connect(host=host, port=int(port))
        self.clean_data(conn)
        for i in range(len(nodeDict["spec"]["dnodes"])):
            sql = f"alter dnode {i + 1} resetlog"
            conn.execute(sql)
        conn.close()

    def clean_data(self, conn):
        result = conn.query("show databases;")
        for row in result:
            dbname = row[0]
            if dbname == 'log':
                continue
            sql = f"drop database {dbname}"
            conn.execute(sql)

    def destroy(self, nodeDict):
        """
        stop taosd, clean data and log.
        TODO: 当前实现会把一个机器上的所有taosd都杀掉,这是不对的,应该只销毁配置文件中指定的那个。
        """

        nodeDictList = [nodeDict["spec"]["dnodes"]]
        if "reserve_dnodes" in nodeDict["spec"]:
            nodeDictList = [nodeDict["spec"]["dnodes"], nodeDict["spec"]["reserve_dnodes"]]
        nodeDictList = [nodeDict["spec"]["dnodes"], nodeDict["spec"]["reserve_dnodes"]] if "reserve_dnodes" in nodeDict["spec"] else [nodeDict["spec"]["dnodes"]]
        for dnodeList in nodeDictList:
            for i in dnodeList:
                fqdn, _ = i["endpoint"].split(":")
                if platform.system().lower() == "windows":
                    if "asanDir" in i:
                        self.logger.info("Windows not support asanDir yet")
                    else:
                        self.logger.debug("destroy taosd on windows")
                        if fqdn == self._local_host or fqdn == "localhost":
                            stop_taosd_windows(config_dir=i["config_dir"], log=self.logger)
                        else:
                            # 远程 Windows：通过 cmd_windows 查找并停止 taosd
                            killCmd = f'wmic process where "name=\'taosd.exe\' and CommandLine like \'%{i["config_dir"]}%\'" call terminate'
                            self._remote.cmd_windows(fqdn, [killCmd])

                else:
                    if "asanDir" in i:
                        match_cmd = (
                            "ps -efww | grep -wi {name} | grep -F -- {cfg} | "
                            "grep -v grep | grep -v defunct | awk '{{print $2}}'"
                        ).format(
                            name=nodeDict["name"],
                            cfg=shlex.quote(i["config_dir"]),
                        )
                        killCmd = [f"{match_cmd} | xargs -r kill"]
                        if fqdn == "localhost":
                            env = os.environ.copy()
                            env.pop('LD_PRELOAD', None)
                            subprocess.run(killCmd[0], shell=True, text=True, env=env)
                        else:
                            self._remote.cmd(fqdn, killCmd)

                        if not self._taosd_wait_exit(fqdn, i["config_dir"], timeout=15):
                            self.logger.info(
                                "taosd still exiting after SIGTERM, escalate to SIGKILL: %s",
                                i["config_dir"],
                            )
                            force_kill_cmd = [f"{match_cmd} | xargs -r kill -9"]
                            if fqdn == "localhost":
                                env = os.environ.copy()
                                env.pop('LD_PRELOAD', None)
                                subprocess.run(force_kill_cmd[0], shell=True, text=True, env=env)
                            else:
                                self._remote.cmd(fqdn, force_kill_cmd)
                            if not self._taosd_wait_exit(fqdn, i["config_dir"], timeout=5):
                                self.logger.error(
                                    "taosd did not exit after SIGKILL: %s",
                                    i["config_dir"],
                                )
                    else:
                        check_cmd = f"ps -efww | grep -wi {nodeDict['name']} | grep {i['config_dir']} | grep -v grep | wc -l"
                        result = self._remote.cmd(fqdn, [check_cmd])
                        if int(result[0].strip()) > 0:
                            match = (
                                f"ps -efww | grep -wi {nodeDict['name']} | grep {i['config_dir']} | "
                                "grep -v grep | awk '{print $2}'"
                            )
                            # Coverage runs set GCOV_PREFIX. SIGKILL skips the gcov
                            # exit hook, so a case that did reach the function looks
                            # like a miss. SIGINT lets taosd exit and write gcda.
                            if os.environ.get("GCOV_PREFIX"):
                                self._remote.cmd(fqdn, [f"{match} | xargs kill -INT > /dev/null 2>&1"])
                                if not self._taosd_wait_exit(fqdn, i["config_dir"], timeout=15):
                                    self.logger.info(
                                        "taosd still exiting after SIGINT, escalate to SIGKILL: %s",
                                        i["config_dir"],
                                    )
                                    self._remote.cmd(fqdn, [f"{match} | xargs kill -9 > /dev/null 2>&1"])
                                    if not self._taosd_wait_exit(fqdn, i["config_dir"], timeout=5):
                                        self.logger.error(
                                            "taosd did not exit after destroy kill -9: %s",
                                            i["config_dir"],
                                        )
                            else:
                                killCmd = [f"{match} | xargs kill -9 > /dev/null 2>&1"]
                                self._remote.cmd(fqdn, killCmd)
                                if not self._taosd_wait_exit(fqdn, i["config_dir"], timeout=5):
                                    self.logger.error(
                                        "taosd did not exit after destroy kill -9: %s",
                                        i["config_dir"],
                                    )
                        if not self._taosd_wait_running_lock_release(fqdn, i, timeout=10):
                            self.logger.error(
                                "running lock is still held after destroying taosd: %s",
                                ", ".join(self._get_running_lock_files(i)),
                            )

                    # if "system" in i.keys() and i["system"].lower() == "darwin":
                    #     stop_service_cmd = "launchctl unload /Library/LaunchDaemons/com.taosdata.taosd.plist"
                    # else:
                    #     stop_service_cmd = "systemctl is-active taosd && systemctl stop taosd || true"
                    # self.logger.debug(f"Executing stop command on {fqdn}: {stop_service_cmd}")
                    # self._remote.cmd(fqdn, [stop_service_cmd])

                    # get_and_kill_cmd = (
                    #     "ps -efww | grep '[t]aosd' | grep -v grep | awk '{print $2}' | "
                    #     "while read pid; do "
                    #     "if kill -0 $pid 2>/dev/null; then "
                    #     "echo Killing taosd process with PID: $pid; "
                    #     "kill -9 $pid; "
                    #     "fi; "
                    #     "done"
                    # )
                    # self.logger.debug(f"Executing get and kill command on {fqdn}: {get_and_kill_cmd}")
                    # output=self._remote.cmd(fqdn, [get_and_kill_cmd])
                    # self.logger.info(f"Kill log on {fqdn}:{output}")
                    
                    if self.taosd_valgrind and not self.taosc_valgrind:
                        killCmd = [
                            "ps -ef|grep -wi valgrind.bin | grep -v grep | awk '{print $2}' | xargs kill -9 > /dev/null 2>&1"]
                    if self.taosc_valgrind:
                        killCmd = [
                            "ps -ef|grep -wi valgrind.bin | grep -v grep | grep -v taostest | awk '{print $2}' | xargs kill -9 > /dev/null 2>&1"]
                        self._remote.cmd(fqdn, killCmd)
                    if self.taosd_valgrind:
                        self._remote.cmd(fqdn, [f'mkdir -p /var/log/valgrind/valgrind_{self.run_time} 2>/dev/null', f'cp -rf {i["config"]["logDir"]}/* /var/log/valgrind/valgrind_{self.run_time} 2>/dev/null'])
                    #cmdList = []
                    #for dir in (i["config_dir"], i["config"]["dataDir"], i["config"]["logDir"]):
                    #    cmdList.append("rm -rf {}".format(dir))
                    #self._remote.cmd(fqdn, cmdList)


    def kill_and_start(self, nodeDict, sleep_seconds=1):
        """
        kill 配置中的第一个 dnode, sleep, 重启
        """
        dnode = nodeDict["spec"]["dnodes"][0]
        taosd_path = dnode["taosdPath"] if "taosdPath" in dnode else "/usr/bin/taosd"
        fqdn, _ = dnode["endpoint"].split(":")
        config_dir = dnode["config_dir"]
        killCmd = "ps ef | grep %s | grep -v grep | awk '{print $1}' | xargs kill -9 " % config_dir
        sleepCmd = "sleep %s" % sleep_seconds
        startCmd = self._taosd_screen_cmd(taosd_path, config_dir)
        self._remote.cmd(fqdn, [f"{killCmd}; {sleepCmd}; {self._taosd_start_with_nofile_limit(startCmd)}"])

    def restart(self, dnode, sleep_seconds=1):
        """
        kill taosd instance by dnode end_point ,run remote cmds
        """
        fqdn, _ = dnode["endpoint"].split(":")
        taosd_path = dnode["taosdPath"] if "taosdPath" in dnode else "/usr/bin/taosd"
        config_dir = dnode["config_dir"]
        killCmd = "ps ef | grep %s | grep -v grep | awk '{print $1}' | xargs kill -9 " % config_dir
        sleepCmd = "sleep %s" % sleep_seconds
        startCmd = self._taosd_screen_cmd(taosd_path, config_dir)
        self._remote.cmd(fqdn, [f"{killCmd}; {sleepCmd}; {self._taosd_start_with_nofile_limit(startCmd)}"])

    def kill_by_config_dir(self, dnode):
        """
        kill taosd instance by dnode config_dir
        """
        fqdn, _ = dnode["endpoint"].split(":")
        config_dir = dnode["config_dir"]
        killCmd = "ps ef | grep %s | grep -v grep | awk '{print $1}' | xargs kill " % config_dir
        self._remote.cmd(fqdn, [killCmd])

    def kill_by_port(self, endpoint):
        """
        kill taosd instance by port
        """
        fqdn, port = endpoint.split(":")
        killCmd = "netstat -ntlp | grep %s | grep -v grep | awk '{print $7}' | cut -d '/' -f 1 | xargs kill " % port
        self._remote.cmd(fqdn, [killCmd])
    
    def start(self, dnode):
        """
        start taosd instance by dnode end_point ,run remote cmds
        """
        fqdn, _ = dnode["endpoint"].split(":")
        taosd_path = dnode["taosdPath"] if "taosdPath" in dnode else "/usr/bin/taosd"
        config_dir = dnode["config_dir"]
        startCmd = self._taosd_screen_cmd(taosd_path, config_dir)
        self._remote.cmd(fqdn, [self._taosd_start_with_nofile_limit(startCmd)])

    def _install(self, host, version, pkg):
        if pkg is None:
            #self.install(host, version)
            self.logger.info("_install ignore ")
        else:
            # if package specified, install the package without checking version
            self.install_pkg(host, pkg)

    def setup(self, tmp_dir, nodeDict):
        hosts = nodeDict["fqdn"]
        version = nodeDict["spec"]["version"]
        pkg = nodeDict["server_pkg"]
        nodeDictList = nodeDict["spec"]["dnodes"]
        if "reserve_dnodes" in nodeDict["spec"]:
            nodeDictList = [nodeDict["spec"]["dnodes"], nodeDict["spec"]["reserve_dnodes"]]
        nodeDictList = [nodeDict["spec"]["dnodes"], nodeDict["spec"]["reserve_dnodes"]] if "reserve_dnodes" in nodeDict["spec"] else [nodeDict["spec"]["dnodes"]]
        for dnodeList in nodeDictList:
            for i in dnodeList:
                fqdn, _ = i["endpoint"].split(":")
                if "system" in i.keys() and i["system"].lower() == "windows":
                    self._remote._logger.debug(f"windows system can't install taosd")
                else :
                    threads = []
                    for host in hosts:
                        t = Thread(target = self._install, args = (host, version, pkg))
                        t.start()
                        threads.append(t)
                    for thread in threads:
                        thread.join()

    def launch(self, tmp_dir, nodeDict):
        self.configure_and_start(tmp_dir, nodeDict)

    def update_cfg(self, tmp_dir, tmp_dict, cfg_dict, node, restart):
        dnode_index = 0
        dnode_list = tmp_dict["spec"]["dnodes"]
        dnode_list_loop = list(dnode_list)
        updateDnodeList = []
        common_cfg: dict = tmp_dict["spec"]["config"] if 'config' in tmp_dict['spec'] else {
        }
        for dnode in dnode_list_loop:
            cfg = common_cfg.copy()
            if dnode["endpoint"] == node or node == 'all':
                dnode["config"].update(cfg_dict)
                updateDnodeList.append(dnode)
                del dnode_list[dnode_index]
                dnode_index -= 1
                cfg["fqdn"], cfg["serverPort"] = dnode["endpoint"].split(":")
                cfg.update(dnode["config"])
                dict2file(tmp_dir, "taos.cfg", cfg)
                cfgPath = os.path.join(tmp_dir, "taos.cfg")
                self._remote.put(cfg["fqdn"],
                                 cfgPath, dnode["config_dir"])
                taosd_path = dnode["taosdPath"] if "taosdPath" in dnode else "/usr/bin/taosd"
                if restart:
                    killCmd = "ps -ef|grep -wi %s | grep -v grep | awk '{print $2}' | xargs kill -9 > /dev/null 2>&1" % (
                        dnode["config_dir"])
                    self._remote.cmd(cfg["fqdn"], [killCmd])
                    self._remote.cmd(
                        cfg["fqdn"],
                        [self._taosd_start_with_nofile_limit(self._taosd_screen_cmd(taosd_path, dnode["config_dir"]))])
                    taosd_process_count = self._remote.cmd(cfg["fqdn"], [f"ps -ef | grep taosd | grep -v grep | grep -v sudo | grep -v defunct | wc -l"])
                    if int(taosd_process_count) > 0:
                        ready_count = self._remote.cmd(cfg["fqdn"], [f'taos -s "show dnodes" | grep {cfg["firstEP"]} | grep ready | wc -l'])
                        ready_flag = 0
                        if int(ready_count) == 1:
                            self._remote._logger.info(f'restart {cfg["firstEP"]} success')
                        while int(ready_count) != 1:
                            taosd_process_count = self._remote.cmd(cfg["fqdn"], [f"ps -ef | grep taosd | grep -v grep | grep -v sudo | grep -v defunct | wc -l"])
                            if ready_flag < 10 and int(taosd_process_count) > 0:
                                ready_flag += 0.5
                            else:
                                self._remote._logger.info(f'restart {cfg["firstEP"]} failed')
                                return
                            time.sleep(0.5)
                            ready_count = self._remote.cmd(cfg["fqdn"], [f'taos -s "show dnodes" | grep {cfg["firstEP"]} | grep ready | wc -l'])
                            if int(ready_count) == 1:
                                self._remote._logger.info(f'restart {cfg["firstEP"]} success')

            dnode_index += 1
        tmp_dict["spec"]["dnodes"] = dnode_list + updateDnodeList

    def get_cfg(self, tmp_dict, cfg_dict, node):
        if cfg_dict:
            for i in cfg_dict.keys():
                for j in tmp_dict["spec"].keys():
                    if i == j:
                        cfg_dict[i] = tmp_dict["spec"][i]
                        break
                for j in tmp_dict["spec"]["dnodes"]:
                    if j['endpoint'] == node:
                        for k in j.keys():
                            if i == k:
                                cfg_dict[i] = j[k]
                                break
                        for k in j['config'].keys():
                            if i == k:
                                cfg_dict[i] = j['config'][k]
                                break
            return cfg_dict
        else:
            return tmp_dict["spec"]

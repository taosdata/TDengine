
# Copyright (c) 2022 TAOS Data, Inc. <jhtao@taosdata.com>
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

from new_test_framework.utils import tdLog, tdSql, tdCom, tdDnodes, etool
import taos
import sys
import time
from datetime import datetime
import socket
import os
import platform
import re
from pathlib import Path
from tempfile import TemporaryDirectory
if platform.system().lower() != 'windows':
    import pexpect as taosExpect


import subprocess
import threading

def logPrint(msg):
    """Print message with timestamp (millisecond precision)"""
    timestamp = datetime.now().strftime('%Y-%m-%d %H:%M:%S.%f')[:-3]
    print(f"[{timestamp}] {msg}")

def taos_command (buildPath, key, value, expectString, cfgDir, sqlString='', key1='', value1=''):
    if len(key) == 0:
        tdLog.exit("taos test key is null!")

    if platform.system().lower() == 'windows':
        taosCmd = os.path.join(buildPath, "build", "bin", "taos.exe")
        # taosCmd = taosCmd.replace('\\','\\\\')
    else:
        taosCmd = buildPath + '/build/bin/taos'
    if len(cfgDir) != 0:
        taosCmd = taosCmd + ' -c ' + cfgDir

    taosCmd = taosCmd + ' -' + key
    if len(value) != 0:
        if key == 'p':
            taosCmd = taosCmd + value
        else:
            taosCmd = taosCmd + ' ' + value

    if len(key1) != 0:
        taosCmd = taosCmd + ' -' + key1
        if key1 == 'p':
            taosCmd = taosCmd + value1
        else:
            if len(value1) != 0:
                taosCmd = taosCmd + ' ' + value1

    tdLog.info ("taos cmd: %s" % taosCmd)
    logPrint("Spawning taos process...")

    if platform.system().lower() == 'windows':
        try:
            command = [os.path.join(buildPath, "build", "bin", "taos.exe")]
            if len(cfgDir) != 0:
                command.extend(['-c', cfgDir])
            if key == 'p':
                command.append('-p' + value)
            else:
                command.append('-' + key)
                if len(value) != 0:
                    command.append(value[1:-1] if value.startswith('"') and value.endswith('"') else value)
            if len(key1) != 0:
                if key1 == 'p':
                    command.append('-p' + value1)
                else:
                    command.append('-' + key1)
                    if len(value1) != 0:
                        command.append(value1)
            child = subprocess.Popen(
                command,
                stdin=subprocess.PIPE,
                stdout=subprocess.PIPE,
                stderr=subprocess.STDOUT,
                text=True,
                encoding='utf-8',
                errors='replace',
            )
            input_text = (sqlString + "\n" if len(sqlString) != 0 else '') + "quit\n"
            output, _ = child.communicate(input=input_text, timeout=120)
        except subprocess.TimeoutExpired:
            child.kill()
            output, _ = child.communicate()
            logPrint("ERROR: TIMEOUT - taos process did not exit in 120 seconds")
            return "TAOS_FAIL"
        except OSError as error:
            logPrint("ERROR: unable to start taos process: %s" % error)
            return "TAOS_FAIL"

        logPrint("taos process exited with code %s" % child.returncode)
        print(output)
        if len(expectString) != 0 and expectString not in output:
            logPrint("ERROR: expected output not found: %s" % expectString)
            if not (key == 'A' or key1 == 'A' or key == 'C' or key1 == 'C' or key == 'V' or key1 == 'V'):
                return "TAOS_FAIL"
        if len(sqlString) != 0:
            logPrint("DEBUG: SQL command sent: %s" % sqlString)
            logPrint("DEBUG: SQL response:\n%s" % output)
            if child.returncode == 0 and any(marker in output for marker in ("Query OK", "Create OK", "Insert OK", "Drop OK")):
                return "TAOS_OK"
            logPrint("ERROR: SQL execution failed")
            return "TAOS_FAIL"
        if key == 'A' or key1 == 'A' or key == 'C' or key1 == 'C' or key == 'V' or key1 == 'V':
            return "TAOS_OK", output.strip() if key == 'A' or key1 == 'A' else output
        return "TAOS_OK" if child.returncode == 0 else "TAOS_FAIL"

    child = taosExpect.spawn(taosCmd, timeout=120)
    #output = child.readline()
    #print (output.decode())
    logPrint("Waiting for login prompt...")
    if len(expectString) != 0:
        i = child.expect([expectString, taosExpect.TIMEOUT, taosExpect.EOF], timeout=120)
    else:
        i = child.expect([taosExpect.TIMEOUT, taosExpect.EOF], timeout=120)
    logPrint(f"Login expect result: {i}")

    if platform.system().lower() == 'windows':
        retResult = child.before
    else:
        retResult = child.before.decode()
    print(retResult)
    #print(child.after.decode())
    if i == 0:
        logPrint("taos login success! Here can run sql, taos> ")
        if len(sqlString) != 0:
            logPrint(f"DEBUG: Sending SQL: {sqlString}")
            child.sendline (sqlString)
            w = child.expect(["Query OK", "Create OK", "Insert OK", "Drop OK", taosExpect.TIMEOUT, taosExpect.EOF], timeout=120)
            if platform.system().lower() == 'windows':
                execResult = child.before
                execMatched = child.after if hasattr(child, 'after') else ""
            else:
                execResult = child.before.decode()
                execMatched = child.after.decode() if hasattr(child, 'after') else ""
            logPrint(f"DEBUG: Expect result index = {w}")
            logPrint(f"DEBUG: SQL command sent:\n{execResult}")
            logPrint(f"DEBUG: SQL matched pattern: [{execMatched}]")
            # Read remaining output after the match
            try:
                child.expect([r'\r\n', r'\n'], timeout=0.5)
                if platform.system().lower() == 'windows':
                    remaining = child.before
                else:
                    remaining = child.before.decode()
                logPrint(f"DEBUG: SQL complete response:\n{execResult}{execMatched}{remaining}")
            except:
                logPrint(f"DEBUG: SQL complete response:\n{execResult}{execMatched}")
            if w == 0 or w == 1 or w == 2 or w == 3:
                logPrint("SQL execution SUCCESS")
                return "TAOS_OK"
            else:
                logPrint(f"ERROR: SQL execution failed! Expected index should be 0-3, but got {w}")
                if w == 4:
                    logPrint("ERROR: TIMEOUT - No response in 120 seconds")
                elif w == 5:
                    logPrint("ERROR: EOF - Process terminated unexpectedly")
                return "TAOS_FAIL"
        else:
            if key == 'A' or key1 == 'A' or key == 'C' or key1 == 'C' or key == 'V' or key1 == 'V':
                return "TAOS_OK", retResult
            else:
                return  "TAOS_OK"
    else:
        if key == 'A' or key1 == 'A' or key == 'C' or key1 == 'C' or key == 'V' or key1 == 'V':
            return "TAOS_OK", retResult
        else:
            return "TAOS_FAIL"

class TestTaosShell:
    #updatecfgDict = {'clientCfg': {'serverPort': 7080, 'firstEp': 'trd02:7080', 'secondEp':'trd02:7080'},\
    #                 'serverPort': 7080, 'firstEp': 'trd02:7080'}
    hostname = socket.gethostname()
    if (platform.system().lower() == 'windows' and not tdDnodes.dnodes[0].remoteIP == ""):
        try:
            config = eval(tdDnodes.dnodes[0].remoteIP)
            hostname = config["host"]
        except Exception:
            hostname = tdDnodes.dnodes[0].remoteIP
    serverPort = '7080'
    rpcDebugFlagVal = '143'
    clientCfgDict = {'serverPort': '', 'firstEp': '', 'secondEp':'', 'rpcDebugFlag':'135', 'fqdn':''}
    clientCfgDict["serverPort"]    = serverPort
    clientCfgDict["firstEp"]       = hostname + ':' + serverPort
    clientCfgDict["secondEp"]      = hostname + ':' + serverPort
    clientCfgDict["rpcDebugFlag"]  = rpcDebugFlagVal
    clientCfgDict["fqdn"] = hostname

    updatecfgDict = {'clientCfg': {}, 'serverPort': '', 'firstEp': '', 'secondEp':'', 'rpcDebugFlag':'135', 'fqdn':''}
    updatecfgDict["clientCfg"]  = clientCfgDict
    updatecfgDict["serverPort"] = serverPort
    updatecfgDict["firstEp"]    = hostname + ':' + serverPort
    updatecfgDict["secondEp"]   = hostname + ':' + serverPort
    updatecfgDict["fqdn"] = hostname

    print ("===================: ", updatecfgDict)
    taos_output = []
    def setup_class(cls):
        tdLog.debug(f"start to excute {__file__}")

    def run_command(self, commands):
        count = 0
        while count < 2:
            # print(f"count: {count}")
            if platform.system().lower() == 'windows':
                try:
                    result = subprocess.run(
                        commands, input="quit\n", stdout=subprocess.PIPE,
                        stderr=subprocess.STDOUT, text=True, encoding="utf-8",
                        errors="replace", timeout=120,
                    )
                    value = result.stdout
                    if result.returncode != 0:
                        value += f"\ncrash: taos -k exited with {result.returncode}"
                except (OSError, subprocess.TimeoutExpired) as error:
                    value = f"crash: unable to complete taos -k: {error}"
            else:
                value = subprocess.getoutput(f"nohup {commands} &")
            # print(f"value: {value}")
            self.taos_output.append(value)
            count += 1
            
    def taos_thread_repeat_k(self, run_command, commands, threads_num=10, output=[]):
        threads = []
        taos_output = self.taos_output        
        for id in range(threads_num):
            #threads.append(Process(target=cloud_consumer, args=(id,)))
            threads.append(threading.Thread(target=run_command, args=(commands,)))
        for tr in threads:
            tr.start()
        for tr in threads:
            tr.join()
        for value in taos_output:
            if "crash" in value:
                tdLog.exit(f"command: {commands} crash") 

    def check_column_time_precision(self, build_path, cfg_path):
        ms_db = "shell_column_precision_ms"
        fine_inputs = (
            ("shell_column_precision_us", "us", 1767225600123456,
             "456u", "457u", ".123456"),
            ("shell_column_precision_ns", "ns", 1767225600123456001,
             "456001b", "456002b", ".123456001"),
        )
        databases = [(ms_db, "ms")] + [(db, p) for db, p, *_ in fine_inputs]
        executable = "taos.exe" if platform.system() == "Windows" else "taos"
        cli = [
            str(Path(build_path) / "build" / "bin" / executable),
            "-c", cfg_path, "-h", self.hostname, "-P", str(self.serverPort),
        ]
        fraction = r"\d{2}:\d{2}:\d{2}(\.\d+)"

        def run(sql, *options, cwd=None, rows=1):
            result = subprocess.run(
                [*cli, "-Z", "0", *options, "-s", sql], cwd=cwd,
                capture_output=True, text=True, encoding="utf-8",
                errors="replace", check=True, timeout=30,
            )
            assert f"Query OK, {rows} row(s)" in result.stdout, (
                result.stdout + result.stderr
            )
            return result.stdout

        try:
            negative = run("select cast(-1 as timestamp) as ts", "-r")
            assert re.search(r"(?m)^\s*-1\s*\|", negative), negative
            for db, precision in databases:
                tdSql.execute(f"drop database if exists {db}")
                tdSql.execute(
                    f"create database {db} precision '{precision}' keep 36500"
                )
                tdSql.execute(f"create table {db}.t (ts timestamp, v int)")
            tdSql.execute(
                f"insert into {ms_db}.t values (1767225600123, 1)"
            )
            for db, _, ticks, offset, next_offset, fine_fraction in fine_inputs:
                tdSql.execute(f"insert into {db}.t values ({ticks}, 1)")
                join = (
                    f"from {ms_db}.t a left window join {db}.t b on a.v = b.v"
                )
                select = f"select a.ts coarse_ts, b.ts fine_ts {join}"
                sql = f"{select} window_offset({offset}, {offset})"
                expected = [".123", fine_fraction]
                output = run(sql)
                assert re.findall(fraction, output) == expected, output
                reverse = (
                    f"select b.ts fine_ts, a.ts coarse_ts from {db}.t b "
                    f"left window join {ms_db}.t a on a.v = b.v "
                    f"window_offset(-{offset}, -{offset})"
                )
                output = run(reverse)
                assert re.findall(fraction, output) == expected[::-1], output
                output = run(f"{sql} union all {sql}", rows=2)
                assert re.findall(fraction, output) == expected * 2, output
                vertical = run(sql + r" \G")
                assert re.findall(fraction, vertical) == expected, vertical
                raw = run(sql, "-r")
                assert str(ticks) in raw and "1767225600123 " in raw, raw
                with TemporaryDirectory() as directory:
                    run(sql + " >> output.csv", cwd=directory)
                    csv = (Path(directory) / "output.csv").read_text()
                    assert re.findall(fraction, csv) == expected, csv
                tdSql.execute(f"insert into {db}.t values ({ticks + 1}, 1)")
                distinct = (
                    f"select distinct a.ts coarse_ts, b.ts fine_ts {join} "
                    f"window_offset({offset}, {next_offset})"
                )
                union = (
                    f"{sql} union {select} "
                    f"window_offset({next_offset}, {next_offset})"
                )
                for dedup in (distinct, union):
                    output = run(dedup, rows=2)
                    parts = re.findall(fraction, output)
                    assert parts[::2] == [".123", ".123"], output
                    next_fraction = f".{int(fine_fraction[1:]) + 1}"
                    assert sorted(parts[1::2]) == [fine_fraction, next_fraction]
        finally:
            for db, _ in databases:
                tdSql.execute(f"drop database if exists {db}")

    def test_tool_taos_shell(self):
        """taos-CLI command line
        
        1. taos-CLI connect with different parameters
        2. taos-CLI execute sql with different parameters
        3. taos-CLI verify execute result with system database
        4. taos-CLI parameters include: -h, -P, -u, -p, -a, -A, -c, -C, -s, -r, -f, -t, -n, -l, -N, -V, -d, -w
        5. taos-CLI test -k repeatly
        6. taos-CLI test environment: taosd with cluster mode
        7. Native CLI displays mixed-precision timestamps by default

        Since: v3.0.0.0

        Labels: common,ci,integration,functional

        Jira: None

        History:
            - 2025-12-02 Alex Duan Migrated from uncatalog/system-test/0-others/test_taos_shell.py

        """
        tdSql.prepare()
        # time.sleep(2)
        tdSql.query("create user testpy pass 'testpy243#@'")
        # tdSql.query("alter user testpy createdb 1")
        tdSql.execute("grant create database to testpy")


        #hostname = socket.gethostname()
        #tdLog.info ("hostname: %s" % hostname)

        buildPath = tdCom.getBuildPath()
        if (buildPath == ""):
            tdLog.exit("taosd not found!")
        else:
            tdLog.info("taosd found in %s" % buildPath)
        if platform.system().lower() == 'windows':
            cfgPath = tdDnodes.sim.cfgDir
        else:
            cfgPath = buildPath + "/../sim/psim/cfg"
        tdLog.info("cfgPath: %s" % cfgPath)
        self.check_column_time_precision(buildPath, cfgPath)

        checkNetworkStatus = ['0: unavailable', '1: network ok', '2: service ok', '3: service degraded', '4: exiting']
        netrole            = ['client', 'server']

        keyDict = {'h':'', 'P':'6030', 'p':'testpy243#@', 'u':'testpy', 'a':'', 'A':'', 'c':'', 'C':'', 's':'', 'r':'', 'f':'', \
                   'k':'', 't':'', 'n':'', 'l':'1024', 'N':'100', 'V':'', 'd':'db', 'w':'30', '-help':'', '-usage':'', '?':''}

        keyDict['h'] = self.hostname
        keyDict['c'] = cfgPath
        keyDict['P'] = self.serverPort

        tdLog.printNoPrefix("================================ parameter: -h")
        newDbName="dbh"
        sqlString = 'create database ' + newDbName + ';'
        retCode = taos_command(buildPath, "h", keyDict['h'], "taos>", keyDict['c'], sqlString)
        if retCode != "TAOS_OK":
            tdLog.exit("taos -h %s fail"%keyDict['h'])
        else:
            #dataDbName = ["information_schema", "performance_schema", "db", newDbName]
            tdSql.query("select * from information_schema.ins_databases")
            #tdSql.getResult("select * from information_schema.ins_databases")
            for i in range(tdSql.queryRows):
                if tdSql.getData(i, 0) == newDbName:
                    break
            else:
                tdLog.exit("create db fail after taos -h %s fail"%keyDict['h'])

            tdSql.query('drop database %s'%newDbName)

        tdLog.printNoPrefix("================================ parameter: -P")
        #tdDnodes.stop(1)
        #sleep(3)
        #tdDnodes.start(1)
        #sleep(3)
        #keyDict['P'] = 6030
        newDbName = "dbpp"
        sqlString = 'create database ' + newDbName + ';'
        retCode = taos_command(buildPath, "P", keyDict['P'], "taos>", keyDict['c'], sqlString)
        if retCode != "TAOS_OK":
            tdLog.exit("taos -P %s fail"%keyDict['P'])
        else:
            tdSql.query("select * from information_schema.ins_databases")
            for i in range(tdSql.queryRows):
                if tdSql.getData(i, 0) == newDbName:
                    break
            else:
                tdLog.exit("create db fail after taos -P %s fail"%keyDict['P'])

            tdSql.query('drop database %s'%newDbName)

        tdLog.printNoPrefix("================================ parameter: -u")
        newDbName="dbu"
        sqlString = 'create database ' + newDbName + ';'
        retCode = taos_command(buildPath, "u", keyDict['u'], "taos>", keyDict['c'], sqlString, "p", keyDict['p'])
        if retCode != "TAOS_OK":
            tdLog.exit("taos -u %s -p%s fail"%(keyDict['u'], keyDict['p']))
        else:
            tdSql.query("select * from information_schema.ins_databases")
            for i in range(tdSql.queryRows):
                if tdSql.getData(i, 0) == newDbName:
                    break
            else:
                tdLog.exit("create db fail after taos -u %s -p%s fail"%(keyDict['u'], keyDict['p']))

            tdSql.query('drop database %s'%newDbName)

        tdLog.printNoPrefix("================================ parameter: -A")
        newDbName="dbaa"
        retCode, retVal = taos_command(buildPath, "p", keyDict['p'], "taos>", keyDict['c'], '', "A", '')
        if retCode != "TAOS_OK":
            tdLog.exit("taos -A fail")

        sqlString = 'create database ' + newDbName + ';'
        retCode = taos_command(buildPath, "u", keyDict['u'], "taos>", keyDict['c'], sqlString, 'a', retVal)
        if retCode != "TAOS_OK":
            tdLog.exit("taos -u %s -a %s"%(keyDict['u'], retVal))

        tdSql.query("select * from information_schema.ins_databases")
        for i in range(tdSql.queryRows):
            if tdSql.getData(i, 0) == newDbName:
                break
        else:
            tdLog.exit("create db fail after taos -u %s -a %s fail"%(keyDict['u'], retVal))

        tdSql.query('drop database %s'%newDbName)

        tdLog.printNoPrefix("================================ parameter: -s")
        newDbName="dbss"
        keyDict['s'] = "\"create database " + newDbName + "\""
        retCode = taos_command(buildPath, "s", keyDict['s'], "Create OK", keyDict['c'], '', '', '')
        if retCode != "TAOS_OK":
            tdLog.exit("taos -s fail")

        print ("========== check new db ==========")
        tdSql.query("select * from information_schema.ins_databases")
        for i in range(tdSql.queryRows):
            if tdSql.getData(i, 0) == newDbName:
                break
        else:
            tdLog.exit("create db fail after taos -s %s fail"%(keyDict['s']))

        keyDict['s'] = "\"create table " + newDbName + ".stb (ts timestamp, c int) tags (t int)\""
        retCode = taos_command(buildPath, "s", keyDict['s'], "Create OK", keyDict['c'], '', '', '')
        if retCode != "TAOS_OK":
            tdLog.exit("taos -s create table fail")

        keyDict['s'] = "\"create table " + newDbName + ".ctb0 using " + newDbName + ".stb tags (0) " + newDbName + ".ctb1 using " + newDbName + ".stb tags (1)\""
        retCode = taos_command(buildPath, "s", keyDict['s'], "Create OK", keyDict['c'], '', '', '')
        if retCode != "TAOS_OK":
            tdLog.exit("taos -s create table fail")

        keyDict['s'] = "\"insert into " + newDbName + ".ctb0 values('2021-04-01 08:00:00.000', 10)('2021-04-01 08:00:01.000', 20) " + newDbName + ".ctb1 values('2021-04-01 08:00:00.000', 11)('2021-04-01 08:00:01.000', 21)\""
        retCode = taos_command(buildPath, "s", keyDict['s'], "Insert OK", keyDict['c'], '', '', '')
        if retCode != "TAOS_OK":
            tdLog.exit("taos -s insert data fail")

        sqlString = "select * from " + newDbName + ".ctb0"
        tdSql.query(sqlString)
        tdSql.checkData(0, 0, '2021-04-01 08:00:00.000')
        tdSql.checkData(0, 1, 10)
        tdSql.checkData(1, 0, '2021-04-01 08:00:01.000')
        tdSql.checkData(1, 1, 20)
        sqlString = "select * from " + newDbName + ".ctb1"
        tdSql.query(sqlString)
        tdSql.checkData(0, 0, '2021-04-01 08:00:00.000')
        tdSql.checkData(0, 1, 11)
        tdSql.checkData(1, 0, '2021-04-01 08:00:01.000')
        tdSql.checkData(1, 1, 21)

        keyDict['s'] = "\"select * from " + newDbName + ".ctb0\""
        retCode = taos_command(buildPath, "s", keyDict['s'], "2021-04-01 08:00:01.000", keyDict['c'], '', '', '')
        if retCode != "TAOS_OK":
            tdLog.exit("taos -r show fail")

        tdLog.printNoPrefix("================================ parameter: -r")
        keyDict['s'] = "\"select * from " + newDbName + ".ctb0\""
        retCode = taos_command(buildPath, "s", keyDict['s'], "1617235200000", keyDict['c'], '', 'r', '')
        if retCode != "TAOS_OK":
            tdLog.exit("taos -r show fail")

        keyDict['s'] = "\"select * from " + newDbName + ".ctb1\""
        retCode = taos_command(buildPath, "s", keyDict['s'], "1617235201000", keyDict['c'], '', 'r', '')
        if retCode != "TAOS_OK":
            tdLog.exit("taos -r show fail")

        tdSql.query('drop database %s'%newDbName)

        tdLog.printNoPrefix("================================ parameter: -f")
        pwd=os.getcwd()
        newDbName="dbf"
        sqlFile = f"{os.path.dirname(os.path.realpath(__file__))}/sql.txt"
        sql1 = "echo create database " + newDbName + " > " + sqlFile
        sql2 = "echo use " + newDbName + " >> " + sqlFile
        if platform.system().lower() == 'windows':
            sql3 = "echo create table ntbf (ts timestamp, c binary(40)) >> " + sqlFile
            sql4 = "echo insert into ntbf values (\"2021-04-01 08:00:00.000\", \"test taos -f1\")(\"2021-04-01 08:00:01.000\", \"test taos -f2\") >> " + sqlFile
        else:
            sql3 = "echo 'create table ntbf (ts timestamp, c binary(40))' >> " + sqlFile
            sql4 = "echo 'insert into ntbf values (\"2021-04-01 08:00:00.000\", \"test taos -f1\")(\"2021-04-01 08:00:01.000\", \"test taos -f2\")' >> " + sqlFile
        sql5 = "echo show databases >> " + sqlFile
        os.system(sql1)
        os.system(sql2)
        os.system(sql3)
        os.system(sql4)
        os.system(sql5)

        keyDict['f'] = f"{os.path.dirname(os.path.realpath(__file__))}/sql.txt"
        retCode = taos_command(buildPath, "f", keyDict['f'], 'performance_schema', keyDict['c'], '', '', '')
        print("============ ret code: ", retCode)
        if retCode != "TAOS_OK":
            tdLog.exit("taos -f fail")

        print ("========== check new db ==========")
        tdSql.query("select * from information_schema.ins_databases")
        for i in range(tdSql.queryRows):
            #print ("dbseq: %d, dbname: %s"%(i, tdSql.getData(i, 0)))
            if tdSql.getData(i, 0) == newDbName:
                break
        else:
            tdLog.exit("create db fail after taos -f fail")

        sqlString = "select * from " + newDbName + ".ntbf"
        tdSql.query(sqlString)
        tdSql.checkData(0, 0, '2021-04-01 08:00:00.000')
        tdSql.checkData(0, 1, 'test taos -f1')
        tdSql.checkData(1, 0, '2021-04-01 08:00:01.000')
        tdSql.checkData(1, 1, 'test taos -f2')

        shellCmd = "rm -f " + sqlFile
        os.system(shellCmd)
        tdSql.query('drop database %s'%newDbName)

        tdLog.printNoPrefix("================================ parameter: -C")
        #newDbName="dbcc"
        retCode, retVal = taos_command(buildPath, "C", keyDict['C'], "buildinfo", keyDict['c'], '', '', '')
        if retCode != "TAOS_OK":
            tdLog.exit("taos -C fail")


        #print ("-C return content:\n ", retVal)
        totalCfgItem = {"firstEp":['', '', ''], }
        for line in retVal.splitlines():
            strList = line.split()
            if (len(strList) > 2):
                totalCfgItem[strList[1]] = strList

        #print ("dict content:\n ", totalCfgItem)
        firstEp = keyDict["h"] + ':' + keyDict['P']
        if (totalCfgItem["firstEp"][2] != firstEp) and (totalCfgItem["firstEp"][0] != 'cfg_file'):
            tdLog.exit("taos -C return firstEp error!")

        if (totalCfgItem["rpcDebugFlag"][2] != self.rpcDebugFlagVal) and (totalCfgItem["rpcDebugFlag"][0] != 'cfg_file'):
            tdLog.exit("taos -C return rpcDebugFlag error!")

        count = os.cpu_count()
        if (totalCfgItem["numOfCores"][2] != count) and (totalCfgItem["numOfCores"][0] != 'default'):
            tdLog.exit("taos -C return numOfCores error!")

        version = totalCfgItem["version"][2]

        tdLog.printNoPrefix("================================ parameter: -V")
        #newDbName="dbvv"
        retCode, retVal = taos_command(buildPath, "V", keyDict['V'], "", keyDict['c'], '', '', '')
        if retCode != "TAOS_OK":
            tdLog.exit("taos -V fail")

        version = 'taos version: ' + version
        # retVal = retVal.replace("\n", "")
        # retVal = retVal.replace("\r", "")
        taosVersion = re.findall((f'^%s'%(version)), retVal,re.M)
        if len(taosVersion) == 0:
            print ("return version: [%s]"%retVal)
            print ("dict version: [%s]"%version)
            tdLog.exit("taos -V version does not match")

        tdLog.printNoPrefix("================================ parameter: -d")
        newDbName="dbd"
        sqlString = 'create database ' + newDbName + ';'
        retCode = taos_command(buildPath, "d", keyDict['d'], "taos>", keyDict['c'], sqlString, '', '')
        if retCode != "TAOS_OK":
            tdLog.exit("taos -d %s fail"%(keyDict['d']))
        else:
            tdSql.query("select * from information_schema.ins_databases")
            for i in range(tdSql.queryRows):
                if tdSql.getData(i, 0) == newDbName:
                    break
            else:
                tdLog.exit("create db fail after taos -d %s fail"%(keyDict['d']))

            tdSql.query('drop database %s'%newDbName)

        retCode = taos_command(buildPath, "d", 'dbno', "taos>", keyDict['c'], sqlString, '', '')
        if retCode != "TAOS_FAIL":
            tdLog.exit("taos -d dbno fail")

        tdLog.printNoPrefix("================================ parameter: -w")
        newDbName="dbw"
        keyDict['s'] = "\"create database " + newDbName + "\""
        retCode = taos_command(buildPath, "s", keyDict['s'], "Create OK", keyDict['c'], '', '', '')
        if retCode != "TAOS_OK":
            tdLog.exit("taos -w fail")

        keyDict['s'] = "\"create table " + newDbName + ".ntb (ts timestamp, c binary(128))\""
        retCode = taos_command(buildPath, "s", keyDict['s'], "Create OK", keyDict['c'], '', '', '')
        if retCode != "TAOS_OK":
            tdLog.exit("taos -w create table fail")

        keyDict['s'] = "\"insert into " + newDbName + ".ntb values('2021-04-01 08:00:00.001', 'abcd0123456789')('2021-04-01 08:00:00.002', 'abcd012345678901234567890123456789') \""
        retCode = taos_command(buildPath, "s", keyDict['s'], "Insert OK", keyDict['c'], '', '', '')
        if retCode != "TAOS_OK":
            tdLog.exit("taos -w insert data fail")

        keyDict['s'] = "\"insert into " + newDbName + ".ntb values('2021-04-01 08:00:00.003', 'aaaaaaaaaaaaaaaaaaaa')('2021-04-01 08:00:01.004', 'bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb') \""
        retCode = taos_command(buildPath, "s", keyDict['s'], "Insert OK", keyDict['c'], '', '', '')
        if retCode != "TAOS_OK":
            tdLog.exit("taos -w insert data fail")

        keyDict['s'] = "\"insert into " + newDbName + ".ntb values('2021-04-01 08:00:00.005', 'cccccccccccccccccccc')('2021-04-01 08:00:01.006', 'dddddddddddddddddddddddddddddddddddddddd') \""
        retCode = taos_command(buildPath, "s", keyDict['s'], "Insert OK", keyDict['c'], '', '', '')
        if retCode != "TAOS_OK":
            tdLog.exit("taos -w insert data fail")

        keyDict['s'] = "\"select * from " + newDbName + ".ntb \""
        retCode = taos_command(buildPath, "s", keyDict['s'], "aaaaaaaaaaaaaaaaaaaa", keyDict['c'], '', '', '')
        if retCode != "TAOS_OK":
            tdLog.exit("taos -w insert data fail")

        keyDict['s'] = "\"select * from " + newDbName + ".ntb \""
        retCode = taos_command(buildPath, "s", keyDict['s'], "dddddddddddddddddddddddddddddddddddddddd", keyDict['c'], '', '', '')
        if retCode != "TAOS_FAIL":
            tdLog.exit("taos -w insert data fail")

        keyDict['s'] = "\"select * from " + newDbName + ".ntb \""
        retCode = taos_command(buildPath, "s", keyDict['s'], "dddddddddddddddddddddddddddddddddddddddd", keyDict['c'], '', 'w', '60')
        if retCode != "TAOS_OK":
            tdLog.exit("taos -w insert data fail")

        tdSql.query('drop database %s'%newDbName)

        if platform.system().lower() == 'windows':
            commands = [os.path.join(buildPath, "build", "bin", "taos.exe"),
                        "-k", "-c", cfgPath]
        else:
            commands = f"{buildPath}/taos -k -c {cfgPath}"
        output = self.run_command(commands)
        os.sys
        self.taos_thread_repeat_k(self.run_command, commands, 100, output)
        # os.system("python 0-others/repeat_taos_k.py")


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

from new_test_framework.utils import tdLog, tdSql, tdCom, etool, AutoGen
import os
import time
import datetime 
import platform
import re
import pyotp
import subprocess
import tempfile

class TestTaosCli:
    updatecfgDict = {
        'slowLogScope':"query"
    }

    def test_websocket_mixed_precision_output(self, tmp_path):
        """Display and export timestamps from a mixed-precision WebSocket JOIN.

        Check that table output, vertical output and CSV export preserve
        the millisecond and microsecond fractions of the two timestamp columns.

        Catalog:
            - Tools:taos

        Since: v3.4.4.0

        Labels: common,ci,integration,functional

        Jira: None

        History:
            - 2026-12-08 Tony Zhang Cover mixed-precision WebSocket output
        """
        ms_db, us_db = "cli_ws_precision_ms", "cli_ws_precision_us"
        try:
            for db, unit, ticks in (
                (ms_db, "ms", 1767225600123),
                (us_db, "us", 1767225600123456),
            ):
                tdSql.execute(f"drop database if exists {db}")
                tdSql.execute(f"create database {db} precision '{unit}'")
                tdSql.execute(f"create table {db}.t (ts timestamp, v int)")
                tdSql.execute(f"insert into {db}.t values ({ticks}, 1)")

            sql = (
                f"select a.ts coarse_ts, b.ts fine_ts from {ms_db}.t a "
                f"left window join {us_db}.t b on a.v = b.v "
                "window_offset(456u, 456u)"
            )
            for suffix in ("", r" \G", " >> result.csv"):
                result = subprocess.run(
                    [etool.taosFile(), "-Z", "1", "-X",
                     f"http://{self.host}:6041", "-s", sql + suffix],
                    cwd=tmp_path, capture_output=True, text=True,
                    errors="replace", timeout=30,
                )
                assert result.returncode == 0, result.stdout + result.stderr
                assert "Query OK, 1 row(s)" in result.stdout, (
                    result.stdout + result.stderr
                )
                output = result.stdout
                if suffix.endswith(".csv"):
                    output = (tmp_path / "result.csv").read_text()
                stamps = re.findall(
                    r"(\d{4}-\d\d-\d\d \d\d:\d\d:\d\d)\.(\d+)", output
                )
                assert [frac for _, frac in stamps] == ["123", "123456"], output
                assert stamps[0][0] == stamps[1][0], output
        finally:
            for db in (ms_db, us_db):
                tdSql.execute(f"drop database if exists {db}")

    def checkDescribe(self):
        tdLog.info(f"check describe show full.")

        # insert
        json = f"{os.path.dirname(__file__)}/json/taosCliDesc.json"
        db, stb, childCount, insertRows = self.insertBenchJson(json)
        # describe
        sql = f"describe {db}.{stb};"
        tdSql.query(sql)
        tdSql.checkRows(2 + 1000)
        # desc
        sql = f"desc {db}.{stb};"
        tdSql.query(sql)
        tdSql.checkRows(2 + 1000)


    def checkResultWithMode(self, db, stb, arg):
        result = "Query OK, 10 row(s)"
        mode = arg[0]

        # use db
        rlist = self.taos(f'{mode} -s "show databases;use {db};show databases;" ')
        self.checkListString(rlist, "Database changed")

        # hori
        cmd = f'{mode} -s "select ts,ic from {db}.{stb} limit 10'
        rlist = self.taos(cmd + '"')
        results = [
            "2022-10-01 00:00:09.000 |",
            result
        ]
        self.checkManyString(rlist, results)

        # vec
        rlist = self.taos(cmd + '\\G"')
        results = [
            "****** 10.row *******",
            "ts: 2022-10-01 00:00:09.000",
            result
        ]
        self.checkManyString(rlist, results)


        # -B have some problem need todo
        self.taos(f'{mode} -B -s "select * from {db}.{stb} where ts < 1"')

        # get empty result
        rlist = self.taos(f'{mode} -r -s "select * from {db}.{stb} where ts < 1"')
        self.checkListString(rlist, "Query OK, 0 row(s) in set")


    def checkDecimalCommon(self, col, value):
        rlist = self.taos(f'-s "select {col} from testdec.test"')
        self.checkListString(rlist, value)

        outfile = "decimal.csv"
        self.taos(f'-s "select {col} from testdec.test>>{outfile}"')
        rlist = self.readFileToList(outfile)
        self.checkListString(rlist, value)
        self.deleteFile(outfile)


    def checkDecimal(self):
        # prepare data
        self.taos(f'-s "drop database if exists testdec"')
        self.taos(f'-s "create database if not exists testdec"')
        self.taos(f'-s "create table if not exists testdec.test(ts timestamp, dec64 decimal(10,6), dec128 decimal(24,10)) tags (note nchar(20))"')
        self.taos(f'-s "create table testdec.d0 using testdec.test(note) tags(\'test\')"')
        self.taos(f'-s "insert into testdec.d0 values(now(), \'9876.123456\', \'123456789012.0987654321\')"')

        # check decimal64
        self.checkDecimalCommon("dec64", "9876.123456")

        # check decimal128
        self.checkDecimalCommon("dec128", "123456789012.0987654321")

        self.taos(f'-s "drop database if exists testdec"')


    def checkBasic(self):
        tdLog.info(f"check describe show full.")

        # insert
        json = f"{os.path.dirname(__file__)}/json/taosCli.json"
        db, stb, childCount, insertRows = self.insertBenchJson(json)
        # set
        self.db  = db
        self.stb = stb
        self.insert_rows      = insertRows
        self.childtable_count = childCount

        # native restful websock test
        args = [
            ["-Z native"],
            ["-T 40 -E http://localhost:6041"],
            ["-T 40 -E http://root:taosdata@localhost:6041"]
        ]
        for arg in args:
            self.checkResultWithMode(db, stb, arg)

        self.checkDecimal()


    def checkDumpInOutMode(self, source, arg, db, insertRows):
        mode = arg[0]
        self.taos(f'{mode} -s "source {source}" ')
        self.taos(f'{mode} -s "select * from {db}.d0>>d0.csv" ')

        # use db
        rlist = self.taos(f'{mode} -s "show databases;use {db};show databases;" ')
        # update sql
        rlist = self.taos(f'{mode} -s "alter local \'resetlog\';" ')
        self.checkListString(rlist, "Query O")

        # only native support csv import
        if mode == "":
            self.taos(f'{mode} -s "delete from {db}.d0" ')
            self.taos(f'{mode} -s "insert into {db}.d0 file d0.csv" ')

        sql = f"select count(*) from {db}.d0"
        self.taos(f'{mode} -B -s "{sql}" ')
        tdSql.checkAgg(sql, insertRows)
        sql = f"select first(voltage) from {db}.d0"
        tdSql.checkFirstValue(sql, 1)
        sql = f"select last(voltage) from {db}.d0"
        tdSql.checkFirstValue(sql, 5)

    def checkDumpInOut(self):
        args = [
            ["",   18],
            ["-E http://localhost:6041", 21]
        ]

        source = f"{os.path.dirname(__file__)}/data/source.sql"
        db = "db"
        insertRows = 5
        for arg in args:
            # insert
            self.checkDumpInOutMode(source, arg, db, insertRows)

    def checkVersion(self):
        rlist1 = self.taos("-V")
        # Windows not support --version
        if platform.system() == "Windows":
            rlist2 = self.taos("-V")
        else:
            rlist2 = self.taos("--version")

        self.checkSame(rlist1, rlist2)
        if len(rlist1) < 4:
            tdLog.exit(f"version lines less than 4. {rlist1}")

        if len(rlist1[2]) < 42:
            tdLog.exit("git commit id length is invalid: " + rlist1[2])

        keys = [
            "version:",
            "git:",
            "build:"
        ]
        self.checkManyString(rlist1, keys)


    def checkHelp(self):
        # help
        rlist1 = self.taos("--help")
        rlist2 = self.taos("-?")
        self.checkSame(rlist1, rlist2)

        # check return
        if platform.system() == "Windows":
            strings = [
            "-a,",
            "-d,",
            "-V"
            ]
        else:
            strings = [
                "--auth=AUTH",
                "--database=DATABASE",
                "--version",
                " --help"
            ]

        for string in strings:
            self.checkListString(rlist1, string)

    def checkCommand(self):
        # check coredump
        queryOK = "Query OK"

        # support Both
        args = [
            ['-s "quit;"', "Welcome to the TDengine TSDB Command Line Interface"],
            ['-h "" -s "show dnodes;"', "Invalid host"],
            ['-u "" -s "show dnodes;"', "Invalid user"],
            ['-P "" -s "show dnodes;"', "Invalid port"],
            ['-u "AA" -s "show dnodes;"', "failed to connect to server"],
            ['-p"abc" -s "show dnodes;"', "[0x80000357]"],
            ['-d "abc" -s "show dnodes;"', "[0x80000388]"],
            ['-N 0 -s "show dnodes;"', "Invalid pktNum"],
            ['-N 10 -h 127.0.0.1 -s "show dnodes;"', queryOK],
            ['-w 0 -s "show dnodes;"', "Invalid displayWidth"],
            ['-w 10 -s "show dnodes;"', queryOK],
            ['-W 10 -s "show dnodes;"', None],
            ['-l 0 -s "show dnodes;"', "Invalid pktLen"],
            ['-l 10 -s "show dnodes;"', queryOK],
            ['-C', "buildinfo"],
            ['-B -s "show dnodes;"', queryOK],
            ['-s "help;"', "Timestamp expression Format"],
            ['-s ""', "Invalid commands"],
            ['-t', "2: service ok"],

        ]
        if platform.system() != "Windows":
            args.append(['-o "./current/log/files/" -h localhost -uroot -ptaosdata  -s"show databases;"', queryOK])
            args.append(['-uroot -w 40 -ptaosdata -c /root/taos/ -s"show databases"', queryOK])
            args.append([f'-uroot -p < {os.path.dirname(__file__)}/data/pwd.txt -s "show dnodes;"', queryOK])

        modes = ["-Z 0","-Z 1"]
        for mode in modes:
            for arg in args:
                rlist = self.taos(mode + " " + arg[0])
                if arg[1] != None:
                    self.checkListString(rlist, arg[1])

        #
        # support native only
        #

        # o logpath
        char = 'a'
        lname =f'-o "/root/log/{char * 1000}/" -s "quit;"'

        args = [
            ['-a ""', "Invalid auth"],
            ['-a "abc"', "[0x80000357]"],
        ]
        if platform.system() != "Windows":
            args.append([lname, "failed to create log at"])
        for arg in args:
            rlist = self.taos("-Z 0 " + arg[0])
            if arg[1] != None:
                self.checkListString(rlist, arg[1])

    # expect cmd > json > evn
    def checkPriority(self):
        #
        #  cmd & env
        #

        # env  6043 - invalid
        os.environ['TDENGINE_CLOUD_DSN'] = "http://127.0.0.1:6043"
        # cmd 6041 - valid
        cmd = f'-X http://127.0.0.1:6041 -s "select ts from test.meters"'
        rlist = self.taos(cmd, checkRun = True)
        results = [
            "WebSocket Client Version",
            "2022-10-01 00:01:39.000",
            "Query OK, 200 row(s) in set"
        ]
        self.checkManyString(rlist, results)

        #
        # env
        #

        # cloud
        os.environ['TDENGINE_CLOUD_DSN'] = "http://127.0.0.1:6041"
        cmd = f'-s "select ts from test.meters"'
        rlist = self.taos(cmd, checkRun = True)
        self.checkManyString(rlist, results)
        # local
        os.environ['TDENGINE_CLOUD_DSN'] = ""
        os.environ['TDENGINE_DSN']       = "http://127.0.0.1:6041"
        cmd = f'-s "select ts from test.meters"'
        rlist = self.taos(cmd, checkRun = True)
        self.checkManyString(rlist, results)
        # local & cloud -> cloud first
        os.environ['TDENGINE_CLOUD_DSN'] = "http://127.0.0.1:6041"  # valid
        os.environ['TDENGINE_DSN']       = "http://127.0.0.1:6042"  # invalid
        cmd = f'-s "select ts from test.meters"'
        rlist = self.taos(cmd, checkRun = True)
        self.checkManyString(rlist, results)


        #
        # cmd
        #

        os.environ['TDENGINE_CLOUD_DSN'] = ""
        os.environ['TDENGINE_DSN']       = ""
        cmd = f'-X http://127.0.0.1:6041 -s "select ts from test.meters"'
        rlist = self.taos(cmd, checkRun = True)
        self.checkManyString(rlist, results)


    def checkExceptCmd(self):
        # Modification history:
        #   - 2026-06-23: use local unreachable DSN + -T 5 for network-related cases.
        #     Reason: checkExcept() calls os.system() without timeout; -X to
        #     gw.cloud.taosdata.com blocked ~13min per command in CI (MR 791).
        #
        # exe
        taos = etool.taosFile()
        # cap WebSocket/connect wait; only appended to DSN cases below
        ws_timeout = " -T 5"
        # option
        options = [
            "-Z native -X http://127.0.0.1:6041",
            "-Z 100",
            "-Z abcdefg",
            "-X",
            "-X  ",
            "-X 127.0.0.1:6041" + ws_timeout,
            # Historical (slow in CI, real outbound connect to cloud gateway):
            # "-X https://gw.cloud.taosdata.com?token617ffdf...",
            # "-Z 1 -X https://gw.cloud.taosdata.com?token=617ffdf...",
            "-X http://127.0.0.1:1?token617ffdf..." + ws_timeout,
            "-Z 1 -X http://127.0.0.1:1?token=617ffdf..." + ws_timeout,
            "-X http://127.0.0.1:6042" + ws_timeout,
        ]

        # do check
        for option in options:
            if platform.system().lower() == "windows":
                self.checkExcept(taos + ' -s "show dnodes;" ' + option)
            else:
                self.checkExcept(taos + " -s 'show dnodes;' " + option)

    def checkModeVersion(self):

        # check default conn mode
        #DEFAULT_CONN = "WebSocket"
        DEFAULT_CONN = "Native"

        # results
        results = [
            f"{DEFAULT_CONN} Client Version",
            "2022-10-01 00:01:39.000",
            "Query OK, 100 row(s) in set"
        ]

        # default
        cmd = f'-s "select ts from test.d0"'
        rlist = self.taos(cmd, checkRun = True)
        self.checkManyString(rlist, results)

        # websocket
        cmd = f'-Z 1 -s "select ts from test.d0"'
        results[0] = "WebSocket Client Version"
        rlist = self.taos(cmd, checkRun = True)
        self.checkManyString(rlist, results)

        # native
        cmd = f'-Z 0 -s "select ts from test.d0"'
        results[0] = "Native Client Version"
        rlist = self.taos(cmd, checkRun = True)
        self.checkManyString(rlist, results)

    def checkConnMode(self):
        # priority
        self.checkPriority()
        # except
        self.checkExceptCmd()
        # mode version
        self.checkModeVersion()

    # password
    def checkPassword(self):
        # 255 char max password
        user    = "test_user"
        pwd     = ""
        pwdFile = f"{os.path.dirname(__file__)}/data/pwdMax.txt"
        with open(pwdFile) as file:
            pwd = file.readline()

        sql = f"create user {user} pass '{pwd}' "
        tdSql.execute(sql)

        if platform.system().lower() == "windows":
            cmds = [
                f'-u{user} -p"{pwd}"      -s "show databases;"',  # command pass
                f'-u{user} -p < {pwdFile} -s "show databases;"'   # input   pass
            ]
        else:
            cmds = [
                f"-u{user} -p'{pwd}'      -s 'show databases;'",  # command pass
                f"-u{user} -p < {pwdFile} -s 'show databases;'"   # input   pass
            ]

        for cmd in cmds:
            rlist = self.taos(cmd, checkRun=True, show=False)
            self.checkListString(rlist, "Query OK,")
    
    # get totpCode
    def getTotpCode(self, secret_key, interval = 30):
        totp = pyotp.TOTP(secret_key, interval=interval)
        totp_code = totp.now()
        time_remaining = interval - (int(time.time()) % interval)
        
        tdLog.info(f"TOTP code: {totp_code}")
        tdLog.info(f"Remain: {time_remaining} s")
        tdLog.info(f"Generate time: {datetime.datetime.now().strftime('%H:%M:%S')}")
        return totp_code
    
    # check totp code
    def checkTotpCode(self):
        totpSeed = "totp_user1@totpseed"
        # create totp user
        tdSql.execute(f"create user totp_user1 pass 'totp_user1@password'")
        
        # gen totp encrypt string()
        totpSecret = tdSql.getFirstValue("create totp_secret for user totp_user1")
        tdLog.info(f"totpSecret: {totpSecret}")
        
        # get totpCode
        totpCode = self.getTotpCode(totpSecret)
        tdLog.info(f"totpCode: {totpCode}")
        
        # login with totp code
        taosFile = etool.taosFile()
        if platform.system().lower() == "windows":
            command = f'echo {totpCode} | {taosFile} -utotp_user1 -ptotp_user1@password -s "show databases;" '
        else:
            command = f"echo '{totpCode}' | {taosFile} -utotp_user1 -ptotp_user1@password -s 'show databases;' "
        rlist = etool.runRetList(command, checkRun=True, show= True)
        self.checkListString(rlist, "Query OK,")
    
    # check token login
    def checkTokenLogin(self):
        # create user and token
        tdSql.execute(f"create user jack pass 'jack123@password' ")
        token1 = tdSql.getFirstValue("create token jack_token1 from user jack")
    
        # login with token
        taosFile = etool.taosFile()
        success = [
            "Connect with token ...... [ OK ]",
            "Query OK"
        ]
        failed = "Connect with token ...... [ FAILED ]"
        
        # input
        if platform.system().lower() == "windows":
            command = f'echo {token1} | {taosFile} -q -s "show databases;" '
        else:
            command = f"echo '{token1}' | {taosFile} -q -s 'show databases;' "
        rlist = etool.runRetList(command, checkRun=True, show= True)
        self.checkManyString(rlist, success)
        # arg
        if platform.system().lower() == "windows":
            command = f'{taosFile} -q{token1} -s "show databases;" '
        else:
            command = f"{taosFile} -q{token1} -s 'show databases;' "
        rlist = etool.runRetList(command, checkRun=True, show= True)
        self.checkManyString(rlist, success)
        
        # error token
        if platform.system().lower() == "windows":
            command = f'{taosFile} -qerror_token -s "show databases;" '
        else:
            command = f"{taosFile} -qerror_token -s 'show databases;' "
        rlist = etool.runRetList(command, checkRun=False, show= True)
        self.checkListString(rlist, failed)
        
        # big length token
        bigToken = 'B' * 2048
        if platform.system().lower() == "windows":
            command = f'{taosFile} -q{bigToken} -s "show databases;" '
        else:
            command = f"{taosFile} -q{bigToken} -s 'show databases;' "
        rlist = etool.runRetList(command, checkRun=False, show= True)
        self.checkListString(rlist, failed)
    
    def checkPasswordExpiredTips(self):
        # create expired user exp_user1
        tdSql.execute("create user exp_user1 pass 'exp_user1@password' changepass 1;")
        
        # login with exp_user1
        if platform.system().lower() == "windows":
            rlist = self.taos(f'-uexp_user1 -pexp_user1@password -s "show databases;"', checkRun=True)
        else:
            rlist = self.taos(f"-uexp_user1 -pexp_user1@password -s 'show databases;'", checkRun=True)
        self.checkListString(rlist, "Please reset your password using the `ALTER USER <user_name> PASS 'new_password'` command.")

    def pipe_taos(self, command, show=True, checkRun=False):
        taosFile = etool.taosFile()
        # Send SQL and quit on separate lines. cmd.exe echo pipelines can
        # leave the Windows interactive client waiting for more input.
        result = subprocess.run(
            [taosFile, "-c", tdCom.getClientCfgPath(), "-r"],
            input=f"{command};\nq;\n", text=True, encoding="utf-8",
            errors="replace", stdout=subprocess.PIPE, stderr=subprocess.PIPE,
            timeout=120,
        )
        if show:
            tdLog.info(result.stdout)
        if checkRun and result.returncode != 0:
            raise Exception(
                f"interactive taos failed: {result.returncode}: {result.stderr}"
            )
        return result.stdout.splitlines()
        
    def checkIsShowWhole(self):
        # insert data
        stb = "meters"
        gen = AutoGen(startTs=1700000000000)
        gen.create_db("test")
        gen.create_stable(stb, tag_cnt=120, column_cnt=2, binary_len=3, nchar_len=4)
        gen.create_child(stb, "d", cnt=1)
        gen.insert_data(110, bContinue=True)
        
        # show whole
        sqls = [
            "describe test.meters",
            "desc test.meters",
            "select ts from test.meters limit 102",
            "select ts from (select * from test.meters limit 105) limit 103",
            "select ts from (select * from test.meters limit 105)",
            "explain select * from test.meters order by ts desc"
        ]
        
        results = [
            "t119",
            "Query OK, 122 row(s) in set",
            "1700000101000",
            "1700000102000",
            "The result shows only the first 100 rows.",
            "Query OK, 6 row(s) in set",
        ]
        
        idx = 0
        for sql in sqls:
            rlist = self.pipe_taos(sql)
            self.checkListString(rlist, results[idx])
            idx += 1

    def checkFileExit(self):
        """One-shot ``taos`` must exit once its SQL has run.

        Regression for the Windows ``-f``/``-s`` hang: the CLI reached client
        cleanup only from the client DLL's atexit (DLL_PROCESS_DETACH), after
        ExitProcess had already killed its worker threads.  A thread killed while
        holding the log file write lock left it held, so cleanup blocked on it
        forever and the CI command only ended at its outer timeout.  The CLI now
        releases the client before returning from main; these runs bound the
        process lifetime so a regression fails here instead of at the job timeout.
        """
        tdLog.info("check one-shot taos -f/-s exits after execution")
        timeout = 180

        def runOneShot(args):
            started = time.monotonic()
            try:
                result = subprocess.run(
                    [etool.taosFile(), "-c", tdCom.getClientCfgPath()] + args,
                    env=tdCom._result_cli_env(),
                    stdout=subprocess.PIPE,
                    stderr=subprocess.STDOUT,
                    text=True,
                    errors="replace",
                    timeout=timeout,
                )
            except subprocess.TimeoutExpired as exc:
                elapsed = time.monotonic() - started
                output = exc.output or ""
                if isinstance(output, bytes):
                    output = output.decode("utf-8", errors="replace")
                raise AssertionError(
                    f"taos {' '.join(args)} did not exit within {timeout}s "
                    f"(ran {elapsed:.1f}s); output so far: {output[-2000:]!r}"
                ) from exc
            tdLog.info(
                f"taos {' '.join(args)}: rc={result.returncode} "
                f"elapsed={time.monotonic() - started:.2f}s"
            )
            return result

        def assertExits(args):
            result = runOneShot(args)
            assert result.returncode == 0, (
                f"taos {' '.join(args)} exited with {result.returncode}: "
                f"{result.stdout[-2000:]}"
            )
            assert "Query OK" in result.stdout, (
                f"taos {' '.join(args)} produced no query output: "
                f"{result.stdout[-2000:]}"
            )

        assertExits(["-s", "select server_version();"])

        with tempfile.TemporaryDirectory(prefix="taos-file-exit-") as tmpdir:
            sql_file = os.path.join(tmpdir, "file_exit.in")
            with open(sql_file, "w", encoding="utf-8", newline="") as sql:
                sql.write("select server_version();\n")
            assertExits(["-f", sql_file])

    # run
    def test_tool_taos_cli(self):
        """taos-CLI basic test

        1. Insert data with taosBenchmark json format
        2. Check describe show full
        3. Check basic command in different conn mode
        4. Check version and help
        5. Check command options
        6. Check data dump in/out
        7. Check conn mode priority and except cmd
        8. Check max password length
        9. Check totp code with input
        10. Check password expired tips
        11. Check token login with input/args
        12. Check one-shot -f/-s exit

        Since: v3.0.0.0

        Labels: common,ci,integration,functional

        Jira: None

        History:
            - 2025-10-23 Alex Duan Migrated from uncatalog/army/cmdline/test_taos_cli.py
            - 2025-12-25 Alex Duan Add totp code and token login check
            - 2026-06-23 checkExceptCmd: replace cloud DSN with local unreachable
              endpoint and add -T 5; avoid ~13min/blocking connect in CI
            - 2026-06-23 trivial touch for incremental CI probe (cases.task edit)
            - 2026-12-09 Alex Duan Merge one-shot -f/-s exit check (Windows CLI
              cleanup hang regression, moved from test_tool_taos_file_exit.py)

        """
        tdLog.debug(f"start to excute {__file__}")
        
        # check show whole
        self.checkIsShowWhole()
        self.checkDescribe()
        # check basic
        self.checkBasic()
        # version
        self.checkVersion()
        # help
        self.checkHelp()
        # check command
        self.checkCommand()
        # check data in/out
        self.checkDumpInOut()
        # check conn mode
        self.checkConnMode()
        # max password
        self.checkPassword()
        # totp code
        self.checkTotpCode()
        # password expired tips
        self.checkPasswordExpiredTips()
        # token login
        self.checkTokenLogin()
        # one-shot -f/-s exit
        self.checkFileExit()

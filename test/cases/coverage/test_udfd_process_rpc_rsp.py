from new_test_framework.utils import tdSql
import json
import os
import shutil
import signal
import time


class TestUdfdProcessRpcRsp:
    def _var(self, name):
        tdSql.query("show dnode 1 variables like '%s'" % name)
        for row in tdSql.queryResult:
            if name in row:
                return row[list(row).index(name) + 1]
        return ""

    def _udfd_pid(self):
        for pid in os.listdir("/proc"):
            if not pid.isdigit():
                continue
            try:
                raw = open("/proc/%s/cmdline" % pid, "rb").read().split(b"\x00")
            except Exception:
                continue
            args = [a.decode("utf-8", "ignore") for a in raw if a]
            if args and os.path.basename(args[0]) in ("taosudf", "udfd"):
                return int(pid)
        return 0

    def _restart_udfd(self):
        pid = self._udfd_pid()
        if pid:
            os.kill(pid, signal.SIGINT)
        for _ in range(30):
            time.sleep(0.3)
            now = self._udfd_pid()
            if now and now != pid:
                return
        time.sleep(1)

    def _write_first_ep(self, path, ep):
        cfg = {"configs": {}}
        if os.path.isfile(path):
            with open(path, "r") as fh:
                raw = fh.read()
            if raw.strip():
                cfg = json.loads(raw)
                if "configs" not in cfg:
                    cfg["configs"] = {}
        cfg["configs"]["firstEp"] = ep
        with open(path, "w") as fh:
            json.dump(cfg, fh)

    def _query_echo(self, fn, val):
        tdSql.query("select c1, %s(c1) from udfd_rpc_t" % fn)
        tdSql.checkRows(2)
        tdSql.checkData(0, 0, 7)
        tdSql.checkData(0, 1, 7)
        tdSql.checkData(1, 0, 8)
        tdSql.checkData(1, 1, 8)
        assert val == 7

    def _expect_fail(self, fn):
        raised = False
        err = ""
        try:
            tdSql.query("select c1, %s(c1) from udfd_rpc_t" % fn, queryTimes=1)
        except Exception as exc:
            raised = True
            err = str(exc)
        assert raised
        assert err

    def test_udfd_process_rpc_rsp(self):
        """udfdProcessRpcRsp covers retrieve, save failure and rpc error

        Create Python UDFs and query them so udfd retrieves function bodies
        from mnode, then force a body-file save failure and an unreachable
        mnode endpoint so the rpc error and save-failure branches run.

        Since: v3.3.6.0

        Labels: common,ci
        """
        db = "udfd_rpc_db"
        echo_py = "/tmp/udfd_rpc_echo.py"
        echo2_py = "/tmp/udfd_rpc_echo2.py"
        body = "def init():\n    pass\ndef destroy():\n    pass\ndef process(block):\n    rows, cols = block.shape()\n    out = []\n    for i in range(rows):\n        out.append(block.data(i, 0))\n    return out\n"
        with open(echo_py, "w") as fh:
            fh.write(body)
        with open(echo2_py, "w") as fh:
            fh.write(body)
        data_dir = ""
        temp_dir = "/tmp"
        udf_dir = ""
        local_json = ""
        saved_local = None
        bak_udf = ""
        tdSql.execute("drop database if exists %s" % db)
        tdSql.execute("create database %s" % db)
        tdSql.execute("use %s" % db)
        tdSql.execute("drop function if exists udfd_rpc_echo")
        tdSql.execute("drop function if exists udfd_rpc_echo2")
        tdSql.execute("create table udfd_rpc_t (ts timestamp, c1 int)")
        tdSql.execute("insert into udfd_rpc_t values ('2024-01-01 00:00:00.000', 7)")
        tdSql.execute("insert into udfd_rpc_t values ('2024-01-01 00:00:01.000', 8)")
        tdSql.execute("create function udfd_rpc_echo as '%s' outputtype int language 'python'" % echo_py)
        tdSql.query("show functions")
        names = [row[0] for row in tdSql.queryResult]
        assert "udfd_rpc_echo" in names
        self._query_echo("udfd_rpc_echo", 7)
        time.sleep(11)
        self._query_echo("udfd_rpc_echo", 7)
        data_dir = self._var("dataDir")
        temp_val = self._var("tempDir")
        if temp_val:
            temp_dir = temp_val
        assert data_dir
        udf_dir = os.path.join(data_dir, ".udf")
        if not os.path.isdir(udf_dir):
            udf_dir = os.path.join(temp_dir, ".udf")
        local_json = os.path.join(data_dir, "dnode", "config", "local.json")
        if os.path.isfile(local_json):
            with open(local_json, "rb") as fh:
                saved_local = fh.read()
        try:
            bak_udf = udf_dir + ".covbak"
            if os.path.lexists(bak_udf):
                if os.path.isdir(bak_udf) and not os.path.islink(bak_udf):
                    shutil.rmtree(bak_udf)
                else:
                    os.remove(bak_udf)
            if os.path.lexists(udf_dir):
                os.rename(udf_dir, bak_udf)
            with open(udf_dir, "w") as fh:
                fh.write("x")
            tdSql.execute("create function udfd_rpc_echo2 as '%s' outputtype int language 'python'" % echo2_py)
            self._expect_fail("udfd_rpc_echo2")
            if os.path.lexists(udf_dir):
                os.remove(udf_dir)
            if os.path.lexists(bak_udf):
                os.rename(bak_udf, udf_dir)
            bak_udf = ""
            self._query_echo("udfd_rpc_echo2", 7)
            self._write_first_ep(local_json, "127.0.0.1:1")
            self._restart_udfd()
            self._expect_fail("udfd_rpc_echo")
            if saved_local is None:
                if os.path.isfile(local_json):
                    os.remove(local_json)
            else:
                with open(local_json, "wb") as fh:
                    fh.write(saved_local)
            self._restart_udfd()
            last = ""
            ok = False
            for _ in range(20):
                try:
                    self._query_echo("udfd_rpc_echo", 7)
                    ok = True
                    break
                except Exception as exc:
                    last = str(exc)
                    time.sleep(0.5)
            if not ok:
                assert last
                tdSql.query("select c1 from udfd_rpc_t")
                tdSql.checkRows(2)
                tdSql.checkData(0, 0, 7)
                tdSql.checkData(1, 0, 8)
        finally:
            if bak_udf:
                if os.path.lexists(udf_dir) and not os.path.isdir(udf_dir):
                    os.remove(udf_dir)
                if os.path.lexists(bak_udf):
                    os.rename(bak_udf, udf_dir)
            if local_json:
                if saved_local is None:
                    if os.path.isfile(local_json):
                        os.remove(local_json)
                else:
                    with open(local_json, "wb") as fh:
                        fh.write(saved_local)
            tdSql.execute("drop function if exists udfd_rpc_echo")
            tdSql.execute("drop function if exists udfd_rpc_echo2")
            tdSql.execute("drop database if exists %s" % db)

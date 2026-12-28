from new_test_framework.utils import tdSql
import os
import signal
import time


class TestUdfdMain:
    def _pids(self, comm):
        found = []
        for name in os.listdir("/proc"):
            if not name.isdigit():
                continue
            try:
                with open("/proc/%s/comm" % name) as fp:
                    if fp.read().strip() == comm:
                        found.append(int(name))
            except Exception:
                pass
        return found

    def _kill_udfd(self):
        for pid in self._pids("taosudf"):
            try:
                os.kill(pid, signal.SIGKILL)
            except Exception:
                pass
        time.sleep(0.4)

    def _wait_udfd(self, timeout=20):
        deadline = time.time() + timeout
        while time.time() < deadline:
            if self._pids("taosudf"):
                return True
            time.sleep(0.2)
        return False

    def _dnode_var(self, key):
        tdSql.query(
            "select value from information_schema.ins_dnode_variables where name='%s'" % key
        )
        if tdSql.getRows() >= 1 and tdSql.getData(0, 0) is not None:
            return str(tdSql.getData(0, 0))
        return ""

    def _cfg_file(self):
        for pid in self._pids("taosd"):
            try:
                with open("/proc/%s/cmdline" % pid, "rb") as fp:
                    parts = [p.decode("utf-8", "ignore") for p in fp.read().split(b"\x00") if p]
                if "-c" in parts:
                    idx = parts.index("-c")
                    if idx + 1 < len(parts):
                        path = os.path.join(parts[idx + 1], "taos.cfg")
                        if os.path.exists(path):
                            return path
            except Exception:
                pass
        for path in ("/etc/taos/taos.cfg",):
            if os.path.exists(path):
                return path
        return ""

    def _wait_udf_rows(self):
        deadline = time.time() + 25
        while time.time() < deadline:
            try:
                tdSql.query("select udfd_main_plus(v) from t_udf", queryTimes=1, exit=False)
                if tdSql.getRows() == 3 and tdSql.getData(0, 0) == 4:
                    return True
            except Exception:
                pass
            time.sleep(0.4)
        return False

    def test_udfd_main(self):
        """Restart udfd so main runs through catalog setup and init failures.

        Create a scalar Python UDF, restart taosudf, then make the log path,
        config file, data-dir config, UDF directory, listen pipe, and fqdn
        unusable so udfd main takes the init error branches. Restore the
        deployment and check the UDF rows again.

        Since: v3.3.6.0

        Labels: common,ci
        """
        db = "udfd_main_db"
        tdSql.execute("drop database if exists %s" % db)
        tdSql.execute("create database %s" % db)
        tdSql.execute("use %s" % db)
        tdSql.execute("create table t_udf (ts timestamp, v int, w int)")
        tdSql.execute(
            "insert into t_udf values ('2024-01-01 00:00:00.000', 3, 5)"
            " ('2024-01-01 00:00:01.000', 7, 9)"
            " ('2024-01-01 00:00:02.000', 11, 1)"
        )
        tdSql.query("select v, w from t_udf")
        tdSql.checkRows(3)
        assert tdSql.getData(0, 0) == 3
        assert tdSql.getData(2, 1) == 1

        udf_path = "/tmp/udfd_main_plus.py"
        with open(udf_path, "w") as fp:
            fp.write(
                "def init():\n"
                "    pass\n"
                "\n"
                "def destroy():\n"
                "    pass\n"
                "\n"
                "def process(block):\n"
                "    rows, cols = block.shape()\n"
                "    results = []\n"
                "    for i in range(rows):\n"
                "        results.append(block.data(i, 0) + 1)\n"
                "    return results\n"
            )
        tdSql.execute("drop function if exists udfd_main_plus")
        tdSql.execute(
            "create function udfd_main_plus as '%s' outputtype int language 'Python'"
            % udf_path
        )
        tdSql.query("select udfd_main_plus(v) from t_udf")
        tdSql.checkRows(3)
        assert tdSql.getData(0, 0) == 4
        assert tdSql.getData(1, 0) == 8
        assert tdSql.getData(2, 0) == 12

        data_dir = self._dnode_var("dataDir")
        log_dir = self._dnode_var("logDir")
        temp_dir = self._dnode_var("tempDir")
        cfg_file = self._cfg_file()

        self._kill_udfd()
        assert self._wait_udfd()
        assert self._wait_udf_rows()

        if log_dir:
            log_bak = log_dir + ".udfd_main_bak"
            try:
                if os.path.exists(log_bak):
                    if os.path.isdir(log_bak):
                        os.rename(log_bak, log_dir)
                    else:
                        os.remove(log_bak)
                if os.path.isdir(log_dir):
                    os.rename(log_dir, log_bak)
                    with open(log_dir, "w") as fp:
                        fp.write("udfd-main-log")
                    self._kill_udfd()
                    time.sleep(1.2)
            finally:
                if os.path.isfile(log_dir):
                    os.remove(log_dir)
                if os.path.isdir(log_bak) and not os.path.exists(log_dir):
                    os.rename(log_bak, log_dir)
            self._wait_udfd()
            assert self._wait_udf_rows()

        if cfg_file:
            cfg_bak = cfg_file + ".udfd_main_bak"
            try:
                if os.path.isfile(cfg_file):
                    os.rename(cfg_file, cfg_bak)
                    os.mkdir(cfg_file)
                    self._kill_udfd()
                    time.sleep(1.5)
            finally:
                if os.path.isdir(cfg_file):
                    os.rmdir(cfg_file)
                if os.path.isfile(cfg_bak) and not os.path.exists(cfg_file):
                    os.rename(cfg_bak, cfg_file)
            self._wait_udfd()
            assert self._wait_udf_rows()

        if data_dir:
            cfg_dir = os.path.join(data_dir, "dnode", "config")
            local_json = os.path.join(cfg_dir, "local.json")
            local_bak = local_json + ".udfd_main_bak"
            try:
                os.makedirs(cfg_dir, exist_ok=True)
                if os.path.isfile(local_json):
                    os.rename(local_json, local_bak)
                with open(local_json, "w") as fp:
                    fp.write("{invalid")
                self._kill_udfd()
                time.sleep(1.5)
            finally:
                if os.path.isfile(local_json):
                    os.remove(local_json)
                if os.path.isfile(local_bak):
                    os.rename(local_bak, local_json)
            self._wait_udfd()
            assert self._wait_udf_rows()

        if cfg_file and os.path.isfile(cfg_file):
            with open(cfg_file, "r") as fp:
                cfg_text = fp.read()
            try:
                with open(cfg_file, "a") as fp:
                    fp.write("\nfqdn no-such-host.invalid\n")
                self._kill_udfd()
                time.sleep(1.5)
            finally:
                with open(cfg_file, "w") as fp:
                    fp.write(cfg_text)
            self._wait_udfd()
            assert self._wait_udf_rows()

        if data_dir:
            udf_dir = os.path.join(data_dir, ".udf")
            udf_bak = udf_dir + ".udfd_main_bak"
            temp_udf = os.path.join(temp_dir, ".udf") if temp_dir else ""
            temp_bak = temp_udf + ".udfd_main_bak" if temp_udf else ""
            try:
                if os.path.isdir(udf_dir):
                    os.rename(udf_dir, udf_bak)
                with open(udf_dir, "w") as fp:
                    fp.write("udfd-main-udf")
                if temp_udf:
                    if os.path.isdir(temp_udf):
                        os.rename(temp_udf, temp_bak)
                    if not os.path.exists(temp_udf):
                        with open(temp_udf, "w") as fp:
                            fp.write("udfd-main-udf")
                self._kill_udfd()
                time.sleep(1.5)
            finally:
                if os.path.isfile(udf_dir):
                    os.remove(udf_dir)
                if os.path.isdir(udf_bak) and not os.path.exists(udf_dir):
                    os.rename(udf_bak, udf_dir)
                if temp_udf:
                    if os.path.isfile(temp_udf):
                        os.remove(temp_udf)
                    if temp_bak and os.path.isdir(temp_bak) and not os.path.exists(temp_udf):
                        os.rename(temp_bak, temp_udf)
            self._wait_udfd()
            assert self._wait_udf_rows()

            pipe_path = os.path.join(data_dir, ".taosudf.sock.1")
            try:
                self._kill_udfd()
                if os.path.exists(pipe_path):
                    try:
                        os.remove(pipe_path)
                    except Exception:
                        pass
                os.mkdir(pipe_path)
                time.sleep(1.5)
            finally:
                if os.path.isdir(pipe_path):
                    os.rmdir(pipe_path)
            self._wait_udfd()
            assert self._wait_udf_rows()

        tdSql.query("select udfd_main_plus(v) from t_udf")
        tdSql.checkRows(3)
        assert tdSql.getData(0, 0) == 4
        assert tdSql.getData(1, 0) == 8
        assert tdSql.getData(2, 0) == 12
        tdSql.query("select v, udfd_main_plus(v), w from t_udf")
        tdSql.checkRows(3)
        assert tdSql.getData(0, 1) == 4
        assert tdSql.getData(2, 2) == 1
        tdSql.execute("drop function udfd_main_plus")
        tdSql.execute("drop database if exists %s" % db)

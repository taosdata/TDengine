import json
import threading
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

from new_test_framework.utils import tdSql


class TestEstResultRowsImputation:
    def _start_mock_anode(self):
        list_resp = {
            "protocol": 1.0,
            "version": 0.1,
            "details": [
                {
                    "type": "imputation",
                    "algo": [
                        {
                            "builtins": True,
                            "desc": "moment",
                            "name": "moment",
                            "params": {},
                            "status": "READY",
                        }
                    ],
                }
            ],
        }
        status_resp = {"protocol": 1.0, "status": "ready"}
        imput_resp = {
            "rows": 10,
            "ts": [1704067200000 + i for i in range(10)],
            "target": [1.5 for _ in range(10)],
            "mask": [0 for _ in range(10)],
        }

        class Handler(BaseHTTPRequestHandler):
            def log_message(self, *_args):
                pass

            def _reply(self, data):
                body = json.dumps(data).encode()
                self.send_response(200)
                self.send_header("Content-Type", "application/json")
                self.send_header("Content-Length", str(len(body)))
                self.end_headers()
                self.wfile.write(body)

            def do_GET(self):
                if self.path.endswith("/status"):
                    self._reply(status_resp)
                else:
                    self._reply(list_resp)

            def do_POST(self):
                length = int(self.headers.get("Content-Length", "0"))
                if length > 0:
                    self.rfile.read(length)
                self._reply(imput_resp)

        server = ThreadingHTTPServer(("127.0.0.1", 0), Handler)
        threading.Thread(target=server.serve_forever, daemon=True).start()
        return server

    def _prepare(self, db, precision):
        tdSql.execute("drop database if exists %s" % db)
        tdSql.execute("create database %s precision '%s'" % (db, precision))
        tdSql.execute("create table %s.t (ts timestamp, v double)" % db)
        if precision == "ms":
            fmt = "'2024-01-01 00:00:00.%03d'"
        elif precision == "us":
            fmt = "'2024-01-01 00:00:00.%06d'"
        else:
            fmt = "'2024-01-01 00:00:00.%09d'"
        for i in range(10):
            tdSql.execute(
                "insert into %s.t values (%s, %s)" % (db, fmt % i, 1.5 + i * 0.1)
            )

    def _prepare_wide_ms(self, db):
        tdSql.execute("drop database if exists %s" % db)
        tdSql.execute("create database %s precision 'ms'" % db)
        tdSql.execute("create table %s.t (ts timestamp, v double)" % db)
        for i in range(10):
            tdSql.execute(
                "insert into %s.t values ('2024-01-01 00:00:%02d.000', %s)"
                % (db, i, 1.5 + i * 0.1)
            )

    def _ok(self, sql, min_rows):
        tdSql.query(sql)
        assert tdSql.queryRows >= min_rows
        val = float(tdSql.getData(0, 0))
        assert val == val

    def test_est_result_rows_imputation(self):
        """Estimate result rows for imputation queries

        1. Exercise the statements in this case

        Since: v3.3.6.0

        Labels: common,ci
        """
        server = self._start_mock_anode()
        url = "http://127.0.0.1:%d" % server.server_port
        try:
            tdSql.query("show anodes")
            for row in tdSql.queryResult:
                tdSql.execute("drop anode %s" % row[0])
            tdSql.execute("create anode '%s'" % url)

            self._prepare("db_imp_ms", "ms")
            for freq in ("h", "m", "s", "ms", "us", "ns"):
                self._ok(
                    "select imputation(v, 'algo=moment, freq=%s, wncheck=0') from db_imp_ms.t"
                    % freq,
                    1,
                )
            self._prepare_wide_ms("db_imp_ms")
            tdSql.error(
                "select imputation(v, 'algo=moment, freq=ms, wncheck=0') from db_imp_ms.t"
            )

            self._prepare("db_imp_us", "us")
            for freq in ("h", "m", "s", "us", "ns"):
                self._ok(
                    "select imputation(v, 'algo=moment, freq=%s, wncheck=0') from db_imp_us.t"
                    % freq,
                    1,
                )
            tdSql.error(
                "select imputation(v, 'algo=moment, freq=ms, wncheck=0') from db_imp_us.t"
            )

            self._prepare("db_imp_ns", "ns")
            for freq in ("h", "m", "s", "us", "ns"):
                self._ok(
                    "select imputation(v, 'algo=moment, freq=%s, wncheck=0') from db_imp_ns.t"
                    % freq,
                    1,
                )
            tdSql.error(
                "select imputation(v, 'algo=moment, freq=ms, wncheck=0') from db_imp_ns.t"
            )

            tdSql.execute("drop database if exists db_imp_ms")
            tdSql.execute("drop database if exists db_imp_us")
            tdSql.execute("drop database if exists db_imp_ns")
            tdSql.query("show anodes")
            for row in tdSql.queryResult:
                tdSql.execute("drop anode %s" % row[0])
        finally:
            server.shutdown()

from new_test_framework.utils import tdSql
import json
import subprocess

class TestBenchInterlaceFillback:
    def test_use_now_start_fillback(self):
        """Benchmark interlaced insert with fillback start time

        1. Exercise the statements in this case

        Since: v3.3.6.0

        Labels: common,ci
        """
        cfg = {
            "filetype": "insert",
            "cfgdir": "/etc/taos",
            "host": "127.0.0.1",
            "port": 6030,
            "user": "root",
            "password": "taosdata",
            "confirm_parameter_prompt": "no",
            "thread_count": 1,
            "num_of_records_per_req": 5,
            "databases": [
                {
                    "dbinfo": {
                        "name": "bench_fb",
                        "drop": "yes",
                        "precision": "ms"
                    },
                    "super_tables": [
                        {
                            "name": "stb_fb",
                            "child_table_exists": "no",
                            "childtable_count": 1,
                            "childtable_prefix": "dfb",
                            "auto_create_table": "yes",
                            "insert_mode": "taosc",
                            "interlace_rows": 1,
                            "insert_rows": 5,
                            "timestamp_step": 1000,
                            "start_timestamp": "2020-01-01 00:00:00.000",
                            "use_now": True,
                            "start_fillback_time": "2020-01-01 00:00:00.000",
                            "columns": [{"type": "INT", "name": "c0"}],
                            "tags": [{"type": "INT", "name": "t0"}]
                        }
                    ]
                }
            ]
        }
        path = "/tmp/bench_interlace_usefillback.json"
        with open(path, "w") as f:
            json.dump(cfg, f)
        proc = subprocess.run(["taosBenchmark", "-f", path], capture_output=True, text=True)
        assert proc.returncode == 0, proc.stdout + proc.stderr
        tdSql.query("select * from bench_fb.stb_fb")
        tdSql.checkRows(5)

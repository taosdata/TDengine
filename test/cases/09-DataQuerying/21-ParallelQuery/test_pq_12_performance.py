# Copyright (c) 2019 TAOS Data, Inc. <jhtao@taosdata.com>
#
# SPDX-License-Identifier: AGPL-3.0-or-later
#
# This program is free software: you can redistribute it and/or modify it
# under the terms of the GNU Affero General Public License, version 3 or
# later ("AGPL"), as published by the Free Software Foundation.
#
# You should have received a copy of the GNU Affero General Public License
# along with this program. If not, see <http://www.gnu.org/licenses/>.

"""Performance harness integration (not part of CI).

The TS §8.1-§8.8 performance suite is under ``perf/``:
``fqbench.c`` (wall time + rows + checksum), ``fqwrite.c`` / ``prepare_data.py``
+ ``data/schema.sql`` / ``data/verify.sql`` (data preparation),
``ts_cases.py`` (all 82 serial/auto SQL + manual PARA_CONTROL cases and TS
baselines), ``cfg_serial`` / ``cfg_auto`` / ``cfg_manual`` / ``cfg_server`` and
``run_perf.py`` (S/A/H matrix runner, default A,H).

Local smoke run:

    PQ_PERF=1 pytest -s -v cases/09-DataQuerying/21-ParallelQuery/test_pq_12_performance.py

Full TS matrix (requires the fq_sub/fq_super2 data sets):

    PQ_PERF=1 PQ_PERF_FULL=1 pytest -s -v .../test_pq_12_performance.py
"""

import os
import shutil
import subprocess
import sys

import pytest

import parallel_query_common as pq
from new_test_framework.utils import tdLog, tdSql

PERF_DIR = os.path.join(os.path.dirname(os.path.abspath(__file__)), "perf")
if PERF_DIR not in sys.path:
    sys.path.insert(0, PERF_DIR)

pytestmark = pytest.mark.skipif(
    os.getenv("PQ_PERF") != "1",
    reason="performance suite runs only with PQ_PERF=1",
)


class TestPq12Performance:
    @classmethod
    def setup_class(cls):
        pq.ensure_tmp()
        pq.setup_native()
        cls.build_dir = os.getenv("PQ_BUILD_DIR", "")
        if not cls.build_dir:
            # Infer from LD_LIBRARY_PATH (the pytest harness exports
            # <build>/build/lib) and fall back to the libtaos directory.
            for entry in os.getenv("LD_LIBRARY_PATH", "").split(":"):
                if entry.endswith("/lib") and os.path.exists(os.path.join(entry, "libtaos.so")):
                    cls.build_dir = os.path.dirname(entry)
                    break
        if not cls.build_dir:
            pytest.skip("PQ_BUILD_DIR could not be inferred; set it explicitly")

    @classmethod
    def teardown_class(cls):
        tdSql.execute(f"DROP DATABASE IF EXISTS {pq.NATIVE_DB}", queryTimes=1)

    def test_perf_smoke_three_modes(self):
        """Smoke the performance harness in three modes.

        Run a short serial, parallel and auto pass over the consolidated harness
        without treating the timings as a gate.

        Since: v3.5.0.0
        """
        import run_perf

        bench = run_perf.build_bench(self.build_dir, pq.TMP_DIR)
        cfg = os.path.join(PERF_DIR, "cfg_serial")
        libdir = os.path.join(self.build_dir, "lib")
        table = pq.NATIVE_TABLES["super"]
        sql = (
            f"SELECT COUNT(*), SUM(CAST(c2*1000 AS BIGINT)), MAX(id) FROM {table} "
            "WHERE ts >= 1735689600000 AND ts < 1735709600000"
        )
        hinted = pq.make_hint(
            sql, "aggregate(all, 8, table, range)", dim="table",
        )
        serial = run_perf.run_one(bench, cfg, sql, "S", False, 120, libdir)
        auto = run_perf.run_one(bench, cfg, sql, "A", True, 120, libdir)
        manual = run_perf.run_one(bench, cfg, hinted, "H", False, 120, libdir)
        for name, result in (("S", serial), ("A", auto), ("H", manual)):
            assert result["status"] == "ok", f"{name}: {result}"
        signatures = {(r["rows"], r["checksum"]) for r in (serial, auto, manual)}
        assert len(signatures) == 1, f"rows/checksum differ across modes: {signatures}"
        tdLog.info("perf smoke: S=%ss A=%ss H=%ss rows/checksum=%s",
                   serial["secs"], auto["secs"], manual["secs"], signatures)

    @pytest.mark.skipif(
        os.getenv("PQ_PERF_FULL") != "1",
        reason="full matrix requires the 1B-row fq_sub/fq_super2 data sets and PQ_PERF_FULL=1",
    )
    def test_perf_full_matrix(self):
        """Run the full performance matrix.

        Exercise every statement set of the performance harness; this case is not
        part of CI.

        Since: v3.5.0.0
        """
        import run_perf

        out_dir = os.path.join(pq.TMP_DIR, "perf")
        os.makedirs(out_dir, exist_ok=True)
        cmd = [
            sys.executable, os.path.join(PERF_DIR, "run_perf.py"),
            "--build-dir", self.build_dir,
            "--modes", os.getenv("PQ_PERF_MODES", "A,H"),
            "--runs", os.getenv("PQ_PERF_RUNS", "1"),
            "--out-dir", out_dir,
        ]
        proc = subprocess.run(cmd, text=True)
        assert proc.returncode == 0, "performance matrix checksum parity failed"

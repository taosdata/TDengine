# Copyright (c) 2019 TAOS Data, Inc. <jhtao@taosdata.com>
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

import os
import tempfile
import subprocess

from new_test_framework.utils import (
    tdLog,
    tdSql,
    tdStream,
    tdCom,
    tdDnodes,
    StreamCheckItem,
)


class TestStreamVtableScanPrune:
    """Stream scan-column pruning on virtual super tables.

    A stream calc/trigger plan that scans a virtual super table keeps only the
    columns the plan references (plus the primary timestamp) in the real-table
    scan instead of enumerating the whole virtual schema. The pruned column
    layout is carried in the physical plan (`prunedDataScan`) and the executor
    maps output slots back through the virtual column map.

    The switch `streamVtableScanPrune` is a CREATE STREAM-time client config
    (default 1): `taos` CLI with `streamVtableScanPrune 0` in its config dir
    creates the unpruned baseline stream, while taospy / default config creates
    the pruned stream. Both must produce identical results.

    Cases:
      1. ts-only `count(*)` over a 6-column virtual super table, pruning on
      2. Same query with pruning off (baseline), identical results
      3. Tag-filtered `count(*)` (the tag is not a real-scan column), pruning on
      4. Data-column aggregates over several columns and types, switch on
      5. Wide 32-column virtual super table, ts-only and last-column sum, on
      6. Same wide table with pruning off (baseline), identical results
    """

    precision = "ms"
    WSTART = ["2025-01-01 00:00:00", "2025-01-01 00:00:30"]

    def setup_class(cls):
        tdLog.debug(f"start to execute {__file__}")

    def test_stream_vtable_scan_prune(self):
        """Stream: virtual super table scan column pruning on/off

        Covers:
          1. count(*) over 6-column virtual super table (pruning on)
          2. count(*) with streamVtableScanPrune=0 CLI creator (baseline)
          3. Tag-filtered count(*) over virtual super table (pruning on)
          4. Multi-column aggregates across int/bigint/double columns
          5. Wide 32-column virtual super table: count(*) and last-column sum
          6. Wide 32-column virtual super table with pruning off (baseline)

        Catalog:
            - Streams:VirtualTable

        Since: v3.4.4.2

        Labels: common,ci

        Jira: 7207282102

        History:
            - 2026-12-15 Created
        """

        tdStream.dropAllStreamsAndDbs()
        tdStream.ensureSnode()

        streams = [
            self.ScanPruneCountStarOn(),
            self.ScanPruneCountStarOff(),
            self.ScanPruneTagFilterOn(),
            self.ScanDataColumnOn(),
            self.ScanWideVtableOn(),
            self.ScanWideVtableOff(),
        ]
        tdStream.checkAll(streams)

    # ------------------------------------------------------------------ #
    # shared helpers
    # ------------------------------------------------------------------ #
    @staticmethod
    def _col_defs(ncols):
        types = {1: "int", 2: "bigint", 3: "double"}
        return ", ".join(
            f"c{k} {types.get(k, 'int')}" for k in range(1, ncols + 1)
        )

    @staticmethod
    def _row_values(i, ncols):
        # c1: 1..13, c2: 10..130, c3: 0.5..6.5, c4..cN: 1..13
        vals = [str(i + 1), str((i + 1) * 10), f"{(i + 1) * 0.5}"]
        vals += [str(i + 1) for _ in range(4, ncols + 1)]
        return vals

    @staticmethod
    def _trigger_rows(triggertb):
        # state_window(cint): 1*6 -> 2*6 -> 3*1 closes 2 windows
        # (twstart 00:00:00 and 00:00:30); the cint=3 window stays open.
        first = [0, 5, 10, 15, 20, 25]
        second = [30, 35, 40, 45, 50, 55]
        rows = [
            f"insert into {triggertb} values ('2025-01-01 00:00:{s:02d}', 1);"
            for s in first
        ]
        rows += [
            f"insert into {triggertb} values ('2025-01-01 00:00:{s:02d}', 2);"
            for s in second
        ]
        rows.append(
            f"insert into {triggertb} values ('2025-01-01 01:00:00', 3);"
        )
        return rows

    @staticmethod
    def _ref_rows(reftb, ncols):
        rows = []
        for i in range(13):
            ts = f"'2025-01-01 00:00:{i * 5:02d}'"
            vals = ", ".join([ts] + TestStreamVtableScanPrune._row_values(i, ncols))
            rows.append(f"insert into {reftb} values ({vals});")
        return rows

    @staticmethod
    def _create_schema(case):
        for db in (case.db, case.refdb1, case.refdb2):
            tdSql.execute(
                f"create database if not exists {db} "
                f"vgroups 1 buffer 8 precision '{TestStreamVtableScanPrune.precision}'"
            )
        tdSql.execute(f"use {case.db}")
        coldefs = TestStreamVtableScanPrune._col_defs(case.ncols)
        tdSql.execute(
            f"create table if not exists {case.db}.{case.trig} (cts timestamp, cint int)"
        )
        for rdb in (case.refdb1, case.refdb2):
            tdSql.execute(
                f"create table if not exists {rdb}.{case.reftb} (cts timestamp, {coldefs})"
            )
        tdSql.execute(
            f"create stable if not exists {case.db}.{case.vstb} "
            f"(cts timestamp, {coldefs}) tags (t1 int) virtual 1"
        )
        maps1 = ", ".join(
            f"c{k} from {case.refdb1}.{case.reftb}.c{k}"
            for k in range(1, case.ncols + 1)
        )
        maps2 = ", ".join(
            f"c{k} from {case.refdb2}.{case.reftb}.c{k}"
            for k in range(1, case.ncols + 1)
        )
        tdSql.execute(
            f"create vtable if not exists {case.db}.vc1 ({maps1}) "
            f"using {case.vstb} tags (1)"
        )
        tdSql.execute(
            f"create vtable if not exists {case.db}.vc2 ({maps2}) "
            f"using {case.vstb} tags (2)"
        )

    @staticmethod
    def _insert_all(case):
        sqls = TestStreamVtableScanPrune._trigger_rows(f"{case.db}.{case.trig}")
        sqls += TestStreamVtableScanPrune._ref_rows(
            f"{case.refdb1}.{case.reftb}", case.ncols)
        sqls += TestStreamVtableScanPrune._ref_rows(
            f"{case.refdb2}.{case.reftb}", case.ncols)
        tdSql.executes(sqls)

    @staticmethod
    def _check_two_windows(sql, expected):
        # expected: list of (col_index, value) checked on both closed windows.
        def func():
            if tdSql.getRows() != 2:
                return False
            for row in range(2):
                if not tdSql.compareData(row, 0, TestStreamVtableScanPrune.WSTART[row]):
                    return False
                for col, val in expected:
                    if not tdSql.compareData(row, col, val):
                        return False
            return True

        tdSql.checkResultsByFunc(sql=sql, func=func)

    @staticmethod
    def _cli_binary():
        build = tdCom.getBuildPath()
        executable = "taos.exe" if os.name == "nt" else "taos"
        return os.path.join(build, "build", "bin", executable)

    @staticmethod
    def _make_cli_cfg(extra_line):
        workdir = tempfile.mkdtemp(prefix="svprn_cli_")
        srccfg = os.path.join(tdDnodes.dnodes[0].cfgDir, "taos.cfg")
        with open(srccfg) as f:
            base = [
                ln for ln in f
                if not ln.strip().lower().startswith("streamvtabl")
            ]
        with open(os.path.join(workdir, "taos.cfg"), "w") as f:
            f.writelines(base)
            f.write(extra_line + "\n")
        return workdir

    @staticmethod
    def _run_cli(cfg_dir, statements):
        # taos -f runs line by line, so each statement must be on ONE line.
        workdir = tempfile.mkdtemp(prefix="svprn_sql_")
        fpath = os.path.join(workdir, "q.sql")
        with open(fpath, "w") as f:
            for sql in statements:
                f.write(" ".join(sql.split()) + ";\n")
        proc = subprocess.run(
            [TestStreamVtableScanPrune._cli_binary(), "-c", cfg_dir, "-f", fpath],
            capture_output=True,
            timeout=60,
        )
        out = proc.stdout.decode("utf-8", "replace")
        err = proc.stderr.decode("utf-8", "replace")
        if proc.returncode != 0 or "DB error" in out:
            tdLog.exit(
                f"taos CLI failed rc={proc.returncode} stmts={statements} "
                f"stdout={out} stderr={err}"
            )
        return out

    # ================================================================== #
    # case 1: ts-only count(*) over 6-column vstable with pruning on
    # ================================================================== #
    class ScanPruneCountStarOn(StreamCheckItem):
        """count(*) over a virtual super table created by the default client."""

        def __init__(self):
            self.db = "svprn0"
            self.refdb1 = "svprn0_ref1"
            self.refdb2 = "svprn0_ref2"
            self.trig = "trig0"
            self.reftb = "reftb"
            self.vstb = "vstb0"
            self.ncols = 6

        def create(self):
            TestStreamVtableScanPrune._create_schema(self)
            tdSql.execute(
                f"create stream s_prn0_cnt_on state_window(cint) "
                f"from {self.trig} into res_cnt_on "
                f"as select _twstart wstart, count(*) cnt from {self.vstb};"
            )

        def insert1(self):
            TestStreamVtableScanPrune._insert_all(self)

        def check1(self):
            TestStreamVtableScanPrune._check_two_windows(
                f"select * from {self.db}.res_cnt_on order by wstart",
                [(1, 26)],
            )

    # ================================================================== #
    # case 2: same query created with streamVtableScanPrune=0
    # ================================================================== #
    class ScanPruneCountStarOff(StreamCheckItem):
        """count(*) over a virtual super table created with pruning disabled."""

        def __init__(self):
            self.db = "svprn1"
            self.refdb1 = "svprn1_ref1"
            self.refdb2 = "svprn1_ref2"
            self.trig = "trig1"
            self.reftb = "reftb"
            self.vstb = "vstb1"
            self.ncols = 6

        def create(self):
            TestStreamVtableScanPrune._create_schema(self)
            cfg = TestStreamVtableScanPrune._make_cli_cfg(
                "streamVtableScanPrune 0")
            TestStreamVtableScanPrune._run_cli(
                cfg,
                [
                    f"use {self.db}",
                    f"create stream s_prn1_cnt_off state_window(cint) "
                    f"from {self.trig} into res_cnt_off "
                    f"as select _twstart wstart, count(*) cnt from {self.vstb}",
                ],
            )

        def insert1(self):
            TestStreamVtableScanPrune._insert_all(self)

        def check1(self):
            TestStreamVtableScanPrune._check_two_windows(
                f"select * from {self.db}.res_cnt_off order by wstart",
                [(1, 26)],
            )

    # ================================================================== #
    # case 3: tag-filtered ts-only count(*) with pruning on
    # ================================================================== #
    class ScanPruneTagFilterOn(StreamCheckItem):
        """Tag-filtered count(*): the tag column stays outside the real scan."""

        def __init__(self):
            self.db = "svprn5"
            self.refdb1 = "svprn5_ref1"
            self.refdb2 = "svprn5_ref2"
            self.trig = "trig5"
            self.reftb = "reftb"
            self.vstb = "vstb5"
            self.ncols = 6

        def create(self):
            TestStreamVtableScanPrune._create_schema(self)
            tdSql.execute(
                f"create stream s_prn5_cnt_tag_on state_window(cint) "
                f"from {self.trig} into res_cnt_tag_on "
                f"as select _twstart wstart, count(*) cnt from {self.vstb} "
                f"where t1 = 1;"
            )

        def insert1(self):
            TestStreamVtableScanPrune._insert_all(self)

        def check1(self):
            # only vc1 (tag t1=1) has 13 rows per window
            TestStreamVtableScanPrune._check_two_windows(
                f"select * from {self.db}.res_cnt_tag_on order by wstart",
                [(1, 13)],
            )

    # ================================================================== #
    # case 4: multi-column aggregates across types, switch on
    # ================================================================== #
    class ScanDataColumnOn(StreamCheckItem):
        """Aggregates over referenced columns with different types and slot map."""

        def __init__(self):
            self.db = "svprn2"
            self.refdb1 = "svprn2_ref1"
            self.refdb2 = "svprn2_ref2"
            self.trig = "trig2"
            self.reftb = "reftb"
            self.vstb = "vstb2"
            self.ncols = 6

        def create(self):
            TestStreamVtableScanPrune._create_schema(self)
            tdSql.execute(
                f"create stream s_prn2_data_on state_window(cint) "
                f"from {self.trig} into res_data_on "
                f"as select _twstart wstart, count(*) cnt_all, count(c2) cnt_c2, "
                f"sum(c1) sum_c1, sum(c2) sum_c2, sum(c3) sum_c3, sum(c6) sum_c6 "
                f"from {self.vstb};"
            )

        def insert1(self):
            TestStreamVtableScanPrune._insert_all(self)

        def check1(self):
            # 2 vtable children x 13 rows: sum(c1)=182, sum(c2)=1820,
            # sum(c3)=91.0 (0.5..6.5 x2), sum(c6)=182.
            TestStreamVtableScanPrune._check_two_windows(
                f"select * from {self.db}.res_data_on order by wstart",
                [
                    (1, 26),
                    (2, 26),
                    (3, 182),
                    (4, 1820),
                    (5, 91.0),
                    (6, 182),
                ],
            )

    # ================================================================== #
    # case 5: wide 32-column vstable, pruning on
    # ================================================================== #
    class ScanWideVtableOn(StreamCheckItem):
        """Wide vtable: ts-only count(*) and last-column sum with pruning on."""

        def __init__(self):
            self.db = "svprn3"
            self.refdb1 = "svprn3_ref1"
            self.refdb2 = "svprn3_ref2"
            self.trig = "trig3"
            self.reftb = "reftb"
            self.vstb = "vstb3"
            self.ncols = 32

        def create(self):
            TestStreamVtableScanPrune._create_schema(self)
            tdSql.execute(
                f"create stream s_prn3_wide_cnt_on state_window(cint) "
                f"from {self.trig} into res_wide_cnt_on "
                f"as select _twstart wstart, count(*) cnt from {self.vstb};"
            )
            tdSql.execute(
                f"create stream s_prn3_wide_last_on state_window(cint) "
                f"from {self.trig} into res_wide_last_on "
                f"as select _twstart wstart, sum(c32) s32 from {self.vstb};"
            )

        def insert1(self):
            TestStreamVtableScanPrune._insert_all(self)

        def check1(self):
            TestStreamVtableScanPrune._check_two_windows(
                f"select * from {self.db}.res_wide_cnt_on order by wstart",
                [(1, 26)],
            )
            TestStreamVtableScanPrune._check_two_windows(
                f"select * from {self.db}.res_wide_last_on order by wstart",
                [(1, 182)],
            )

    # ================================================================== #
    # case 6: wide 32-column vstable, pruning off baseline
    # ================================================================== #
    class ScanWideVtableOff(StreamCheckItem):
        """Wide vtable: same streams created with streamVtableScanPrune=0."""

        def __init__(self):
            self.db = "svprn4"
            self.refdb1 = "svprn4_ref1"
            self.refdb2 = "svprn4_ref2"
            self.trig = "trig4"
            self.reftb = "reftb"
            self.vstb = "vstb4"
            self.ncols = 32

        def create(self):
            TestStreamVtableScanPrune._create_schema(self)
            cfg = TestStreamVtableScanPrune._make_cli_cfg(
                "streamVtableScanPrune 0")
            TestStreamVtableScanPrune._run_cli(
                cfg,
                [
                    f"use {self.db}",
                    f"create stream s_prn4_wide_cnt_off state_window(cint) "
                    f"from {self.trig} into res_wide_cnt_off "
                    f"as select _twstart wstart, count(*) cnt from {self.vstb}",
                    f"create stream s_prn4_wide_last_off state_window(cint) "
                    f"from {self.trig} into res_wide_last_off "
                    f"as select _twstart wstart, sum(c32) s32 from {self.vstb}",
                ],
            )

        def insert1(self):
            TestStreamVtableScanPrune._insert_all(self)

        def check1(self):
            TestStreamVtableScanPrune._check_two_windows(
                f"select * from {self.db}.res_wide_cnt_off order by wstart",
                [(1, 26)],
            )
            TestStreamVtableScanPrune._check_two_windows(
                f"select * from {self.db}.res_wide_last_off order by wstart",
                [(1, 182)],
            )

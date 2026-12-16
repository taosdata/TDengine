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

import re
import time
from pathlib import Path

from new_test_framework.utils import tdLog, tdSql, tdStream, tdDnodes, sc
from new_test_framework.utils.log_reader import LogReader


class TestStreamVtableResolveShare:
    """Stream vnode-level sharing of resolved virtual-table payloads.

    Every stream reader over a virtual super table sends a vtable-info request
    to the vnode and keeps a resolved payload (column map, tag map, ref list).
    With `streamVtResolveShare` (default 1) identical requests are interned in
    the vnode registry and shared between readers keyed by
    (vgId, suid, vtableGeneration, request fingerprint, uid), so multiple
    streams on the same vstable do not each hold a private copy.

    The server-side switch is dynamic (`alter all dnodes`). The test runs
    independent phases with the switch held at one value from stream creation
    through data writes, runtime recheck and result verification:

      1. ON phase: create calc/tag-filter/ROWP/wide streams, write data and
         verify results while sharing stays on; the taosd log must show
         `vt_resolve_share` hits.
      2. Dynamic OFF after data: turn sharing off while the ON streams already
         hold results, write another batch to the ON streams and verify the new
         results while off; the registry must not log new share activity.
      3. OFF-from-start phase: create a fresh set of streams with sharing off,
         write data and verify results with sharing still off; the taosd log
         must not show any `vt_resolve_share` activity for this phase.
    """

    precision = "ms"
    WSTART = ["2025-01-01 00:00:00", "2025-01-01 00:00:30"]

    def setup_class(cls):
        tdLog.debug(f"start to execute {__file__}")

    def test_stream_vtable_resolve_share(self):
        """Stream: vtable resolve payload sharing correctness on/off phases

        Covers:
          1. ON phase: calc, tag-filter isolation, customer ROWP and wide
             32-column streams created/inserted/checked with sharing on, and
             taosd logs confirm vtable resolve shares are actually hit
          2. Dynamic OFF after data present: existing ON streams accept a new
             data batch and return correct results while sharing is off, with
             no new share activity logged
          3. OFF phase from creation: fresh streams created, written and
             checked with sharing off throughout, with no share activity logged

        Catalog:
            - Streams:VirtualTable

        Since: v3.4.4.2

        Labels: common,ci

        Jira: 7207282102

        History:
            - 2026-12-15 Created
            - 2026-12-16 Split into ON/dynamic-OFF/OFF phases with runtime
              config and share-activity verification
        """

        tdStream.dropAllStreamsAndDbs()
        tdStream.ensureSnode()

        try:
            # ---------------- Phase 1: sharing ON end-to-end ---------------- #
            self._set_share(True)
            reader_on = self._log_reader()

            on_calc = self._build_calc("on")
            on_tag = self._build_tag("on")
            on_rowp = self._build_rowp("on", "rowp")
            on_wide = self._build_rowp("on", "wide")
            tdStream.checkStreamStatus()

            self._insert_calc(on_calc)
            self._insert_tag(on_tag)
            self._insert_rowp(on_rowp)
            self._insert_rowp(on_wide)
            self._check_calc(on_calc)
            self._check_tag(on_tag)
            self._check_rowp(on_rowp)
            self._check_rowp(on_wide)
            self._wait_share_log_hit(reader_on)

            # -------- Phase 2: dynamic OFF with existing ON data ----------- #
            time.sleep(3)
            self._set_share(False)
            time.sleep(3)
            reader_off = self._log_reader()

            self._insert_rowp_extra(on_rowp)
            self._check_rowp(on_rowp, total=12, true_cnt=4, vc1_true=4, vc2_true=0)
            self._assert_no_share_log(reader_off, "dynamic OFF after data")

            # ---------- Phase 3: fresh OFF streams end-to-end -------------- #
            off_calc = self._build_calc("off")
            off_tag = self._build_tag("off")
            off_rowp = self._build_rowp("off", "rowp")
            off_wide = self._build_rowp("off", "wide")
            tdStream.checkStreamStatus()

            self._insert_calc(off_calc)
            self._insert_tag(off_tag)
            self._insert_rowp(off_rowp)
            self._insert_rowp(off_wide)
            self._check_calc(off_calc)
            self._check_tag(off_tag)
            self._check_rowp(off_rowp)
            self._check_rowp(off_wide)
            self._assert_no_share_log(reader_off, "OFF-from-start phase")
        finally:
            self._set_share(True)

    # ------------------------------------------------------------------ #
    # runtime config / log verification helpers
    # ------------------------------------------------------------------ #
    @staticmethod
    def _dnode_ids():
        tdSql.query("show dnodes")
        return [row[0] for row in tdSql.queryResult]

    def _share_runtime_values(self):
        vals = {}
        for dnode in self._dnode_ids():
            tdSql.query(
                f"show dnode {dnode} variables like 'streamVtResolveShare'"
            )
            if tdSql.queryRows == 0:
                return None
            vals[dnode] = str(tdSql.queryResult[0][2]).strip().lower()
        return vals

    def _set_share(self, enabled):
        tdSql.execute(
            f"alter all dnodes 'streamVtResolveShare {1 if enabled else 0}'"
        )
        want = ("1", "true") if enabled else ("0", "false")
        deadline = time.time() + 30
        last = None
        while time.time() < deadline:
            vals = self._share_runtime_values()
            last = vals
            if vals and all(v in want for v in vals.values()):
                return
            time.sleep(0.5)
        tdLog.exit(
            f"streamVtResolveShare did not switch to {enabled}: {last}"
        )

    @staticmethod
    def _log_reader():
        dirs = [d.logDir for d in getattr(tdDnodes, "dnodes", [])
                if getattr(d, "logDir", None)]
        if not dirs:
            dirs = [sc.dnodeLogPath(1)]
        patterns = [str(Path(d) / "taosdlog.*") for d in dirs]
        return LogReader(patterns)

    @staticmethod
    def _wait_share_log_hit(reader, timeout=30):
        deadline = time.time() + timeout
        text = ""
        while time.time() < deadline:
            text += reader.read()
            hits = [
                int(x) for x in re.findall(
                    r"vt_resolve_share[^\n]*hits_incl_recheck:(\d+)", text)
            ]
            if hits and max(hits) >= 1:
                return max(hits)
            time.sleep(1)
        tdLog.exit(
            "streamVtResolveShare ON phase produced no share hits in taosd log"
        )

    @staticmethod
    def _assert_no_share_log(reader, phase):
        time.sleep(3)
        text = reader.read()
        if "vt_resolve_share" in text:
            tdLog.exit(
                f"unexpected vt_resolve_share activity during {phase}: "
                f"{text[:400]}"
            )

    # ------------------------------------------------------------------ #
    # schema / data helpers
    # ------------------------------------------------------------------ #
    @staticmethod
    def _col_defs(ncols):
        types = {1: "int", 2: "bigint", 3: "double"}
        return ", ".join(
            f"c{k} {types.get(k, 'int')}" for k in range(1, ncols + 1)
        )

    @staticmethod
    def _row_values(i, ncols, base):
        val = base + i + 1
        return [str(val), str(val * 10), f"{val * 0.5}"] + [
            str(val) for _ in range(4, ncols + 1)
        ]

    @staticmethod
    def _trigger_rows(triggertb):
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
    def _ref_rows(reftb, ncols, base):
        rows = []
        for i in range(13):
            ts = f"'2025-01-01 00:00:{i * 5:02d}'"
            vals = ", ".join(
                [ts] + TestStreamVtableResolveShare._row_values(i, ncols, base))
            rows.append(f"insert into {reftb} values ({vals});")
        return rows

    @staticmethod
    def _create_schema(case):
        for db in (case["db"], case["refdb1"], case["refdb2"]):
            tdSql.execute(
                f"create database if not exists {db} "
                f"vgroups 1 buffer 8 precision '{TestStreamVtableResolveShare.precision}'"
            )
        tdSql.execute(f"use {case['db']}")
        coldefs = TestStreamVtableResolveShare._col_defs(case["ncols"])
        if case.get("trig"):
            tdSql.execute(
                f"create table if not exists {case['db']}.{case['trig']} "
                f"(cts timestamp, cint int)"
            )
        for rdb in (case["refdb1"], case["refdb2"]):
            tdSql.execute(
                f"create table if not exists {rdb}.{case['reftb']} "
                f"(ts timestamp, {coldefs})"
            )
        tdSql.execute(
            f"create stable if not exists {case['db']}.{case['vstb']} "
            f"(ts timestamp, {coldefs}) tags (t1 int) virtual 1"
        )
        maps1 = ", ".join(
            f"c{k} from {case['refdb1']}.{case['reftb']}.c{k}"
            for k in range(1, case["ncols"] + 1)
        )
        maps2 = ", ".join(
            f"c{k} from {case['refdb2']}.{case['reftb']}.c{k}"
            for k in range(1, case["ncols"] + 1)
        )
        tdSql.execute(
            f"create vtable if not exists {case['db']}.vc1 ({maps1}) "
            f"using {case['vstb']} tags (1)"
        )
        tdSql.execute(
            f"create vtable if not exists {case['db']}.vc2 ({maps2}) "
            f"using {case['vstb']} tags (2)"
        )

    @staticmethod
    def _check_two_windows(sql, expected):
        # expected: list of (col_index, value) checked on both closed windows.
        def func():
            if tdSql.getRows() != 2:
                return False
            for row in range(2):
                if not tdSql.compareData(row, 0, TestStreamVtableResolveShare.WSTART[row]):
                    return False
                for col, val in expected:
                    if not tdSql.compareData(row, col, val):
                        return False
            return True

        tdSql.checkResultsByFunc(sql=sql, func=func)

    @staticmethod
    def _check_count(sql, expected):
        def func():
            return tdSql.getRows() == 1 and tdSql.compareData(0, 0, expected)

        tdSql.checkResultsByFunc(sql=sql, func=func)

    @staticmethod
    def _create_rowp_stream(db, vstb, stream, outdb_out, col_cond):
        tdSql.execute(
            f"create stream {stream} count_window(1) from {db}.{vstb} "
            f"partition by tbname STREAM_OPTIONS(CONFIG(timezone = 'UTC-8') | ignore_disorder) "
            f"into {outdb_out} nodelay_create_subtable "
            f"output_subtable(concat('{stream}_', tbname)) "
            f"as select _twstart as output_timestamp, {col_cond} "
            f"from %%tbname where ts >= _twstart - 60s and ts <= _twend"
        )

    # ------------------------------------------------------------------ #
    # calc case: two identical state_window streams over one vstable
    # ------------------------------------------------------------------ #
    def _build_calc(self, phase):
        db = f"svshr_{phase}_c"
        case = {
            "db": db,
            "refdb1": db + "_r1",
            "refdb2": db + "_r2",
            "trig": "trig",
            "reftb": "reftb",
            "vstb": "vstb",
            "ncols": 6,
            "results": [],
        }
        self._create_schema(case)
        for suffix in ("a", "b"):
            res = f"res_{phase}_c_{suffix}"
            case["results"].append(res)
            tdSql.execute(
                f"create stream s_shr_{phase}_c_{suffix} state_window(cint) "
                f"from {case['trig']} into {res} "
                f"as select _twstart wstart, count(*) cnt, count(c1) cc1, "
                f"sum(c1) s1, sum(c2) s2, sum(c3) s3, sum(c4) s4 "
                f"from {case['vstb']};"
            )
        return case

    @staticmethod
    def _insert_calc(case):
        sqls = TestStreamVtableResolveShare._trigger_rows(
            f"{case['db']}.{case['trig']}")
        sqls += TestStreamVtableResolveShare._ref_rows(
            f"{case['refdb1']}.{case['reftb']}", case["ncols"], 0)
        sqls += TestStreamVtableResolveShare._ref_rows(
            f"{case['refdb2']}.{case['reftb']}", case["ncols"], 100)
        tdSql.executes(sqls)

    def _check_calc(self, case):
        expected = [
            (1, 26),
            (2, 26),
            (3, 1482),
            (4, 14820),
            (5, 741.0),
            (6, 1482),
        ]
        for res in case["results"]:
            self._check_two_windows(
                f"select * from {case['db']}.{res} order by wstart",
                expected,
            )

    # ------------------------------------------------------------------ #
    # tag-filter isolation case: three streams with distinct fingerprints
    # ------------------------------------------------------------------ #
    def _build_tag(self, phase):
        db = f"svshr_{phase}_t"
        case = {
            "db": db,
            "refdb1": db + "_r1",
            "refdb2": db + "_r2",
            "trig": "trig",
            "reftb": "reftb",
            "vstb": "vstb",
            "ncols": 6,
            "results": {},
        }
        self._create_schema(case)
        conds = {"tag1": "where t1 = 1", "tag2": "where t1 = 2", "all": ""}
        for suffix, cond in conds.items():
            res = f"res_{phase}_t_{suffix}"
            case["results"][suffix] = res
            tdSql.execute(
                f"create stream s_shr_{phase}_t_{suffix} state_window(cint) "
                f"from {case['trig']} into {res} "
                f"as select _twstart wstart, count(*) cnt, sum(c1) s1 "
                f"from {case['vstb']} {cond};"
            )
        return case

    @staticmethod
    def _insert_tag(case):
        TestStreamVtableResolveShare._insert_calc(case)

    def _check_tag(self, case):
        res = case["results"]
        self._check_two_windows(
            f"select * from {case['db']}.{res['tag1']} order by wstart",
            [(1, 13), (2, 91)],
        )
        self._check_two_windows(
            f"select * from {case['db']}.{res['tag2']} order by wstart",
            [(1, 13), (2, 1391)],
        )
        self._check_two_windows(
            f"select * from {case['db']}.{res['all']} order by wstart",
            [(1, 26), (2, 1482)],
        )

    # ------------------------------------------------------------------ #
    # ROWP case: count_window(1) trigger streams on the virtual super table
    # ------------------------------------------------------------------ #
    @staticmethod
    def _rowp_spec(kind):
        if kind == "rowp":
            return {
                "db": "svshr",
                "ncols": 8,
                "cond": "c1 > 25 as f1, c8 > 25 as f8",
                "flag_second": "f8",
                "ref1": lambda i: [str((i + 1) * 10)] * 8,
                "ref2": lambda i: [str(i + 1)] * 8,
                "total": 10,
                "true_cnt": 3,
                "vc1_true": 3,
                "vc2_true": 0,
            }
        return {
            "db": "svshr",
            "ncols": 32,
            "cond": "c1 > 100 as f1, c32 > 100 as f32",
            "flag_second": "f32",
            "ref1": lambda i: [str(i + 1)] * 32,
            "ref2": lambda i: [str(100 + i + 1)] * 32,
            "total": 10,
            "true_cnt": 5,
            "vc1_true": 0,
            "vc2_true": 5,
        }

    def _build_rowp(self, phase, kind):
        spec = self._rowp_spec(kind)
        short = "r" if kind == "rowp" else "w"
        db = f"svshr_{phase}_{short}"
        case = {
            "kind": kind,
            "db": db,
            "refdb1": db + "_r1",
            "refdb2": db + "_r2",
            "reftb": "refsrc",
            "vstb": "vstb",
            "ncols": spec["ncols"],
            "results": [],
        }
        self._create_schema(case)
        for suffix in ("a", "b"):
            stream = f"s_shr_{phase}_{short}_{suffix}"
            case["results"].append(f"{case['db']}.res_{phase}_{short}_{suffix}")
            self._create_rowp_stream(
                case["db"], case["vstb"], stream,
                f"{case['db']}.res_{phase}_{short}_{suffix}", spec["cond"])
        case["spec"] = spec
        return case

    @staticmethod
    def _insert_rowp(case):
        spec = case["spec"]
        ncols = case["ncols"]
        sqls = []
        for i in range(5):
            ts = f"'2025-01-01 00:00:{i * 5:02d}'"
            v1 = ", ".join(spec["ref1"](i))
            v2 = ", ".join(spec["ref2"](i))
            sqls.append(
                f"insert into {case['refdb1']}.{case['reftb']} values ({ts}, {v1});")
            sqls.append(
                f"insert into {case['refdb2']}.{case['reftb']} values ({ts}, {v2});")
        tdSql.executes(sqls)

    def _insert_rowp_extra(self, case):
        spec = case["spec"]
        ts = "'2025-01-01 00:00:25'"
        v1 = ", ".join(spec["ref1"](5))
        v2 = ", ".join(spec["ref2"](5))
        tdSql.execute(
            f"insert into {case['refdb1']}.{case['reftb']} values ({ts}, {v1});")
        tdSql.execute(
            f"insert into {case['refdb2']}.{case['reftb']} values ({ts}, {v2});")

    def _check_rowp(self, case, total=None, true_cnt=None, vc1_true=None,
                    vc2_true=None):
        spec = case["spec"]
        total = spec["total"] if total is None else total
        true_cnt = spec["true_cnt"] if true_cnt is None else true_cnt
        vc1_true = spec["vc1_true"] if vc1_true is None else vc1_true
        vc2_true = spec["vc2_true"] if vc2_true is None else vc2_true
        false_cnt = total - true_cnt
        for res in case["results"]:
            self._check_count(f"select count(*) from {res}", total)
            self._check_count(
                f"select count(*) from {res} where f1 = true", true_cnt)
            self._check_count(
                f"select count(*) from {res} where f1 = false", false_cnt)
            self._check_count(
                f"select count(*) from {res} where {spec['flag_second']} = true",
                true_cnt)
            self._check_count(
                f"select count(*) from {res} where tag_tbname = 'vc1' and f1 = true",
                vc1_true)
            self._check_count(
                f"select count(*) from {res} where tag_tbname = 'vc2' and f1 = true",
                vc2_true)

# Copyright (c) 2019 TAOS Data, Inc. <jhtao@taosdata.com>
#
# SPDX-License-Identifier: AGPL-3.0-or-later
#
# This program is free software: you can use, redistribute, and/or modify
# it under the terms of the GNU Affero General Public License, version 3
# or later ("AGPL"), as published by the Free Software Foundation.
#
# This program is distributed in the hope that it will be useful,
# but WITHOUT ANY WARRANTY; without even the implied warranty of
# MERCHANTABILITY or FITNESS FOR A PARTICULAR PURPOSE. See the
# GNU Affero General Public License for more details.
#
# You should have received a copy of the GNU Affero General Public License
# along with this program. If not, see <http://www.gnu.org/licenses/>.

import time
from contextlib import contextmanager

import pytest

from new_test_framework.utils import tdCom, tdLog, tdSql


class TestStreamVtableLastScan:
    """Verify LAST / LAST_ROW data correctness on virtual super tables.

    The planner enables a LAST-only reverse scan for stream calc VST
    dynamic scans that are pure LAST() or LAST_ROW() queries; the executor
    propagates the LAST state and maps the LAST/filter input columns to the
    source tables. Results must stay identical with the LAST cache disabled
    (CACHEMODEL 'none') and enabled (CACHEMODEL 'both'), including NULL
    values, updates, deletes, out-of-order writes and fallback paths.
    """

    precision = "ms"

    def setup_class(cls):
        tdLog.debug(f"start to execute {__file__}")

    @staticmethod
    def _create_dbs(src_db, vdb, cachemodel):
        tdSql.execute(f"drop database if exists {vdb} force")
        tdSql.execute(f"drop database if exists {src_db} force")
        tdSql.execute(
            f"create database {src_db} vgroups 1 buffer 8 "
            f"cachemodel '{cachemodel}' precision '{TestStreamVtableLastScan.precision}'"
        )
        tdSql.execute(
            f"create database {vdb} vgroups 1 buffer 8 "
            f"cachemodel '{cachemodel}' precision '{TestStreamVtableLastScan.precision}'"
        )

    @staticmethod
    def _create_vtable_fixture(src_db, vdb):
        # Source physical tables; c4 stays all NULL to cover NULL-only LAST.
        tdSql.execute(
            f"create stable {src_db}.meters "
            "(ts timestamp, c1 int, c2 int, c3 double, c4 int) tags (label varchar(32))"
        )
        tdSql.execute(f"create table {src_db}.dev1 using {src_db}.meters tags ('d1')")
        tdSql.execute(f"create table {src_db}.dev2 using {src_db}.meters tags ('d2')")
        # Placeholder column shifts virtual column ids to exercise VST column mapping.
        tdSql.execute(
            f"create stable {vdb}.vst "
            "(ts timestamp, placeholder tinyint, vc1 int, vc2 int, vc3 double, vc4 int) "
            "tags (label varchar(32)) virtual 1"
        )
        for idx in ("1", "2"):
            tdSql.execute(
                f"create vtable {vdb}.vt{idx} ("
                f"vc1 from {src_db}.dev{idx}.c1, "
                f"vc2 from {src_db}.dev{idx}.c2, "
                f"vc3 from {src_db}.dev{idx}.c3, "
                f"vc4 from {src_db}.dev{idx}.c4) "
                f"using {vdb}.vst tags (from {src_db}.dev{idx}.label)"
            )

    @staticmethod
    def _wait_stream_ready(stream, timeout=60):
        deadline = time.time() + timeout
        while time.time() < deadline:
            tdSql.query(
                "select status from information_schema.ins_streams "
                f"where stream_name = '{stream}'"
            )
            if int(tdSql.getRows()) > 0 and tdSql.getData(0, 0) == "Running":
                tdSql.query(
                    "select type from information_schema.ins_stream_tasks "
                    f"where stream_name = '{stream}' and status = 'Running'"
                )
                types = [tdSql.getData(r, 0) for r in range(int(tdSql.getRows()))]
                if "Trigger" in types and "Reader" in types:
                    # Let the reader tasks finish binding before the first insert.
                    time.sleep(1)
                    return
            time.sleep(1)
        tdLog.exit(f"stream {stream} is not ready in {timeout}s")

    @staticmethod
    def _check_query_row(sql, expected):
        tdSql.query(sql)
        tdSql.checkRows(1)
        for idx, value in enumerate(expected):
            tdSql.checkData(0, idx, value)

    @staticmethod
    def _check_stream_rows(vdb, out_tb, expected, columns="ws, l1, l2, l3"):
        sql = f"select {columns} from {vdb}.{out_tb} order by ws"
        tdSql.checkResultsByArray(sql, expected, retry=60)

    @staticmethod
    def _cleanup(src_db, vdb, streams, out_db=None):
        stream_db = out_db or vdb
        for stream in streams:
            try:
                tdSql.execute(f"drop stream if exists {stream_db}.{stream}")
            except Exception:
                pass
        if out_db:
            tdSql.execute(f"drop database if exists {out_db} force")
        tdSql.execute(f"drop database if exists {vdb} force")
        tdSql.execute(f"drop database if exists {src_db} force")

    @pytest.mark.parametrize("cachemodel", ["none", "both"])
    def test_vtable_query_last_cache_modes(self, cachemodel):
        """VST query: LAST values stay correct with LAST cache off and on

        1. Two virtual children map to two physical source tables with shifted ids.
        2. LAST/LAST_ROW with NULLs, an all-NULL column and a time range.
        3. Mixed LAST/LAST_ROW, filtered and residual-filter fallback queries.
        4. Update, delete, out-of-order insert and flush database re-check.

        Catalog:
            - Streams:VirtualTable

        Since: v3.4.4.2

        Labels: common,ci,stream,vtable

        Jira: 7207281737

        History:
            - 2026-12-16 AlexDuan Created for VST LAST-only scan correctness.
        """
        tdCom.create_snode_if_not_exists()
        src_db = f"vlq_{cachemodel}_src"
        vdb = f"vlq_{cachemodel}_vdb"
        t1 = "2025-01-01 00:00:01"
        t2 = "2025-01-01 00:00:02"
        t3 = "2025-01-01 00:00:03"
        t35 = "2025-01-01 00:00:03.500"
        t4 = "2025-01-01 00:00:04"
        t5 = "2025-01-01 00:00:05"
        t6 = "2025-01-01 00:00:06"
        t7 = "2025-01-01 00:00:07"

        try:
            self._create_dbs(src_db, vdb, cachemodel)
            self._create_vtable_fixture(src_db, vdb)
            tdSql.execute(
                f"insert into {src_db}.dev1 values "
                f"('{t1}', 1, 10, 1.5, null) "
                f"('{t3}', 3, null, 3.5, null) "
                f"('{t5}', 5, 50, null, null)"
            )
            tdSql.execute(
                f"insert into {src_db}.dev2 values "
                f"('{t2}', 20, 200, 2.5, null) "
                f"('{t4}', 40, null, 4.5, null) "
                f"('{t6}', 60, null, null, null)"
            )

            # Core LAST/LAST_ROW semantics across two virtual children.
            self._check_query_row(
                f"select last(vc1), last(vc2), last(vc3), last(vc4) from {vdb}.vst",
                (60, 50, 4.5, None),
            )
            self._check_query_row(
                f"select last_row(vc1), last_row(vc2), last_row(vc3), last_row(vc4) "
                f"from {vdb}.vst",
                (60, None, None, None),
            )
            self._check_query_row(
                f"select last(vc1), last(vc2), last(vc3), last(vc4) from {vdb}.vst "
                f"where _c0 >= '{t1}' and _c0 < '{t5}'",
                (40, 200, 4.5, None),
            )
            self._check_query_row(
                f"select last(vc2), last_row(vc2) from {vdb}.vst", (50, None)
            )

            # Update + insert newer row, then delete the newest row.
            tdSql.execute(f"insert into {src_db}.dev1 values ('{t7}', 70, null, null, null)")
            self._check_query_row(
                f"select last(vc1), last(vc2), last(vc3) from {vdb}.vst",
                (70, 50, 4.5),
            )
            tdSql.execute(f"insert into {src_db}.dev1 values ('{t5}', 5, 55, null, null)")
            self._check_query_row(
                f"select last(vc1), last(vc2), last(vc3) from {vdb}.vst",
                (70, 55, 4.5),
            )
            tdSql.execute(f"delete from {src_db}.dev1 where ts = '{t7}'")
            self._check_query_row(
                f"select last(vc1), last(vc2), last(vc3) from {vdb}.vst",
                (60, 55, 4.5),
            )

            # Out-of-order insert must not replace a newer LAST value.
            tdSql.execute(
                f"insert into {src_db}.dev2 values ('{t35}', 35, 35, 3.9, null)"
            )
            self._check_query_row(
                f"select last(vc1), last(vc2), last(vc3), last(vc4) from {vdb}.vst",
                (60, 55, 4.5, None),
            )

            # Flushed data must keep the same LAST results.
            tdSql.execute(f"flush database {src_db}")
            self._check_query_row(
                f"select last(vc1), last(vc2), last(vc3), last(vc4) from {vdb}.vst",
                (60, 55, 4.5, None),
            )
            self._check_query_row(
                f"select last_row(vc1), last_row(vc2), last_row(vc3) from {vdb}.vst",
                (60, None, None),
            )
        finally:
            self._cleanup(src_db, vdb, [])
        print(f"vtable query last cache={cachemodel} ......................... [ passed ]")

    @pytest.mark.parametrize("cachemodel", ["none", "both"])
    def test_stream_vtable_last_cache_modes(self, cachemodel):
        """Stream: VST LAST and LAST_ROW streams with cache off and on

        1. COUNT_WINDOW(1) streams over a VST with shifted column ids.
        2. NULL values, row updates, deletes, out-of-order inserts and stream output.
        3. LAST ignores NULL while LAST_ROW returns the newest row value.

        Catalog:
            - Streams:VirtualTable

        Since: v3.4.4.2

        Labels: common,ci,stream,vtable

        Jira: 7207281737

        History:
            - 2026-12-16 AlexDuan Created for stream VST LAST scan correctness.
        """
        tdCom.create_snode_if_not_exists()
        src_db = f"vls_{cachemodel}_src"
        vdb = f"vls_{cachemodel}_vdb"
        out_last = f"out_last_{cachemodel}"
        out_lr = f"out_lr_{cachemodel}"
        stream_last = f"s_vlast_{cachemodel}"
        stream_lr = f"s_vlr_{cachemodel}"

        try:
            self._create_dbs(src_db, vdb, cachemodel)
            self._create_vtable_fixture(src_db, vdb)
            tdSql.execute(
                f"create stream {vdb}.{stream_last} count_window(1, vc1) "
                f"from {vdb}.vst partition by tbname into {vdb}.{out_last} "
                "as select _twstart ws, last(vc1) l1, last(vc2) l2, last(vc3) l3 "
                "from %%tbname where _c0 <= _twstart"
            )
            tdSql.execute(
                f"create stream {vdb}.{stream_lr} count_window(1, vc1) "
                f"from {vdb}.vst partition by tbname into {vdb}.{out_lr} "
                "as select _twstart ws, last_row(vc1) l1, last_row(vc2) l2, "
                "last_row(vc3) l3 from %%tbname where _c0 <= _twstart"
            )
            self._wait_stream_ready(stream_last)
            self._wait_stream_ready(stream_lr)

            t1 = "2025-01-01 00:00:01"
            t2 = "2025-01-01 00:00:02"
            t3 = "2025-01-01 00:00:03"
            t4 = "2025-01-01 00:00:04"
            t5 = "2025-01-01 00:00:05"
            t15 = "2025-01-01 00:00:01.500"

            tdSql.execute(
                f"insert into {src_db}.dev1 values "
                f"('{t1}', 1, 10, 1.5, null) "
                f"('{t2}', 2, null, 2.5, null)"
            )
            self._check_stream_rows(
                vdb,
                out_last,
                [(t1, 1, 10, 1.5), (t2, 2, 10, 2.5)],
            )
            self._check_stream_rows(
                vdb,
                out_lr,
                [(t1, 1, 10, 1.5), (t2, 2, None, 2.5)],
            )

            # Update t2 and add t3 with a non-null c2.
            tdSql.execute(
                f"insert into {src_db}.dev1 values "
                f"('{t2}', 3, null, 3.5, null) "
                f"('{t3}', 4, 40, null, null)"
            )
            self._check_stream_rows(
                vdb,
                out_last,
                [(t1, 1, 10, 1.5), (t2, 3, 10, 3.5), (t3, 4, 40, 3.5)],
            )
            self._check_stream_rows(
                vdb,
                out_lr,
                [(t1, 1, 10, 1.5), (t2, 3, None, 3.5), (t3, 4, 40, None)],
            )

            # Delete the newest row, then trigger a new window: LAST must fall back to t2.
            tdSql.execute(f"delete from {src_db}.dev1 where ts = '{t3}'")
            tdSql.execute(f"insert into {src_db}.dev1 values ('{t4}', 5, null, null, null)")
            self._check_stream_rows(
                vdb,
                out_last,
                [
                    (t1, 1, 10, 1.5),
                    (t2, 3, 10, 3.5),
                    (t3, 4, 40, 3.5),
                    (t4, 5, 10, 3.5),
                ],
            )
            self._check_stream_rows(
                vdb,
                out_lr,
                [
                    (t1, 1, 10, 1.5),
                    (t2, 3, None, 3.5),
                    (t3, 4, 40, None),
                    (t4, 5, None, None),
                ],
            )

            # Out-of-order row contributes to later LAST values.
            tdSql.execute(
                f"insert into {src_db}.dev1 values ('{t15}', 9, 99, 9.5, null)"
            )
            tdSql.checkResultsByArray(
                f"select ws, l1, l2, l3 from {vdb}.{out_last} order by ws",
                [
                    (t1, 1, 10, 1.5),
                    (t15, 9, 99, 9.5),
                    (t2, 3, 10, 3.5),
                    (t3, 4, 40, 3.5),
                    (t4, 5, 10, 3.5),
                ],
                retry=60,
            )
            tdSql.execute(f"insert into {src_db}.dev1 values ('{t5}', 6, null, null, null)")
            self._check_stream_rows(
                vdb,
                out_last,
                [
                    (t1, 1, 10, 1.5),
                    (t15, 9, 99, 9.5),
                    (t2, 3, 10, 3.5),
                    (t3, 4, 40, 3.5),
                    (t4, 5, 10, 3.5),
                    (t5, 6, 99, 3.5),
                ],
            )
            self._check_stream_rows(
                vdb,
                out_lr,
                [
                    (t1, 1, 10, 1.5),
                    (t15, 9, 99, 9.5),
                    (t2, 3, None, 3.5),
                    (t3, 4, 40, None),
                    (t4, 5, None, None),
                    (t5, 6, None, None),
                ],
            )
        finally:
            self._cleanup(src_db, vdb, [stream_last, stream_lr])
        print(f"stream vtable last cache={cachemodel} ......................... [ passed ]")

    @pytest.mark.parametrize("cachemodel", ["none", "both"])
    def test_stream_vtable_filter_last_cache_modes(self, cachemodel):
        """Stream: VST LAST stream with a residual WHERE filter falls back correctly

        1. A non-time residual predicate keeps the stream on the ordinary path.
        2. Filtered LAST results stay correct with LAST cache off and on.

        Catalog:
            - Streams:VirtualTable

        Since: v3.4.4.2

        Labels: common,ci,stream,vtable

        Jira: 7207281737

        History:
            - 2026-12-16 AlexDuan Created for residual filter fallback correctness.
        """
        tdCom.create_snode_if_not_exists()
        src_db = f"vlf_{cachemodel}_src"
        vdb = f"vlf_{cachemodel}_vdb"
        out_tb = f"out_filter_{cachemodel}"
        stream = f"s_vfilter_{cachemodel}"

        try:
            self._create_dbs(src_db, vdb, cachemodel)
            self._create_vtable_fixture(src_db, vdb)
            tdSql.execute(
                f"create stream {vdb}.{stream} count_window(1, vc1) "
                f"from {vdb}.vst partition by tbname into {vdb}.{out_tb} "
                "as select _twstart ws, last(vc2) l2 from %%tbname "
                "where _c0 <= _twstart and vc2 > 100"
            )
            self._wait_stream_ready(stream)

            t1 = "2025-01-01 00:00:01"
            t2 = "2025-01-01 00:00:02"
            t3 = "2025-01-01 00:00:03"
            tdSql.execute(
                f"insert into {src_db}.dev1 values "
                f"('{t1}', 1, 10, 1.5, null) "
                f"('{t2}', 2, 200, 2.5, null) "
                f"('{t3}', 3, 50, 3.5, null)"
            )
            tdSql.checkResultsByArray(
                f"select ws, l2 from {vdb}.{out_tb} order by ws",
                [(t2, 200), (t3, 200)],
                retry=60,
            )
        finally:
            self._cleanup(src_db, vdb, [stream])
        print(f"stream vtable filter cache={cachemodel} ......................... [ passed ]")

    @pytest.mark.parametrize("cachemodel", ["none", "both"])
    def test_stream_vtable_time_align_last_cache_modes(self, cachemodel):
        """Stream: TIME_ALIGN VST LAST stream keeps fallback results on both cache modes

        1. A calc stream reading table(time_align(table %%tbname)) must fall back to the ordinary scan order.
        2. PREV-aligned NULL values and LAST/LAST_ROW results stay correct with cache off and on.

        Catalog:
            - Streams:VirtualTable

        Since: v3.4.4.2

        Labels: common,ci,stream,vtable

        Jira: 7207281737

        History:
            - 2026-12-16 AlexDuan Created for TIME_ALIGN fallback data correctness.
        """
        tdCom.create_snode_if_not_exists()
        src_db = f"vla_{cachemodel}_src"
        vdb = f"vla_{cachemodel}_vdb"
        out_tb = f"out_align_{cachemodel}"
        out_lr = f"out_align_lr_{cachemodel}"
        stream = f"s_valign_{cachemodel}"
        stream_lr = f"s_valign_lr_{cachemodel}"

        try:
            self._create_dbs(src_db, vdb, cachemodel)
            self._create_vtable_fixture(src_db, vdb)
            tdSql.execute(
                f"create stream {vdb}.{stream} count_window(1, vc1) "
                f"from {vdb}.vst partition by tbname into {vdb}.{out_tb} "
                "as select _twstart ws, last(vc1_p) l1, last(vc2_p) l2 "
                "from table(time_align(table %%tbname, false, 'vc1:PREV:_p;vc2:PREV:_p')) "
                "where _c0 <= _twstart"
            )
            tdSql.execute(
                f"create stream {vdb}.{stream_lr} count_window(1, vc1) "
                f"from {vdb}.vst partition by tbname into {vdb}.{out_lr} "
                "as select _twstart ws, last_row(vc1_p) l1, last_row(vc2_p) l2 "
                "from table(time_align(table %%tbname, false, 'vc1:PREV:_p;vc2:PREV:_p')) "
                "where _c0 <= _twstart"
            )
            self._wait_stream_ready(stream)
            self._wait_stream_ready(stream_lr)

            t1 = "2025-01-01 00:00:01"
            t2 = "2025-01-01 00:00:02"
            tdSql.execute(
                f"insert into {src_db}.dev1 values "
                f"('{t1}', 11, 100, 1.5, null) "
                f"('{t2}', 22, null, 2.5, null)"
            )
            tdSql.checkResultsByArray(
                f"select ws, l1, l2 from {vdb}.{out_tb} order by ws",
                [(t1, 11, 100), (t2, 22, 100)],
                retry=60,
            )
            # PREV fills the latest NULL vc2 from t1; LAST_ROW-only pruning would return NULL.
            tdSql.checkResultsByArray(
                f"select ws, l1, l2 from {vdb}.{out_lr} order by ws",
                [(t1, 11, 100), (t2, 22, 100)],
                retry=60,
            )

            # The aligned VST scan must remain on the ordinary forward scan path.
            tdSql.query(
                "explain verbose true select last_row(vc2_p) from "
                f"table(time_align(table {vdb}.vst, false, 'vc2:PREV:_p'))"
            )
            plan = "\n".join(str(row[0]) for row in tdSql.queryResult)
            assert "order=[asc|1 desc|0]" in plan, plan
            assert "desc|1" not in plan, plan
        finally:
            self._cleanup(src_db, vdb, [stream, stream_lr])
        print(f"stream vtable time_align cache={cachemodel} ......................... [ passed ]")

    @pytest.mark.parametrize("cachemodel", ["none", "both"])
    def test_stream_vtable_window_func_last_cache_modes(self, cachemodel):
        """Stream: partitioned VST LAST(...) OVER (...) keeps every input row

        1. Independent trigger table lets source rows flush into one prunable block first.
        2. The calc query carries its own PARTITION BY tbname and row-wise LAST OVER window.
        3. Both source rows must remain in the stream output.

        Catalog:
            - Streams:VirtualTable

        Since: v3.4.4.2

        Labels: common,ci,stream,vtable

        Jira: 7207281737

        History:
            - 2026-12-17 AlexDuan Created row-wise LAST OVER regression.
            - 2026-12-17 AlexDuan Use independent trigger table and explicit calc partition.
        """
        tdCom.create_snode_if_not_exists()
        src_db = f"vlw_{cachemodel}_src"
        vdb = f"vlw_{cachemodel}_vdb"
        out_tb = f"out_window_{cachemodel}"
        stream = f"s_vwindow_{cachemodel}"

        try:
            self._create_dbs(src_db, vdb, cachemodel)
            self._create_vtable_fixture(src_db, vdb)
            tdSql.execute(
                f"create stable {src_db}.trig (ts timestamp, vc1 int) tags (label varchar(32))"
            )
            tdSql.execute(
                f"create table {src_db}.trig1 using {src_db}.trig tags ('trigger')"
            )
            tdSql.execute(
                f"create stream {vdb}.{stream} count_window(2, vc1) "
                f"from {src_db}.trig partition by tbname into {vdb}.{out_tb} "
                "as select ts ws, "
                "last(vc1) over (order by ts rows between current row and current row) l1 "
                f"from {vdb}.vst where _c0 <= _twend partition by tbname"
            )
            self._wait_stream_ready(stream)

            t1 = "2025-01-01 00:00:01"
            t2 = "2025-01-01 00:00:02"
            tdSql.execute(
                f"insert into {src_db}.dev1 values "
                f"('{t1}', 1, 10, 1.5, null) "
                f"('{t2}', 2, 20, 2.5, null)"
            )
            tdSql.execute(f"flush database {src_db}")
            tdSql.execute(
                f"insert into {src_db}.trig1 values "
                "('2025-01-01 00:00:10', 1) "
                "('2025-01-01 00:00:11', 2)"
            )
            tdSql.checkResultsByArray(
                f"select ws, l1 from {vdb}.{out_tb} order by ws",
                [(t1, 1), (t2, 2)],
                retry=60,
            )
        finally:
            self._cleanup(src_db, vdb, [stream])
        print(f"stream vtable window func cache={cachemodel} ......................... [ passed ]")

    @pytest.mark.parametrize("cachemodel", ["none", "both"])
    def test_stream_vtable_mixed_precision_last_cache_modes(self, cachemodel):
        """Stream: read millisecond sources in microsecond windows

        1. Reject a source finer than the virtual database.
        2. Compare LAST with LAST_ROW when the second sample is NULL.
        3. Check that window bounds and duration use microseconds.
        4. Compare the physical scan with historical recomputation.

        Catalog:
            - Streams:VirtualTable

        Since: v3.4.4.2

        Labels: common,ci,stream,vtable

        Jira: 7207281737

        History:
            - 2026-12-16 AlexDuan Created mixed-precision VST LAST regression.
            - 2026-12-17 AlexDuan Use one count_window(2) trigger window and a us output db.
            - 2026-12-21 Tony Zhang Check virtual COUNT_WINDOW boundaries.
        """
        self.do_mixed_precision_last(cachemodel)

    def do_mixed_precision_last(self, cachemodel):
        tdCom.create_snode_if_not_exists()
        src_db = f"vlm_{cachemodel}_src"
        vdb = f"vlm_{cachemodel}_vdb"
        out_db = f"vlm_{cachemodel}_out"
        streams = []

        try:
            tdSql.execute(f"drop database if exists {out_db} force")
            tdSql.execute(f"drop database if exists {vdb} force")
            tdSql.execute(f"drop database if exists {src_db} force")
            tdSql.execute(
                f"create database {src_db} vgroups 1 buffer 8 "
                f"cachemodel '{cachemodel}' precision 'ms'"
            )
            tdSql.execute(
                f"create database {vdb} vgroups 1 buffer 8 "
                f"cachemodel '{cachemodel}' precision 'us'"
            )
            tdSql.execute(
                f"create database {out_db} vgroups 1 buffer 8 "
                f"cachemodel '{cachemodel}' precision 'us'"
            )
            tdSql.execute(
                f"create table {out_db}.fine (ts timestamp, v int)"
            )
            tdSql.error(
                f"create vtable {src_db}.bad "
                f"(ts timestamp, v int from {out_db}.fine.v)",
                expectedErrno=0x268F,
            )
            tdSql.execute(
                f"create stable {src_db}.meters (ts timestamp, c1 int, c2 int, c3 double, c4 int) "
                "tags (label varchar(32))"
            )
            tdSql.execute(f"create table {src_db}.dev1 using {src_db}.meters tags ('d1')")
            tdSql.execute(
                f"create stable {vdb}.vst (ts timestamp, vc1 int, vc2 int, vc3 double, vc4 int) "
                "tags (label varchar(32)) virtual 1"
            )
            tdSql.execute(
                f"create vtable {vdb}.vt1 (vc1 from {src_db}.dev1.c1, vc2 from {src_db}.dev1.c2, "
                f"vc3 from {src_db}.dev1.c3, vc4 from {src_db}.dev1.c4) "
                f"using {vdb}.vst tags (from {src_db}.dev1.label)"
            )

            def create_window(name, size, query):
                stream = f"s_vmix_{name}_{cachemodel}"
                tdSql.execute(
                    f"create stream {out_db}.{stream} "
                    f"count_window({size}, vc1) from {vdb}.vst "
                    f"partition by tbname into {out_db}.{name} "
                    f"as select _twstart ws, {query}"
                )
                streams.append(stream)

            for func in ("last", "last_row"):
                query = (
                    f"{func}(vc1) l1, {func}(vc2) l2 "
                    "from %%tbname where _c0 <= _twend"
                )
                create_window(f"one_{func}", 1, query)
                create_window(f"two_{func}", 2, query)
            create_window(
                "bounds", 2,
                "_twend we, _twduration dur, _twrownum nr",
            )
            create_window(
                "physical", 2,
                f"last(c1) l1, last(c2) l2 from {src_db}.dev1 "
                "where ts >= _twstart and ts <= _twend",
            )
            for stream in streams:
                self._wait_stream_ready(stream)

            tdSql.execute(
                f"insert into {src_db}.dev1 values "
                "('2025-01-01 00:00:01.000', 1, 100, 1.5, null)"
            )
            ws = "2025-01-01 00:00:01.000000"
            we = "2025-01-01 00:00:01.001000"
            self._check_query_row(
                f"select vc1, vc2 from {vdb}.vt1", (1, 100)
            )
            for func in ("last", "last_row"):
                self._check_stream_rows(
                    out_db, f"one_{func}", [(ws, 1, 100)], "ws, l1, l2"
                )
                tdSql.query(f"select * from {out_db}.two_{func}")
                tdSql.checkRows(0)

            # The third physical row is outside the first closed window.
            tdSql.execute(
                f"insert into {src_db}.dev1 values "
                "('2025-01-01 00:00:01.001', 3, null, 3.5, null) "
                "('2025-01-01 00:00:01.002', 4, 400, 4.5, null)"
            )
            self._check_stream_rows(
                out_db, "two_last", [(ws, 3, 100)], "ws, l1, l2"
            )
            self._check_stream_rows(
                out_db, "two_last_row", [(ws, 3, None)], "ws, l1, l2"
            )
            self._check_stream_rows(
                out_db, "bounds", [(ws, we, 1000, 2)], "ws, we, dur, nr"
            )
            self._check_stream_rows(
                out_db, "physical", [(ws, 3, 100)], "ws, l1, l2"
            )

            create_window(
                "recomputed", 2,
                "sum(vc1) s1, sum(vc2) s2 from %%trows",
            )
            self._wait_stream_ready(streams[-1])
            tdSql.execute(
                f"recalculate stream {out_db}.{streams[-1]} "
                "from '2025-01-01 00:00:00' to '2025-01-01 00:00:05'"
            )
            self._check_stream_rows(
                out_db, "recomputed", [(ws, 4, 100)], "ws, s1, s2"
            )
        finally:
            self._cleanup(src_db, vdb, streams, out_db)
        print(f"stream vtable mixed precision cache={cachemodel} .......... [ passed ]")

    _base_ms = 1735660801000
    _event = "event_window(start with v = 1 end with v = 2)"
    _bounds = "_twstart ws, _twend we, _twduration dur, _twrownum nr"

    @contextmanager
    def _window_tables(self, src_precision="ms", trigger_precision="us",
                       value_type="int", maxrows=4096):
        tdCom.create_snode_if_not_exists()
        streams = []

        def create(name, window, fields, options="", partition=True):
            group = "partition by tbname" if partition else ""
            stream = f"s_vtwin_{name}"
            tdSql.execute(
                f"create stream vtwin_db.{stream} {window} "
                f"from vtwin_db.vst {group} {options} "
                f"into vtwin_db.out_{name} as select {fields}"
            )
            streams.append(stream)

        try:
            for db, precision in [
                ("vtwin_src", src_precision),
                ("vtwin_db", trigger_precision),
            ]:
                tdSql.execute(f"drop database if exists {db} force")
                tdSql.execute(
                    f"create database {db} vgroups 1 buffer 8 "
                    f"precision '{precision}' maxrows {maxrows}"
                )
            columns = f"(ts timestamp,v {value_type},w int)"
            tdSql.execute(f"create table vtwin_src.d{columns}")
            tdSql.execute(
                f"create stable vtwin_db.vst{columns} tags(t int) virtual 1"
            )
            tdSql.execute(
                "create vtable vtwin_db.vt(v from vtwin_src.d.v, "
                "w from vtwin_src.d.w) using vtwin_db.vst tags(1)"
            )
            yield create, streams
        finally:
            self._cleanup("vtwin_src", "vtwin_db", streams)

    def _insert_events(self, table, precision, offset=0):
        base = self._base_ms + offset
        ticks = {"ms": 1, "us": 1000, "ns": 1000000}[precision]
        data = [(0, 1, 10), (2, 1, 20), (4, 2, 30), (20, 3, 40)]
        values = " ".join(
            f"({(base + t) * ticks},{v},{w})" for t, v, w in data
        )
        tdSql.execute(f"insert into {table} values {values}")

    @staticmethod
    def _recalculate(name, start, end):
        tdSql.execute(f"delete from vtwin_db.out_{name}")
        tdSql.query(f"select * from vtwin_db.out_{name}")
        tdSql.checkRows(0)
        tdSql.execute(
            f"recalculate stream vtwin_db.s_vtwin_{name} "
            f"from {start} to {end}"
        )

    def test_stream_vtable_precision_overflow(self):
        """Stream: reject timestamp values outside the virtual precision range

        1. Convert a valid millisecond value into a nanosecond column.
        2. Check that query and stream reject a value beyond the ns range.
        3. Verify that the stream writes no saturated timestamp.

        Catalog:
            - Streams:VirtualTable

        Since: v3.5.0.0

        Labels: common,ci,stream,vtable

        Jira: 7217013616

        History:
            - 2026-12-21 Tony Zhang Check timestamp conversion overflow.
        """
        self.do_precision_overflow()

    def do_precision_overflow(self):
        base = self._base_ms
        with self._window_tables("ms", "ns", "timestamp") as (create, streams):
            create(
                "overflow", "count_window(1,v)",
                "_twstart ws, cast(last(v) as bigint) raw_v from %%trows",
            )
            self._wait_stream_ready(streams[0])
            tdSql.execute(
                f"insert into vtwin_src.d values ({base},{base},null)"
            )
            sql = "select cast(ws as bigint), raw_v from vtwin_db.out_overflow"
            expected = [(base * 1000000, base * 1000000)]
            tdSql.checkResultsByArray(sql, expected, retry=60)
            tdSql.execute(
                "insert into vtwin_src.d values "
                f"({base + 1},10413792000000,null)"
            )
            tdSql.error(
                "select cast(v as bigint) from vtwin_db.vt",
                expectErrInfo="Out of range", fullMatched=False,
            )
            tdSql.checkResultsByArray(
                "select status from information_schema.ins_streams "
                f"where stream_name='{streams[0]}'", [("Failed",)], retry=60,
            )
            tdSql.checkResultsByArray(sql, expected)
        print("virtual timestamp conversion overflow [ passed ]")

    def test_stream_vtable_mixed_history_frontier(self):
        """Stream: use the latest logical timestamp across mixed sources

        1. Scan a text column across blocks of nanosecond data.
        2. Add a later millisecond row with a smaller raw timestamp.
        3. Compare the batch query with backfill and manual recomputation.

        Catalog:
            - Streams:VirtualTable

        Since: v3.5.0.0

        Labels: common,ci,stream,vtable

        Jira: 7217013616

        History:
            - 2026-12-22 Tony Zhang Check the per-source history cutoff.
        """
        self.do_mixed_history_frontier()

    def do_mixed_history_frontier(self):
        base = self._base_ms
        ns = base * 1000000
        with self._window_tables("ms", "ns", "varchar(20)") as (create, names):
            tdSql.execute("create table vtwin_db.c(ts timestamp,v varchar(20))")
            tdSql.execute(
                "alter vtable vtwin_db.vt alter column v set vtwin_db.c.v"
            )
            values = " ".join(f"({ns + i},'value{i}')" for i in range(4200))
            tdSql.execute(f"insert into vtwin_db.c values {values}")
            tdSql.execute("flush database vtwin_db")
            tdSql.execute(
                f"insert into vtwin_src.d values ({base},null,1) "
                f"({base + 2},null,2)"
            )
            tdSql.checkResultsByArray(
                "select cast(ts as bigint), v, w from vtwin_db.vt "
                "where w is not null order by ts",
                [(ns, "value0", 1), (ns + 2000000, None, 2)],
            )
            create(
                "mixed", "count_window(2,w)",
                "_twstart ws, _twend we, first(v) fv, sum(w) sw from %%trows",
                f"stream_options(fill_history({ns}))",
            )
            self._wait_stream_ready(names[0])
            sql = (
                "select cast(ws as bigint), cast(we as bigint), fv, sw "
                "from vtwin_db.out_mixed"
            )
            expected = [(ns, ns + 2000000, "value0", 3)]
            tdSql.checkResultsByArray(sql, expected, retry=60)
            self._recalculate("mixed", ns, ns + 5000000)
            tdSql.checkResultsByArray(sql, expected, retry=60)
        print("mixed virtual history cutoff [ passed ]")

    def test_stream_vtable_precision_shared_recalc(self):
        """Stream: recalculate virtual groups with different history endpoints

        1. Flush a dense group and a group with over two pages of virtual rows.
        2. Recalculate from a millisecond boundary without specifying an end.
        3. Check each group's counts and sums with and without window presence.

        Catalog:
            - Streams:VirtualTable

        Since: v3.5.0.0

        Labels: common,ci,stream,vtable

        Jira: 7217013616

        History:
            - 2026-12-21 Tony Zhang Cover mixed precision history pages.
        """
        self.do_precision_shared_recalc()

    def do_precision_shared_recalc(self):
        base = self._base_ms - 1000
        us = base * 1000
        with self._window_tables("us", "ns", maxrows=9000) as (create, streams):
            tdSql.execute("create table vtwin_src.d2(ts timestamp,v int,w int)")
            tdSql.execute(
                "create vtable vtwin_db.vt2(v from vtwin_src.d2.v, "
                "w from vtwin_src.d2.w) using vtwin_db.vst tags(2)"
            )
            # Each group spans two full pages of distinct timestamps.
            for table, step, rows in [("d", 1, 12000), ("d2", 1000, 8200)]:
                for start in range(0, rows, 2000):
                    values = " ".join(
                        f"({us + 100 + step * i},{i},null)"
                        for i in range(start, min(start + 2000, rows))
                    )
                    tdSql.execute(
                        f"insert into vtwin_src.{table} values {values}"
                    )
            tdSql.execute(
                f"insert into vtwin_src.d values ({us + 10000000},99,null) "
                f"vtwin_src.d2 values ({us + 20000100},42,null) "
                f"({us + 30000000},99,null)"
            )
            tdSql.execute("flush database vtwin_src")
            # %%trows and _twrownum require row data. COUNT(*) on %%tbname
            # lets the trigger reuse timestamps to skip empty windows.
            queries = {
                "pages": "count(*) n, sum(v) sv from %%trows",
                "shared": "_twrownum n, sum(v) sv from %%tbname "
                          "where ts >= _twstart and ts < _twend",
                "presence": "count(*) n, sum(v) sv from %%tbname "
                            "where ts >= _twstart and ts < _twend",
            }
            for name, query in queries.items():
                create(
                    name, "interval(10s)",
                    f"_twstart ws, %%tbname srcname, {query}",
                    "stream_options(ignore_nodata_trigger)",
                )
            for name, stream in zip(queries, streams):
                self._wait_stream_ready(stream)
                tdSql.execute(
                    f"recalculate stream vtwin_db.{stream} from {us * 1000}"
                )
                tdSql.checkResultsByFunc(
                    sql="select status,progress from "
                        "information_schema.ins_stream_recalculates "
                        f"where stream_name='{stream}'",
                    func=lambda: list(tdSql.queryResult) ==
                                 [("Finished", "100%")],
                    retry=90,
                )
                tdSql.checkResultsByArray(
                    "select srcname, cast(ws as bigint), n, sv "
                    f"from vtwin_db.out_{name} order by srcname, ws",
                    [("vt", us * 1000, 12000, sum(range(12000))),
                     ("vt2", us * 1000, 8200, sum(range(8200))),
                     ("vt2", (us + 20000000) * 1000, 1, 42)], retry=30,
                )

    @pytest.mark.parametrize(
        "source,trigger,fill",
        [("ms", "us", False), ("us", "ns", False), ("ms", "us", True)],
    )
    def test_stream_vtable_event_time_precision(self, source, trigger, fill):
        """Stream: virtual windows use the trigger database precision

        1. Check all six event-time triggers with finer virtual precision.
        2. Compare raw trigger ticks, durations and stored timestamps.
        3. Check a source change, manual replay and filtered history.

        Catalog:
            - Streams:VirtualTable

        Since: v3.5.0.0

        Labels: common,ci,stream,vtable

        Jira: 7217013616

        History:
            - 2026-12-21 Tony Zhang Check mixed-precision virtual windows.
        """
        self.do_event_time_precision(source, trigger, fill)

    def do_event_time_precision(self, source, trigger, fill):
        base = self._base_ms
        tick = {"us": 1000, "ns": 1000000}[trigger]
        windows = {
            "state": ("state_window(v)", [(0, 2, 2), (4, 4, 1)]),
            "event": (self._event, [(0, 4, 3)]),
            "session": ("session(ts, 10a)", [(0, 4, 3)]),
            "count": ("count_window(2,v)", [(0, 2, 2), (4, 20, 2)]),
            "interval": ("interval(10a)", [(0, 10, 3), (10, 20, 0)]),
        }
        if source == "us":
            windows["nested"] = (
                "window(interval(10a) as p, count_window(2,v))", [(0, 2, 2)],
            )
            windows["state_for"] = (
                "state_window(v) true_for(count 2)", [(0, 2, 2)],
            )
            windows["event_for"] = (f"{self._event} true_for(2a)", [(0, 4, 3)])

        def check(offset=0, replay=False):
            start = base + offset
            columns = "cast(ws as bigint), cast(we as bigint), raw_ts"
            for name, (_, ranges) in windows.items():
                bounds = list(ranges)
                if fill and name in ("state", "session"):
                    bounds.append((20, 20, 1))
                if replay and name == "interval":
                    bounds.append((20, 30, 1))
                expected = [
                    ((start + a) * tick, (start + b) * tick,
                     (start + a) * tick, (b - a) * tick, n)
                    for a, b, n in bounds
                ]
                sql = (
                    f"select {columns}, dur, nr from vtwin_db.out_{name} "
                    f"where ws >= {start * tick} order by ws"
                )
                tdSql.checkResultsByArray(sql, expected, retry=60)
            times = range(start, start + (40 if replay else 30), 10)
            tdSql.checkResultsByArray(
                f"select {columns}, cast(ps as bigint) "
                f"from vtwin_db.out_slide where ws >= {start * tick} "
                "order by ws",
                [(t * tick, (t + 10) * tick, t * tick, (t - 10) * tick)
                 for t in times],
                retry=60,
            )

        with self._window_tables(source, trigger) as (create, streams):
            options = ""
            if fill:
                self._insert_events("vtwin_src.d", source)
                options = (
                    "stream_options(pre_filter(v < 4 and w > 0) | "
                    f"fill_history({base * tick}))"
                )
            for name, (window, _) in windows.items():
                fields = self._bounds + ", cast(_twstart as bigint) raw_ts"
                if name == "count":
                    fields += ", _tpre_wstart ps, _tpre_wend pe"
                create(name, window, fields, options)
            create(
                "slide", "sliding(10a)",
                "_tcurrent_ts ws, _tnext_ts we, _tprev_ts ps, "
                "cast(_tcurrent_ts as bigint) raw_ts",
                options,
            )
            for stream in streams:
                self._wait_stream_ready(stream)
            if not fill:
                self._insert_events("vtwin_src.d", source)
            check()
            self._check_stream_rows(
                "vtwin_db", "out_count",
                [(None, None), (base * tick, (base + 2) * tick)],
                "cast(ps as bigint), cast(pe as bigint)",
            )
            if not fill and source == "ms":
                for name in [*windows, "slide"]:
                    self._recalculate(name, base * tick, (base + 25) * tick)
                check(replay=True)
            if not fill and source == "us":
                tdSql.execute(
                    "create table vtwin_db.d(ts timestamp,v int,w int)"
                )
                tdSql.execute(
                    "alter vtable vtwin_db.vt alter column v set vtwin_db.d.v"
                )
                for stream in streams:
                    self._wait_stream_ready(stream)
                self._insert_events("vtwin_db.d", trigger, offset=100)
                check(offset=100)
        print(f"event time {source} to {trigger}, fill={fill} [ passed ]")

    def test_stream_vtable_nested_precision(self):
        """Stream: nested virtual windows preserve parent and leaf times

        1. Compare eight nesting combinations on ms and us sources.
        2. Check leaf membership, parent boundaries and both column sums.
        3. Clear each output and verify the same rows on manual replay.

        Catalog:
            - Streams:VirtualTable

        Since: v3.5.0.0

        Labels: common,ci,stream,vtable

        Jira: 7217013616

        History:
            - 2026-12-21 Tony Zhang Check nested virtual window precision.
        """
        self.do_nested_precision()

    def do_nested_precision(self):
        base = self._base_ms
        count = "count_window(2)"
        interval = "interval(10a)"
        # Leaf bounds, row count, parent bounds and sums in the leaf.
        first = (0, 2, 2, 0, 2, 2, 30)
        # A nested interval includes the last tick before the next interval.
        first_interval = (0, 2, 2, 0, 9, 2, 30)
        windows = {
            "state_count": (
                "state_window(v) extend(1)", "count_window(2,v)", first,
            ),
            "event_count": (self._event, count, first),
            "session_count": ("session(ts, 10a)", count, first),
            "count_count": ("count_window(3)", count, first),
            "slide_count": ("sliding(10a)", count, (2, 4, 2, 10, 20, 3, 50)),
            "interval_count": (interval, count, first_interval),
            "interval_event": (interval, self._event, (0, 4, 3, 0, 9, 4, 60)),
            "interval_state": (interval, "state_window(v)", first_interval),
        }

        def check():
            for name, (_, _, expected) in windows.items():
                start, end, n, ps, pe, sv, sw = expected
                tdSql.checkResultsByArray(
                    "select srcname, cast(ws as bigint), cast(we as bigint), "
                    "raw_ts, dur, nr, cast(ps as bigint), cast(pe as bigint), "
                    f"sv, sw from vtwin_db.out_{name} order by srcname, ws",
                    [(src, (base + start) * 1000, (base + end) * 1000,
                      (base + start) * 1000, (end - start) * 1000, n,
                      (base + ps) * 1000, (base + pe) * 1000 +
                      (999 if pe == 9 else 0), sv, sw)
                     for src in ("ctrl", "vt")],
                    retry=60,
                )

        with self._window_tables() as (create, streams):
            self._create_control()
            for name, (parent, leaf, _) in windows.items():
                ps, pe = "_twstart", "_twend"
                if name == "slide_count":
                    ps, pe = "_tcurrent_ts", "_tnext_ts"
                create(
                    name, f"window({parent} as parent_w, {leaf} as leaf_w)",
                    f"{self._bounds}, cast(_twstart as bigint) raw_ts, "
                    f"parent_w.{ps} ps, parent_w.{pe} pe, %%tbname srcname, "
                    "sum(v) sv, sum(w) sw from %%trows",
                )
            for stream in streams:
                self._wait_stream_ready(stream)
            self._insert_events("vtwin_db.control_data", "us")
            self._insert_events("vtwin_src.d", "ms")
            check()
            for name in windows:
                self._recalculate(name, base * 1000, (base + 20) * 1000)
            check()
        print("nested virtual window precision [ passed ]")

    @staticmethod
    def _create_control():
        tdSql.execute(
            "create table vtwin_db.control_data(ts timestamp,v int,w int)"
        )
        tdSql.execute(
            "create vtable vtwin_db.ctrl(v from vtwin_db.control_data.v, "
            "w from vtwin_db.control_data.w) using vtwin_db.vst tags(2)"
        )

    def test_stream_vtable_precision_edges(self):
        """Stream: combine source columns at equal instants

        1. Compare single and split batches of millisecond input.
        2. Read a microsecond column at the same instant as a coarser source.
        3. Compare all groups again during historical recalculation.

        Catalog:
            - Streams:VirtualTable

        Since: v3.5.0.0

        Labels: common,ci,stream,vtable

        Jira: 7217013616

        History:
            - 2026-12-21 Tony Zhang Check cross-block virtual row merging.
        """
        self.do_precision_edges()

    def do_precision_edges(self):
        base = self._base_ms
        us = base * 1000
        sql = (
            "select srcname, cast(ws as bigint), cast(we as bigint), "
            "dur, nr, sv, sw from vtwin_db.out_edges order by srcname, ws"
        )

        def row(name):
            return (name, us, us + 1000, 1000, 2, 4, 100)

        with self._window_tables() as (create, streams):
            for table in ("vtwin_src.d2", "vtwin_db.d"):
                tdSql.execute(
                    f"create table {table}(ts timestamp,v int,w int)"
                )
            for tag, (name, v, w) in enumerate([
                ("batch2", "vtwin_src.d2", "vtwin_src.d2"),
                ("mixed", "vtwin_src.d", "vtwin_db.d"),
            ], start=2):
                tdSql.execute(
                    f"create vtable vtwin_db.{name}(v from {v}.v, "
                    f"w from {w}.w) using vtwin_db.vst tags({tag})"
                )
            create(
                "edges", "count_window(2,v,w)",
                f"{self._bounds}, %%tbname srcname, "
                "sum(v) sv, sum(w) sw from %%trows",
            )
            self._wait_stream_ready(streams[0])
            tdSql.execute(
                f"insert into vtwin_db.d values ({us},null,100)"
            )
            tdSql.execute(
                f"insert into vtwin_src.d2 values ({base},1,100) "
                f"vtwin_src.d values ({base},1,100) ({base + 1},3,null)"
            )
            live = [row("mixed"), row("vt")]
            tdSql.checkResultsByArray(sql, live, retry=60)
            tdSql.execute(
                f"insert into vtwin_src.d2 values ({base + 1},3,null)"
            )
            expected = [row("batch2"), *live]
            tdSql.checkResultsByArray(sql, expected, retry=60)
            self._recalculate("edges", us, us + 5000)
            tdSql.checkResultsByArray(sql, expected, retry=60)
        print("virtual precision edges [ passed ]")

    @pytest.mark.parametrize("fill", [False, True])
    def test_stream_vtable_leaf_precision(self, fill):
        """Stream: virtual window membership during live input and backfill

        1. Verify all six leaf types inside a closed interval.
        2. Check boolean state and TRUE_FOR predicates on merged rows.
        3. Compare session, interval and sliding without table partitioning.

        Catalog:
            - Streams:VirtualTable

        Since: v3.5.0.0

        Labels: common,ci,stream,vtable

        Jira: 7217013616

        History:
            - 2026-12-21 Tony Zhang Check virtual window membership.
        """
        self.do_leaf_precision(fill)

    def do_leaf_precision(self, fill):
        base = self._base_ms
        options = f"stream_options(fill_history({base * 1000}))" if fill else ""
        # Bounds, count and sum within the first 20 ms of input.
        pair = [(0, 2, 2, 2)]
        triple = [(0, 4, 3, 4)]
        windows = {
            "state_expr": ("state_window(v >= 2)", pair),
            "state_for": ("state_window(v) true_for(count 2)", pair),
            "event_for": (f"{self._event} true_for(2a)", triple),
            "count": ("count_window(2,v)", pair),
            "session": ("session(ts, 10a)", triple),
            "interval": ("interval(10a)", [(0, 9, 3, 4), (10, 19, 0, None)]),
            "slide": ("sliding(10a)", [(0, 10, 1, 1), (10, 20, 2, 3)]),
        }
        combined = {
            "session": [(0, 4, 6, 8)],
            "interval": [(0, 10, 6, 8), (10, 20, 0, None)],
            "slide": [(0, 10, 2, 2), (10, 20, 4, 6)],
        }

        def insert():
            self._insert_events("vtwin_db.control_data", "us")
            self._insert_events("vtwin_src.d", "ms")

        def check(name, rows, partition):
            columns = "cast(ws as bigint), cast(we as bigint), n, total"
            expected = [
                ((base + lo) * 1000,
                 (base + hi) * 1000 + (999 if hi in (9, 19) else 0), n, total)
                for lo, hi, n, total in rows
            ]
            if partition:
                columns += ", parent_ts, srcname"
                expected = [
                    (*row, base * 1000, src)
                    for row in expected for src in ("ctrl", "vt")
                ]
            order = "ws, srcname" if partition else "ws"
            tdSql.checkResultsByArray(
                f"select {columns} from vtwin_db.out_{name} "
                f"where ws < {(base + 20) * 1000} order by {order}",
                expected, retry=60,
            )

        with self._window_tables() as (create, streams):
            self._create_control()
            if fill:
                insert()
            for name, (leaf, _) in windows.items():
                bounds = "_twstart ws, _twend we"
                if name == "slide":
                    bounds = "_tcurrent_ts ws, _tnext_ts we"
                fields = f"{bounds}, count(*) n, sum(v) total"
                create(
                    name, f"window(interval(20a) as p, {leaf} as leaf_w)",
                    f"{fields}, cast(p._twstart as bigint) parent_ts, "
                    "%%tbname srcname from %%trows", options,
                )
                if name in combined:
                    create(f"all_{name}", leaf, f"{fields} from %%trows",
                           options, partition=False)
            for stream in streams:
                self._wait_stream_ready(stream)
            if not fill:
                insert()
            for name, (_, rows) in windows.items():
                check(name, rows, True)
            for name, rows in combined.items():
                check(f"all_{name}", rows, False)
        print(f"virtual window membership, fill={fill} [ passed ]")

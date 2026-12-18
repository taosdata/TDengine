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
        """Stream: finer source timestamps merging into one virtual tick keep LAST values

        1. Source data uses microsecond precision while the virtual table uses milliseconds.
        2. Two source rows in one virtual millisecond merge into one virtual row.
        3. LAST_ROW must see the merged non-NULL value instead of pruning to the newest physical row.
        4. count_window(2) puts both physical rows in one trigger window; the output database uses
           microsecond precision because trigger _twstart/_twend keep the source precision.

        Catalog:
            - Streams:VirtualTable

        Since: v3.4.4.2

        Labels: common,ci,stream,vtable

        Jira: 7207281737

        History:
            - 2026-12-16 AlexDuan Created mixed-precision VST LAST regression.
            - 2026-12-17 AlexDuan Use one count_window(2) trigger window and a us output db.
        """
        tdCom.create_snode_if_not_exists()
        src_db = f"vlm_{cachemodel}_src"
        vdb = f"vlm_{cachemodel}_vdb"
        out_db = f"vlm_{cachemodel}_out"
        out_last = f"out_mix_last_{cachemodel}"
        out_lr = f"out_mix_lr_{cachemodel}"
        stream_last = f"s_vmix_last_{cachemodel}"
        stream_lr = f"s_vmix_lr_{cachemodel}"

        try:
            tdSql.execute(f"drop database if exists {out_db} force")
            tdSql.execute(f"drop database if exists {vdb} force")
            tdSql.execute(f"drop database if exists {src_db} force")
            tdSql.execute(
                f"create database {src_db} vgroups 1 buffer 8 cachemodel '{cachemodel}' precision 'us'"
            )
            tdSql.execute(
                f"create database {vdb} vgroups 1 buffer 8 cachemodel '{cachemodel}' precision 'ms'"
            )
            tdSql.execute(
                f"create database {out_db} vgroups 1 buffer 8 cachemodel '{cachemodel}' precision 'us'"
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
            # count_window(1) emits one [T, T] window per physical source row,
            # and _twstart/_twend stay in the trigger source precision (us).
            # Use count_window(2) so both rows share one window, output to a
            # microsecond-precision database, and bound the scan by _twend so
            # the virtual millisecond collapses both rows for the LAST calc.
            tdSql.execute(
                f"create stream {out_db}.{stream_last} count_window(2, vc1) "
                f"from {vdb}.vst partition by tbname into {out_db}.{out_last} "
                "as select _twstart ws, last(vc1) l1, last(vc2) l2 "
                "from %%tbname where _c0 <= _twend"
            )
            tdSql.execute(
                f"create stream {out_db}.{stream_lr} count_window(2, vc1) "
                f"from {vdb}.vst partition by tbname into {out_db}.{out_lr} "
                "as select _twstart ws, last_row(vc1) l1, last_row(vc2) l2 "
                "from %%tbname where _c0 <= _twend"
            )
            self._wait_stream_ready(stream_last)
            self._wait_stream_ready(stream_lr)

            t1 = "2025-01-01 00:00:01.000100"
            # Both source rows map to the same virtual millisecond: the virtual row is (2, 100).
            tdSql.execute(
                f"insert into {src_db}.dev1 values "
                "('2025-01-01 00:00:01.000100', 1, 100, 1.5, null) "
                "('2025-01-01 00:00:01.000900', 2, null, 2.5, null)"
            )
            self._check_stream_rows(out_db, out_last, [(t1, 2, 100)], columns="ws, l1, l2")
            self._check_stream_rows(out_db, out_lr, [(t1, 2, 100)], columns="ws, l1, l2")
        finally:
            self._cleanup(src_db, vdb, [stream_last, stream_lr], out_db)
        print(f"stream vtable mixed precision cache={cachemodel} .......... [ passed ]")

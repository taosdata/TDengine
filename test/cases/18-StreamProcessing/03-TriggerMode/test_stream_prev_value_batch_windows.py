# Copyright (c) 2026 TAOS Data, Inc. <jhtao@taosdata.com>
#
# SPDX-License-Identifier: AGPL-3.0-or-later
#
# This program is free software: you can use, redistribute, and/or modify
# it under the terms of the GNU Affero General Public License, version 3
# or later ("AGPL"), as published by the Free Software Foundation.
#
# This program is distributed in the hope that it will be useful, but WITHOUT
# ANY WARRANTY; without even the implied warranty of MERCHANTABILITY or
# FITNESS FOR A PARTICULAR PURPOSE. See the GNU Affero General Public License
# for more details.
#
# You should have received a copy of the GNU Affero General Public License
# along with this program. If not, see <http://www.gnu.org/licenses/>.

import os
import re
import time

from new_test_framework.utils import tdDnodes, tdLog, tdSql, tdStream
from new_test_framework.utils.log_reader import LogReader


class TestStreamPrevValueBatchWindows:
    updatecfgDict = {"locale": "C"}

    def setup_class(cls):
        tdLog.debug(f"start to execute {__file__}")

    def prepare(self, dbname):
        tdStream.dropAllStreamsAndDbs()
        tdStream.ensureSnode()
        tdSql.prepare(dbname=dbname, vgroups=1)

    def wait_stream_ready(self, stream_name):
        for _ in range(30):
            tdSql.query(
                "select * from information_schema.ins_stream_tasks "
                f"where type = 'Trigger' and status = 'Running' and stream_name = '{stream_name}'"
            )
            if tdSql.queryRows > 0:
                time.sleep(2)
                return
            time.sleep(1)
        tdLog.exit(f"{stream_name} trigger task did not become ready")

    def assert_batched_calc_request(self, reader, db, stream_name, expected_windows):
        tdSql.query(
            "select stream_id from information_schema.ins_streams "
            f"where db_name='{db}' and stream_name='{stream_name}'"
        )
        assert tdSql.queryRows == 1, "stream not found in ins_streams"
        stream_id = format(int(str(tdSql.queryResult[0][0]), 16), "x")
        pattern = re.compile(r"realtime calc param size: (\d+)")
        deadline = time.monotonic() + 30
        text = ""
        seen = []
        while True:
            text += reader.read()
            seen = []
            for line in text.splitlines():
                if f"STREAM:{stream_id}," not in line:
                    continue
                match = pattern.search(line)
                if match is not None:
                    seen.append(int(match.group(1)))
            if expected_windows in seen:
                return
            assert time.monotonic() < deadline, (
                f"{stream_name} did not dispatch one calc request with "
                f"{expected_windows} windows; observed param sizes: {seen}"
            )
            time.sleep(0.2)

    def test_stream_prev_value_batch_windows(self):
        """count_window(1): previous value when one calc request carries several windows

        A single multi-row INSERT is consumed as one trigger batch and the daemon
        log asserts that one calc request carries all 4 count_window(1) windows.
        Precalc expressions such as `case when _c0 < _twstart then v end` must be
        evaluated with each window's own _twstart instead of the first window of
        the batch.

        Catalog:
            - Streams:TriggerMode

        Since: v3.4.5.0

        Labels: common,ci,integration,functional

        Jira: None

        Feishu: https://project.feishu.cn/taosdata_td/defect/detail/7239160130

        History:
            - 2026-12-29 yhdeng Created for Devon Energy D11 previous_setpoints regression

        """
        db = "prev_batch"
        self.prepare(db)

        base = 1735689600000  # 2025-01-01 00:00:00.000 UTC
        tdSql.execute(f"create table {db}.src (ts timestamp, v int)")
        tdSql.execute(
            f"create stream {db}.s count_window(1) from {db}.src "
            "stream_options(event_type(window_close)) into "
            f"{db}.out as select _twstart as ts, last(v) as cur_v, "
            "last(case when _c0 < _twstart then v end) as prev_v "
            f"from {db}.src where _c0 <= _twend and _c0 > _twend - 2d"
        )
        tdStream.checkStreamStatus("s")
        self.wait_stream_ready("s")

        reader = LogReader([os.path.join(tdDnodes.getDnodeDir(1), "log", "taosdlog.*")])

        # One statement so all four windows reach one calculation batch.
        tdSql.execute(
            f"insert into {db}.src values "
            f"({base - 86400000}, 48) ({base - 120000}, 50) "
            f"({base}, 48) ({base + 60000}, 55)"
        )

        tdSql.checkResultsByArray(
            f"select cast(ts as bigint), cur_v, prev_v from {db}.out order by ts",
            [
                (base - 86400000, 48, None),
                (base - 120000, 50, 48),
                (base, 48, 50),
                (base + 60000, 55, 48),
            ],
            retry=60,
        )
        self.assert_batched_calc_request(reader, db, "s", 4)

    def test_stream_prev_value_two_window_batch_d11(self):
        """count_window(1): D11 exact wrong value (48 instead of 50) with [T0-2m, T0] batch

        The historical row T0-24h is processed first. Then a single INSERT writes
        T0-2m=50 and T0=48, so one calc request carries the two windows
        [T0-2m, T0]. On the old per-block precalc the T0 window reuses T0-2m's
        _twstart, filters out the 50 row, and emits 48 from T0-24h; the fixed
        engine emits 50.

        Catalog:
            - Streams:TriggerMode

        Since: v3.4.5.0

        Labels: common,ci,integration,functional

        Jira: None

        Feishu: https://project.feishu.cn/taosdata_td/defect/detail/7239160130

        History:
            - 2026-12-29 yhdeng Added D11 two-window batch value regression

        """
        db = "prev_batch_d11"
        self.prepare(db)

        base = 1735776000000  # 2025-01-02 00:00:00.000 UTC
        tdSql.execute(f"create table {db}.src (ts timestamp, sp int)")
        tdSql.execute(
            f"create stream {db}.s count_window(1) from {db}.src "
            "stream_options(event_type(window_close)) into "
            f"{db}.out as select _twstart as ts, last(sp) as cur_v, "
            "last(case when _c0 < _twstart then sp end) as prev_v "
            f"from {db}.src where _c0 <= _twend and _c0 > _twend - 2d"
        )
        tdStream.checkStreamStatus("s")
        self.wait_stream_ready("s")

        # The previous-day row is handled by its own earlier calc request.
        tdSql.execute(f"insert into {db}.src values ({base - 86400000}, 48)")
        tdSql.checkResultsByArray(
            f"select cast(ts as bigint), cur_v, prev_v from {db}.out order by ts",
            [(base - 86400000, 48, None)],
            retry=60,
        )

        reader = LogReader([os.path.join(tdDnodes.getDnodeDir(1), "log", "taosdlog.*")])

        # One statement so [T0-2m, T0] reach one calculation batch.
        tdSql.execute(
            f"insert into {db}.src values ({base - 120000}, 50) ({base}, 48)"
        )
        tdSql.checkResultsByArray(
            f"select cast(ts as bigint), cur_v, prev_v from {db}.out order by ts",
            [
                (base - 86400000, 48, None),
                (base - 120000, 50, 48),
                (base, 48, 50),
            ],
            retry=60,
        )
        self.assert_batched_calc_request(reader, db, "s", 2)

    def test_stream_prev_value_batch_windows_varchar(self):
        """count_window(1): VARCHAR precalc expression when one calc request carries several windows

        Same batched count_window(1) shape as the D11 integer regression, but the
        scalar precalc column is VARCHAR instead of INT. The window-dependent
        precalc column is var-length, so the per-window slice must skip the
        uninitialised slot when copying columns and evaluate it on the slice;
        otherwise the calculation request fails.

        Catalog:
            - Streams:TriggerMode

        Since: v3.4.5.0

        Labels: common,ci,integration,functional

        Jira: None

        Feishu: https://project.feishu.cn/taosdata_td/defect/detail/7239160130

        History:
            - 2026-12-31 yhdeng Added VARCHAR window precalc regression

        """
        db = "prev_batch_varchar"
        self.prepare(db)

        base = 1735862400000  # 2025-01-03 00:00:00.000 UTC
        tdSql.execute(f"create table {db}.src (ts timestamp, sp varchar(20))")
        tdSql.execute(
            f"create stream {db}.s count_window(1) from {db}.src "
            "stream_options(event_type(window_close)) into "
            f"{db}.out as select _twstart as ts, last(sp) as cur_v, "
            "last(case when _c0 < _twstart then sp end) as prev_v "
            f"from {db}.src where _c0 <= _twend and _c0 > _twend - 2d"
        )
        tdStream.checkStreamStatus("s")
        self.wait_stream_ready("s")

        reader = LogReader([os.path.join(tdDnodes.getDnodeDir(1), "log", "taosdlog.*")])

        # One statement so all four windows reach one calculation batch.
        tdSql.execute(
            f"insert into {db}.src values "
            f"({base - 86400000}, 'a') ({base - 120000}, 'b') "
            f"({base}, 'a') ({base + 60000}, 'c')"
        )

        tdSql.checkResultsByArray(
            f"select cast(ts as bigint), cur_v, prev_v from {db}.out order by ts",
            [
                (base - 86400000, "a", None),
                (base - 120000, "b", "a"),
                (base, "a", "b"),
                (base + 60000, "c", "a"),
            ],
            retry=60,
        )
        self.assert_batched_calc_request(reader, db, "s", 4)

    def test_dynamic_bit_duration_empty_window_uses_own_params(self):
        """count_window(1): empty window recomputes its dynamic bit_duration predecessor

        Three count_window(1) windows at 10/20/30s arrive in one trigger batch.
        The calc table has rows only at 10s (0) and 20s (1). The bit_duration
        input precalc depends on _twend, so the 30s window must recompute the
        20s predecessor with its own _twend (value 1) and report the 10s LOCF
        duration instead of reusing the previous window's evaluated value.

        Catalog:
            - Streams:TriggerMode

        Since: v3.4.5.0

        Labels: common,ci,integration,functional

        Jira: None

        Feishu: https://project.feishu.cn/taosdata_td/defect/detail/7239160130

        History:
            - 2026-12-31 yhdeng Added dynamic bit_duration empty-window regression

        """
        db = "bitdur_dynamic_empty"
        tdStream.dropAllStreamsAndDbs()
        tdStream.ensureSnode()
        tdSql.prepare(dbname=db, vgroups=1, precision="ms")

        base = 1735689600000
        tdSql.execute(f"create table {db}.trig (ts timestamp, c int)")
        tdSql.execute(f"create table {db}.readings (ts timestamp, v int)")
        tdSql.execute(
            f"create stream {db}.s count_window(1) from {db}.trig "
            "stream_options(event_type(window_close)) into "
            f"{db}.out as select _twend as ts, count(*) as n, "
            "bit_duration(case when _c0 = _twend then 0 else v end, 1, 0) as dur "
            f"from {db}.readings where _c0 > _twend - 10s and _c0 <= _twend"
        )
        tdStream.checkStreamStatus("s")
        self.wait_stream_ready("s")

        tdSql.execute(
            f"insert into {db}.readings values "
            f"({base + 10000}, 0) ({base + 20000}, 1)"
        )
        time.sleep(1)
        # One trigger batch for all three windows.
        tdSql.execute(
            f"insert into {db}.trig values "
            f"({base + 10000}, 1) ({base + 20000}, 1) ({base + 30000}, 1)"
        )
        tdSql.checkResultsByArray(
            f"select cast(ts as bigint), n, dur from {db}.out order by ts",
            [
                (base + 10000, 1, 0),
                (base + 20000, 1, 0),
                (base + 30000, 0, 10000),
            ],
            retry=60,
        )

    def test_event_window_same_start_open_close_multi_vgroup(self):
        """event_window open|close with same _twstart over a multi-vgroup stable

        An event window that opens at T and closes at T+1s emits two output
        windows sharing _twstart=T (only _twend differs). With the calc table on
        a two-vgroup super table, both windows must keep their own value: the
        open snapshot sums only rows with _c0 < _twend (0), the close snapshot
        sums every row in range (26). Before the merge-key fix the merge
        collapsed both windows by _twstart and polluted the open result.

        Catalog:
            - Streams:TriggerMode

        Since: v3.4.5.0

        Labels: common,ci,integration,functional

        Jira: None

        Feishu: https://project.feishu.cn/taosdata_td/defect/detail/7239160130

        History:
            - 2026-12-30 yhdeng Added multi-vgroup same-start open/close merge regression

        """
        db = "prev_batch_same_start"
        tdStream.dropAllStreamsAndDbs()
        tdStream.ensureSnode()
        tdSql.prepare(dbname=db, vgroups=2)
        tdSql.execute(f"create stable {db}.stb (ts timestamp, v int) tags(g int)")
        for i in range(4):
            tdSql.execute(f"create table {db}.t{i} using {db}.stb tags({i + 1})")
        tdSql.execute(f"create table {db}.trig (ts timestamp, ev int)")

        tdSql.execute(
            f"create stream {db}.s event_window(start with ev = 1 end with ev = 2) from {db}.trig "
            "stream_options(event_type(window_open|window_close)) into "
            f"{db}.out as select _twend as ts, sum(case when _c0 < _twend then v else 0 end) as sv, count(*) as cnt "
            f"from {db}.stb where _c0 > _twend - 2d and _c0 <= _twend"
        )
        tdStream.checkStreamStatus("s")
        self.wait_stream_ready("s")

        reader = LogReader([os.path.join(tdDnodes.getDnodeDir(1), "log", "taosdlog.*")])

        base = 1735689600000
        tdSql.execute(f"insert into {db}.t0 values ({base}, 3) ({base + 1000}, 0)")
        tdSql.execute(f"insert into {db}.t1 values ({base}, 5)")
        tdSql.execute(f"insert into {db}.t2 values ({base}, 7)")
        tdSql.execute(f"insert into {db}.t3 values ({base}, 11)")
        time.sleep(2)
        tdSql.execute(f"insert into {db}.trig values ({base}, 1) ({base + 1000}, 2)")

        tdSql.checkResultsByArray(
            f"select cast(ts as bigint), sv, cnt from {db}.out order by ts",
            [(base, 0, 4), (base + 1000, 26, 5)],
            retry=60,
        )
        self.assert_batched_calc_request(reader, db, "s", 2)

    def test_event_window_same_start_append_twend_multi_vgroup(self):
        """same-start event windows when the query does not project _twend

        Same setup as the previous case, but the calc query does not select
        _twend, so the planner appends a fresh _twend placeholder column for
        the merge key instead of reusing a projected one.

        Catalog:
            - Streams:TriggerMode

        Since: v3.4.5.0

        Labels: common,ci,integration,functional

        Jira: None

        Feishu: https://project.feishu.cn/taosdata_td/defect/detail/7239160130

        History:
            - 2026-12-31 yhdeng Added appended _twend merge-key regression

        """
        db = "prev_batch_same_start_append"
        tdStream.dropAllStreamsAndDbs()
        tdStream.ensureSnode()
        tdSql.prepare(dbname=db, vgroups=2)
        tdSql.execute(f"create stable {db}.stb (ts timestamp, v int) tags(g int)")
        for i in range(4):
            tdSql.execute(f"create table {db}.t{i} using {db}.stb tags({i + 1})")
        tdSql.execute(f"create table {db}.trig (ts timestamp, ev int)")

        tdSql.execute(
            f"create stream {db}.s event_window(start with ev = 1 end with ev = 2) from {db}.trig "
            "stream_options(event_type(window_open|window_close)) into "
            f"{db}.out as select max(ts) as ts, sum(case when _c0 < _twend then v else 0 end) as sv, "
            f"count(*) as cnt from {db}.stb where _c0 > _twend - 2d and _c0 <= _twend"
        )
        tdStream.checkStreamStatus("s")
        self.wait_stream_ready("s")

        reader = LogReader([os.path.join(tdDnodes.getDnodeDir(1), "log", "taosdlog.*")])

        base = 1735689600000
        tdSql.execute(f"insert into {db}.t0 values ({base}, 3) ({base + 1000}, 0)")
        tdSql.execute(f"insert into {db}.t1 values ({base}, 5)")
        tdSql.execute(f"insert into {db}.t2 values ({base}, 7)")
        tdSql.execute(f"insert into {db}.t3 values ({base}, 11)")
        time.sleep(2)
        tdSql.execute(f"insert into {db}.trig values ({base}, 1) ({base + 1000}, 2)")

        tdSql.checkResultsByArray(
            f"select cast(ts as bigint), sv, cnt from {db}.out order by ts",
            [(base, 0, 4), (base + 1000, 26, 5)],
            retry=60,
        )
        self.assert_batched_calc_request(reader, db, "s", 2)

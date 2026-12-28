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

from new_test_framework.utils import tdLog, tdSql, tdStream
from new_test_framework.utils.srvCtl import sc

import re
import time
from pathlib import Path


class TestStreamTriggerSourceColumns:
    case_db = "stream_source_columns"
    base = 1767225600000
    outputs = ("interval_out", "sliding_out")

    def setup_class(cls):
        tdLog.debug(f"start to execute {__file__}")
        tdStream.ensureSnode()

    def prepare_streams(self):
        tdSql.prepare(dbname=self.case_db, vgroups=1, keep=3650)
        tdSql.execute("create table raw (ts timestamp, v int)")
        tdSql.execute("create table feedback (ts timestamp, v int)")
        tdSql.execute(
            "create stable vst (ts timestamp, sample int, result int) "
            "tags (device int) virtual 1"
        )
        tdSql.execute(
            f"create vtable vt (sample from {self.case_db}.raw.v, "
            f"result from {self.case_db}.feedback.v) using vst tags (1)"
        )

        # Project the feedback column in the trigger scan so its WAL is
        # visible to the filter even though it cannot drive either stream.
        options = "stream_options(ignore_nodata_trigger | pre_filter(sample >= 0 or result >= 0))"
        tdSql.execute(
            f"create stream source_interval interval(2s, sample) sliding(2s) "
            f"from vst partition by tbname {options} into interval_out as "
            "select _twstart as ts, sum(sample) as s, sum(result) as r "
            "from %%tbname where ts >= _twstart and ts < _twend"
        )
        tdSql.execute(
            f"create stream source_sliding sliding(2s, sample) "
            f"from vst partition by tbname {options} into sliding_out as "
            "select _tcurrent_ts as ts, sum(sample) as s, sum(result) as r "
            "from %%tbname where ts > _tprev_ts and ts <= _tcurrent_ts"
        )
        tdStream.checkStreamStatus("source_interval")
        tdStream.checkStreamStatus("source_sliding")

    def insert_rows(self, table, values):
        rows = " ".join(f"({self.base + offset},{value})" for offset, value in values)
        tdSql.execute(f"insert into {table} values {rows}")

    def check_outputs(self, counts, feedback_sum):
        for output in self.outputs:
            tdSql.checkResultsByFunc(
                f"select count(*), sum(r) from {self.case_db}.{output}",
                lambda: tdSql.getData(0, 0) == counts
                and tdSql.getData(0, 1) == feedback_sum,
                retry=40,
            )

    def check_feedback_wal(self, offsets):
        deadline = time.monotonic() + 25
        while time.monotonic() < deadline:
            entries = []
            for log in Path(sc.dnodeLogPath(1)).glob("taosdlog.[01]"):
                with log.open("rb") as data:
                    offset = offsets.get(log, 0)
                    if data.seek(0, 2) >= offset:
                        data.seek(offset)
                    else:
                        data.seek(0)
                    entries.extend(data.read().decode(errors="replace").splitlines())
            skipped = set(
                re.findall(r"STREAM:([0-9a-f]+).*Skipped non-driving WAL", "\n".join(entries))
            )
            if len(skipped) == 2:
                for entry in entries:
                    stream = re.search(r"STREAM:([0-9a-f]+)", entry)
                    if stream and stream[1] in skipped:
                        assert "send calc request to node" not in entry, entry
                        assert "add recalc request for disorder data" not in entry, entry
                return
            time.sleep(0.25)
        raise AssertionError(f"both triggers must process the feedback WAL, observed {skipped}")

    def do_check_feedback_isolation(self):
        tdSql.execute("alter all dnodes 'stDebugFlag 135'")
        self.prepare_streams()
        self.insert_rows("raw", [(500, 10), (2500, 20), (4500, 30), (6500, 40)])
        self.check_outputs(3, None)

        logs = Path(sc.dnodeLogPath(1))
        offsets = {log: log.stat().st_size for log in logs.glob("taosdlog.[01]")}
        self.insert_rows("feedback", [(500, 999), (8500, 77), (18500, 777)])
        self.check_feedback_wal(offsets)
        self.check_outputs(3, None)

        self.insert_rows("raw", [(8500, 50), (10500, 60)])
        self.check_outputs(5, 77)
        tdLog.info("source column feedback isolation passed")

    def test_stream_trigger_source_columns(self):
        """Selected virtual columns isolate interval and sliding triggers

        Submit old and future data to the feedback table and observe both
        triggers consuming its WAL without additional calculation. Verify
        that new acquisition data still fires and can read feedback values.

        Catalog:
            - Streams:03-TriggerMode

        Since: v3.5.0.0

        Labels: common,ci,integration,functional

        Feishu: https://project.feishu.cn/taosdata_td/feature/detail/7214609948

        History:
            - 2026-12-18 Wang Mingming Created
        """
        try:
            self.do_check_feedback_isolation()
        finally:
            tdSql.execute(f"drop stream if exists {self.case_db}.source_interval")
            tdSql.execute(f"drop stream if exists {self.case_db}.source_sliding")
            tdSql.execute(f"drop database if exists {self.case_db} force")

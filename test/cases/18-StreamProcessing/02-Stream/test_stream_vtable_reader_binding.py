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
# FITNESS FOR A PARTICULAR PURPOSE.
#
# You should have received a copy of the GNU Affero General Public License
# along with this program. If not, see <http://www.gnu.org/licenses/>.

import time

from new_test_framework.utils import tdLog, tdSql, tdStream


class TestStreamVtableReaderBinding:
    db = "stream_vtb_binding"
    source_db = "stream_vtb_binding_source"
    base_ts = 1750046400000  # Fixed epoch milliseconds.

    def setup_class(cls):
        tdLog.debug(f"start to execute {__file__}")

    # --- util ---
    def historical_rows(self):
        return " ".join(f"({self.base_ts + i * 1000}, {i})" for i in range(10))

    def wait_min_rows(self, table, expected_rows):
        tdSql.checkResultsByFunc(
            sql=f"select count(*) from {self.db}.{table}",
            func=lambda: tdSql.getRows() == 1 and tdSql.getData(0, 0) >= expected_rows,
        )

    def write_until_stream_reads(self, batch_sql, observed, timeout=90, wait=15):
        """Write batches until the stream consumes one.

        Binding a source table that appears at runtime is asynchronous: the vtable patch has to
        reach the reader vgroup first, and rows written before the republished SET_TABLE are
        consumed by the WAL scan without a binding and dropped for good (the history range is
        fixed when the stream is created). Retry with fresh timestamps instead of racing the
        patch.
        """
        deadline = time.time() + timeout
        attempt = 0
        while time.time() < deadline:
            attempt += 1
            tdSql.execute(batch_sql(attempt))
            retry_until = min(deadline, time.time() + wait)
            while time.time() < retry_until:
                if observed():
                    return True
                time.sleep(2)
        return observed()

    def trigger_task_identity(self, stream):
        """Return the trigger tasks of a stream as (task_id, deploy_id) pairs.

        A stop/redeploy replaces the task and bumps deploy_id, so comparing this snapshot before and
        after an operation proves the stream was not restarted behind the reader rebind.
        """
        tdSql.query(
            f"select task_id, deploy_id from information_schema.ins_stream_tasks "
            f"where stream_name='{stream}' and type='Trigger'"
        )
        assert tdSql.getRows() >= 1, "trigger task of the stream is missing"
        return {(tdSql.getData(row, 0), tdSql.getData(row, 1)) for row in range(tdSql.getRows())}

    def reader_task_identity(self, stream):
        tdSql.query(
            "select task_id, deploy_id, node_id from information_schema.ins_stream_tasks "
            f"where stream_name='{stream}' and type='Reader' and node_type='vnode'"
        )
        return {tuple(tdSql.getData(row, col) for col in range(3)) for row in range(tdSql.getRows())}

    def has_window(self, table, min_sum, max_sum=None):
        max_sum = min_sum if max_sum is None else max_sum
        tdSql.query(f"select cnt from {self.db}.{table} where cnt = 3 and sumv between {min_sum} and {max_sum}")
        return tdSql.getRows() > 0

    def check_stream_alive(self, stream):
        tdSql.checkResultsByFunc(
            sql=f"select status from information_schema.ins_streams "
            f"where db_name='{self.db}' and stream_name='{stream}'",
            func=lambda: tdSql.getRows() == 1 and tdSql.getData(0, 0) in ("Running", "Idle"),
        )

    # --- impl ---
    def do_stream_survives_vtable_rebind(self):
        tdStream.ensureSnode()

        tdSql.execute(f"drop database if exists {self.db}")
        tdSql.execute(f"drop database if exists {self.source_db}")
        tdSql.execute(f"create database {self.db} vgroups 4 buffer 8 precision 'ms'")
        tdSql.execute(f"create database {self.source_db} vgroups 1 buffer 8 precision 'ms'")
        tdSql.execute(f"create table {self.source_db}.ct3 (ts timestamp, v int)")
        tdSql.query(f"select vgroup_id from information_schema.ins_tables where db_name='{self.source_db}' "
                    "and table_name='ct3'")
        tdSql.checkRows(1)
        source_vgroup = tdSql.getData(0, 0)
        tdSql.execute(f"use {self.db}")
        tdSql.execute("create table stb (ts timestamp, v int) tags (t int)")
        tdSql.execute("create table ct1 using stb tags(1)")
        tdSql.execute("create table ct2 using stb tags(2)")
        tdSql.execute("create table vstb (ts timestamp, v int) tags (t int) virtual 1")
        tdSql.execute(f"create vtable vct1 (v from {self.db}.ct1.v) using {self.db}.vstb tags(1)")
        tdSql.execute(f"create vtable vct2 (v from {self.db}.ct2.v) using {self.db}.vstb tags(2)")

        rows = self.historical_rows()
        tdSql.execute(f"insert into ct1 values {rows}")
        tdSql.execute(f"insert into ct2 values {rows}")

        tdSql.execute(
            "create stream s1 count_window(3) from vstb partition by tbname, t "
            "stream_options(fill_history(1)) into res (ts, cnt, sumv) "
            "as select first(_c0), count(*), sum(v) from %%trows"
        )
        self.wait_min_rows("res", 6)
        self.check_stream_alive("s1")
        print("vtable stream history ..................... [ passed ]")

        # The identity is captured before the runtime vtable exists: a stop/redeploy during either the
        # add or the rebind replaces the trigger task, so both phases compare against this snapshot.
        identity_before = self.trigger_task_identity("s1")
        readers_before = self.reader_task_identity("s1")
        assert readers_before and all(reader[2] != source_vgroup for reader in readers_before)

        # A vtable created at runtime joins the stream through a binding patch. Rows written
        # before that patch reaches the source vgroup are dropped, so keep writing fresh batches
        # until the new reader produces a window.
        tdSql.execute(f"create vtable vct3 (v from {self.source_db}.ct3.v) using {self.db}.vstb tags(3)")
        assert self.write_until_stream_reads(
            lambda attempt: f"insert into {self.source_db}.ct3 values "
            + " ".join(
                f"({self.base_ts + (1000 + 10 * attempt + i) * 1000}, 1200)"
                for i in range(3)
            ),
            lambda: self.has_window("res", 3600)
            and any(reader[2] == source_vgroup for reader in self.reader_task_identity("s1") - readers_before),
        ), "new source vgroup did not publish results through a new reader"
        self.check_stream_alive("s1")
        assert self.trigger_task_identity("s1") == identity_before, (
            "stream was redeployed during the runtime vtable add"
        )
        print("runtime vtable add ........................ [ passed ]")

        # Re-pointing a vtable column refreshes the reader binding without a data change. The new
        # source carries values that exist nowhere else, so only a rebind that really took effect
        # can produce the asserted window.
        tdSql.execute("create table ct4 using stb tags(1)")
        tdSql.execute(f"alter vtable vct1 alter column v set {self.db}.ct4.v")
        # The rebind drops the open window state, so the three new rows form the newest window on
        # their own. Their values exist in no other source, so only a rebind that really took
        # effect can produce this result.
        assert self.write_until_stream_reads(
            lambda attempt: "insert into ct4 values "
            + " ".join(
                f"({self.base_ts + (3000 + 10 * attempt + i) * 1000}, {800 + attempt})"
                for i in range(3)
            ),
            lambda: self.has_window("res", 2403, 2499),
        ), "no window from the rebound source"
        self.check_stream_alive("s1")
        assert self.trigger_task_identity("s1") == identity_before, "stream was redeployed during the rebind"
        print("vtable column rebind ...................... [ passed ]")

    # --- main ---
    def test_stream_vtable_reader_binding(self):
        """Vtable stream survives reader binding refresh

        1. Create a vtable stream with historical data and verify the history result.
        2. Add a vtable at runtime, writing until its asynchronous binding patch reaches the
           source vgroup, and alter a vtable column reference while the stream runs.
        3. Verify the stream keeps running and keeps producing results instead of being
           stopped and redeployed by a reader binding refresh.

        Catalog:
            - Streams:VirtualTable

        Since: v3.4.4.4

        Labels: common,ci

        Jira: 7199852719

        History:
            - 2026-12-07 Created
        """
        self.do_stream_survives_vtable_rebind()

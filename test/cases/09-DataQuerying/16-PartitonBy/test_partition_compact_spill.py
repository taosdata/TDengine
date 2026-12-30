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

from new_test_framework.utils import tdLog, tdSql

import pytest


pytestmark = pytest.mark.timeout(360)


class TestPartitionCompactSpill:
    updatecfgDict = {
        "encryptAlgorithm": "sm4",
        "encryptScope": "query_spill",
    }

    DB_NAME = "test_partition_compact_spill"
    TABLE_NAME = "data"
    BATCH_SIZE = 500
    # Exceed 100 MiB even with the minimum 512-byte Partition page.
    GROUP_COUNT = 205600
    BASE_TS = 1700000000000

    def setup_class(cls):
        tdLog.debug(f"start to execute {__file__}")

    # --- util ---

    def prepare_data(self):
        tdSql.execute(f"drop database if exists {self.DB_NAME}")
        tdSql.execute(f"create database {self.DB_NAME}")
        tdSql.execute(f"use {self.DB_NAME}")
        tdSql.execute(
            f"create table {self.TABLE_NAME} "
            f"(ts timestamp, gid int, value varchar(32), metric int)"
        )

        values = []
        timestamp = self.BASE_TS
        expected_rows = 0
        expected_gid_sum = 0
        expected_length_sum = 0
        expected_value_rows = 0
        expected_metric_rows = 0
        expected_metric_sum = 0

        def flush_batch():
            if not values:
                return
            tdSql.execute(
                f"insert into {self.TABLE_NAME} values " + " ".join(values)
            )
            values.clear()

        def append_row(gid, value):
            # Every third row stores NULL in the var-length column and every
            # fourth row in the fixed-length one, so both NULL encodings -
            # the offset marker and the bitmap bit - cross a spill boundary.
            nonlocal timestamp, expected_rows, expected_gid_sum
            nonlocal expected_length_sum, expected_value_rows
            nonlocal expected_metric_rows, expected_metric_sum
            value_null = expected_rows % 3 == 0
            metric_null = expected_rows % 4 == 0
            metric = gid + 1

            value_sql = "NULL" if value_null else f"'{value}'"
            metric_sql = "NULL" if metric_null else f"{metric}"
            values.append(f"({timestamp}, {gid}, {value_sql}, {metric_sql})")

            timestamp += 1
            expected_rows += 1
            expected_gid_sum += gid
            if not value_null:
                expected_length_sum += len(value)
                expected_value_rows += 1
            if not metric_null:
                expected_metric_sum += metric
                expected_metric_rows += 1
            if len(values) == self.BATCH_SIZE:
                flush_batch()

        for _ in range(100):
            append_row(-1, "hot-value")
        for gid in range(self.GROUP_COUNT - 800):
            append_row(gid, f"value-{gid}")
        for _ in range(100):
            append_row(-1, "hot-value")
        for gid in range(self.GROUP_COUNT - 800, self.GROUP_COUNT - 400):
            append_row(gid, f"value-{gid}")
        for _ in range(100):
            append_row(-1, "hot-value")
        for gid in range(self.GROUP_COUNT - 400, self.GROUP_COUNT):
            append_row(gid, f"value-{gid}")
        flush_batch()

        self.expected_rows = expected_rows
        self.expected_gid_sum = expected_gid_sum
        self.expected_length_sum = expected_length_sum
        self.expected_value_rows = expected_value_rows
        self.expected_metric_rows = expected_metric_rows
        self.expected_metric_sum = expected_metric_sum

    # --- impl ---

    def do_partition_limit_offset(self):
        tdSql.execute("drop database if exists test_partition_limit")
        tdSql.execute("create database test_partition_limit vgroups 1")
        tdSql.execute("use test_partition_limit")
        tdSql.execute("create table t (ts timestamp, k varchar(1024), gid int)")
        first = "wide-partition-key-a"
        second = "wide-partition-key-b"
        ts = self.BASE_TS
        tdSql.execute(
            f"insert into t values ({ts}, '{first}', 1) "
            f"({ts + 1}, '{first}', 2) ({ts + 2}, '{second}', 1) "
            f"({ts + 3}, '{second}', 2)"
        )

        tdSql.query("select k from t partition by k limit 1", queryTimes=1)
        tdSql.checkEqual(sorted(tdSql.queryResult), [(first,), (second,)])

        # Strict checks expose invalid offsets when merging projected blocks.
        show = "show dnode 1 variables like 'safetyCheckLevel'"
        alter = "alter all dnodes 'safetyCheckLevel'"
        tdSql.query(show)
        tdSql.checkRows(1)
        previous = tdSql.getData(0, 2)
        try:
            if previous != "2":
                tdSql.execute(f"{alter} '2'")
                tdSql.checkDataLoop(0, 2, "2", show)
            tdSql.query(
                "select k, gid + 1 from "
                "(select k, gid from t partition by k limit 10) q",
                queryTimes=1,
            )
            tdSql.checkEqual(
                sorted(tdSql.queryResult),
                [(first, 2), (first, 3), (second, 2), (second, 3)],
            )

            # Each gid has two distinct payloads. The two slices must
            # recover both values regardless of partition output order.
            slices = []
            for clause in ("limit 1", "limit 10 offset 1"):
                tdSql.query(
                    "select gid + 1, k from "
                    f"(select gid, k from t partition by gid {clause}) q",
                    queryTimes=1,
                )
                gids = sorted(row[0] for row in tdSql.queryResult)
                tdSql.checkEqual(gids, [2, 3])
                slices.extend(tdSql.queryResult)
            tdSql.checkEqual(
                sorted(slices),
                [(2, first), (2, second), (3, first), (3, second)],
            )
        finally:
            if previous != "2":
                tdSql.execute(f"{alter} '{previous}'")
                tdSql.checkDataLoop(0, 2, previous, show)
        print("partition limit and offset ...................... [ passed ]")

    def do_compact_spill(self):
        tdSql.query(
            "select count(*), sum(gid), sum(length(value)) from "
            f"(select gid, value from {self.TABLE_NAME} partition by gid)"
        )
        tdSql.checkRows(1)
        tdSql.checkData(0, 0, self.expected_rows)
        tdSql.checkData(0, 1, self.expected_gid_sum)
        tdSql.checkData(0, 2, self.expected_length_sum)
        print("partition compact spill ......................... [ passed ]")

    def do_compact_spill_nulls(self):
        # count() skips NULL, so the counts below differ from count(*) only
        # if the NULL markers survive the spill round trip. A lost marker
        # also inflates sum(metric), since the payload of a NULL fixed-length
        # row is zero rather than absent.
        tdSql.query(
            "select count(*), count(value), count(metric), sum(metric) from "
            f"(select gid, value, metric from {self.TABLE_NAME} "
            "partition by gid)"
        )
        tdSql.checkRows(1)
        tdSql.checkData(0, 0, self.expected_rows)
        tdSql.checkData(0, 1, self.expected_value_rows)
        tdSql.checkData(0, 2, self.expected_metric_rows)
        tdSql.checkData(0, 3, self.expected_metric_sum)
        print("partition compact spill nulls .................. [ passed ]")

    def do_wide_key_spill(self):
        # The hot key encodes to 17 bytes, or 6 when value is NULL.
        sql = (
            "select count(*), sum(gid), count(value), sum(length(value)), "
            "count(metric), sum(metric), sum(case when value = "
            "(case when gid = -1 then 'hot-value' "
            "else concat('value-', cast(gid as varchar(12))) end) "
            "then 1 else 0 end), min(cast(ts as bigint)), "
            "max(cast(ts as bigint)) from "
            f"(select ts, gid, value, metric from {self.TABLE_NAME} "
            "partition by gid, value)"
        )
        tdSql.query("explain " + sql)
        assert any("Partition" in row[0] for row in tdSql.queryResult)
        tdSql.query(sql, queryTimes=1)
        tdSql.checkRows(1)
        tdSql.checkData(0, 0, self.expected_rows)
        tdSql.checkData(0, 1, self.expected_gid_sum)
        tdSql.checkData(0, 2, self.expected_value_rows)
        tdSql.checkData(0, 3, self.expected_length_sum)
        tdSql.checkData(0, 4, self.expected_metric_rows)
        tdSql.checkData(0, 5, self.expected_metric_sum)
        tdSql.checkData(0, 6, self.expected_value_rows)
        tdSql.checkData(0, 7, self.BASE_TS)
        tdSql.checkData(0, 8, self.BASE_TS + self.expected_rows - 1)
        print("partition wide key spill ................... [ passed ]")

    def do_interp_reserved_column_spill(self):
        start = self.BASE_TS
        end = start + self.expected_rows
        sql = (
            "select gid + 1, cast(_irowts as bigint), interp(gid, 1) "
            f"from {self.TABLE_NAME} partition by gid + 1 "
            f"range({start}, {end}) "
            f"every({self.expected_rows}a) fill(prev)"
        )
        tdSql.query("explain " + sql)
        assert any("Partition" in str(row) for row in tdSql.queryResult)
        tdSql.query(sql, queryTimes=1)
        expected = [(0, start, -1)] + [
            (gid + 1, end, gid) for gid in range(-1, self.GROUP_COUNT)
        ]
        assert sorted(map(tuple, tdSql.queryResult)) == expected
        print("interp reserved spill ............... [ passed ]")

    def do_page_growth_capacity(self):
        tdSql.execute("drop database if exists test_partition_page_growth")
        tdSql.execute("create database test_partition_page_growth vgroups 1")
        tdSql.execute("use test_partition_page_growth")

        # At width 1500, both the initial page and the 16 KiB class hold
        # only ten rows. Smaller widths also exercise successful growth.
        for width in (128, 1400, 1500):
            table = f"wide_{width}"
            tdSql.execute(
                f"create table {table} (ts timestamp, gid int, row_id int, "
                f"value varchar({width}), extra varchar(24), metric int)"
            )
            expected = []
            rowsSql = []

            def append_row(row_id, gid, row):
                value = f"{row_id}:".ljust(width, "x")
                extra = f"value-{row_id}"
                metric = row_id * 7
                if row % 7 == 0:
                    value = None
                if row % 5 == 0:
                    extra = None
                if row % 4 == 0:
                    metric = None
                value_sql = "NULL" if value is None else f"'{value}'"
                extra_sql = "NULL" if extra is None else f"'{extra}'"
                metric_sql = "NULL" if metric is None else str(metric)
                rowsSql.append(
                    f"({self.BASE_TS + row_id}, {gid}, {row_id}, "
                    f"{value_sql}, {extra_sql}, {metric_sql})"
                )
                expected.append((gid, row_id, value, extra, metric))

            def flush_rows():
                if not rowsSql:
                    return
                tdSql.execute(
                    f"insert into {table} values " + " ".join(rowsSql)
                )
                rowsSql.clear()

            def verify_partition_results():
                partition = (
                    f"select ts, gid, row_id, value, extra, metric "
                    f"from {table} partition by gid"
                )
                queries = (
                    "select gid, row_id, value, extra, metric "
                    f"from ({partition}) order by row_id",
                    "select p.gid, p.row_id, p.value, p.extra, p.metric "
                    f"from ({partition} order by ts) p join {table} r "
                    "on p.ts = r.ts "
                    "order by p.row_id",
                )
                for sql in queries:
                    tdSql.query(f"explain {sql}")
                    if not any("Partition" in str(plan) for plan in tdSql.queryResult):
                        raise AssertionError(
                            f"Partition operator not found in explain plan: {sql}"
                        )
                    tdSql.query(sql)
                    tdSql.checkRows(len(expected))
                    for row_id, values in enumerate(expected):
                        for col, value in enumerate(values):
                            tdSql.checkData(row_id, col, value)

            previous_rows = 0
            for rows in (10, 11, 33):
                for row in range(previous_rows, rows):
                    for gid in range(3):
                        append_row(row * 3 + gid, gid, row)
                flush_rows()
                previous_rows = rows
                verify_partition_results()
        print("partition page growth capacity .................. [ passed ]")

    # --- main ---

    def test_partition_limit_offset(self):
        """Verify variable-length columns after partition LIMIT and OFFSET

        1. Keep one row per partition with a shared wide key.
        2. Merge projected blocks containing repeated key offsets.
        3. Skip one row per partition before merging VARCHAR payloads.

        Catalog:
            - Query:PartitionBy

        Since: v3.5.0.0

        Labels: common,ci

        Jira: None

        History:
            - 2026-12-22 Tony Zhang Cover partition LIMIT and OFFSET
        """
        self.do_partition_limit_offset()

    def test_page_growth_capacity(self):
        """Verify page growth leaves room for the next row

        1. Append past ten rows when adjacent classes have equal capacity
        2. Verify normal growth and multiple pages with three column widths
        3. Check every value and NULL after sorting and joining partitions

        Catalog:
            - Query:PartitionBy

        Since: v3.4.3.0

        Labels: common,ci

        Jira: None

        History:
            - 2026-09-08 Cover equal-capacity partition page classes

        """
        self.do_page_growth_capacity()

    def test_partition_compact_spill(self):
        """Verify group-level compact spill preserves partition results

        1. Fill more than 100 MB of single-page partition groups
        2. Spill the hot group repeatedly as new rows arrive
        3. Verify encrypted variable-length fragments are replayed correctly
        4. Verify NULLs in both a var-length and a fixed-length column
           survive the spill round trip
        5. Verify expression grouping with fill(prev) replays reserved
           columns through encrypted Partition spill files
        6. Revisit mixed-width composite keys after a spill and verify
           both projected key columns and the nullable payload

        Catalog:
            - Query:PartitionBy

        Since: v3.4.3.0

        Labels: common,ci

        Jira: None

        History:
            - 2026-07-30 Tony Add compact spill regression coverage
            - 2026-07-30 Tony Cap the regression runtime at six minutes
            - 2026-08-03 Tony Cover NULL round trip through the spill path
            - 2026-09-10 Tony Cover reserved columns in INTERP spill replay
            - 2026-12-16 Tony Zhang Check composite partition key replay

        """
        self.prepare_data()
        self.do_compact_spill()
        self.do_compact_spill_nulls()
        self.do_wide_key_spill()
        self.do_interp_reserved_column_spill()

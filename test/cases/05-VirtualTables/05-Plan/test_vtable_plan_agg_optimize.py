# Copyright (c) 2016 TAOS Data, Inc. <jhtao@taosdata.com>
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

# -*- coding: utf-8 -*-
from new_test_framework.utils import tdLog, tdSql, etool, tdCom, tdStream
import os
import sys
sys.path.insert(0, os.path.join(os.path.dirname(__file__), '..'))

from vtable_util import (
    VTABLE_COLUMN_TYPES,
    VtableQueryUtil,
    build_vstable_sql,
    build_vtable_child_sql,
    build_vtable_normal_sql,
)

class TestVTablePlanAggOptimize:
    def setup_class(cls):
        vtbUtil = VtableQueryUtil()
        vtbUtil.prepare_same_db_vtables(mode = 2)

    def run_normal_query(self, testCase, result_transform=None):
        # read sql from .sql file and execute
        tdLog.info(f"test case : {testCase}.")
        self.sqlFile = os.path.join(os.path.dirname(__file__), "in", f"{testCase}.in")
        self.ansFile = os.path.join(os.path.dirname(__file__), "ans", f"{testCase}.ans")

        tdCom.compare_testcase_result(
            self.sqlFile, self.ansFile, testCase,
            result_transform=result_transform)

    def do_select_function_pushdown(self, test_case):
        self.run_normal_query(test_case)
        print(f"{test_case} [ passed ]")

    def do_unreferenced_column_null(self, test_case):
        db = VtableQueryUtil.VTABLE_DB_NAME
        column_types = VTABLE_COLUMN_TYPES + (("aux_ts", "timestamp"),)
        source_map = {
            "int_col": f"{db}.vtb_org_tb_0.int_col",
            "float_col": f"{db}.vtb_org_tb_1.float_col",
        }
        tdSql.execute(f"use {db}")
        null_ts = "2025-06-17 04:00:00.000"
        try:
            tdSql.execute(build_vstable_sql(column_types, stb="vtb_null_stb"))
            tdSql.execute(build_vtable_normal_sql("vtb_null_ntb", source_map, column_types))
            tdSql.execute(build_vtable_child_sql(
                "vtb_null_ctb", source_map, "7, true, 7, 7, 'null', 'null'",
                stb="vtb_null_stb"))
            # A trailing NULL must not change LAST's chosen value or timestamp.
            tdSql.execute(
                f"insert into {db}.vtb_org_tb_0 (ts, int_col) "
                f"values ('{null_ts}', null)")
            for flushed in (False, True):
                if flushed:
                    tdSql.execute(f"flush database {db}")
                self.run_normal_query(
                    test_case,
                    result_transform=lambda output: output.rstrip("\r\n") + "\n")

            for table in ("vtb_null_ntb", "vtb_null_ctb"):
                tdSql.query(
                    f"select last(int_col) as val, _c0 as ts, "
                    f"bool_col as q, nchar_16_col as label, "
                    f"u_bigint_col as counter from {db}.{table}")
                tdSql.checkRows(1)
                tdSql.checkResColNameList(["val", "ts", "q", "label", "counter"])
                for column, data_type in ((2, "BOOL"), (3, "NCHAR"),
                                           (4, "BIGINT UNSIGNED")):
                    tdSql.checkData(0, column, None)
                    assert tdSql.getType(column) == data_type
        finally:
            tdSql.execute(f"delete from {db}.vtb_org_tb_0 where ts = '{null_ts}'")
            tdSql.execute(f"drop table if exists {db}.vtb_null_ctb")
            tdSql.execute(f"drop table if exists {db}.vtb_null_ntb")
            tdSql.execute(f"drop stable if exists {db}.vtb_null_stb")
        print(f"{test_case} [ passed ]")

    def do_dotted_source_column(self):
        db = VtableQueryUtil.VTABLE_DB_NAME
        tdSql.execute(f"use {db}")
        columns = (("reading", "int"),)
        direct = {"reading": f"{db}.dot_source.`sensor.temp`"}
        try:
            tdSql.execute("create table dot_source (ts timestamp, `sensor.temp` int)")
            tdSql.execute("insert into dot_source select ts, int_col from vtb_org_tb_0 order by ts limit 2")
            tdSql.execute(build_vstable_sql(columns, stb="dot_stb"))
            tdSql.execute(build_vtable_normal_sql("dot_middle", direct, columns))
            for idx, ref in enumerate((direct, {"reading": f"{db}.dot_middle.reading"})):
                tdSql.execute(build_vtable_child_sql(
                    f"dot_child_{idx}", ref, f"{idx}, true, 0, 0, 'dot', 'dot'",
                    columns, stb="dot_stb"))

            expected = tdSql.getFirstValue("select last(_c0) from dot_source")
            tdSql.query("select last(_c0) from dot_stb")
            tdSql.checkRows(1)
            tdSql.checkData(0, 0, expected)

            tdSql.query("select `sensor.temp` from dot_source order by ts")
            tdSql.checkRows(2)
            values = [tdSql.getData(i, 0) for i in range(2)]
            tdSql.query("select int_tag, reading from dot_stb order by int_tag, ts")
            tdSql.checkRows(4)
            for i in range(4):
                tdSql.checkData(i, 0, i // 2)
                tdSql.checkData(i, 1, values[i % 2])
        finally:
            tdSql.execute("drop stable if exists dot_stb")
            tdSql.execute("drop table if exists dot_middle")
            tdSql.execute("drop table if exists dot_source")
        print("dotted local source column [ passed ]")

    def do_partitioned_aggregate_iteration(self):
        db = VtableQueryUtil.VTABLE_DB_NAME
        full_counts = []
        for index in range(3):
            tdSql.query(
                f"select count(int_col) from {db}.vtb_virtual_ctb_full_{index}"
            )
            full_counts.append(tdSql.getData(0, 0))

        selected = []
        for kind, tag in (("full", 0), ("half_full", 1)):
            table = f"vtb_virtual_ctb_{kind}_1"
            tdSql.query(f"select count(int_col) from {db}.{table}")
            selected.append((tdSql.getData(0, 0), tag, table))

        for _ in range(2):
            # Batch dispatch advances through groups without aggregate tag arguments.
            tdSql.query(
                f"select count(int_col) from {db}.vtb_virtual_stb "
                "where int_tag = 0 partition by tbname order by 1"
            )
            tdSql.checkRows(3)
            for row, expected in enumerate(sorted(full_counts)):
                tdSql.checkData(row, 0, expected)

            # Single-child dispatch skips tag groups excluded by the source map.
            tdSql.query(
                f"select count(int_col), last(int_tag), last(tbname) "
                f"from {db}.vtb_virtual_stb where binary_32_tag = 'child1' "
                "partition by tbname order by 3"
            )
            tdSql.checkRows(2)
            for row, expected in enumerate(sorted(selected, key=lambda item: item[2])):
                for column, value in enumerate(expected):
                    tdSql.checkData(row, column, value)

            # One group retains its iterator while consuming multiple virtual children.
            tdSql.query(
                f"select count(int_col), last(int_tag) "
                f"from {db}.vtb_virtual_stb where int_tag = 0 "
                "partition by nchar_32_tag"
            )
            tdSql.checkRows(1)
            tdSql.checkData(0, 0, sum(full_counts))
            tdSql.checkData(0, 1, 0)

            tdSql.query(
                f"select count(int_col), last(int_tag) "
                f"from {db}.vtb_virtual_stb where int_tag = 0 "
                "partition by tbname slimit 1"
            )
            tdSql.checkRows(1)
            tdSql.checkData(0, 1, 0)

        tdSql.query(
            f"select count(int_col), last(int_tag) "
            f"from {db}.vtb_virtual_stb where int_tag = 2 partition by tbname"
        )
        tdSql.checkRows(0)
        print("partitioned aggregate iteration [ passed ]")

    def do_last_source_selectors(self):
        db = VtableQueryUtil.VTABLE_DB_NAME
        end = 1750046400003
        tdSql.execute(f"use {db}")
        # Use two independent sources from the standard fixture. Include a
        # trailing NULL and a future sample which must not satisfy either LAST.
        try:
            tdSql.execute(
                f"insert into vtb_org_tb_0 (ts,int_col,double_col) values "
                f"({end-3},-12,1) ({end-1},null,1) ({end},7,0) ({end+1},81,1) "
                f"vtb_org_tb_1 (ts,bigint_col) values ({end-2},41) ({end},null)"
            )
            for table in ("vtb_virtual_ntb_full", "vtb_virtual_ctb_full_0"):
                source = f"from {table} where _c0 <= {end}"
                for value, expected in (
                    ("int_col", 7),
                    (f"case when _c0 < {end} then int_col end", -12),
                    (f"case when _c0 < {end} then abs(int_col) + 1 end", 13),
                    ("case when double_col > 0 then int_col end", -12),
                ):
                    sql = f"select last({value}), last(bigint_col) {source}"
                    tdSql.query(f"explain verbose true {sql}")
                    plan = [row[0].strip() for row in tdSql.queryResult]
                    ops = [line[3:].split(" (")[0].split(" on ")[0] for line in plan if line.startswith("-> ")]
                    branch = ["Data Exchange 1:1", "Aggregate", "Table Scan"]
                    assert ops == ["Merge"] + branch * 2, plan
                    assert sum("order=[asc|0 desc|1]" in line for line in plan) == 2, plan
                    tdSql.query(sql)
                    tdSql.checkRows(1)
                    tdSql.checkData(0, 0, expected)
                    tdSql.checkData(0, 1, 41)

                for value in (
                    "case when int_col > 0 then 1 else 0 end",
                    "case when bigint_col > 0 then int_col end",
                    "case when rand() > 0 then int_col end",
                    "case when tbname is not null then int_col end",
                    "int_col + bigint_col",
                ):
                    tdSql.query(f"explain select last({value}), last(bigint_col) {source}")
                    assert any("Virtual Table Scan" in row[0] for row in tdSql.queryResult), value

                # A non-pushable timestamp on the first arm must not hide the second candidate.
                tdSql.query(f"explain select last(int_col), last(bigint_col), last(ts) {source} union all "
                            f"select last(int_col), last(bigint_col), last(int_col) {source}")
                assert any("mode=column" in row[0] for row in tdSql.queryResult), tdSql.queryResult
        finally:
            for table in ("vtb_org_tb_0", "vtb_org_tb_1"):
                tdSql.execute(f"delete from {table} where ts >= {end-3} and ts <= {end+1}")
        print("LAST source selectors [ passed ]")

    def test_last_source_selectors(self):
        """Plan: keep independent LAST selectors with their descending source scans.

        1. Check the exchange position, inclusive upper bound and previous non-null values.
        2. Preserve merged virtual rows for volatile, cross-source and non-strict expressions.

        Catalog:
            - VirtualTable

        Since: v3.5.0.0

        Labels: common,ci,virtual

        History:
            - 2026-12-14 Joey Sima Cover stream LAST source selection and fallback.
        """
        self.do_last_source_selectors()

    def wait_selector_stream(self, stream):
        # Trigger and reader deployment finish independently.
        tdStream.checkStreamStatus(stream)
        tdSql.checkRowsLoop(
            1,
            "select 1 from information_schema.ins_stream_tasks "
            f"where stream_name = '{stream}' and `type` = 'Reader' and status = 'Running' limit 1",
            60,
            1,
        )

    def do_stream_last_cross_precision(self):
        db = VtableQueryUtil.VTABLE_DB_NAME
        src = "stream_last_us"
        base = 1750046400000
        cols = (("a", "int"), ("a_hist", "int"), ("b", "int"))
        tdCom.create_snode_if_not_exists()
        tdSql.execute(f"use {db}")
        tdSql.execute(f"create database {src} precision 'us' vgroups 1")
        try:
            tdSql.execute(f"use {src}")
            tdSql.execute(f"create table {src}.samples(ts timestamp, a int)")
            tdSql.execute(build_vstable_sql(cols, stb="last_inputs"))
            tdSql.execute(build_vtable_child_sql(
                "last_child", {"a": f"{src}.samples.a", "a_hist": f"{src}.samples.a",
                               "b": f"{db}.vtb_org_tb_0.int_col"},
                "0, false, 0, 0, 'last', 'last'", cols, stb="last_inputs"))
            # Both aliases read samples.a. LAST(a) finishes in the newest
            # block, but the CASE over a_hist must continue to the oldest.
            tdSql.execute(f"insert into {src}.samples values ({(base-12000)*1000},10)")
            for start in range(base - 11999, base + 1, 1000):
                rows = "".join(f"({ts*1000},-1)" for ts in range(start, start + 1000))
                tdSql.execute(f"insert into {src}.samples values {rows}")
            tdSql.execute(f"flush database {src}")
            # All three samples remain distinct. LAST skips the final NULL.
            tdSql.execute(
                f"insert into {src}.samples values "
                f"({base*1000+1100},-30) ({base*1000+1500},-5) "
                f"({base*1000+1600},null)"
            )
            tdSql.execute(
                "create stream last_edges count_window(1) from last_inputs partition by tbname "
                "stream_options(ignore_disorder) into last_output as "
                "select wts, current_a, current_b, prev_b, positive_a from ("
                "select _twstart as wts, last(a) as current_a, last(b) as current_b, "
                "last(case when _c0 < _twstart then b end) as prev_b, "
                "last(case when a_hist > 0 then a_hist end) as positive_a "
                "from %%tbname where _c0 <= _twstart) where prev_b = 91"
            )
            self.wait_selector_stream("last_edges")
            tdSql.execute(f"insert into {db}.vtb_org_tb_0 (ts,int_col) values "
                          f"({base+2},91) ({base+3},92) ({base+4},93)")
            result = ("select cast(wts as bigint), current_a, current_b, "
                      "prev_b, positive_a from last_output")
            tdSql.checkRowsLoop(1, result, 60, 1)
            for col, expected in enumerate(((base+3)*1000, -5, 92, 91, 10)):
                tdSql.checkData(0, col, expected)
        finally:
            tdSql.execute("drop stream if exists last_edges")
            tdSql.execute("drop stable if exists last_output")
            tdSql.execute("drop stable if exists last_inputs")
            tdSql.execute(f"use {db}")
            tdSql.execute(f"delete from vtb_org_tb_0 where ts >= {base+2} and ts <= {base+4}")
            tdSql.execute(f"drop database {src}")
        print("Stream LAST with overlapping source timestamps [ passed ]")

    def test_stream_last_cross_precision(self):
        """Stream: retain the previous value and filter after LAST across source precisions.

        1. Keep microsecond samples distinct when evaluating CASE.
        2. Check the strict and inclusive window boundaries and filter the final result.
        3. Keep scanning for an alias whose last qualifying sample lies in an older block.

        Catalog:
            - Streams:VirtualTable

        Since: v3.5.0.0

        Labels: common,ci,stream,virtual

        History:
            - 2026-12-14 Joey Sima Cover multi-source LAST in a stream calculation.
        """
        self.do_stream_last_cross_precision()

    def do_stream_selector_rebind(self):
        db = VtableQueryUtil.VTABLE_DB_NAME
        src = "selector_rebind_us"
        base = 1750046400000
        cols = (("a", "int"), ("b", "int"))
        tdCom.create_snode_if_not_exists()
        tdSql.execute(f"use {db}")
        tdSql.execute(f"create database {src} precision 'us' vgroups 1")
        try:
            tdSql.execute(f"use {src}")
            tdSql.execute("create table sel_tick(ts timestamp, v int)")
            tdSql.execute("create table sel_raw(ts timestamp, v int)")
            tdSql.execute(f"create table {db}.coarse(ts timestamp, v int)")
            tdSql.execute(build_vstable_sql(cols, stb="sel_stb"))
            tdSql.execute(build_vtable_child_sql(
                "sel_child", {"a": f"{src}.sel_raw.v",
                              "b": f"{src}.sel_tick.v"},
                "0, false, 0, 0, 'sel', 'sel'", cols, stb="sel_stb"))
            us = base * 1000
            tdSql.execute(f"insert into sel_raw values ({us},99) ({us+1},100)")
            tdSql.execute(
                f"insert into {db}.coarse values ({base-2},8) ({base-1},80) "
                f"({base},20) ({base+1},-3)"
            )
            tdSql.execute(
                "create stream sel_rebind count_window(1) from sel_tick stream_options(ignore_disorder) "
                "into sel_out as select _twstart as wts, first(a) as fa, last(a) as la, last(b) as lb "
                "from sel_child where _c0 <= _twstart"
            )
            self.wait_selector_stream("sel_rebind")
            result = "select fa, la, lb from sel_out order by wts desc limit 1"
            tdSql.execute(f"insert into sel_tick values ({us+2000},51) "
                          f"({us+3000},52)")
            tdSql.checkResultsByArray(result, [(99, 100, 52)], retry=60)
            tdSql.execute("alter vtable sel_child alter column a "
                          f"set {db}.coarse.v")
            tdSql.execute(f"insert into sel_tick values ({us+4000},53) "
                          f"({us+5000},54)")
            tdSql.checkResultsByArray(result, [(8, -3, 54)], retry=60)
        finally:
            tdSql.execute("drop stream if exists sel_rebind")
            tdSql.execute("drop table if exists sel_out")
            tdSql.execute("drop stable if exists sel_stb")
            tdSql.execute("drop table if exists sel_raw")
            tdSql.execute("drop table if exists sel_tick")
            tdSql.execute(f"use {db}")
            tdSql.execute("drop table if exists coarse")
            tdSql.execute(f"drop database {src}")

    def test_stream_selector_rebind(self):
        """Stream: FIRST and LAST after changing source precision at runtime.

        1. Create a stream over sources with the same precision as the virtual table.
        2. Rebind to a millisecond source and check both selector results.

        Catalog:
            - Streams:VirtualTable

        Since: v3.5.0.0

        Labels: common,ci,stream,virtual

        History:
            - 2026-12-14 Joey Sima Cover runtime virtual column rebind.
        """
        self.do_stream_selector_rebind()

    def do_last_dynamic_prune_precision(self):
        source_db = VtableQueryUtil.VTABLE_DB_NAME
        base_ts = 1750046400000
        for index in range(6):
            tdSql.execute(
                f"create table {source_db}.prune_source_{index} "
                "(ts timestamp, v int, sparse int)"
            )
            tdSql.execute(
                f"insert into {source_db}.prune_source_{index} values "
                f"({base_ts + index * 1000}, {index}, {index + 100}) "
                f"({base_ts + index * 1000 + 1}, {index + 10}, null)"
            )

        for precision in ("ms", "us", "ns"):
            target_db = f"vtb_prune_{precision}"
            tdSql.execute(f"drop database if exists {target_db}")
            tdSql.execute(f"create database {target_db} precision '{precision}' vgroups 1")
            try:
                tdSql.execute(
                    f"create stable {target_db}.vstb (ts timestamp, v int, sparse int) "
                    "tags(g int) virtual 1"
                )
                for index in range(6):
                    tdSql.execute(
                        f"create vtable {target_db}.child_{index} "
                        f"(v from {source_db}.prune_source_{index}.v, "
                        f"sparse from {source_db}.prune_source_{index}.sparse) "
                        f"using {target_db}.vstb tags({index})"
                    )
                for flushed in (False, True):
                    if flushed:
                        tdSql.execute(f"flush database {source_db}")
                    for function, expected in (("last", (15, 105)), ("first", (0, 100))):
                        tdSql.query(
                            f"select {function}(v), {function}(sparse) from {target_db}.vstb"
                        )
                        tdSql.checkRows(1)
                        tdSql.checkData(0, 0, expected[0])
                        tdSql.checkData(0, 1, expected[1])
            finally:
                tdSql.execute(f"drop database {target_db}")
        print("LAST dynamic prune precision [ passed ]")

    def test_dotted_source_column(self):
        """Keep dots in local column names during virtual supertable scans.

        1. Check LAST(_c0) for direct and chained references to a dotted column.
        2. Compare both children's projected values with the physical source.

        Catalog:
            - VirtualTable

        Since: v3.5.0.0

        Labels: common,ci,virtual

        Jira: None

        History:
            - 2026-12-15 Joey Sima Added regression for defect 7213055661
        """
        self.do_dotted_source_column()

    def test_last_dynamic_prune_precision(self):
        """Query: virtual aggregate pruning across timestamp precisions

        1. Check FIRST and LAST across six source tables with sparse values.
        2. Cover ms, us and ns virtual databases before and after flushing sources.

        Catalog:
            - VirtualTable

        Since: v3.4.3.0

        Labels: common,ci,virtual

        Jira: None

        History:
            - 2026-11-13 Joey Sima Created
        """
        self.do_last_dynamic_prune_precision()

    def test_partitioned_aggregate_iteration(self):
        """Query: virtual aggregate group iterator lifetime

        1. Check batch and single-child dispatch with filtered tag groups.
        2. Consume multiple children in one group and stop after a limited group.
        3. Repeat queries and cover empty virtual children.

        Catalog:
            - VirtualTable

        Since: v3.4.3.0

        Labels: common,ci,virtual

        Jira: None

        History:
            - 2026-11-13 Joey Sima Created
        """
        self.do_partitioned_aggregate_iteration()

    def test_select_function_pushdown_result(self):
        """Query: independent selection aggregates on multi-source virtual tables.

        1. Compare MIN, MAX, FIRST, LAST and MODE results with golden answers.
        2. Cover sparse timestamps, NULLs, empty sources, scalar expressions and time ranges.
        3. Check mixed aggregates and row-dependent selectors before and after flush.

        Catalog:
            - VirtualTable

        Since: v3.4.3.0

        Labels: common,ci,virtual

        Jira: None

        History:
            - 2026-11-10 Joey Sima Created
        """
        self.do_select_function_pushdown("test_vtable_select_function_pushdown")

    def test_unreferenced_column_null_result(self):
        """Query: replace unreferenced virtual data columns with typed NULLs.

        1. Reuse shared source data for virtual normal and child tables.
        2. Check LAST companions, expressions, predicates, grouping and subqueries.
        3. Preserve NULL-only and empty inputs, aliases and result types across flush.
        4. Check the count when every SESSION timestamp is NULL.
        5. Check positional FILL values, TIME_ALIGN inputs, WINDOW_TIME keys and correlated parameters.

        Catalog:
            - VirtualTable

        Since: v3.4.3.0

        Labels: common,ci,virtual

        Jira: None

        History:
            - 2026-11-16 Joey Sima Created for defect 7170417049
        """
        self.do_unreferenced_column_null("test_vtable_unreferenced_column_null")

    def test_unreferenced_column_null_plan(self):
        """Plan: eliminate single-source virtual scans with unreferenced columns.

        1. Check descending LAST scans after rewriting selection companions to NULL.
        2. Cover virtual normal and child tables with scalar NULL expressions.
        3. Preserve virtual supertable bindings and multiple-source row merging.
        4. Retain the scan that supplies the unbound SESSION time key.

        Catalog:
            - VirtualTable

        Since: v3.4.3.0

        Labels: common,ci,virtual

        Jira: None

        History:
            - 2026-11-16 Joey Sima Created for defect 7170417049
        """
        self.do_unreferenced_column_null("test_vtable_plan_unreferenced_column_null")

    def test_select_function_pushdown_plan(self):
        """Plan: selection aggregate pushdown and merged-row safety boundaries.

        1. Compare EXPLAIN plans for five independent single-row selectors.
        2. Keep companions, LAST_ROW, multi-row selectors and virtual timestamps above merging.
        3. Preserve filters and aggregates with cross-source expressions.

        Catalog:
            - VirtualTable

        Since: v3.4.3.0

        Labels: common,ci,virtual

        Jira: None

        History:
            - 2026-11-10 Joey Sima Created
        """
        self.do_select_function_pushdown("test_vtable_plan_select_function_pushdown")

    def test_virtual_table_plan(self):
        """Query: virtual stable query plan

        1. test select super table agg's plan

        Catalog:
            - VirtualTable

        Since: v3.3.8.0

        Labels: virtual,integration,functional

        Jira: None

        History:
            - 2025-12-19 Jing Sima created

        """

        self.run_normal_query("test_vstable_plan_test_agg")
        self.run_normal_query("test_vstable_plan_test_agg_group_by")


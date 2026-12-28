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

import re
from collections import Counter

from new_test_framework.utils import tdSql


class TestDistinctIndefRowsFunc:
    def prepare_tables(self):
        tdSql.execute("drop database if exists distinct_indef_rows")
        tdSql.execute("create database distinct_indef_rows vgroups 4 keep 36500d")
        tdSql.execute("use distinct_indef_rows")
        tdSql.execute("create table t_plain (time timestamp, c1 int, c2 int)")
        tdSql.execute("create table t_keyed (time timestamp, pk int primary key, c1 int)")
        tdSql.execute("create stable stb_simple (time timestamp, c1 int) tags (dev int)")
        tdSql.execute("create stable stb_keyed (time timestamp, pk int primary key, c1 int) tags (dev int)")
        for i in range(2):
            tdSql.execute(f"create table sc{i} using stb_simple tags ({i})")
            tdSql.execute(f"create table kc{i} using stb_keyed tags ({i})")

        values = ("NULL", 1, 0, "NULL", -1, 0, 2, 0, -2, 0, 1, 0, 0)
        times = [1760000000000 + i * 1000 for i in range(len(values))]
        plain = " ".join(f"({ts}, {v}, {i % 3})" for i, (ts, v) in enumerate(zip(times, values)))
        tdSql.execute(f"insert into t_plain values {plain}")
        # Zeroes make the cumulative sum independent of tie order across children and composite keys.
        simple = " ".join(f"({ts}, 0)" for ts in times)
        keyed = " ".join(f"({ts}, {pk}, 0)" for ts in times for pk in (0, 1))
        for table in ("t_keyed", "kc0", "kc1"):
            tdSql.execute(f"insert into {table} values {keyed}")
        for table in ("sc0", "sc1"):
            tdSql.execute(f"insert into {table} values {simple}")

    def check_query(self, body, agg=False, sort=False, order_col=None, desc=False, duplicates=False):
        sql = f"select distinct {body}"
        rows = tdSql.query(sql, row_tag=True)
        reference = tdSql.query(f"select {body}", row_tag=True)
        assert reference, sql
        if duplicates:
            assert len(set(reference)) < len(reference), sql
        if not agg:
            assert len(set(reference)) == len(reference), sql
        expected = set(reference)
        # SQL leaves the relative order of rows tied on the ORDER BY key unspecified.
        assert Counter(rows) == Counter(expected), (sql, rows, expected)
        if order_col is not None:
            keys = [row[order_col] for row in rows]
            assert keys == sorted(keys, reverse=desc), (sql, keys)

        plan = "\n".join(str(row[0]) for row in tdSql.query(f"explain {sql}", row_tag=True))
        assert ("GroupAggregate" in plan) == agg, (sql, plan)
        assert bool(re.search(r"\bSort\b", plan)) == sort, (sql, plan)

    def check_sort_key_binding(self):
        times = [row[0] for row in tdSql.query("select time from sc0 order by time", row_tag=True)]
        for order in ("time, tbname", "tbname, time"):
            sql = f"select distinct tbname, csum(c1), time from stb_simple order by {order}"
            rows = tdSql.query(sql, row_tag=True)
            expected = [(name, 0, ts) for ts in times for name in ("sc0", "sc1")]
            if order.startswith("tbname"):
                expected.sort()
            assert rows == expected, (sql, rows)
            plan = tdSql.query(f"explain {sql}", row_tag=True)
            assert any("GroupAggregate" in row[0] for row in plan), (sql, plan)

    def check_key_comparisons_and_aliases(self):
        tdSql.execute("create table text_key (ts timestamp, pk varchar(16) primary key, expr_1 int)")
        tdSql.execute("create table big_key (ts timestamp, pk bigint primary key, c1 int)")
        for ts in (1760000000000, 1760000001000):
            tdSql.execute(f"insert into text_key values ({ts}, '01', 0) ({ts}, '1', 0)")
            tdSql.execute(f"insert into big_key values ({ts}, 9007199254740992, 0) ({ts}, 9007199254740993, 0)")
        for body in ("csum(expr_1), ts from text_key where pk = 1",
                     "abs(c1), ts from big_key where pk = 9007199254740992.0"):
            self.check_query(f"{body} order by ts", agg=True, sort=True, order_col=1, duplicates=True)
        self.check_query("csum(expr_1), ts from text_key where pk = '1' order by ts", order_col=1)
        self.check_query("ts as expr_1, expr_1 as ts from text_key where pk = '1' order by 1",
                         agg=True, sort=True, order_col=0)

    def check_csum_with_table_name(self):
        source = tdSql.query("select time, c1 from t_plain order by time", row_tag=True)
        expected = []
        running_sum = 0
        for ts, value in source:
            if value is not None:
                running_sum += value
                expected.append((running_sum, "t_plain", ts))

        for select in ("select", "select distinct"):
            for order in ("asc", "desc"):
                sql = f"{select} csum(c1), tbname, time from t_plain order by time {order}"
                rows = expected if order == "asc" else expected[::-1]
                assert tdSql.query(sql, row_tag=True) == rows, sql
                assert tdSql.query(f"{sql} limit 4 offset 1", row_tag=True) == rows[1:5], sql
                sql = f"{select} time, tbname, csum(c1) from t_plain order by time {order}"
                assert tdSql.query(sql, row_tag=True) == [(ts, name, value) for value, name, ts in rows], sql

            sql = f"{select} csum(c1), tbname, time from t_plain where c1 is null"
            assert not tdSql.query(sql, row_tag=True), sql

    def check_csum_group_tags(self):
        tdSql.execute("create stable grouped_rows (time timestamp, c1 int) tags (label varchar(8))")
        expected = []
        for name, label, value in (("named_group", "alpha", 3), ("null_group", None, 7)):
            tag = "NULL" if label is None else f"'{label}'"
            tdSql.execute(f"create table {name} using grouped_rows tags ({tag})")
            tdSql.execute(f"insert into {name} values (1760000000000, NULL) (1760000000001, {value}) "
                          f"(1760000000002, NULL) (1760000000003, -1)")
            times = tdSql.query(f"select time from {name} where c1 is not null order by time", row_tag=True)
            rows = [(value, name, label, times[0][0]), (value - 1, name, label, times[1][0])]
            sql = f"select csum(c1), tbname, label, time from {name} order by time"
            assert tdSql.query(sql, row_tag=True) == rows, sql
            expected.extend(rows)

        sql = "select csum(c1), tbname, label, time from grouped_rows partition by tbname"
        assert Counter(tdSql.query(sql, row_tag=True)) == Counter(expected), sql

    def check_nested_distinct(self):
        for expr in ("csum(c1)", "abs(c1)"):
            sql = f"select x, ts from (select distinct {expr} as x, time as ts from t_plain) d order by ts"
            rows = tdSql.query(sql, row_tag=True)
            expected = tdSql.query(f"select {expr}, time from t_plain order by time", row_tag=True)
            assert rows == expected, (sql, rows, expected)
            plan = tdSql.query(f"explain {sql}", row_tag=True)
            assert any("GroupAggregate" in row[0] for row in plan), (sql, plan)

    def test_distinct_indef_rows_func(self):
        """DISTINCT preserves row-function results and removes provably redundant operators.

        1. Check primary-key lineage on ordinary, composite-key and multi-child tables.
        2. Compare ordered, projected and limited results against the original row functions.
        3. Check aggregate and sort operators for complete and incomplete keys.

        Catalog:
            - Query

        Since: v3.4.4.0

        Labels: common,ci

        Jira: None

        History:
            - 2026-11-29 Joey Sima Add DISTINCT row-function and primary-key coverage.
        """
        self.prepare_tables()
        self.check_sort_key_binding()
        self.check_csum_with_table_name()
        self.check_csum_group_tags()
        self.check_key_comparisons_and_aliases()
        self.check_nested_distinct()
        for body, key in (
            ("csum(c1), time from t_plain order by time", 1),
            ("csum(c1), time as ref from t_plain order by ref", 1),
            ("time, csum(c1) from t_plain order by time", 0),
            ("csum(c1) + 1, time from t_plain order by time", 1),
            ("csum(c1), time from t_plain where c1 >= 0 order by time limit 5 offset 2", 1),
            ("time, csum(c1), time from t_plain order by time", 0),
            ("csum(c1), time, pk from t_keyed order by time", 1),
            ("csum(c1), time from t_keyed where pk = 1 order by time", 1),
            ("csum(c1), time from stb_simple where tbname = 'sc0' order by time", 1),
            ("csum(c1), tbname, time from stb_simple order by time", 2),
            ("csum(c1), time from stb_keyed where tbname = 'kc0' and pk = 1 order by time", 1),
        ):
            self.check_query(body, order_col=key)

        for func in ("diff(c1)", "derivative(c1, 1s, 0)", "mavg(c1, 2)", "statecount(c1, 'GT', 0)",
                     "stateduration(c1, 'GT', 0)", "lag(c1, 1)", "lead(c1, 1)", "fill_forward(c1)",
                     "fill_next(c1)", "abs(c1)"):
            self.check_query(f"{func}, time from t_plain order by time", order_col=1)
        self.check_query("diff(c1), diff(c2), time from t_plain order by time", order_col=2)
        self.check_query("abs(c1), time from t_plain order by time desc", order_col=1, desc=True)

        # Independent result checks catch early LIMIT pushdown and reversed accumulation.
        rows = tdSql.query("select distinct csum(c1), time from t_plain order by time limit 5 offset 2", row_tag=True)
        assert [row[0] for row in rows] == [0, 0, 2, 2, 0]
        rows = tdSql.query("select distinct csum(c1), time from t_plain order by time desc", row_tag=True)
        assert [row[0] for row in rows] == [1, 1, 1, 0, 0, 2, 2, 0, 0, 1, 1]

        for func in ("csum(c1)", "csum(c1) + 1"):
            self.check_query(f"{func}, time from t_plain order by time desc", sort=True, order_col=1, desc=True)
        self.check_query("csum(c1) as total, time from t_plain order by total", sort=True, order_col=0)
        tdSql.error("select distinct csum(c1), time from t_plain order by csum(c1)",
                    expectErrInfo="only allowed in select clause", fullMatched=False)
        self.check_query("csum(c1) from t_plain", agg=True, duplicates=True)
        for body in (
            "csum(c1), time from t_keyed",
            "csum(c1), time from t_keyed where pk in (0, 1)",
            "csum(c1), time from t_keyed where pk = 0 or pk = 1",
            "csum(c1), time from stb_simple",
            "csum(c1), tbname, time from stb_keyed",
        ):
            self.check_query(f"{body} order by time", agg=True, sort=True, order_col=-1, duplicates=True)
        self.check_query("csum(c1), time + 1 from t_plain order by time + 1", agg=True, sort=True, order_col=1)

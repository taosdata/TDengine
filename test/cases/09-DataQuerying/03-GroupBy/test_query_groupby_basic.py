# Copyright (c) 2025 TAOS Data, Inc. <jhtao@taosdata.com>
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

import math

from new_test_framework.utils import tdLog, tdSql, tdStream, sc, clusterComCheck

from collections import Counter, defaultdict
from itertools import groupby


class TestGroupByBasic:

    def setup_class(cls):
        tdLog.debug(f"start to execute {__file__}")

    def prepare_wide_keys(self):
        tdSql.prepare(dbname="wide_group_keys", vgroups=4, keep=36500)
        tdSql.execute(
            "create stable devices(ts timestamp, k varchar(1024), "
            "part varchar(8), x bigint, y bigint, v int) tags(site int)"
        )
        # A non-NULL VARCHAR contributes a flag and a two-byte length.
        keys = [("x" * n, "a") for n in (12, 13, 14, 20, 21, 22, 1024)]
        keys += [(None, ""), ("", None), ("ab", "c"), ("a", "bc"),
                 ("X" * 13, "a"), ("x" * 13, "b"),
                 ("x" * 1023 + "y", "a"), ("x" * 1023, "ya")]
        fixed = [(None, None), (1, None), (None, 1), (1, 2), (2, 1)]
        self.rows = []
        self.by_key = defaultdict(list)
        batch = []
        for i, (key, part) in enumerate(keys + keys[::-1] + keys):
            x, y = fixed[i % len(fixed)]
            self.rows.append((key, part, x, y, i))
            self.by_key[key].append(i)
            cells = ",".join("NULL" if v is None else repr(v)
                             for v in self.rows[-1])
            batch.append(f"({1767225600000 + i},{cells})")
        self.children = 8
        for child in range(self.children):
            tdSql.execute(f"create table w{child} using devices tags({child})")
            tdSql.execute(f"insert into w{child} values " + " ".join(batch))

    def wide_query(self, sql, operator, expected):
        tdSql.query("explain " + sql)
        plan = "\n".join(row[0] for row in tdSql.queryResult)
        assert operator in plan, (sql, plan)
        tdSql.query(sql)
        tdSql.checkEqual(Counter(tdSql.queryResult), Counter(expected))

    def do_wide_groups(self):
        agg = "GroupAggregate"
        for table, copies in (("w0", 1), ("devices", self.children)):
            self.wide_query(
                f"select k, count(*), sum(v) from {table} group by k", agg,
                [(k, len(v) * copies, sum(v) * copies)
                 for k, v in self.by_key.items()])
            self.wide_query(
                f"select sum(v) from {table} group by k having count(*) > 3",
                agg, [(sum(v) * copies,) for v in self.by_key.values()
                      if len(v) * copies > 3])
        fixed = Counter((x, y) for _, _, x, y, _ in self.rows)
        self.wide_query("select x, y, count(*) from w0 group by x, y", agg,
                        [(x, y, n) for (x, y), n in fixed.items()])
        self.wide_query("select distinct k, part from devices", agg,
                        {(k, part) for k, part, *_ in self.rows})
        tdSql.query("explain select distinct ts from w0")
        assert all("Aggregate" not in r[0] for r in tdSql.queryResult)
        tdSql.query("select ts from w0")
        stamps = Counter(tdSql.queryResult)
        tdSql.query("select distinct ts from w0")
        tdSql.checkRows(len(self.rows))
        tdSql.checkEqual(Counter(tdSql.queryResult), stamps)
        tdSql.query("select distinct k from w0 where length(k) > 13 "
                    "order by k limit 3 offset 1")
        tdSql.checkEqual(tdSql.queryResult, [("x" * n,) for n in (20, 21, 22)])
        tdSql.query("select count(distinct k) from w0")
        tdSql.checkRows(1)
        tdSql.checkData(0, 0, len(self.by_key) - 1)
        # Three non-NULL fixed fields, including one flag per field.
        tdSql.execute("create table fixed_keys(ts timestamp, a bigint, "
                      "b int, c int, d int, e tinyint, f smallint)")
        tdSql.execute("insert into fixed_keys values "
                      "(1767225600000, 1, 1, 2, 3, 3, 3) "
                      "(1767225600001, 1, 1, 2, 4, 4, 4) "
                      "(1767225600002, 1, 1, 2, 3, 3, 3)")
        for fields in ("b,c,d", "a,c,e", "a,c,f"):  # 15, 16 and 17 bytes
            self.wide_query(
                f"select {fields},count(*) from fixed_keys group by {fields}",
                agg, [(1, 2, 3, 2), (1, 2, 4, 1)])
        print("wide groups and distinct ................... [ passed ]")

    def do_wide_group_limits(self):
        sql = "select k, top(v, 2) from w0 group by k"
        expected = [(k, v) for k, values in self.by_key.items()
                    for v in values[-2:]]
        self.wide_query(sql, "GroupAggregate", expected)
        # Any two complete groups are valid without an explicit order.
        tdSql.query(f"{sql} slimit 3 soffset {len(self.by_key) - 2}")
        selected = {k for k, _ in tdSql.queryResult}
        tdSql.checkEqual(len(selected), 2)
        tdSql.checkEqual(Counter(tdSql.queryResult),
                         Counter(row for row in expected if row[0] in selected))
        tdSql.query(f"{sql} slimit 1 soffset {len(self.by_key)}")
        tdSql.checkRows(0)
        print("wide group boundaries ...................... [ passed ]")

    def do_wide_partitions(self):
        rows = [(k, v) for k, _, _, _, v in self.rows]
        self.wide_query("select k from w0 partition by k", "Partition",
                        [(k,) for k, _ in rows])
        self.wide_query("select k, v from w0 partition by lower(k)",
                        "Partition", rows)
        self.wide_query("select k, v from w0 partition by k", "Partition",
                        rows)
        groups = [k for k, _ in groupby(tdSql.queryResult, lambda r: r[0])]
        tdSql.checkEqual(Counter(groups), Counter(self.by_key.keys()))

        # On little-endian hosts the second key's digest equals the first
        # encoded key, including its NULL flag and two-byte length.
        keys = ["4bc48ef86c364faec9a98584e3", "2708480000000000000000000000"]
        tdSql.execute("create table vb(ts timestamp, k varbinary(16))")
        values = " ".join(f"({1767225600000 + i}, '\\x{k}')"
                          for i, k in enumerate(keys * 2))
        tdSql.execute("insert into vb values " + values)
        self.wide_query("select k from vb partition by k", "Partition",
                        [(bytes.fromhex(k),) for k in keys * 2])
        tdSql.checkEqual(len(list(groupby(tdSql.queryResult))), 2)
        print("wide partition projections ................. [ passed ]")

    def do_wide_aggregates(self):
        # VARCHAR keys here include the length and no group NULL flag.
        keys = ["x" * n for n in (13, 14, 15)] + ["", None]
        left, right = ("a" * 2047 + c for c in "xy")
        keys += [left, right, left, right, right]
        tdSql.execute("create stable agg_keys(ts timestamp, k varchar(2048), "
                      "v int) tags(site int)")
        batch = " ".join(
            f"({1767225600000 + i},{repr(k) if k is not None else 'NULL'},{i})"
            for i, k in enumerate(keys))
        for child in range(self.children):
            tdSql.execute(f"create table a{child} using agg_keys tags({child})")
            tdSql.execute(f"insert into a{child} values " + batch)

        for table in ("a0", "agg_keys"):
            tdSql.query(f"select count(distinct k), sum(distinct v), "
                        f"avg(distinct v) from {table}")
            tdSql.checkEqual(tdSql.queryResult, [(6, 45, 4.5)])
            tdSql.query(f"select mode(k), v from {table}")
            tdSql.checkRows(1)
            tdSql.checkData(0, 0, right)
            assert tdSql.queryResult[0][1] in (6, 8, 9)
            tdSql.query(f"select mode(k), v from {table} where v < 9")
            tdSql.checkRows(1)
            winner, row = tdSql.queryResult[0]
            assert winner in (left, right) and keys[row] == winner
            tdSql.query(f"select mode(k), v from {table} where k is null")
            tdSql.checkEqual(tdSql.queryResult, [(None, 4)])

        # Exceed the per-group resident budget and repeat across input blocks.
        tdSql.execute("create table many_keys(ts timestamp, k varchar(64), "
                      "g int)")
        for start in range(0, 8192, 256):
            batch = " ".join(
                f"({1767225700000 + i},'{i % 4096:064d}',{i % 2})"
                for i in range(start, start + 256))
            tdSql.execute("insert into many_keys values " + batch)
        tdSql.query("select g, count(distinct k) from many_keys group by g")
        tdSql.checkEqual(sorted(tdSql.queryResult), [(0, 2048), (1, 2048)])

    def test_wide_group_keys(self):
        """Preserve wide group keys and partition output

        1. Mix encoded lengths 15 to 17 and 23 to 25 with NULL and empty keys
        2. Verify partial aggregation, HAVING, DISTINCT and fixed-width tuples
        3. Check whole groups after SOFFSET and exact partition projections
        4. Keep a 16-byte raw key separate from an equal 128-bit digest
        5. Check timestamp DISTINCT elimination and sorted key pagination
        6. Check COUNT(DISTINCT) replay and MODE values with associated rows

        Catalog:
            - Query:GroupBy

        Since: v3.4.4.2

        Labels: common,ci

        Jira: None

        History:
            - 2026-12-16 Tony Zhang Cover mixed-width grouping and partitioning
            - 2026-12-21 Tony Zhang Cover wide distinct counts and mode
        """
        self.prepare_wide_keys()
        self.do_wide_groups()
        self.do_wide_group_limits()
        self.do_wide_partitions()
        self.do_wide_aggregates()

    def prepare_partitioned_groups(self, vgroups):
        db = f"partitioned_groups_{vgroups}"
        tdSql.prepare(dbname=db, vgroups=vgroups, keep=36500)
        tdSql.execute(
            "create stable devices(ts timestamp, model varchar(2048), "
            "area varchar(16), v int) tags(city varchar(16), kind int)"
        )
        copies = 2 if vgroups == 1 else 8
        models = ("A", "B", "D" * 2048, "F" * 2048)
        expected = []
        for i, city in enumerate(("Beijing", "Shanghai")):
            tables = [f"d{i}_{j}" for j in range(copies)]
            tdSql.execute("create table " + " ".join(
                f"{t} using devices tags('{city}', {j % 2})"
                for j, t in enumerate(tables)))
            rows = []
            for j, model in enumerate(models):
                value = 100 * i + 10 * (j + 1)
                rows.append(f"({1767225600000 + j},'{model}',"
                            f"'{city}',{value})")
                expected.append((city, model, value * copies))
            values = " ".join(rows)
            tdSql.execute("insert into " + " ".join(
                f"{t} values {values}" for t in tables))

        if vgroups > 1:
            tdSql.query("select table_name, vgroup_id "
                        "from information_schema.ins_tables "
                        f"where db_name='{db}' and stable_name='devices'")
            placement = dict(tdSql.queryResult)
            for i in range(2):
                shards = {placement[f"d{i}_{j}"] for j in range(copies)}
                assert len(shards) > 1, placement
        return expected, copies

    def check_partitioned_limits(self, partition, size, expected):
        sql = (f"select {partition}, model, sum(v) from devices "
               f"where length(model) = {size} "
               f"partition by {partition} group by model")
        groups = [row for row in expected if len(row[1]) == size]
        cities = {row[0] for row in groups}
        # The chosen model and the order of cities are unspecified.
        for limit in ("limit 1", "limit 1 offset 1"):
            tdSql.query(f"{sql} {limit}")
            tdSql.checkEqual(Counter(r[0] for r in tdSql.queryResult),
                             Counter(cities))
            tdSql.checkEqual(set(tdSql.queryResult) - set(groups), set())
        for limit in ("slimit 1", "slimit 1 soffset 1", "slimit 2"):
            tdSql.query(f"{sql} {limit}")
            selected = {row[0] for row in tdSql.queryResult}
            tdSql.checkEqual(len(selected), 2 if limit == "slimit 2" else 1)
            tdSql.checkEqual(Counter(tdSql.queryResult),
                             Counter(r for r in groups if r[0] in selected))
        for limit in ("limit 1 offset 2", "slimit 1 soffset 2"):
            tdSql.query(f"{sql} {limit}")
            tdSql.checkRows(0)
        tdSql.query(f"{sql} slimit 1 soffset 1 limit 1 offset 1")
        tdSql.checkRows(1)
        tdSql.checkEqual(tdSql.queryResult[0] in groups, True)

    def check_partitioned_tables(self, copies):
        tdSql.query("select city, kind, count(*) from devices "
                    "partition by city group by kind slimit 1")
        tdSql.checkEqual(len({r[0] for r in tdSql.queryResult}), 1)
        tdSql.checkEqual(sorted(r[1:] for r in tdSql.queryResult),
                         [(0, copies * 2), (1, copies * 2)])
        # Tag scans include empty tables. Check membership, not just counts.
        tdSql.execute("create table d0_empty using devices tags('Beijing', 0)")
        cities = [{f"d{i}_{j}" for j in range(copies)} for i in range(2)]
        cities[0].add("d0_empty")
        for clause in ("tbname from devices partition by city group by tbname",
                       "distinct tbname from devices partition by city"):
            tdSql.query(f"select {clause} limit 100")
            tdSql.checkEqual(Counter(r[0] for r in tdSql.queryResult),
                             Counter(cities[0] | cities[1]))
            tdSql.query(f"select {clause} limit 1")
            tdSql.checkEqual(Counter(r[0][:2] for r in tdSql.queryResult),
                             Counter(["d0", "d1"]))
            tdSql.query(f"select {clause} slimit 1")
            selected = [r[0] for r in tdSql.queryResult]
            tdSql.checkEqual(set(selected) in cities, True)
            tdSql.checkEqual(len(selected), len(set(selected)))

    def check_partitioned_batches(self, copies):
        # Use tables already known to span vgroups. Each table needs more
        # than one response, including when the final aggregate is elided.
        tables = [f"d0_{i}" for i in range(copies)]
        size = 18000
        for first in range(0, size, 500):
            values = " ".join(f"({1767225601000 + i}, {i})"
                              for i in range(first, first + 500))
            tdSql.execute("insert into " + " ".join(
                f"{t}(ts,v) values {values}" for t in tables))
        for keys in ("tbname,v", "v"):
            sql = ("select tbname, v, count(*) from devices "
                   f"where model is null partition by tbname group by {keys}")
            tdSql.query(f"{sql} limit 1")
            tdSql.checkEqual(Counter(r[0] for r in tdSql.queryResult),
                             Counter(tables))
            tdSql.query(f"{sql} slimit 1")
            tdSql.checkEqual(len({r[0] for r in tdSql.queryResult}), 1)
            tdSql.checkEqual(sorted(r[1:] for r in tdSql.queryResult),
                             [(i, 1) for i in range(size)])
            tdSql.query(f"{sql} slimit 2 soffset 1 limit 4 offset {size - 4}")
            counts = Counter(r[0] for r in tdSql.queryResult)
            tdSql.checkEqual(sorted(counts.values()), [4, 4])

    def do_partitioned_groups(self, vgroups):
        expected, copies = self.prepare_partitioned_groups(vgroups)
        for partition in ("city", "area"):
            sql = (f"select model, sum(v) from devices "
                   f"partition by {partition} group by model")
            hidden = [(model, total) for _, model, total in expected]
            tdSql.query(sql)
            tdSql.checkEqual(Counter(tdSql.queryResult), Counter(hidden))
            threshold = 135 * copies
            tdSql.query(f"{sql} having sum(v) > {threshold}")
            tdSql.checkEqual(Counter(tdSql.queryResult),
                             Counter(r for r in hidden if r[1] > threshold))
            for size in (1, 2048):
                self.check_partitioned_limits(partition, size, expected)
            for key in ("distinct model", "unique(model)"):
                query = f"select {key} from devices partition by {partition}"
                tdSql.query(query)
                tdSql.checkEqual(Counter(r[0] for r in tdSql.queryResult),
                                 Counter(r[1] for r in expected))
                tdSql.query(f"{query} limit 1")
                tdSql.checkRows(2)
                tdSql.query(f"{query} slimit 1")
                tdSql.checkEqual(Counter(r[0] for r in tdSql.queryResult),
                                 Counter({r[1] for r in expected}))
        self.check_partitioned_tables(copies)
        if vgroups > 1:
            self.check_partitioned_batches(copies)
        print(f"partitioned groups, {vgroups} vgroups ........... [ passed ]")

    def check_empty_tag_groups(self, vgroups):
        tdSql.prepare(dbname=f"empty_groups_{vgroups}", vgroups=vgroups,
                      keep=36500)
        tdSql.execute("create stable dev(ts timestamp, v int) "
                      "tags(city varchar(16), kind int)")
        tables = []
        expected = []
        for city, kind in (("A", 10), ("A", 20), ("A", None),
                           ("B", 10), ("B", 30), ("B", None)):
            expected.append((city, kind, 2 if not tables else 0))
            for _ in range(4):
                name = f"d{len(tables)}"
                tables.append((city, name, 2 if not tables else 0))
                tag = "NULL" if kind is None else str(kind)
                tdSql.execute(f"create table {name} using dev "
                              f"tags('{city}', {tag})")
        tdSql.execute("insert into d0 values (1767225600000, 3) "
                      "(1767225601000, 5)")
        # Warm the outer group cache before the scan needs inner keys.
        tdSql.query("select city, sum(v) from dev group by city")
        tail = "partition by city group by kind"
        sql = f"select city, kind, count(*) from dev {tail}"
        for limit in ("limit 100", "slimit 2"):
            self.wide_query(f"{sql} {limit}", "GroupAggregate", expected)
            tdSql.query("select city, tbname, count(*) from dev "
                        f"partition by city group by tbname {limit}")
            tdSql.checkEqual(Counter(tdSql.queryResult), Counter(tables))
            tdSql.query("select city, kind + 1, count(v + 1) from dev "
                        f"partition by city group by kind + 1 {limit}")
            shifted = [(c, k + 1 if k is not None else None, n)
                       for c, k, n in expected]
            tdSql.checkEqual(Counter(tdSql.queryResult), Counter(shifted))

        for limit in ("limit 1", "limit 1 offset 2"):
            tdSql.query(f"{sql} {limit}")
            tdSql.checkEqual(sorted(r[0] for r in tdSql.queryResult),
                             ["A", "B"])
            tdSql.checkEqual(set(tdSql.queryResult) - set(expected), set())
        for limit in ("slimit 1", "slimit 1 soffset 1"):
            tdSql.query(f"{sql} {limit}")
            tdSql.checkRows(3)
            city = tdSql.queryResult[0][0]
            tdSql.checkEqual(Counter(tdSql.queryResult),
                             Counter(r for r in expected if r[0] == city))
        for limit in ("limit 1 offset 3", "slimit 1 soffset 2"):
            tdSql.query(f"{sql} {limit}")
            tdSql.checkRows(0)

        mixed = f"select city, kind, count(*), sum(kind) from dev {tail}"
        tdSql.query(mixed)
        baseline = Counter(tdSql.queryResult)
        if vgroups == 1:
            tdSql.checkEqual(baseline, Counter(
                (c, k, n, k * n if n else k) for c, k, n in expected))
        for limit in ("limit 10", "slimit 2"):
            tdSql.query(f"{mixed} {limit}")
            tdSql.checkEqual(Counter(tdSql.queryResult), baseline)
            for hint in ("", "/*+ para_tables_sort() */"):
                merge = f"select {hint} city, kind, count(*), twa(v) from dev"
                operator = "Table Merge Scan" if vgroups == 1 else "Merge"
                self.wide_query(f"{merge} {tail} {limit}", operator,
                                [(c, k, n, 4.0 if n else None)
                                 for c, k, n in expected])
                tdSql.query(f"{merge} where v > 20 {tail} {limit}")
                tdSql.checkEqual(Counter(tdSql.queryResult), Counter(
                    (c, k, 0, None) for c, k, _ in expected))

        self.check_empty_group_expressions(vgroups, expected)

    def check_empty_group_expressions(self, vgroups, expected):
        tdSql.execute("create table aux(ts timestamp, v int)")
        tdSql.execute("insert into aux values (1767225600000, 1)")
        tail = "from dev partition by city group by"
        scalar = "(select max(v) from aux)"
        mixed = f"city, kind, count(*) {tail} kind, (select 1)"
        split = "select /*+ SPLIT_SCAN() */"
        operator = "Data Exchange 1:1" if vgroups == 1 else "GroupAggregate"
        key = "case when kind > 10 and kind < 40 then 1 else 0 end"
        groups = [("A", 0, 2), ("A", 1, 0), ("B", 0, 0), ("B", 1, 0)]
        hidden = [(c, 8 if n else None, n) for c, _, n in expected]
        merged = [("A", 2), ("A", 0), ("B", 0), ("B", 0)]
        for limit in ("limit 10", "slimit 2"):
            self.wide_query(f"select {mixed} {limit}", "GroupAggregate",
                            expected)
            self.wide_query(f"{split} {mixed} {limit}", operator, expected)
            self.wide_query(f"select city, count(*) {tail} {scalar} {limit}",
                            "GroupAggregate", [("A", 2), ("B", 0)])
            self.wide_query(f"{split} city, sum(v), count(*) {tail} "
                            f"kind + {scalar} {limit}", operator, hidden)
            # Modulo one combines both non-NULL kinds in each city.
            self.wide_query(f"{split} city, count(*) {tail} "
                            f"kind % {scalar} {limit}", operator, merged)
            self.wide_query(f"select city, {key}, count(*) {tail} "
                            f"{key} {limit}", "GroupAggregate", groups)

        tdSql.query(f"select {mixed} limit 1")
        tdSql.checkEqual(sorted(r[0] for r in tdSql.queryResult), ["A", "B"])
        tdSql.checkEqual(set(tdSql.queryResult) - set(expected), set())

    def check_tag_scan_primary_key(self):
        tdSql.execute("create stable pkdev(ts timestamp, "
                      "pk varchar(32) primary key, v int) tags(city int)")
        names = [f"pk{i}" for i in range(4)]
        for i, name in enumerate(names):
            tdSql.execute(f"create table {name} using pkdev tags({i // 2})")
        tdSql.execute("insert into pk0 values (1767225600000, 'a', 1)")
        plain = "select tbname from pkdev group by tbname"
        expected = [(name,) for name in names]
        self.wide_query(plain, "Tag Scan", expected)
        for query in ("select tbname from pkdev partition by city "
                      "group by tbname",
                      "select distinct tbname from pkdev partition by city"):
            self.wide_query(f"{query} limit 10", "Tag Scan", expected)
            tdSql.query(f"{query} slimit 1")
            selected = sorted(r[0] for r in tdSql.queryResult)
            tdSql.checkEqual(selected in (names[:2], names[2:]), True)

    def do_empty_partitioned_tag_groups(self, vgroups):
        self.check_empty_tag_groups(vgroups)
        self.check_tag_scan_primary_key()
        print(f"empty tag groups, {vgroups} vgroups .............. [ passed ]")

    def test_empty_partitioned_tag_groups(self):
        """Count empty tag groups within each partition

        1. Mix empty and populated tables, repeated tags and NULL tags.
        2. Apply row and partition limits with one and four vgroups.
        3. Check scalar keys, table names, tag sums and filtered merge scans.
        4. Include empty tables in tag scans with a second primary key.
        5. Check scalar subqueries in group keys across a split scan.
        6. Group by CASE with a compound condition and NULL tags.

        Catalog:
            - Query:GroupBy

        Since: v3.4.4.2

        Labels: common,ci

        Jira: None

        History:
            - 2026-12-21 Tony Zhang Cover partitioned empty tag groups
        """
        self.do_empty_partitioned_tag_groups(1)
        self.do_empty_partitioned_tag_groups(4)

    def test_partitioned_group_keys(self):
        """Keep city partitions separate when grouping by model

        1. Aggregate short and 2 KiB models shared by two cities.
        2. Check sums and HAVING without projecting the partition key.
        3. Apply row and partition limits to tag and column partitions.
        4. Verify each city spans multiple vgroups in the distributed case.
        5. Check DISTINCT, UNIQUE and table names including an empty table.
        6. Keep each table together across multiple exchange responses.

        Catalog:
            - Query:GroupBy

        Since: v3.4.4.2

        Labels: common,ci

        Jira: None

        History:
            - 2026-12-17 Tony Zhang Check partitioned groups and limits
        """
        self.do_partitioned_groups(1)
        self.do_partitioned_groups(4)

    #
    # ------------------- main ----------------
    # 
    def do_groupby_sim(self):
        self.ParserGroupbyBasic()
        tdStream.dropAllStreamsAndDbs()
        self.ParserGroupby()
        tdStream.dropAllStreamsAndDbs()
        self.ParserTopGroupby()
        tdStream.dropAllStreamsAndDbs()
        self.QueryGroupby()
        tdStream.dropAllStreamsAndDbs()
        self.QueryGroupbyDistinct()
        tdStream.dropAllStreamsAndDbs()
        self.QueryComplexGroupby()
        tdStream.dropAllStreamsAndDbs()

    def test_partition_first_aggregate(self):
        """Partition-first grouped aggregates

        1. Compare plans and grouped results across two vgroups.
        2. Check projection aliases, empty groups and NULL input.
        3. Check multi-row aggregates, fallback and nested hint scope.

        Catalog:
            - Query:GroupBy

        Since: v3.5.0.0

        Labels: common,ci,integration,functional

        Jira: None

        History:
            - 2026-11-25 Tony Zhang Added grouped aggregate hint coverage
        """
        db = "pf_aggregate"
        mt = "meters"
        tdSql.execute(f"drop database if exists {db}")
        tdSql.execute(f"create database {db} vgroups 2")
        tdSql.execute(f"use {db}")
        tdSql.execute(f"create stable {mt} (ts timestamp, c1 int, c3 bigint,"
                      " c8 varchar(8), pct int) tags (t1 int, t2 varchar(8))")
        # Both vgroups must contribute tied values to the same ordinary keys.
        children = {}
        for i in range(64):
            name = f"d{i}"
            tdSql.execute(f"create table {name} using {mt} tags(1,'shared')")
            tdSql.query("select vgroup_id from information_schema.ins_tables "
                        f"where db_name='{db}' and table_name='{name}'")
            children.setdefault(tdSql.getData(0, 0), name)
            if len(children) == 2:
                break
        assert len(children) == 2
        for part, name in enumerate(children.values()):
            values = "".join(f"({1700000000000+i},{i%10},{i},'v',{100*part+i})"
                             for i in range(100))
            tdSql.execute(f"insert into {name} values " + values)
        child = next(iter(children.values()))
        hint = "/*+ PARTITION_FIRST() */"

        def plan(sql):
            tdSql.query("explain " + sql)
            return [row[0] for row in tdSql.queryResult]

        for keys in ("c1", "c1, c3", "t1, c1", "tbname, c1",
                     "tbname, t1, c1"):
            cols = f"{keys}, min(c3), max(c3), sum(c3)"
            base = f"select {cols} from {mt} group by {keys}"
            tdSql.query(base)
            expected = sorted(tdSql.queryResult)
            hinted_plans = []
            for clause in ("group by", "partition by"):
                sql = (f"select {hint} {cols} "
                       f"from {mt} {clause} {keys}")
                hinted_plans.append(plan(sql))
                assert any("Partition on Column" in line
                           for line in hinted_plans[-1])
                tdSql.query(sql)
                assert sorted(tdSql.queryResult) == expected
            assert hinted_plans[0] == hinted_plans[1]

        funcs = ("spread(c3), var_pop(c3), var_samp(c3), stddev_samp(c3), "
                 "hyperloglog(c3), apercentile(pct,50)")
        tdSql.query(f"select c1,{funcs} from {mt} group by c1")
        expected = sorted(tdSql.queryResult)
        for clause in ("group by", "partition by"):
            sql = (f"select {hint} c1,{funcs} "
                   f"from {mt} {clause} c1")
            assert any("Partition on Column" in line for line in plan(sql))
            tdSql.query(sql)
            actual = sorted(tdSql.queryResult)
            assert len(actual) == len(expected)
            for row, ref in zip(actual, expected):
                assert row[0] == ref[0]
                assert all(math.isclose(a, b, abs_tol=1e-10)
                           for a, b in zip(row[1:], ref[1:]))

        for expr in ("top(c3,2)", "bottom(c3,2)",
                     "histogram(c3,'user_input','[-1,20,70,100]',0)",
                     "histogram(c3,'user_input','[-1,20,70,100]',1)"):
            sql = f"select {{}} c1,{expr} from {mt} {{}} by c1"
            tdSql.query(sql.format("", "group"))
            expected = sorted(tdSql.queryResult)
            if expr.startswith("histogram"):
                assert len(expected) == 30
            else:
                offset = 90 if expr.startswith("top") else 0
                assert expected == [(k, k + offset) for k in range(10)
                                    for _ in range(2)]
            for clause in ("group", "partition"):
                hinted = sql.format(hint, clause)
                assert any("Partition on Column" in line
                           for line in plan(hinted))
                tdSql.query(hinted)
                assert sorted(tdSql.queryResult) == expected

        for expr, table in (("first(c3)", mt), ("sample(c3,2)", child),
                            ("last(c3)", mt), ("last_row(c3)", mt),
                            ("count(*),corr(c3,c3)", mt),
                            ("top(c3,2), ts", child),
                            ("bottom(c3,2), ts", child),
                            ("group_concat(c8)", child), ("corr(c3,c3)", mt),
                            ("count(distinct c3)", mt), ("max(c3), ts", mt)):
            sql = f"select {{}} {expr} from {table} group by c1"
            assert plan(sql.format(hint)) == plan(sql.format(""))

        # The existing partition plan samples after data exchange.
        sql = f"select {hint} c1,sample(c3,2) from {mt} partition by c1"
        assert any("Partition on Column" in line for line in plan(sql))
        tdSql.query(sql)
        keys = sorted(k for k, _ in tdSql.queryResult)
        assert keys == [k for k in range(10) for _ in range(2)]
        assert all(v % 10 == k and 0 <= v < 100 for k, v in tdSql.queryResult)

        for keys in ("t1", "t1, t2", "tbname", "tbname, t1"):
            for clause in ("group by", "partition by"):
                sql = (f"select {{}} {keys}, min(c3), max(c3) "
                       f"from {mt} {clause} {keys}")
                base = plan(sql.format(""))
                assert all("Partition on Column" not in line for line in base)
                assert plan(sql.format(hint)) == base

        tdSql.execute(f"create table empty_group using {mt} tags(99, 'empty')")
        for clause in ("group by", "partition by"):
            sql = f"select {{}} t1, count(*) from {mt} {clause} t1"
            tdSql.query(sql.format(""))
            expected = sorted(tdSql.queryResult)
            tdSql.query(sql.format(hint))
            assert sorted(tdSql.queryResult) == expected
        tdSql.execute("drop table empty_group")

        for clause in ("group by", "partition by"):
            sql = f"select count(*) from {mt} {clause} c1"
            assert any("GroupAggregate" in line for line in plan(sql))
            tdSql.query(f"select {hint} c1, count(*) "
                        f"from {mt} where ts < 1 {clause} c1")
            tdSql.checkRows(0)

        nested = ("select sum(n) from "
                  f"(select {hint} count(*) n "
                  f"from {mt} group by c1) s")
        assert any("Partition on Column" in line for line in plan(nested))
        tdSql.query(nested)
        tdSql.checkData(0, 0, 200)

        key_sums = [(k, sum(range(k, 100, 10))) for k in range(10)]
        sum_keys = sorted((s, k) for k, s in key_sums)
        projections = (
            ("c1 as k, sum(c3) as s", "*", key_sums),
            ("c1 as k, sum(c3) as s", "k,s", key_sums),
            ("sum(c3) as s, c1 as k", "*", sum_keys),
            ("sum(c3) as s, c1 as k", "k,s", key_sums),
        )
        for clause in ("group by", "partition by"):
            for inner_hint in ("", hint):
                for projection, outer, expected in projections:
                    sql = (f"select {outer} from (select {inner_hint} "
                           f"{projection} from {child} {clause} c1) q")
                    tdSql.query(sql)
                    assert sorted(tdSql.queryResult) == expected, sql

        for suffix in ("group by c1+1", "group by c1 having count(*)>1",
                       "group by c1 order by c1", "group by c1 limit 1",
                       "group by c1 slimit 1"):
            sql = f"select {{}} count(*) from {mt} {suffix}"
            assert plan(sql.format(hint)) == plan(sql.format(""))

        outer = (f"select {{}} sum(n) from (select count(*) n from {mt} "
                 "group by c1) s")
        assert plan(outer.format(hint)) == plan(outer.format(""))

        outer = (f"select {{}} n from (select count(*) n from {mt} "
                 "where ts < 1 partition by c1) s")
        for outer_hint in ("", hint):
            tdSql.query(outer.format(outer_hint))
            tdSql.checkRows(0)
        assert plan(outer.format(hint)) == plan(outer.format(""))

        for name in children.values():
            tdSql.execute(f"insert into {name} values "
                          "(1700000000100,null,7,'v',null)"
                          "(1700000000101,10,null,'v',null)")
        for clause in ("group by", "partition by"):
            sql = (f"select {hint} c1 as k,c1 as dup,count(*),count(c3),"
                   f"min(c3) from {mt} where ts>=1700000000100 {clause} c1")
            tdSql.query(sql)
            tdSql.checkRows(2)
            assert set(tdSql.queryResult) == {
                (None, None, 2, 2, 7), (10, 10, 2, 0, None),
            }
            assert [c[0] for c in tdSql.cursor.description][:2] == ["k", "dup"]

        tdSql.execute(f"drop database {db}")

    def ParserGroupbyBasic(self):
        # ========================================= setup environment ================================

        dbPrefix = "group_db"
        tbPrefix = "group_tb"
        mtPrefix = "group_mt"
        tbNum = 8
        rowNum = 100
        totalNum = tbNum * rowNum

        tdLog.info(f"=============== groupby.sim")
        i = 0
        db = dbPrefix + str(i)
        mt = mtPrefix + str(i)

        i = 0
        db = dbPrefix + str(i)
        mt = mtPrefix + str(i)

        tstart = 1640966400000  # 2022-01-01 00:00:"00+000"

        tdLog.info(f"==== create db, stable, ctables, insert data")
        tdSql.execute(f"create database if not exists {db}")
        tdSql.execute(f"use {db}")

        tdSql.execute(
            f"create table {mt} (ts timestamp, c1 int, c2 float, c3 bigint, c4 smallint, c5 tinyint, c6 double, c7 bool, c8 binary(10), c9 nchar(9)) TAGS(t1 int, t2 binary(12))"
        )

        i = 0
        while i < tbNum:
            tb = tbPrefix + str(i)
            tg2 = "'abc'"
            tdSql.execute(f"create table {tb} using {mt} tags( {i} , {tg2} )")

            x = 0
            while x < rowNum:
                c = x % 10
                binary = "'binary" + str(c) + "'"
                nchar = "'nchar" + str(c) + "'"
                tdSql.execute(
                    f"insert into {tb} values ({tstart} , {c} , {c} , {x} , {x} , {c} , {c} , {c} , {binary} , {nchar} )"
                )
                # print ==== insert into $tb values ($tstart , $c , $c , $x , $x , $c , $c , $c , $binary , $nchar )
                tstart = tstart + 1
                x = x + 1
            i = i + 1
            tstart = 1640966400000

        i1 = 1
        i2 = 0

        db = dbPrefix + str(i)
        mt = mtPrefix + str(i)

        dbPrefix = "group_db"
        tbPrefix = "group_tb"
        mtPrefix = "group_mt"

        tb1 = tbPrefix + str(i1)
        tb2 = tbPrefix + str(i2)
        ts1 = tb1 + "ts"
        ts2 = tb2 + "ts"

        tdLog.info(f"===============================groupby_operation")
        tdLog.info(f"")
        tdLog.info(f"==== select count(*), c1 from group_tb0 group by c1 order by c1")
        tdSql.query(f"select count(*), c1 from group_tb0 group by c1 order by c1")
        tdLog.info(f"rows: {tdSql.getRows()})")
        tdSql.checkRows(10)
        tdSql.checkData(0, 0, 10)
        tdSql.checkData(1, 0, 10)
        tdSql.checkData(9, 0, 10)
        tdSql.checkData(0, 1, 0)
        tdSql.checkData(1, 1, 1)
        tdSql.checkData(9, 1, 9)

        tdLog.info(f"==== select first(ts),c1 from group_tb0 group by c1 order by c1;")
        tdSql.query(f"select first(ts),c1 from group_tb0 group by c1 order by c1;")
        tdLog.info(f"rows: {tdSql.getRows()})")
        tdSql.checkRows(10)
        tdSql.checkData(0, 0, "2022-01-01 00:00:00")
        tdSql.checkData(0, 1, 0)
        tdSql.checkData(9, 0, "2022-01-01 00:00:00.009")
        tdSql.checkData(9, 1, 9)

        tdLog.info(f"==== select first(ts),c1 from interval(5m) group_tb0 group by c1;")
        tdSql.query(f"select first(ts),c1 from group_tb0 group by c1;")
        tdLog.info(f"rows: {tdSql.getRows()})")

    def ParserGroupby(self):
        dbPrefix = "group_db"
        tbPrefix = "group_tb"
        mtPrefix = "group_mt"
        tbNum = 8
        rowNum = 1000
        totalNum = tbNum * rowNum

        tdLog.info(f"=============== groupby.sim")
        i = 0
        db = dbPrefix + str(i)
        mt = mtPrefix + str(i)

        tstart = 100000

        i = 0
        db = dbPrefix + str(i)
        mt = mtPrefix + str(i)

        tstart = 100000

        tdSql.execute(f"create database if not exists {db} keep 36500")
        tdSql.execute(f"use {db}")
        tdSql.execute(
            f"create table {mt} (ts timestamp, c1 int, c2 float, c3 bigint, c4 smallint, c5 tinyint, c6 double, c7 bool, c8 binary(10), c9 nchar(9)) TAGS(t1 int, t2 binary(12))"
        )

        half = tbNum / 2

        i = 0
        while i < half:
            tb = tbPrefix + str(i)
            tg2 = "'abc'"

            nextSuffix = int(i + half)
            tb1 = tbPrefix + str(nextSuffix)

            tdSql.execute(f"create table {tb} using {mt} tags( {i} , {tg2} )")
            tdSql.execute(f"create table {tb1} using {mt} tags( {nextSuffix} , {tg2} )")

            x = 0
            while x < rowNum:
                ms = str(x) + "m"
                c = x % 100

                binary = "'binary" + str(c) + "'"
                nchar = "'nchar" + str(c) + "'"

                tdSql.execute(
                    f"insert into {tb} values ({tstart} , {c} , {c} , {x} , {x} , {c} , {c} , {c} , {binary} , {nchar} ) {tb1} values ({tstart} , {c} , {c} , {c} , {c} , {c} , {c} , {c} , {binary} , {nchar} )"
                )
                tstart = tstart + 1
                x = x + 1

            i = i + 1
            tstart = 100000

        i1 = 1
        i2 = 0

        db = dbPrefix + str(i)
        mt = mtPrefix + str(i)

        dbPrefix = "group_db"
        tbPrefix = "group_tb"
        mtPrefix = "group_mt"

        tb1 = tbPrefix + str(i1)
        tb2 = tbPrefix + str(i2)
        ts1 = tb1 + "ts"
        ts2 = tb2 + "ts"

        tdLog.info(f"===============================groupby_operation")
        tdSql.query(
            f"select count(*),c1 from group_tb0 where c1 < 20 group by c1 order by c1;"
        )
        tdSql.checkRows(20)

        tdSql.checkData(0, 0, 10)

        tdSql.checkData(0, 1, 0)

        tdSql.checkData(1, 0, 10)

        tdSql.checkData(1, 1, 1)

        tdSql.query(
            f"select first(ts),c1 from group_tb0 where c1 < 20 group by c1 order by c1;"
        )
        tdSql.checkRows(20)

        tdSql.checkData(0, 0, "1970-01-01 08:01:40")

        tdSql.checkData(0, 1, 0)

        tdSql.checkData(9, 0, "1970-01-01 08:01:40.009")

        tdSql.checkData(9, 1, 9)

        tdSql.query(
            f"select first(ts), ts, c1 from group_tb0 where c1 < 20 group by c1 order by c1;"
        )
        tdSql.checkRows(20)
        tdSql.checkAssert(tdSql.getData(0, 0) == tdSql.getData(0, 1))
        tdSql.checkAssert(tdSql.getData(1, 0) == tdSql.getData(1, 1))
        tdSql.checkAssert(tdSql.getData(2, 0) == tdSql.getData(2, 1))
        tdSql.checkAssert(tdSql.getData(9, 0) == tdSql.getData(9, 1))

        tdSql.checkData(0, 2, 0)

        tdSql.checkData(1, 2, 1)

        tdSql.checkData(9, 2, 9)

        tdSql.query(
            f"select sum(c1), c1, avg(c1), min(c1), max(c2) from group_tb0 where c1 < 20 group by c1 order by c1;"
        )
        tdSql.checkRows(20)

        tdSql.checkData(0, 0, 0)

        tdSql.checkData(0, 1, 0)

        tdLog.info(f"{tdSql.getData(0,2)}")
        tdSql.checkData(0, 2, 0.000000000)

        tdSql.checkData(0, 3, 0)

        tdLog.info(f"{tdSql.getData(0,4)}")
        tdSql.checkData(0, 4, 0.00000)

        tdSql.checkData(1, 0, 10)

        tdSql.checkData(1, 1, 1)

        tdLog.info(f"{tdSql.getData(1,2)}")
        tdSql.checkData(1, 2, 1.000000000)

        tdSql.checkData(1, 3, 1)

        tdSql.checkData(1, 4, 1.00000)

        tdSql.error(f"select sum(c1), ts, c1 from group_tb0 where c1<20 group by c1;")
        tdSql.query(
            f"      select first(ts), ts, c2 from group_tb0 where c1 < 20 group by c1;"
        )
        tdSql.error(f"select sum(c3), ts, c2 from group_tb0 where c1 < 20 group by c1;")
        tdSql.error(
            f"select sum(c3), first(ts), c2 from group_tb0 where c1 < 20 group by c1;"
        )
        tdSql.query(
            f"      select first(c3), ts, c1, c2 from group_tb0 where c1 < 20 group by c1;"
        )
        tdSql.error(
            f"select first(c3), last(c3), ts, c1 from group_tb0 where c1 < 20 group by c1;"
        )
        tdSql.error(f"select ts from group_tb0 group by c1;")

        # ===========================interval=====not support======================
        tdSql.error(
            f"select count(*), c1 from group_tb0 where c1<20 interval(1y) group by c1;"
        )
        # =====tbname must be the first in the group by clause=====================
        tdSql.query(
            f"select count(*) from group_tb0 where c1 < 20 group by c1, tbname;"
        )

        # super table group by normal columns
        tdSql.query(
            f"select count(*), c1 from group_mt0 where c1< 20 group by c1 order by c1;"
        )
        tdSql.checkRows(20)

        tdSql.checkData(0, 0, 80)

        tdSql.checkData(0, 1, 0)

        tdSql.checkData(1, 0, 80)

        tdSql.checkData(1, 1, 1)

        tdSql.checkData(9, 0, 80)

        tdSql.checkData(9, 1, 9)

        tdSql.query(
            f"select first(c1), c1, ts from group_mt0 where c1<20 group by c1 order by c1;"
        )
        tdSql.checkRows(20)

        tdSql.checkAssert(tdSql.getData(0, 0) == tdSql.getData(0, 1))

        tdSql.checkData(0, 2, "1970-01-01 08:01:40")

        tdSql.checkAssert(tdSql.getData(1, 0) == tdSql.getData(1, 1))

        tdSql.checkData(1, 2, "1970-01-01 08:01:40.001")

        tdSql.checkAssert(tdSql.getData(2, 0) == tdSql.getData(2, 1))

        tdSql.checkData(2, 2, "1970-01-01 08:01:40.002")

        tdSql.checkAssert(tdSql.getData(9, 0) == tdSql.getData(9, 1))

        tdSql.checkData(9, 2, "1970-01-01 08:01:40.009")

        tdSql.query(
            f"select first(c1), last(ts), first(ts), last(c1),c1,sum(c1),avg(c1),count(*) from group_mt0 where c1<20 group by c1 order by c1;"
        )
        tdSql.checkRows(20)

        tdSql.checkAssert(tdSql.getData(0, 0) == tdSql.getData(0, 3))

        tdSql.checkData(0, 1, "1970-01-01 08:01:40.900")

        tdSql.checkData(0, 2, "1970-01-01 08:01:40")

        tdSql.checkData(0, 7, 80)

        tdSql.checkAssert(tdSql.getData(1, 0) == tdSql.getData(1, 3))

        tdSql.checkData(1, 1, "1970-01-01 08:01:40.901")

        tdSql.checkData(1, 2, "1970-01-01 08:01:40.001")

        tdSql.checkData(1, 7, 80)

        tdSql.checkAssert(tdSql.getData(9, 0) == tdSql.getData(9, 3))

        tdSql.checkData(9, 1, "1970-01-01 08:01:40.909")

        tdSql.checkData(9, 2, "1970-01-01 08:01:40.009")

        tdSql.checkData(9, 7, 80)

        tdSql.checkData(9, 5, 720)

        tdSql.checkData(9, 4, 9)

        tdSql.query(
            f"select c1,sum(c1),avg(c1),count(*) from group_mt0 where c1<5 group by c1 order by c1;"
        )
        tdSql.checkRows(5)

        tdSql.checkData(0, 0, 0)

        tdSql.checkData(1, 1, 80)

        tdSql.query(
            f"select first(c1), last(ts), first(ts), last(c1),sum(c1),avg(c1),count(*),tbname from group_mt0 where c1<20 group by tbname, c1 order by c1;"
        )
        tdSql.checkRows(160)

        tdLog.info(f"{tdSql.getData(0,0)}")
        tdSql.checkData(0, 0, 0)

        tdSql.checkData(0, 1, "1970-01-01 08:01:40.900")

        tdLog.info(f"{tdSql.getData(0,1)}")
        tdSql.checkData(0, 2, "1970-01-01 08:01:40")

        tdSql.checkData(0, 3, 0)

        tdSql.checkData(0, 4, 0)

        tdSql.checkData(0, 6, 10)

        tdSql.query(
            f"select count(*),first(ts),last(ts),min(c3) from group_tb1 group by c4 order by c4;"
        )
        tdSql.checkRows(1000)

        tdSql.checkData(0, 0, 1)

        tdSql.checkData(0, 1, "1970-01-01 08:01:40")

        tdSql.checkData(0, 2, "1970-01-01 08:01:40")

        tdSql.checkData(0, 3, 0)

        tdSql.query(
            f"select count(*),first(ts),last(ts),min(c3) from group_tb1 group by c4 slimit 1;"
        )
        tdSql.checkRows(1)

        tdSql.query(
            f"select count(*),first(ts),last(ts),min(c3) from group_tb1 group by c4 slimit 20 soffset 990;"
        )
        tdSql.checkRows(10)

        tdSql.query(
            f"select count(*),first(ts),last(ts),min(c3),max(c3),sum(c3),avg(c3),sum(c4)/count(c4) from group_tb1 group by c4;"
        )
        tdSql.checkRows(1000)

        tdLog.info(
            f"---------------------------------> group by binary|nchar data add cases"
        )
        tdSql.query(f"select count(*) from group_tb1 group by c8;")
        tdSql.checkRows(100)

        tdSql.query(
            f"select count(*),sum(c4), count(c4), sum(c4)/count(c4) from group_tb1 group by c8 order by c8;"
        )
        tdSql.checkRows(100)

        tdSql.checkData(0, 0, 10)

        tdSql.checkData(0, 1, 4500)

        tdSql.checkData(0, 2, 10)

        tdSql.checkData(0, 3, 450.000000000)

        tdSql.checkData(1, 0, 10)

        tdSql.checkData(1, 1, 4510)

        tdSql.checkData(1, 3, 451.000000000)

        tdLog.info(f"====================> group by normal column + slimit + soffset")
        tdSql.query(
            f"select count(*), c8 from group_mt0 group by c8 limit 100 offset 0;"
        )
        tdSql.checkRows(100)

        tdSql.query(
            f"select sum(c2),c8,avg(c2), sum(c2)/count(*) from group_mt0 partition by c8 slimit 2 soffset 99"
        )
        tdSql.checkRows(1)

        # if $tdSql.getData(0,0, 2160.000000000 then
        #  return -1
        # endi

        # if $tdSql.getData(0,1, @binary27@ then
        #  return -1
        # endi

        # if $tdSql.getData(0,2, 27.000000000 then
        #  return -1
        # endi

        # if $tdSql.getData(0,3, 27.000000000 then
        #  return -1
        # endi

        tdLog.info(f"============>td-1765")
        tdSql.query(
            f"select percentile(c4, 49),min(c4),max(c4),avg(c4),stddev(c4) from group_tb0 group by c8 order by c8;"
        )
        tdSql.checkRows(100)

        tdSql.checkData(0, 0, 441.000000000)

        tdSql.checkData(0, 1, 0)

        tdSql.checkData(0, 2, 900)

        tdSql.checkData(0, 3, 450.000000000)

        tdSql.checkData(0, 4, 287.228132327)

        tdSql.checkData(1, 0, 442.000000000)

        tdSql.checkData(1, 1, 1)

        tdSql.checkData(1, 2, 901)

        tdSql.checkData(1, 3, 451.000000000)

        tdSql.checkData(1, 4, 287.228132327)

        tdLog.info(f"================>td-2090")
        tdSql.query(
            f"select leastsquares(c2, 1, 1) from group_tb1  group by c8 order by c8;;"
        )
        tdSql.checkRows(100)

        tdSql.checkData(0, 0, "{slop:0.000000, intercept:0.000000}")

        tdSql.checkData(1, 0, "{slop:0.000000, intercept:1.000000}")

        tdSql.checkData(9, 0, "{slop:0.000000, intercept:17.000000}")

        # =========================== group by multi tags ======================
        tdSql.execute(
            f"create table st (ts timestamp, c int) tags (t1 int, t2 int, t3 int, t4 int);"
        )
        tdSql.execute(f"create table t1 using st tags(1, 1, 1, 1);")
        tdSql.execute(f"create table t2 using st tags(1, 2, 2, 2);")
        tdSql.execute(
            f"insert into t1 values ('2020-03-27 04:11:16.000', 1)('2020-03-27 04:11:17.000', 2) ('2020-03-27 04:11:18.000', 3) ('2020-03-27 04:11:19.000', 4) ;"
        )
        tdSql.execute(
            f"insert into t1 values ('2020-03-27 04:21:16.000', 1)('2020-03-27 04:31:17.000', 2) ('2020-03-27 04:51:18.000', 3) ('2020-03-27 05:10:19.000', 4) ;"
        )
        tdSql.execute(
            f"insert into t2 values ('2020-03-27 04:11:16.000', 1)('2020-03-27 04:11:17.000', 2) ('2020-03-27 04:11:18.000', 3) ('2020-03-27 04:11:19.000', 4) ;"
        )
        tdSql.execute(
            f"insert into t2 values ('2020-03-27 04:21:16.000', 1)('2020-03-27 04:31:17.000', 2) ('2020-03-27 04:51:18.000', 3) ('2020-03-27 05:10:19.000', 4) ;"
        )

        tdLog.info(f"=================>TD-2665")
        tdSql.error(f"create table txx as select avg(c) as t from st;")
        tdSql.error(f"create table txx1 as select avg(c) as t from t1;")

        tdSql.query(f"select stddev(c),stddev(c) from st group by c order by c;")
        tdSql.checkRows(4)

        tdLog.info(f"=================>TD-2236")
        tdSql.query(f"select first(ts),last(ts) from t1 group by c order by c;")
        tdSql.checkRows(4)

        tdSql.checkData(0, 0, "2020-03-27 04:11:16")

        tdSql.checkData(0, 1, "2020-03-27 04:21:16")

        tdSql.checkData(1, 0, "2020-03-27 04:11:17")

        tdSql.checkData(1, 1, "2020-03-27 04:31:17")

        tdSql.checkData(2, 0, "2020-03-27 04:11:18")

        tdSql.checkData(2, 1, "2020-03-27 04:51:18")

        tdSql.checkData(3, 0, "2020-03-27 04:11:19")

        tdSql.checkData(3, 1, "2020-03-27 05:10:19")

        tdLog.info(f"===============>")
        tdSql.query(
            f"select stddev(c),c from st where t2=1 or t2=2  group by c order by c;"
        )
        tdSql.checkRows(4)

        tdSql.checkData(0, 0, 0.000000000)

        tdSql.checkData(0, 1, 1)

        tdSql.checkData(1, 0, 0.000000000)

        tdSql.checkData(1, 1, 2)

        tdSql.checkData(2, 0, 0.000000000)

        tdSql.checkData(2, 1, 3)

        tdSql.checkData(3, 0, 0.000000000)

        tdSql.checkData(3, 1, 4)

        tdSql.error(
            f"select irate(c) from st where t1='1' and ts >= '2020-03-27 04:11:17.732' and ts < '2020-03-27 05:11:17.732'  interval(1m) sliding(15s) group by tbname,c;"
        )
        tdSql.query(
            f"select _wstart, irate(c), tbname, t1, t2 from st where t1=1 and ts >= '2020-03-27 04:11:17.732' and ts < '2020-03-27 05:11:17.732' partition by tbname,t1,t2 interval(1m) sliding(15s) order by tbname;"
        )
        tdLog.info(f"{tdSql.getRows()})")
        tdSql.checkRows(40)

        tdSql.checkData(0, 2, "t1")

        tdSql.checkData(0, 3, 1)

        tdSql.checkData(0, 4, 1)

        tdSql.checkData(1, 2, "t1")

        tdSql.checkData(1, 3, 1)

        tdSql.checkData(1, 4, 1)

        tdSql.query(
            f"select _wstart, irate(c), tbname, t1, t2 from st where t1=1 and ts >= '2020-03-27 04:11:17.732' and ts < '2020-03-27 05:11:17.732' partition by tbname, t1, t2 interval(1m) sliding(15s) order by tbname desc,_wstart asc limit 1;"
        )
        tdSql.checkRows(1)

        tdSql.checkData(0, 1, 1.000000000)

        tdSql.checkData(0, 2, "t2")

        tdSql.checkData(0, 3, 1)

        tdSql.checkData(0, 4, 2)

        tdSql.execute(f"create table m1 (ts timestamp, k int, f1 int) tags(a int);")
        tdSql.execute(f"create table tm0 using m1 tags(0);")
        tdSql.execute(f"create table tm1 using m1 tags(1);")

        tdSql.execute(f"insert into tm0 values('2020-1-1 1:1:1', 1, 10);")
        tdSql.execute(f"insert into tm0 values('2020-1-1 1:1:2', 1, 20);")
        tdSql.execute(f"insert into tm1 values('2020-2-1 1:1:1', 2, 10);")
        tdSql.execute(f"insert into tm1 values('2020-2-1 1:1:2', 2, 20);")

        sc.dnodeStop(1)
        sc.dnodeStart(1)
        clusterComCheck.checkDnodes(1)

        tdSql.execute(f"use group_db0;")

        tdLog.info(f"=========================>TD-4894")
        tdSql.query(f"select count(*),k from m1 group by k order by k;")
        tdSql.checkRows(2)

        tdSql.checkData(0, 0, 2)

        tdSql.checkData(0, 1, 1)

        tdSql.checkData(1, 0, 2)

        tdSql.checkData(1, 1, 2)

        tdSql.query(f"select count(*) from m1 group by tbname,k,f1;")
        tdSql.query(f"select count(*) from m1 group by tbname,k,a;")
        tdSql.query(f"select count(*) from m1 group by k, tbname;")
        tdSql.query(f"select count(*) from m1 group by k,f1;")
        tdSql.query(f"select count(*) from tm0 group by tbname;")
        tdSql.query(f"select count(*) from tm0 group by a;")
        tdSql.query(f"select count(*) from tm0 group by k,f1;")
        tdSql.error(f"select count(*),f1 from m1 group by tbname,k;")

    def ParserTopGroupby(self):
        tdLog.info(f"======================== dnode1 start")

        db = "testdb"

        tdSql.execute(f"create database {db}")
        tdSql.execute(f"use {db}")

        tdSql.execute(
            f"create stable st2 (ts timestamp, f1 int, f2 float, f3 double, f4 bigint, f5 smallint, f6 tinyint, f7 bool, f8 binary(10), f9 nchar(10)) tags (id1 int, id2 float, id3 nchar(10), id4 double, id5 smallint, id6 bigint, id7 binary(10))"
        )

        tdSql.execute(f'create table tb1 using st2 tags (1,1.0,"1",1.0,1,1,"1");')

        tdSql.execute(f'insert into tb1 values (now-200s,1,1.0,1.0,1,1,1,true,"1","1")')
        tdSql.execute(f'insert into tb1 values (now-100s,2,2.0,2.0,2,2,2,true,"2","2")')
        tdSql.execute(f'insert into tb1 values (now,3,3.0,3.0,3,3,3,true,"3","3")')
        tdSql.execute(f'insert into tb1 values (now+100s,4,4.0,4.0,4,4,4,true,"4","4")')
        tdSql.execute(f'insert into tb1 values (now+200s,4,4.0,4.0,4,4,4,true,"4","4")')
        tdSql.execute(f'insert into tb1 values (now+300s,4,4.0,4.0,4,4,4,true,"4","4")')
        tdSql.execute(f'insert into tb1 values (now+400s,4,4.0,4.0,4,4,4,true,"4","4")')
        tdSql.execute(f'insert into tb1 values (now+500s,4,4.0,4.0,4,4,4,true,"4","4")')

        tdSql.query(f"select top(f1, 2) from tb1 group by f1;")
        tdSql.checkRows(5)

        tdSql.query(f"select bottom(f1, 2) from tb1 group by f1;")
        tdSql.checkRows(5)

        tdSql.query(f"select top(f1, 100) from tb1 group by f1;")
        tdSql.checkRows(8)

        tdSql.query(f"select bottom(f1, 100) from tb1 group by f1;")
        tdSql.checkRows(8)

    def QueryGroupby(self):
        tdSql.execute(f"drop database if exists db1;")
        tdSql.execute(f"create database db1;")
        tdSql.execute(f"use db1;")
        tdSql.execute(
            f"create table test(pos_time TIMESTAMP,target_id INT ,data DOUBLE) tags(scene_id BIGINT,data_stage VARCHAR(64),data_source VARCHAR(64));"
        )

        tdSql.execute(
            f"insert into _413254290_108_1001_ using test tags(108,'1001','') values(1667232060000,413254290,1);"
        )
        tdSql.execute(
            f"insert into _413254290_108_1001_ using test tags(108,'1001','') values(1667232061000,413254290,2);"
        )
        tdSql.execute(
            f"insert into _413254290_108_1001_ using test tags(108,'1001','') values(1667232062000,413254290,3);"
        )
        tdSql.execute(
            f"insert into _413254000_108_1001_ using test tags(109,'1001','') values(1667232060000,413254290,3);"
        )
        tdSql.execute(
            f"insert into _413254000_108_1001_ using test tags(109,'1001','') values(1667232062000,413254290,3);"
        )

        tdSql.query(
            f"select target_name,max(time_diff) AS time_diff,(count(1)) AS track_count from (select tbname as target_name,diff(pos_time) time_diff from test where tbname in ('_413254290_108_1001_','_413254000_108_1001_') partition by tbname) a group by target_name;"
        )
        tdSql.checkRows(2)

    def QueryGroupbyDistinct(self):
        tdSql.execute(f"drop database if exists db1;")
        tdSql.execute(f"create database db1;")
        tdSql.execute(f"use db1;")

        tdSql.execute(
            f"create stable sta (ts timestamp, f1 int, f2 binary(200)) tags(t1 int, t2 int, t3 int);"
        )
        tdSql.execute(f"create table tba1 using sta tags(1, 1, 1);")
        tdSql.execute(f"insert into tba1 values ('2022-04-26 15:15:08', 1, \"a\");")
        tdSql.execute(f"insert into tba1 values ('2022-04-26 15:15:07', 1, \"b\");")
        tdSql.execute(f"insert into tba1 values ('2022-04-26 15:15:06', 1, \"a\");")
        tdSql.execute(f"insert into tba1 values ('2022-04-26 15:15:05', 1, \"b\");")
        tdSql.execute(f"insert into tba1 values ('2022-04-26 15:15:04', 1, \"c\");")
        tdSql.execute(f"insert into tba1 values ('2022-04-26 15:15:03', 1, \"c\");")
        tdSql.execute(f"insert into tba1 values ('2022-04-26 15:15:02', 1, \"d\");")
        tdSql.execute(f"insert into tba1 values ('2022-04-26 15:15:01', 1, \"d\");")
        tdSql.query(f"select distinct avg(f1) as avgv from sta group by f2;")
        tdSql.checkRows(1)

        tdSql.query(f"select distinct avg(f1) as avgv from sta group by f2 limit 1,10;")
        tdSql.checkRows(0)

    def QueryComplexGroupby(self):
        tdLog.info(f"=============== create database")
        tdSql.execute(f"create database db")
        tdSql.query(f"select * from information_schema.ins_databases")
        tdSql.checkRows(3)

        tdSql.execute(f"use db")

        tdLog.info(f"=============== create super table and child table")
        tdSql.execute(
            f"create table stb1 (ts timestamp, c1 int, c2 bigint, c3 smallint, c4 tinyint, c5 float, c6 double, c7 bool, c8 binary(16),c9 nchar(32), c10 timestamp) tags (t1 int)"
        )
        tdSql.query(f"show stables")
        tdSql.checkRows(1)

        tdSql.execute(f"create table ct1 using stb1 tags ( 1 )")
        tdSql.execute(f"create table ct2 using stb1 tags ( 2 )")
        tdSql.execute(f"create table ct3 using stb1 tags ( 3 )")
        tdSql.execute(f"create table ct4 using stb1 tags ( 4 )")
        tdSql.query(f"show tables")
        tdSql.checkRows(4)

        tdLog.info(f"=============== insert data into child table ct1 (s)")
        tdSql.execute(
            f'insert into ct1 values ( \'2022-01-01 01:01:01.000\', 1, 11111, 111, 11, 1.11, 11.11, 1, "binary1", "nchar1", now+1a )'
        )
        tdSql.execute(
            f'insert into ct1 values ( \'2022-01-01 01:01:06.000\', 2, 22222, 222, 22, 2.22, 22.22, 0, "binary2", "nchar2", now+2a )'
        )
        tdSql.execute(
            f'insert into ct1 values ( \'2022-01-01 01:01:10.000\', 3, 33333, 333, 33, 3.33, 33.33, 0, "binary3", "nchar3", now+3a )'
        )
        tdSql.execute(
            f'insert into ct1 values ( \'2022-01-01 01:01:16.000\', 4, 44444, 444, 44, 4.44, 44.44, 1, "binary4", "nchar4", now+4a )'
        )
        tdSql.execute(
            f'insert into ct1 values ( \'2022-01-01 01:01:20.000\', 5, 55555, 555, 55, 5.55, 55.55, 0, "binary5", "nchar5", now+5a )'
        )
        tdSql.execute(
            f'insert into ct1 values ( \'2022-01-01 01:01:26.000\', 6, 66666, 666, 66, 6.66, 66.66, 1, "binary6", "nchar6", now+6a )'
        )
        tdSql.execute(
            f'insert into ct1 values ( \'2022-01-01 01:01:30.000\', 7, 00000, 000, 00, 0.00, 00.00, 1, "binary7", "nchar7", now+7a )'
        )
        tdSql.execute(
            f'insert into ct1 values ( \'2022-01-01 01:01:36.000\', 8, -88888, -888, -88, -8.88, -88.88, 0, "binary8", "nchar8", now+8a )'
        )

        tdLog.info(f"=============== insert data into child table ct2 (d)")
        tdSql.execute(
            f'insert into ct2 values ( \'2022-01-01 01:00:01.000\', 1, 11111, 111, 11, 1.11, 11.11, 1, "binary1", "nchar1", now+1a )'
        )
        tdSql.execute(
            f'insert into ct2 values ( \'2022-01-01 10:00:01.000\', 2, 22222, 222, 22, 2.22, 22.22, 0, "binary2", "nchar2", now+2a )'
        )
        tdSql.execute(
            f'insert into ct2 values ( \'2022-01-01 20:00:01.000\', 3, 33333, 333, 33, 3.33, 33.33, 0, "binary3", "nchar3", now+3a )'
        )
        tdSql.execute(
            f'insert into ct2 values ( \'2022-01-02 10:00:01.000\', 4, 44444, 444, 44, 4.44, 44.44, 1, "binary4", "nchar4", now+4a )'
        )
        tdSql.execute(
            f'insert into ct2 values ( \'2022-01-02 20:00:01.000\', 5, 55555, 555, 55, 5.55, 55.55, 0, "binary5", "nchar5", now+5a )'
        )
        tdSql.execute(
            f'insert into ct2 values ( \'2022-01-03 10:00:01.000\', 7, 00000, 000, 00, 0.00, 00.00, 1, "binary7", "nchar7", now+6a )'
        )
        tdSql.execute(
            f'insert into ct2 values ( \'2022-01-03 20:00:01.000\', 8, -88888, -888, -88, -8.88, -88.88, 0, "binary8", "nchar8", now+7a )'
        )

        tdLog.info(f"=============== insert data into child table ct3 (n)")
        tdSql.execute(
            f"insert into ct3 values ( '2021-12-21 01:01:01.000', NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL )"
        )
        tdSql.execute(
            f'insert into ct3 values ( \'2021-12-31 01:01:01.000\', 1, 11111, 111, 11, 1.11, 11.11, 1, "binary1", "nchar1", now+1a )'
        )
        tdSql.execute(
            f'insert into ct3 values ( \'2022-01-01 01:01:06.000\', 2, 22222, 222, 22, 2.22, 22.22, 0, "binary2", "nchar2", now+2a )'
        )
        tdSql.execute(
            f'insert into ct3 values ( \'2022-01-07 01:01:10.000\', 3, 33333, 333, 33, 3.33, 33.33, 0, "binary3", "nchar3", now+3a )'
        )
        tdSql.execute(
            f'insert into ct3 values ( \'2022-01-31 01:01:16.000\', 4, 44444, 444, 44, 4.44, 44.44, 1, "binary4", "nchar4", now+4a )'
        )
        tdSql.execute(
            f'insert into ct3 values ( \'2022-02-01 01:01:20.000\', 5, 55555, 555, 55, 5.55, 55.55, 0, "binary5", "nchar5", now+5a )'
        )
        tdSql.execute(
            f'insert into ct3 values ( \'2022-02-28 01:01:26.000\', 6, 66666, 666, 66, 6.66, 66.66, 1, "binary6", "nchar6", now+6a )'
        )
        tdSql.execute(
            f'insert into ct3 values ( \'2022-03-01 01:01:30.000\', 7, 00000, 000, 00, 0.00, 00.00, 1, "binary7", "nchar7", "1970-01-01 08:00:00.000" )'
        )
        tdSql.execute(
            f'insert into ct3 values ( \'2022-03-08 01:01:36.000\', 8, -88888, -888, -88, -8.88, -88.88, 0, "binary8", "nchar8", "1969-01-01 01:00:00.000" )'
        )

        tdLog.info(f"=============== insert data into child table ct4 (y)")
        tdSql.execute(
            f'insert into ct4 values ( \'2020-10-21 01:01:01.000\', 1, 11111, 111, 11, 1.11, 11.11, 1, "binary1", "nchar1", now+1a )'
        )
        tdSql.execute(
            f'insert into ct4 values ( \'2020-12-31 01:01:01.000\', 2, 22222, 222, 22, 2.22, 22.22, 0, "binary2", "nchar2", now+2a )'
        )
        tdSql.execute(
            f'insert into ct4 values ( \'2021-01-01 01:01:06.000\', 3, 33333, 333, 33, 3.33, 33.33, 0, "binary3", "nchar3", now+3a )'
        )
        tdSql.execute(
            f'insert into ct4 values ( \'2021-05-07 01:01:10.000\', 4, 44444, 444, 44, 4.44, 44.44, 1, "binary4", "nchar4", now+4a )'
        )
        tdSql.execute(
            f'insert into ct4 values ( \'2021-09-30 01:01:16.000\', 5, 55555, 555, 55, 5.55, 55.55, 0, "binary5", "nchar5", now+5a )'
        )
        tdSql.execute(
            f'insert into ct4 values ( \'2022-02-01 01:01:20.000\', 6, 66666, 666, 66, 6.66, 66.66, 1, "binary6", "nchar6", now+6a )'
        )
        tdSql.execute(
            f'insert into ct4 values ( \'2022-10-28 01:01:26.000\', 7, 00000, 000, 00, 0.00, 00.00, 1, "binary7", "nchar7", "1970-01-01 08:00:00.000" )'
        )
        tdSql.execute(
            f'insert into ct4 values ( \'2022-12-01 01:01:30.000\', 8, -88888, -888, -88, -8.88, -88.88, 0, "binary8", "nchar8", "1969-01-01 01:00:00.000" )'
        )
        tdSql.execute(
            f'insert into ct4 values ( \'2022-12-31 01:01:36.000\', 9, -99999999999999999, -999, -99, -9.99, -999999999999999999999.99, 1, "binary9", "nchar9", "1900-01-01 00:00:00.000" )'
        )

        tdLog.info(f"================ start query ======================")

        tdLog.info(f"================ query 1 group by  filter")
        tdSql.query(f"select count(*) from ct3 group by c1")
        tdLog.info(f"====> sql : select count(*) from ct3 group by c1")
        tdSql.checkRows(9)

        tdSql.query(f"select count(*) from ct3 group by c2")
        tdLog.info(f"====> sql : select count(*) from ct3 group by c2")
        tdSql.checkRows(9)

        tdSql.query(f"select count(*) from ct3 group by c3")
        tdLog.info(f"====> sql : select count(*) from ct3 group by c3")
        tdSql.checkRows(9)

        tdSql.query(f"select count(*) from ct3 group by c4")
        tdLog.info(f"====> sql : select count(*) from ct3 group by c4")
        tdSql.checkRows(9)

        tdSql.query(f"select count(*) from ct3 group by c5")
        tdLog.info(f"====> sql : select count(*) from ct3 group by c5")
        tdSql.checkRows(9)

        tdSql.query(f"select count(*) from ct3 group by c6")
        tdLog.info(f"====> sql : select count(*) from ct3 group by c6")
        tdSql.checkRows(9)

        tdSql.query(f"select count(*) from ct3 group by c7")
        tdLog.info(f"====> sql : select count(*) from ct3 group by c7")
        tdSql.checkRows(3)

        tdSql.query(f"select count(*) from ct3 group by c8")
        tdLog.info(f"====> sql : select count(*) from ct3 group by c8")
        tdSql.checkRows(9)

        tdSql.query(f"select count(*) from ct3 group by c9")
        tdLog.info(f"====> sql : select count(*) from ct3 group by c9")
        tdSql.checkRows(9)

        tdSql.query(f"select count(*) from ct3 group by c10")
        tdLog.info(f"====> sql : select count(*) from ct3 group by c10")
        tdSql.checkRows(9)

        tdLog.info(f"================ query 2 complex with group by")
        tdSql.query(
            f"select count(c1) from ct3 where c1 > 2 group by c7 limit 1 offset 1"
        )

        tdSql.query(
            f"select abs(c1) from ct3 where c1 > 2 group by c1 limit 1 offset 1"
        )

        tdSql.query(
            f"select acos(c1) from ct3 where c1 > 2 group by c1 limit 1 offset 1"
        )

        tdSql.query(
            f"select asin(c1) from ct3 where c1 > 2 group by c1 limit 1 offset 1"
        )

        tdSql.query(
            f"select atan(c1) from ct3 where c1 > 2 group by c1 limit 1 offset 1"
        )

        tdSql.query(
            f"select ceil(c1) from ct3 where c1 > 2 group by c1 limit 1 offset 1"
        )

        tdSql.query(
            f"select cos(c1) from ct3 where c1 > 2 group by c1 limit 1 offset 1"
        )

        tdSql.query(
            f"select floor(c1) from ct3 where c1 > 2 group by c1 limit 1 offset 1"
        )

        tdSql.query(
            f"select log(c1,10) from ct3 where c1 > 2 group by c1 limit 1 offset 1"
        )

        tdSql.query(
            f"select pow(c1,3) from ct3 where c1 > 2 group by c1 limit 1 offset 1"
        )

        tdSql.query(
            f"select round(c1) from ct3 where c1 > 2 group by c1 limit 1 offset 1"
        )

        tdSql.query(
            f"select sqrt(c1) from ct3 where c1 > 2 group by c1 limit 1 offset 1"
        )

        tdSql.query(
            f"select sin(c1) from ct3 where c1 > 2 group by c1 limit 1 offset 1"
        )

        tdSql.query(
            f"select tan(c1) from ct3 where c1 > 2 group by c1 limit 1 offset 1"
        )

        tdLog.info(f"=================== count all rows")
        tdSql.query(f"select count(c1) from stb1")
        tdLog.info(f"====> sql : select count(c1) from stb1")
        tdLog.info(f"====> rows: {tdSql.getData(0,0)}")

        # =================================================
        tdLog.info(f"=============== stop and restart taosd")
        sc.dnodeStop(1)
        sc.dnodeStart(1)
        clusterComCheck.checkDnodes(1)

        tdLog.info(f"=================== count all rows")
        tdSql.query(f"select count(c1) from stb1")
        tdLog.info(f"====> sql : select count(c1) from stb1")
        tdLog.info(f"====> rows: {tdSql.getData(0,0)}")

        tdLog.info(f"================ query 1 group by  filter")
        tdSql.query(f"select count(*) from ct3 group by c1")
        tdLog.info(f"====> sql : select count(*) from ct3 group by c1")
        tdSql.checkRows(9)

        tdSql.query(f"select count(*) from ct3 group by c2")
        tdLog.info(f"====> sql : select count(*) from ct3 group by c2")
        tdSql.checkRows(9)

        tdSql.query(f"select count(*) from ct3 group by c3")
        tdLog.info(f"====> sql : select count(*) from ct3 group by c3")
        tdSql.checkRows(9)

        tdSql.query(f"select count(*) from ct3 group by c4")
        tdLog.info(f"====> sql : select count(*) from ct3 group by c4")
        tdSql.checkRows(9)

        tdSql.query(f"select count(*) from ct3 group by c5")
        tdLog.info(f"====> sql : select count(*) from ct3 group by c5")
        tdSql.checkRows(9)

        tdSql.query(f"select count(*) from ct3 group by c6")
        tdLog.info(f"====> sql : select count(*) from ct3 group by c6")
        tdSql.checkRows(9)

        tdSql.query(f"select count(*) from ct3 group by c7")
        tdLog.info(f"====> sql : select count(*) from ct3 group by c7")
        tdSql.checkRows(3)

        tdSql.query(f"select count(*) from ct3 group by c8")
        tdLog.info(f"====> sql : select count(*) from ct3 group by c8")
        tdSql.checkRows(9)

        tdSql.query(f"select count(*) from ct3 group by c9")
        tdLog.info(f"====> sql : select count(*) from ct3 group by c9")
        tdSql.checkRows(9)

        tdSql.query(f"select count(*) from ct3 group by c10")
        tdLog.info(f"====> sql : select count(*) from ct3 group by c10")
        tdSql.checkRows(9)

        tdLog.info(f"================ query 2 complex with group by")
        tdSql.query(
            f"select count(c1) from ct3 where c1 > 2 group by c7 limit 1 offset 1"
        )

        tdSql.query(
            f"select abs(c1) from ct3 where c1 > 2 group by c1 limit 1 offset 1"
        )

        tdSql.query(
            f"select acos(c1) from ct3 where c1 > 2 group by c1 limit 1 offset 1"
        )

        tdSql.query(
            f"select asin(c1) from ct3 where c1 > 2 group by c1 limit 1 offset 1"
        )

        tdSql.query(
            f"select atan(c1) from ct3 where c1 > 2 group by c1 limit 1 offset 1"
        )

        tdSql.query(
            f"select ceil(c1) from ct3 where c1 > 2 group by c1 limit 1 offset 1"
        )

        tdSql.query(
            f"select cos(c1) from ct3 where c1 > 2 group by c1 limit 1 offset 1"
        )

        tdSql.query(
            f"select floor(c1) from ct3 where c1 > 2 group by c1 limit 1 offset 1"
        )

        tdSql.query(
            f"select log(c1,10) from ct3 where c1 > 2 group by c1 limit 1 offset 1"
        )

        tdSql.query(
            f"select pow(c1,3) from ct3 where c1 > 2 group by c1 limit 1 offset 1"
        )

        tdSql.query(
            f"select round(c1) from ct3 where c1 > 2 group by c1 limit 1 offset 1"
        )

        tdSql.query(
            f"select sqrt(c1) from ct3 where c1 > 2 group by c1 limit 1 offset 1"
        )

        tdSql.query(
            f"select sin(c1) from ct3 where c1 > 2 group by c1 limit 1 offset 1"
        )

        tdSql.query(
            f"select tan(c1) from ct3 where c1 > 2 group by c1 limit 1 offset 1"
        )
        print("\ndo group by interval ............... [passed]")

    #
    # ------------------- project_group.py ----------------
    # 
    def groupby_value(self):
        tdSql.query('select 1 from stb group by now')
        tdSql.checkRows(1)
        tdSql.checkData(0, 0, 1)
        tdSql.query('select 1 from stb group by "1"')
        tdSql.checkRows(1)
        tdSql.checkData(0, 0, 1)
        tdSql.query('select count(*) from stb group by now')
        tdSql.checkRows(1)
        tdSql.checkData(0, 0, 12)
        tdSql.query('select count(*) from stb group by now+1')
        tdSql.checkRows(1)
        tdSql.checkData(0, 0, 12)
        tdSql.query('select 1, count(*) from stb group by now, "1"')
        tdSql.checkRows(1)
        tdSql.checkData(0, 0, 1)
        tdSql.checkData(0, 1, 12)
        tdSql.query('select count(*) as cc from sta1 as a join sta2 as b on a.ts = b.ts group by now')
        tdSql.checkRows(1)
        tdSql.checkData(0, 0, 3)
        tdSql.query('select a.tbname, count(*) as cc from sta1 as a join sta2 as b on a.ts = b.ts group by a.tbname, "1"')
        tdSql.checkRows(1)
        tdSql.checkData(0, 1, 3)

    def do_project_group(self):
        tdSql.prepare()

        tdSql.execute(f'''create table sta(ts timestamp, col1 int, col2 bigint) tags(tg1 int, tg2 binary(20))''')
        tdSql.execute(f"create table sta1 using sta tags(1, 'a')")
        tdSql.execute(f"create table sta2 using sta tags(2, 'b')")
        tdSql.execute(f"create table sta3 using sta tags(3, 'c')")
        tdSql.execute(f"create table sta4 using sta tags(4, 'a')")
        tdSql.execute(f"insert into sta1 values(1537146000001, 11, 110)")
        tdSql.execute(f"insert into sta1 values(1537146000002, 12, 120)")
        tdSql.execute(f"insert into sta1 values(1537146000003, 13, 130)")
        tdSql.execute(f"insert into sta2 values(1537146000001, 21, 210)")
        tdSql.execute(f"insert into sta2 values(1537146000002, 22, 220)")
        tdSql.execute(f"insert into sta2 values(1537146000003, 23, 230)")
        tdSql.execute(f"insert into sta3 values(1537146000001, 31, 310)")
        tdSql.execute(f"insert into sta3 values(1537146000002, 32, 320)")
        tdSql.execute(f"insert into sta3 values(1537146000003, 33, 330)")
        tdSql.execute(f"insert into sta4 values(1537146000001, 41, 410)")
        tdSql.execute(f"insert into sta4 values(1537146000002, 42, 420)")
        tdSql.execute(f"insert into sta4 values(1537146000003, 43, 430)")

        tdSql.execute(f'''create table stb(ts timestamp, col1 int, col2 bigint) tags(tg1 int, tg2 binary(20))''')
        tdSql.execute(f"create table stb1 using stb tags(1, 'a')")
        tdSql.execute(f"create table stb2 using stb tags(2, 'b')")
        tdSql.execute(f"create table stb3 using stb tags(3, 'c')")
        tdSql.execute(f"create table stb4 using stb tags(4, 'a')")
        tdSql.execute(f"insert into stb1 values(1537146000001, 911, 9110)")
        tdSql.execute(f"insert into stb1 values(1537146000002, 912, 9120)")
        tdSql.execute(f"insert into stb1 values(1537146000003, 913, 9130)")
        tdSql.execute(f"insert into stb2 values(1537146000001, 921, 9210)")
        tdSql.execute(f"insert into stb2 values(1537146000002, 922, 9220)")
        tdSql.execute(f"insert into stb2 values(1537146000003, 923, 9230)")
        tdSql.execute(f"insert into stb3 values(1537146000001, 931, 9310)")
        tdSql.execute(f"insert into stb3 values(1537146000002, 932, 9320)")
        tdSql.execute(f"insert into stb3 values(1537146000003, 933, 9330)")
        tdSql.execute(f"insert into stb4 values(1537146000001, 941, 9410)")
        tdSql.execute(f"insert into stb4 values(1537146000002, 942, 9420)")
        tdSql.execute(f"insert into stb4 values(1537146000003, 943, 9430)")

        tdSql.query("select * from (select ts, col1 from sta partition by tbname) limit 2")
        tdSql.checkRows(2)
        tdSql.query('select col1 > 0 and col2 > 0 from stb')
        tdSql.checkRows(12)

        self.groupby_value()

        print("do project group ...................... [passed]")

    #
    # ------------------- main ----------------
    # 
    def test_query_groupby_basic(self):
        """Group by basic

        1. Including multiple data types
        2. Including data columns and tag columns
        3. With ORDER BY clause
        4. With Limit offset clause
        5. With filtering conditions
        6. With various functions
        7. With different windows
        8. With join clauses
        9. With group by now/now+1/1


        Since: v3.0.0.0

        Labels: common,ci,integration,functional

        Jira: None

        History:
            - 2025-5-6 Simon Guan Migrated from tsim/parser/groupby-basic.sim
            - 2025-5-6 Simon Guan Migrated from tsim/parser/groupby.sim
            - 2025-5-8 Simon Guan Migrated from tsim/parser/top_groupby.sim
            - 2025-5-6 Simon Guan Migrated from tsim/query/groupby.sim
            - 2025-5-6 Simon Guan Migrated from tsim/query/groupby_distinct.sim
            - 2025-5-6 Simon Guan Migrated from tsim/query/complex_group.sim
            - 2025-12-09 Alex Duan Migrated from uncatalog/system-test/2-query/test_project_group.py
        """
        self.do_groupby_sim()
        self.do_project_group()
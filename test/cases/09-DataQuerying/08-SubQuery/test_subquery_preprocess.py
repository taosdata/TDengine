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


import operator
from concurrent.futures import ThreadPoolExecutor
from threading import Barrier

import taos

from new_test_framework.utils import tdSql


class TestSubqueryPreprocess:
    def prepare(self):
        tdSql.execute("drop database if exists subquery_preprocess")
        tdSql.execute("create database subquery_preprocess vgroups 4")
        tdSql.execute("use subquery_preprocess")
        tdSql.execute("create stable probes(ts timestamp, v int) tags(t int)")
        for i, value in enumerate(("null", "0", "1", "2")):
            tdSql.execute(f"create table probe{i} using probes tags({i})")
            tdSql.execute(f"insert into probe{i} values({1795000000000 + i}, {value})")
        tdSql.execute("create table rhs(ts timestamp, v int, bucket int)")
        self.distributions = ([], [None, None], [1, 1], [None, 1, 1], [0, 1, 2], [None, 0, 1, 2])
        rows = []
        for bucket, values in enumerate(self.distributions):
            for value in values:
                literal = "null" if value is None else str(value)
                rows.append(f"({1795001000000 + len(rows)}, {literal}, {bucket})")
        tdSql.execute("insert into rhs values " + " ".join(rows))

    @staticmethod
    def quantified(left, values, compare, universal):
        unknown = False
        for value in values:
            if left is None or value is None:
                unknown = True
            elif compare(left, value) != universal:
                return not universal
        return None if unknown else universal

    def do_matrix(self):
        operators = (
            ("in", operator.eq, False), ("not in", operator.ne, True),
            ("= any", operator.eq, False), ("!= some", operator.ne, False),
            ("= all", operator.eq, True), ("!= all", operator.ne, True),
            ("> any", operator.gt, False), ("< all", operator.lt, True),
        )
        for bucket, values in enumerate(self.distributions):
            source = f"select v from rhs where bucket = {bucket}"
            for inner in (source + " order by v", source.replace("select v", "select distinct v"),
                          source + " group by v", source + " union " + source, source + " union all " + source):
                sub = f"({inner})"
                fields = [f"v {op} {sub}" for op, _, _ in operators]
                fields += [f"exists {sub}", f"not exists {sub}"]
                tdSql.query(f"select {', '.join(fields)} from probes order by ts", queryTimes=1)
                tdSql.checkRows(4)
                for i, left in enumerate((None, 0, 1, 2)):
                    for j, (_, compare, universal) in enumerate(operators):
                        tdSql.checkData(i, j, self.quantified(left, values, compare, universal))
                    tdSql.checkData(i, 8, bool(values))
                    tdSql.checkData(i, 9, not values)

    def do_types_and_sharing(self):
        tdSql.execute("create table rhs_types(ts timestamp, s varchar(8), n nchar(8), "
                      "d decimal(20,2), f float, z double)")
        tdSql.execute("insert into rhs_types values(1795000000000, '1', '一', 1.20, -0.0, 0.0) "
                      "(1795000000001, '01', '二', 1.20, 0.0, -0.0)")
        fields = ["v = all (select s from rhs_types)", "v != any (select s from rhs_types)",
                  "cast('一' as nchar(8)) != any (select n from rhs_types)",
                  "cast(1.20 as decimal(20,2)) = all (select d from rhs_types)",
                  "cast(0 as float) = all (select f from rhs_types)",
                  "cast(0 as double) = all (select z from rhs_types)"]
        tdSql.query(f"select {', '.join(fields)} from probes where v = 1", queryTimes=1)
        tdSql.checkRows(1)
        for idx, expected in enumerate((True, False, True, True, True, True)):
            tdSql.checkData(0, idx, expected)
        sub = "(select v from rhs where bucket = 4)"
        tdSql.query(f"select v in {sub}, v = all {sub}, v in {sub} and v = all {sub} "
                    "from probes where v = 2", queryTimes=1)
        for idx, expected in enumerate((True, False, False)):
            tdSql.checkData(0, idx, expected)

    def do_where_contexts(self):
        left_keys = (None, 0, 1, 2)
        for bucket, values in enumerate(self.distributions):
            for op, compare, universal in (("in", operator.eq, False), ("not in", operator.ne, True),
                                            ("= all", operator.eq, True), ("!= any", operator.ne, False)):
                pred = f"(v {op} (select v from rhs where bucket = {bucket}))"
                # The scalar operands of IS NULL and equality use the SQL grammar's value-expression form.
                scalar = f"cast({pred} as bool)"
                truth = [self.quantified(left, values, compare, universal) for left in left_keys]
                for clause, accept in (
                        (pred, lambda x, _: x is True),
                        (pred + " and t > 0", lambda x, t: x is True and t > 0),
                        (pred + " or t = 0", lambda x, t: x is True or t == 0),
                        ("not " + pred, lambda x, _: x is False),
                        (scalar + " is null", lambda x, _: x is None),
                        (scalar + " is not null", lambda x, _: x is not None),
                        (scalar + " = false", lambda x, _: x is False),
                        (f"case when {pred} then false else true end", lambda x, _: x is not True),
                        (f"coalesce({scalar}, true)", lambda x, _: x is not False)):
                    tdSql.query(f"select t, {pred} from probes where {clause} order by ts", queryTimes=1)
                    expected = [(t, x) for t, x in enumerate(truth) if accept(x, t)]
                    tdSql.checkRows(len(expected))
                    for row, (t, x) in enumerate(expected):
                        tdSql.checkData(row, 0, t)
                        tdSql.checkData(row, 1, x)

    def do_limits(self):
        for inner, expected in (
            ("select v from rhs order by v limit 0", False),
            ("select count(*) from rhs where bucket = 0", True),
            ("select distinct v from rhs where bucket = 2 limit 1 offset 1", False),
            ("select v from rhs where bucket = 2 order by v limit 1 offset 1", True),
        ):
            tdSql.query(f"select exists ({inner}) from probes where v = 1", queryTimes=1)
            tdSql.checkRows(1)
            tdSql.checkData(0, 0, expected)
        tdSql.query("select v in (select v from rhs where bucket = 4 order by v desc limit 1) "
                    "from probes where v = 2", queryTimes=1)
        tdSql.checkData(0, 0, True)

    def do_order_sensitive_membership(self):
        tdSql.execute("create table fuzzy(ts timestamp, f float, d double, s varchar(16))")
        tdSql.execute("insert into fuzzy values(1795000000000, 0, 0, '0') "
                      "(1795000000001, 0.0000004, 0.0000000000000008, '0.0000004') "
                      "(1795000000002, 0, 0, '0')")
        for lhs, rhs in (("cast(-0.0000004 as float)", "f"),
                         ("cast(-0.0000004 as float)", "s"),
                         ("cast(-0.0000000000000008 as double)", "d")):
            for suffix in ("order by ts limit 3", "where ts <= 1795000000001 order by ts desc"):
                subquery = f"(select {rhs} from fuzzy {suffix})"
                tdSql.query(f"select {lhs} in {subquery}, {lhs} not in {subquery}, "
                            f"{lhs} = all {subquery}, {lhs} != any {subquery} from probes limit 1",
                            queryTimes=1)
                tdSql.checkRows(1)
                for i, expected in enumerate((True, False, True, False)):
                    tdSql.checkData(0, i, expected)

    def do_distributed_producer(self):
        tdSql.execute("create stable distributed_rhs(ts timestamp, v int, u bigint unsigned) tags(t int)")
        for i in range(16):
            tdSql.execute(f"create table part{i} using distributed_rhs tags({i})")
        tdSql.query("select table_name, vgroup_id from information_schema.ins_tables "
                    "where db_name = 'subquery_preprocess' and stable_name = 'distributed_rhs'")
        by_vgroup = {vg: table for table, vg in tdSql.queryResult}
        assert len(by_vgroup) >= 2, by_vgroup
        first, second = list(by_vgroup.values())[:2]

        # The later vgroup supplies the second distinct key and the only in-range unsigned key.
        start = 1795000000000
        for part, (table, value, wide) in enumerate(((first, 0, 1000), (second, 2, 1))):
            for offset in range(0, 8192, 1024):
                rows = " ".join(f"({start + part * 8192 + offset + i},{value},{wide})" for i in range(1024))
                tdSql.execute(f"insert into {table} values {rows}")
        tdSql.execute(f"insert into {second} values({start + 16384}, null, null)")

        sub = "(select v from distributed_rhs order by ts limit 16385)"
        tdSql.query(f"select v in {sub}, v not in {sub}, v = all {sub}, v != any {sub} "
                    "from probes order by ts", queryTimes=1)
        tdSql.checkRows(4)
        for i, row in enumerate(((None, None, None, None), (True, False, False, True),
                                 (None, None, False, True), (True, False, False, True))):
            for j, expected in enumerate(row):
                tdSql.checkData(i, j, expected)

        tdSql.query("select cast(v as tinyint) in (select u from distributed_rhs order by ts limit 16384) "
                    "from probes where v = 1", queryTimes=1)
        tdSql.checkRows(1)
        tdSql.checkData(0, 0, True)

        for predicate, count in (
                ("v in (select v from distributed_rhs)", 2),
                ("v not in (select v from distributed_rhs)", 0),
                ("v = all (select v from distributed_rhs)", 0),
                ("exists (select v from distributed_rhs)", 4)):
            tdSql.query(f"select /*+ SPLIT_SCAN() */ count(*) from probes where {predicate}", queryTimes=1)
            tdSql.checkData(0, 0, count)

        barrier = Barrier(3)
        def run_independent_root(predicate):
            conn = taos.connect(host=self.host, port=self.port, config=self.cfg_path, database="subquery_preprocess")
            try:
                cursor = conn.cursor()
                try:
                    barrier.wait(timeout=30)
                    cursor.execute(f"select /*+ SPLIT_SCAN() */ count(*) from probes where {predicate}")
                    return cursor.fetchall()[0][0]
                finally:
                    cursor.close()
            finally:
                conn.close()

        with ThreadPoolExecutor(max_workers=3) as pool:
            roots = [pool.submit(run_independent_root, predicate) for predicate in
                     ("v in (select v from distributed_rhs)", "v = all (select v from distributed_rhs)",
                      "v not in (select v from distributed_rhs)")]
            assert [root.result(timeout=60) for root in roots] == [2, 0, 0]

    def do_late_integer_boundaries(self):
        for name in ("domain_lhs", "domain_rhs"):
            tdSql.execute(f"create table {name}(ts timestamp, ti tinyint, u tinyint unsigned)")
        tdSql.execute("insert into domain_lhs values(1795000000000,-128,255)")
        for start in range(0, 8192, 512):
            rows = "".join(f"({1795000000000 + i},{i % 255 - 127},{i % 255})"
                           for i in range(start, start + 512))
            tdSql.execute("insert into domain_rhs values " + rows)
        for final_count in (0, 1):
            if final_count:
                tdSql.execute("insert into domain_rhs values(1795000008192,-128,255)(1795000008193,NULL,NULL)")
            for column in ("ti", "u"):
                for operator, expected in (("in", final_count), ("not in", 1 - final_count)):
                    tdSql.query(f"select count(*) from domain_lhs where {column} {operator} "
                                f"(select {column} from domain_rhs)", queryTimes=1)
                    tdSql.checkData(0, 0, expected)

    def do_finite_truth_matrix(self):
        tdSql.execute("create table finite_probe(ts timestamp, b bool, ti tinyint, u tinyint unsigned, n int)")
        tdSql.execute("create table finite_keys(ts timestamp, b bool, ti tinyint, u tinyint unsigned, grp int)")
        keys = [None, 0, 1, 127, 255]

        def literal(code):
            if code is None:
                return "NULL,NULL,NULL"
            return f"{code % 2},{code - 128},{code}"

        tdSql.execute("insert into finite_probe values " + "".join(
            f"({1795000000000 + pos},{literal(key)},{'NULL' if key is None else key})"
            for pos, key in enumerate(keys)))
        distributions = ([], [None], [None] + list(range(256)), list(range(128)) + [None] + list(range(128, 256)),
                         list(range(256)) + [None], list(range(255)), [0, 0, None])
        for grp, values in enumerate(distributions):
            if values:
                tdSql.execute("insert into finite_keys values " + "".join(
                    f"({1795000010000 + 1000 * grp + pos},{literal(key)},{grp})" for pos, key in enumerate(values)))
            for left_col, right_col, lhs, rhs in (
                    ("b", "b", lambda v: v % 2, lambda v: v % 2),
                    ("ti", "ti", lambda v: v - 128, lambda v: v - 128),
                    ("u", "u", lambda v: v, lambda v: v),
                    ("n", "b", lambda v: v, lambda v: v % 2),
                    ("n", "ti", lambda v: v, lambda v: v - 128)):
                array = [None if v is None else rhs(v) for v in values]
                sub = f"(select {right_col} from finite_keys where grp = {grp})"
                for op, comparison, universal in (("in", operator.eq, False), ("not in", operator.ne, True)):
                    pred = f"{left_col} {op} {sub}"
                    truth = [self.quantified(None if key is None else lhs(key), array, comparison, universal)
                             for key in keys]
                    tdSql.query(f"select {pred} from finite_probe order by ts", queryTimes=1)
                    tdSql.checkRows(len(truth))
                    for pos, expected in enumerate(truth):
                        tdSql.checkData(pos, 0, expected)
                    tdSql.query(f"select count(*) from finite_probe where {pred}", queryTimes=1)
                    tdSql.checkData(0, 0, sum(value is True for value in truth))

    def do_positive_where(self):
        tdSql.execute("create table null_rhs(ts timestamp, v int)")
        for start in range(0, 8192, 512):
            rows = "".join(f"({1795000000000 + i},{i})" for i in range(start, start + 512))
            tdSql.execute("insert into null_rhs values " + rows)
        tdSql.execute("insert into null_rhs values(1795000008192,NULL)")
        for predicate, expected in (
                ("ti not in (select v from null_rhs)", 0),
                ("u in (select v from null_rhs)", 1),
                ("ti = all (select v from null_rhs)", 0),
                ("ti != any (select v from null_rhs)", 1),
                ("not (u not in (select v from null_rhs))", 1),
                ("u in (select distinct v from null_rhs)", 1),
                ("u in (select v from null_rhs group by v)", 1),
                ("exists (select v from null_rhs union select v from null_rhs)", 1)):
            tdSql.query(f"select count(*) from domain_lhs where {predicate}", queryTimes=1)
            tdSql.checkData(0, 0, expected)

    def test_subquery_preprocess(self):
        """Subquery preprocessing preserves quantified comparisons and existence

        Check NULL, empty, duplicate and distinct keys across vgroups, including shared and converted operands.

        Catalog:
            - Query

        Since: v3.4.3.0

        Labels: common,ci

        Jira: None

        History:
            - 2026-11-19 Joey Sima Added subquery preprocessing coverage.
            - 2026-11-20 Joey Sima Covered input order for floating-point membership comparisons.
            - 2026-11-20 Joey Sima Covered cross-vgroup producers and integer conversion across result blocks.
        """
        self.prepare()
        try:
            self.do_matrix()
            self.do_where_contexts()
            self.do_types_and_sharing()
            self.do_limits()
            self.do_order_sensitive_membership()
            self.do_distributed_producer()
            self.do_late_integer_boundaries()
            self.do_finite_truth_matrix()
            self.do_positive_where()
            tdSql.execute("create table geom_probe(ts timestamp, g geometry(50))")
            tdSql.execute("insert into geom_probe values(1795000000000, 'POINT(1 1)')")
            tdSql.execute("create table text_keys(ts timestamp, s varchar(8))")
            tdSql.execute("insert into text_keys values(1795000000000, 'a')(1795000000001, NULL)")
            for op in ("= all", "!= all"):
                tdSql.error(f"select ts from geom_probe where g {op} (select s from text_keys)", expectedErrno=0x3250)
        finally:
            tdSql.execute("drop database subquery_preprocess")

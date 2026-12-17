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
"""
System table prefilter equivalence tests.

The executor now pre-filters system table rows before reading the parent super
table / resolving refs. The block-level filter stays the final authority, so a
pre-filtered query must return exactly the same rows as an equivalent query the
extractor cannot recognize (which is evaluated by the block filter alone).
"""

import os
import re
import time

import pytest

from new_test_framework.utils import tdDnodes, tdLog, tdSql
from new_test_framework.utils.log_reader import LogReader


class TestSysTablePrefilter:

    def _rows(self, sql):
        tdSql.query(sql)
        return [tuple(row) for row in tdSql.queryResult]

    def _assert_same(self, fast_sql, slow_sql):
        fast = self._rows(fast_sql)
        slow = self._rows(slow_sql)
        assert sorted(fast) == sorted(slow), f"{fast_sql}\n{fast}\n!=\n{slow_sql}\n{slow}"

    def test_systable_prefilter(self):
        """ Fun: system table prefilter must not change results

        Compare extractor-recognized predicates with equivalent predicates the
        extractor rejects (scalarMode), and check LIMIT 0 and constant
        projection paths.

        Since: v3.4.4.0

        Labels: common,ci,integration,functional

        Jira: None

        History:
            - 2026-12-08 Yihao Deng add system table prefilter equivalence cases
        """
        db = "pf_db"
        tdSql.execute(f"drop database if exists {db}")
        tdSql.execute(f"create database {db} vgroups 1")
        tdSql.execute(f"use {db}")
        tdSql.execute("create table s1 (ts timestamp, c1 int, c2 varchar(16)) tags (t1 int, t2 varchar(16))")
        for i in range(5):
            tdSql.execute(f"create table ct{i} using s1 tags ({i}, 'tag{i}')")
        tdSql.execute("create table ntb1 (ts timestamp, v int)")
        tdSql.execute("create table ntb2 (ts timestamp, v int)")

        # entry-level table_name prefilter vs the block filter alone
        self._assert_same(
            f"select table_name, db_name from information_schema.ins_tables "
            f"where db_name='{db}' and table_name='ct1' order by table_name",
            f"select table_name, db_name from information_schema.ins_tables "
            f"where db_name='{db}' and concat(table_name,'')='ct1' order by table_name")

        # stable_name prefilter (suid set) vs block filter alone
        self._assert_same(
            f"select table_name from information_schema.ins_tables "
            f"where db_name='{db}' and stable_name='s1' order by table_name",
            f"select table_name from information_schema.ins_tables "
            f"where db_name='{db}' and concat(stable_name,'')='s1' order by table_name")

        # tag_name IN (extracted) vs scalarMode form
        self._assert_same(
            f"select table_name, tag_name from information_schema.ins_tags "
            f"where db_name='{db}' and table_name='ct1' and tag_name in ('t1','t2') order by tag_name",
            f"select table_name, tag_name from information_schema.ins_tags "
            f"where db_name='{db}' and table_name='ct1' and concat(tag_name,'') in ('t1','t2') order by tag_name")

        # NOT IN / NOT LIKE / != force scalarMode: still must match the baseline
        self._assert_same(
            f"select table_name from information_schema.ins_tables where db_name='{db}' and table_name != 'ct1' "
            f"order by table_name",
            f"select table_name from information_schema.ins_tables where db_name='{db}' "
            f"and concat(table_name,'') != 'ct1' order by table_name")

        # 11-value IN exceeds the extractor limit and goes scalar; compare with the literal form
        names = "','".join([f"ct{i}" for i in range(5)] + [f"none{i}" for i in range(6)])
        self._assert_same(
            f"select table_name from information_schema.ins_tables where db_name='{db}' "
            f"and table_name in ('{names}') order by table_name",
            f"select table_name from information_schema.ins_tables where db_name='{db}' "
            f"and concat(table_name,'') in ('{names}') order by table_name")

        # constant projection shortcut (db_name only, no parent table read)
        rows = self._rows(f"select db_name from information_schema.ins_tables where db_name='{db}' order by db_name")
        assert len(rows) == 7, rows  # 5 children + 2 normal tables

        # LIMIT 0 is legal and must produce no rows
        assert self._rows(
            f"select table_name from information_schema.ins_tables where db_name='{db}' limit 0") == []

        # Virtual tables write ttl as NULL; any filter must not drop their rows.
        tdSql.execute("drop database if exists pf_vsrc")
        tdSql.execute("drop database if exists pf_vt")
        tdSql.execute("create database pf_vsrc vgroups 1")
        tdSql.execute("use pf_vsrc")
        tdSql.execute("create table src (ts timestamp, v int)")
        tdSql.execute("create database pf_vt vgroups 1")
        tdSql.execute("use pf_vt")
        tdSql.execute("create stable vst (ts timestamp, v int) tags (g int) virtual 1")
        tdSql.execute("create vtable vc (v from pf_vsrc.src.v) using vst tags (1)")
        assert self._rows(
            "select table_name, stable_name from information_schema.ins_tables where db_name='pf_vt'") == [
                ("vc", "vst")]
        assert self._rows(
            "select table_name, stable_name from information_schema.ins_tables "
            "where db_name='pf_vt' and stable_name='vst'") == [("vc", "vst")]
        tdSql.execute("drop database if exists pf_vt")
        tdSql.execute("drop database if exists pf_vsrc")

        tdSql.execute(f"drop database if exists {db}")

    def test_systable_prefilter_matrix(self):
        """ Fun: prefilter equivalence matrix across the system tables

        Each extractor-recognized predicate is compared with an equivalent
        predicate the extractor rejects (scalarMode) on the same binary. Covers
        EQ / NE / IN / NOT IN / LIKE / NOT LIKE / numeric ranges on
        ins_tables, ins_tags, ins_columns and ins_virtual_tables_referencing,
        plus missing names, long names, special characters, case folding and
        NULL stable_name rows.

        Since: v3.4.4.0

        Labels: common,ci,integration,functional

        Jira: None

        History:
            - 2026-12-09 Yihao Deng add the full prefilter equivalence matrix
        """
        db = "pf_eq"
        tdSql.execute(f"drop database if exists {db}")
        tdSql.execute(f"create database {db} vgroups 1")
        tdSql.execute(f"use {db}")
        tdSql.execute("create stable s1 (ts timestamp, c1 int, c2 varchar(16)) tags (t1 int, t2 varchar(16))")
        for i in range(5):
            tdSql.execute(f"create table ct{i} using s1 tags ({i}, 'tag{i}')")
        long_name = "a" * 180
        tdSql.execute(f"create table {long_name} using s1 tags (9, 'long')")
        tdSql.execute("create table `sp-1` using s1 tags (10, 'sp')")
        tdSql.execute("create table MixCase1 using s1 tags (11, 'mix')")
        tdSql.execute("create table ntb1 (ts timestamp, v int)")
        tdSql.execute("create table ntb2 (ts timestamp, v int)")

        tables = "information_schema.ins_tables"
        tags = "information_schema.ins_tags"
        cols = "information_schema.ins_columns"

        # ins_tables.table_name EQ: existing, missing, long, special and
        # case-folded names all take the point-lookup path.
        for literal in ["ct1", "no_such_table", long_name, "sp-1", "MIXCASE1", "mixcase1"]:
            self._assert_same(
                f"select table_name, stable_name from {tables} "
                f"where db_name='{db}' and table_name='{literal}' order by table_name",
                f"select table_name, stable_name from {tables} "
                f"where db_name='{db}' and concat(table_name,'')='{literal}' order by table_name")

        # IN, NOT IN, LIKE and NOT LIKE on table_name
        self._assert_same(
            f"select table_name from {tables} where db_name='{db}' "
            f"and table_name in ('ct1','ct3','nope') order by table_name",
            f"select table_name from {tables} where db_name='{db}' "
            f"and concat(table_name,'') in ('ct1','ct3','nope') order by table_name")
        self._assert_same(
            f"select table_name from {tables} where db_name='{db}' "
            f"and table_name not in ('ct1','ct2') order by table_name",
            f"select table_name from {tables} where db_name='{db}' "
            f"and concat(table_name,'') not in ('ct1','ct2') order by table_name")
        self._assert_same(
            f"select table_name from {tables} where db_name='{db}' and table_name like 'ct%' order by table_name",
            f"select table_name from {tables} where db_name='{db}' and concat(table_name,'') like 'ct%' "
            f"order by table_name")
        self._assert_same(
            f"select table_name from {tables} where db_name='{db}' and table_name not like 'ct%' order by table_name",
            f"select table_name from {tables} where db_name='{db}' and concat(table_name,'') not like 'ct%' "
            f"order by table_name")

        # stable_name EQ (children only) and NULL stable_name (normal tables)
        self._assert_same(
            f"select table_name from {tables} where db_name='{db}' and stable_name='s1' order by table_name",
            f"select table_name from {tables} where db_name='{db}' and concat(stable_name,'')='s1' "
            f"order by table_name")
        rows = self._rows(f"select table_name from {tables} where db_name='{db}' and stable_name is null "
                          f"order by table_name")
        assert rows == [("ntb1",), ("ntb2",)], rows

        # ins_tags: table_name, tag_name, tag_type and tag_value predicates
        self._assert_same(
            f"select tag_name, tag_value from {tags} where db_name='{db}' and table_name='ct1' order by tag_name",
            f"select tag_name, tag_value from {tags} where db_name='{db}' and concat(table_name,'')='ct1' "
            f"order by tag_name")
        self._assert_same(
            f"select table_name from {tags} where db_name='{db}' and tag_name in ('t1','t2') order by table_name",
            f"select table_name from {tags} where db_name='{db}' and concat(tag_name,'') in ('t1','t2') "
            f"order by table_name")
        self._assert_same(
            f"select table_name from {tags} where db_name='{db}' and tag_type like 'INT%' order by table_name",
            f"select table_name from {tags} where db_name='{db}' and concat(tag_type,'') like 'INT%' "
            f"order by table_name")
        self._assert_same(
            f"select table_name from {tags} where db_name='{db}' and tag_value like 'tag%' order by table_name",
            f"select table_name from {tags} where db_name='{db}' and concat(tag_value,'') like 'tag%' "
            f"order by table_name")

        # ins_columns: numeric EQ / range (widening literal included) and type LIKE
        self._assert_same(
            f"select table_name, col_name from {cols} where db_name='{db}' and col_length = 4 "
            f"order by table_name, col_id",
            f"select table_name, col_name from {cols} where db_name='{db}' and abs(col_length) = 4 "
            f"order by table_name, col_id")
        self._assert_same(
            f"select table_name, col_name from {cols} where db_name='{db}' and col_length >= 4 "
            f"and col_length <= 4 order by table_name, col_id",
            f"select table_name, col_name from {cols} where db_name='{db}' and abs(col_length) >= 4 "
            f"and abs(col_length) <= 4 order by table_name, col_id")
        self._assert_same(
            f"select count(*) from {cols} where db_name='{db}' and col_length = 4.0",
            f"select count(*) from {cols} where db_name='{db}' and abs(col_length) = 4.0")
        self._assert_same(
            f"select table_name, col_name from {cols} where db_name='{db}' and col_type like 'INT%' "
            f"order by table_name, col_id",
            f"select table_name, col_name from {cols} where db_name='{db}' and concat(col_type,'') like 'INT%' "
            f"order by table_name, col_id")

        # NOT(equals) forces scalarMode: must match the extractor-free form
        self._assert_same(
            f"select table_name from {tables} where db_name='{db}' and not (table_name='ct1') order by table_name",
            f"select table_name from {tables} where db_name='{db}' and not (concat(table_name,'')='ct1') "
            f"order by table_name")

        # whole-table schema skip: a column only one table has must not drop that
        # table, and names/types no table has must match the extractor-free form.
        tdSql.execute("create table ntb3 (ts timestamp, only_here int)")
        self._assert_same(
            f"select table_name, col_name from {cols} where db_name='{db}' and col_name='only_here' "
            f"order by table_name",
            f"select table_name, col_name from {cols} where db_name='{db}' and concat(col_name,'')='only_here' "
            f"order by table_name")
        rows = self._rows(f"select table_name, col_name from {cols} where db_name='{db}' and col_name='only_here'")
        assert rows == [("ntb3", "only_here")], rows
        self._assert_same(
            f"select table_name, col_name from {cols} where db_name='{db}' and col_name='no_such_col'",
            f"select table_name, col_name from {cols} where db_name='{db}' and concat(col_name,'')='no_such_col'")
        self._assert_same(
            f"select table_name, col_name from {cols} where db_name='{db}' and col_type='INT' "
            f"order by table_name, col_id",
            f"select table_name, col_name from {cols} where db_name='{db}' and concat(col_type,'')='INT' "
            f"order by table_name, col_id")
        self._assert_same(
            f"select table_name, col_name from {cols} where db_name='{db}' and col_type='BIGINT'",
            f"select table_name, col_name from {cols} where db_name='{db}' and concat(col_type,'')='BIGINT'")
        self._assert_same(
            f"select table_name, tag_name from {tags} where db_name='{db}' and tag_name='no_such_tag'",
            f"select table_name, tag_name from {tags} where db_name='{db}' and concat(tag_name,'')='no_such_tag'")
        self._assert_same(
            f"select table_name, tag_name from {tags} where db_name='{db}' and tag_type='INT' "
            f"order by table_name, tag_name",
            f"select table_name, tag_name from {tags} where db_name='{db}' and concat(tag_type,'')='INT' "
            f"order by table_name, tag_name")
        self._assert_same(
            f"select table_name, tag_name from {tags} where db_name='{db}' and tag_type='BIGINT'",
            f"select table_name, tag_name from {tags} where db_name='{db}' and concat(tag_type,'')='BIGINT'")

        # ins_virtual_tables_referencing
        tdSql.execute("drop database if exists pf_eq_src")
        tdSql.execute("drop database if exists pf_eq_vt")
        tdSql.execute("create database pf_eq_src vgroups 1")
        tdSql.execute("use pf_eq_src")
        tdSql.execute("create table src (ts timestamp, v int)")
        tdSql.execute("create database pf_eq_vt vgroups 1")
        tdSql.execute("use pf_eq_vt")
        tdSql.execute("create stable vst (ts timestamp, v int) tags (g int) virtual 1")
        tdSql.execute("create vtable vc (own_c int, v from pf_eq_src.src.v) using vst tags (1)")
        refs = "information_schema.ins_virtual_tables_referencing"
        self._assert_same(
            f"select virtual_table_name, src_table_name from {refs} where virtual_table_name='vc'",
            f"select virtual_table_name, src_table_name from {refs} where concat(virtual_table_name,'')='vc'")
        self._assert_same(
            f"select virtual_table_name, src_table_name from {refs} where virtual_stable_name='vst'",
            f"select virtual_table_name, src_table_name from {refs} where concat(virtual_stable_name,'')='vst'")
        self._assert_same(
            f"select virtual_table_name, src_table_name from {refs} where virtual_table_name like 'v%'",
            f"select virtual_table_name, src_table_name from {refs} where concat(virtual_table_name,'') like 'v%'")
        self._assert_same(
            f"select virtual_table_name, src_table_name from {refs} where src_table_name='src'",
            f"select virtual_table_name, src_table_name from {refs} where concat(src_table_name,'')='src'")

        # a virtual child's own column is absent from the parent schema: the
        # whole-table skip must still keep the child and emit that column.
        self._assert_same(
            f"select table_name, col_name from {cols} where db_name='pf_eq_vt' and col_name='own_c'",
            f"select table_name, col_name from {cols} where db_name='pf_eq_vt' "
            f"and concat(col_name,'')='own_c'")
        rows = self._rows(f"select table_name, col_name from {cols} where db_name='pf_eq_vt' "
                          f"and col_name='own_c'")
        assert rows == [("vc", "own_c")], rows

        # A tag bound to a source column (tag ref): an IN list containing it must
        # still be served by point lookups and resolve the same tag values as the
        # full scan the old code fell back to.
        tdSql.execute("use pf_eq_src")
        tdSql.execute("create stable ssrc (ts timestamp, v int) tags (loc varchar(32))")
        tdSql.execute("create table s0 using ssrc tags ('sloc')")
        tdSql.execute("use pf_eq_vt")
        tdSql.execute("create stable vst2 (ts timestamp, v int) tags (t varchar(32), g int) virtual 1")
        tdSql.execute("create vtable vref (v from pf_eq_src.s0.v) using vst2 tags (t from pf_eq_src.s0.loc, 1)")
        self._assert_same(
            f"select table_name, tag_name, tag_value from {tags} where db_name='pf_eq_vt' "
            f"and table_name in ('vref','vc','vn') order by table_name, tag_name",
            f"select table_name, tag_name, tag_value from {tags} where db_name='pf_eq_vt' "
            f"and concat(table_name,'') in ('vref','vc','vn') order by table_name, tag_name")
        rows = self._rows(f"select table_name, tag_name, tag_value from {tags} where db_name='pf_eq_vt' "
                          f"and table_name='vref' and tag_name='t'")
        assert rows == [("vref", "t", "sloc")], rows

        tdSql.execute("drop database if exists pf_eq_vt")
        tdSql.execute("drop database if exists pf_eq_src")
        tdSql.execute(f"drop database if exists {db}")

    def test_systable_prefilter_paging(self):
        """ Fun: prefiltered scans stay correct across operator pages

        A wide stable with enough children to span several scan pages is
        queried with and without an entry prefilter; the results must be
        identical and every child must be reported exactly once.

        Since: v3.4.4.0

        Labels: common,ci,integration,functional

        Jira: None

        History:
            - 2026-12-09 Yihao Deng add the multi-page prefilter case
        """
        db = "pf_eq_pg"
        tdSql.execute(f"drop database if exists {db}")
        tdSql.execute(f"create database {db} vgroups 1")
        tdSql.execute(f"use {db}")
        columns = ", ".join([f"c{i} int" for i in range(128)])
        tdSql.execute(f"create stable wide (ts timestamp, {columns}) tags (g int)")
        children = 40
        for i in range(children):
            tdSql.execute(f"create table pg{i} using wide tags ({i})")
        cols = "information_schema.ins_columns"
        # 129 columns per table (the stable included), enough rows to cross
        # the operator page size
        tables = children + 1
        rows = self._rows(f"select table_name from {cols} where db_name='{db}'")
        assert len(rows) == tables * 129, (len(rows), tables * 129)
        assert set(r[0] for r in rows) == {f"pg{i}" for i in range(children)} | {"wide"}
        rows = self._rows(f"select table_name from {cols} where db_name='{db}' and col_name='c10'")
        assert len(rows) == tables, len(rows)
        # > SYS_TABLE_NAME_POINT_LOOKUP_MAX names: the list is served in several
        # point-lookup batches, including names that do not exist.
        names = ",".join([f"'pg{i}'" for i in range(children)] + [f"'nx{i}'" for i in range(80)])
        rows = self._rows(f"select table_name from {cols} where db_name='{db}' and table_name in ({names})")
        assert len(rows) == children * 129, len(rows)
        # Long list with duplicates: deduped before the point lookups.
        dups = ",".join(f"'pg{i % children}'" for i in range(300))
        rows = self._rows(f"select table_name from {cols} where db_name='{db}' and table_name in ({dups})")
        assert len(rows) == children * 129, len(rows)
        self._assert_same(
            f"select table_name, col_name from {cols} where db_name='{db}' and table_name='pg7' order by col_id",
            f"select table_name, col_name from {cols} where db_name='{db}' and concat(table_name,'')='pg7' "
            f"order by col_id")
        tdSql.execute(f"drop database if exists {db}")

    def test_systable_scan_stats(self):
        """ Fun: scan statistics report entries, super table fetches and rows

        With executor debug logging enabled, one completed local scan emits a
        fixed statistics line. Assert that a full ins_tags scan of one stable
        fetches the parent once and builds one row per tag, that the tag_name
        prefilter lowers the built row count, and that ins_columns reads each
        parent at most once (zero when the cursor reports the super table
        before its children and seeds the summary cache).

        Since: v3.4.4.0

        Labels: common,ci,integration,functional

        Jira: None

        History:
            - 2026-12-09 Yihao Deng add the scan statistics assertions
        """
        tdSql.execute('alter all dnodes "debugflag 135"')
        time.sleep(1)

        db = "pf_stat"
        tdSql.execute(f"drop database if exists {db}")
        tdSql.execute(f"create database {db} vgroups 1")
        tdSql.execute(f"use {db}")
        tdSql.execute("create stable st (ts timestamp, c1 int, c2 varchar(16)) tags (t1 int, t2 varchar(16))")
        for i in range(5):
            tdSql.execute(f"create table sc{i} using st tags ({i}, 'a{i}')")

        log_pattern = os.path.join(tdDnodes.getDnodeDir(1), "log", "taosdlog.[0-9]*")

        def wait_stats(reader, pattern, timeout=15):
            buf = ""
            deadline = time.time() + timeout
            while time.time() < deadline:
                buf += reader.read()
                match = re.search(pattern, buf)
                if match:
                    return match
                time.sleep(0.2)
            return None

        reader = LogReader([log_pattern])
        tdSql.query(f"select table_name, tag_name, tag_value from information_schema.ins_tags "
                    f"where db_name='{db}'")
        assert len(tdSql.queryResult) == 10
        assert wait_stats(reader, r"table:ins_tags entries:5 stbFetch:1 rows:10"), \
            "full ins_tags scan stats not found"

        reader = LogReader([log_pattern])
        tdSql.query(f"select table_name, tag_name, tag_value from information_schema.ins_tags "
                    f"where db_name='{db}' and tag_name='t1'")
        assert len(tdSql.queryResult) == 5
        assert wait_stats(reader, r"table:ins_tags entries:5 stbFetch:1 rows:5"), \
            "filtered ins_tags scan stats not found"

        reader = LogReader([log_pattern])
        tdSql.query(f"select table_name, col_name from information_schema.ins_columns where db_name='{db}'")
        names = set(r[0] for r in tdSql.queryResult)
        assert {f"sc{i}" for i in range(5)} <= names, names
        assert wait_stats(reader, r"table:ins_columns entries:6 stbFetch:[01]"), "ins_columns scan stats not found"

        # A column no table defines lets the cursor veto every child before its
        # table.db record is read: only the super table entry is visited.
        reader = LogReader([log_pattern])
        tdSql.query(f"select table_name, col_name from information_schema.ins_columns "
                    f"where db_name='{db}' and col_name='no_such_col'")
        assert len(tdSql.queryResult) == 0
        assert wait_stats(reader, r"table:ins_columns entries:1 "), "pre-lookup child skip not applied"

        tdSql.execute(f"drop database if exists {db}")

    def test_systable_fixed_dist_scalar_mode(self):
        """ Fun: ins_table_fixed_distributed routing must survive scalarMode

        The handler needs table_name from the WHERE clause to pick a table. When
        any predicate forces scalarMode the extracted-condition form is empty, so
        it must fall back to the syntax tree instead of returning no rows.

        Since: v3.4.4.0

        Labels: common,ci,integration,functional

        Jira: None

        History:
            - 2026-12-10 Yihao Deng add fixed_dist scalarMode routing regression case
        """
        db = "pf_fd"
        tdSql.execute(f"drop database if exists {db}")
        tdSql.execute(f"create database {db} vgroups 1")
        tdSql.execute(f"use {db}")
        tdSql.execute("create table ft (ts timestamp, v int)")

        plain_sql = ("select * from information_schema.ins_table_fixed_distributed "
                     f"where db_name='{db}' and table_name='ft'")
        # NOT IN forces scalarMode, which disables predicate extraction entirely.
        scalar_sql = ("select * from information_schema.ins_table_fixed_distributed "
                      f"where db_name='{db}' and table_name='ft' and vgroup_id not in (-1)")

        plain = self._rows(plain_sql)
        scalar = self._rows(scalar_sql)
        assert len(plain) == 1, plain
        assert len(scalar) == 1, "scalarMode predicate dropped the fixed_dist row"
        assert plain == scalar, f"{plain} != {scalar}"

        tdSql.execute(f"drop database if exists {db}")

    def test_systable_last_cache_identity_columns(self):
        """ Fun: ins_last_cache_stats identity columns survive column pruning

        When only dnode_id/vgroup_id/db_name are projected the executor skips the
        RocksDB property reads, but the identity read (which also decides whether
        the vnode has a last cache at all) must still run. Skipping it used to
        return dnode_id=0 for a narrow projection while the same rows through
        select * carried the real dnode id.

        Since: v3.4.4.0

        Labels: common,ci,integration,functional

        Jira: None

        History:
            - 2026-12-14 Yihao Deng add identity-only projection regression case
        """
        db = "pf_lc"
        tdSql.execute(f"drop database if exists {db}")
        tdSql.execute(f"create database {db} vgroups 1")
        tdSql.execute(f"use {db}")
        tdSql.execute("create table lc1 (ts timestamp, v int)")
        tdSql.execute("insert into lc1 values (now, 1)")

        wide = self._rows("select * from information_schema.ins_last_cache_stats")
        if not wide:
            pytest.skip("this build has no RocksDB last cache")
        wide_ids = sorted((row[0], row[1], row[2]) for row in wide)
        narrow = sorted(self._rows(
            "select dnode_id, vgroup_id, db_name from information_schema.ins_last_cache_stats"))
        assert narrow == wide_ids, f"narrow {narrow} != wide {wide_ids}"
        assert all(row[0] > 0 for row in narrow), f"dnode_id degraded under a narrow projection: {narrow}"

        tdSql.execute(f"drop database if exists {db}")

    def test_systable_ins_databases_paging(self):
        """ Fun: ins_databases point lookup and multi-page listing

        A SHOW page holds 100 rows. With more user databases than that, a full
        listing must report every database exactly once across pages, and an
        equality pushdown (point lookup) must return only the matching row on
        both the first and later pages.

        Since: v3.4.4.0

        Labels: common,ci,integration,functional

        Jira: None

        History:
            - 2026-12-14 Yihao Deng add cross-page ins_databases regression case
        """
        prefix = "pf_pg_"
        n = 101
        for i in range(n):
            tdSql.execute(f"drop database if exists {prefix}{i}")
        # Small vnode buffers keep 101 vgroups cheap enough for a small dnode.
        for i in range(n):
            tdSql.execute(f"create database {prefix}{i} vgroups 1 buffer 4 pages 64")

        rows = self._rows(f"select name from information_schema.ins_databases where name like '{prefix}%'")
        assert len(rows) == n, f"expected {n} databases, got {len(rows)}"
        assert len({row[0] for row in rows}) == n, "a database is listed more than once"

        rows = self._rows(f"select name from information_schema.ins_databases where name='{prefix}{n - 1}'")
        assert rows == [(f"{prefix}{n - 1}",)], rows
        rows = self._rows(f"select name from information_schema.ins_databases where name='{prefix}missing'")
        assert rows == [], rows

        for i in range(n):
            tdSql.execute(f"drop database if exists {prefix}{i}")

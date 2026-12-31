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

import time

from new_test_framework.utils import tdLog, tdSql, tdStream, sc, clusterComCheck


class TestAggGroupConcat:

    def setup_class(cls):
        tdLog.debug(f"start to execute {__file__}")

    def setup_method(self):
        # These methods used to run in their own taosd process, so every one of
        # them started from an empty server. They now share a single deployment,
        # therefore drop every user database first to keep that isolation
        # (several cases assert on information_schema.ins_databases).
        tdSql.query(
            "select name from information_schema.ins_databases "
            "where name not in ('information_schema', 'performance_schema')"
        )
        for i in range(tdSql.queryRows):
            tdSql.execute(f"drop database if exists `{tdSql.getData(i, 0)}`")


    def test_func_agg_smoking(self):
        """Agg-basic: smoking cases

        Smoking the aggregate functions

        Catalog:
            - Function:Aggregate

        Since: v3.0.0.0

        Labels: common,ci,integration,functional

        Jira: None

        History:
            - 2025-9-22 Stephen Jin
            - 2026-11-20 Alex Merged into test_agg_group_concat.py so the methods share one taosd deployment (CI deploys once per test class)

        """

        tdStream.dropAllStreamsAndDbs()
        self.smoking_std_variance()
        tdStream.dropAllStreamsAndDbs()

        #self.QueryStddev()
        #tdStream.dropAllStreamsAndDbs()

    def smoking_gconcat(self):
        db = "testdb"
        tb = "testtb"
        rowNum = 10

        tdSql.prepare(db, drop=True)
        tdSql.execute(f"use {db}")
        tdSql.execute(f"create table {tb} (ts timestamp, tbcol varchar(10))")

        x = 0
        while x < rowNum:
            ms = 1601481600000 + x * 60000
            xfield = str(x)
            tdSql.execute(f"insert into {tb} values ({ms} , {xfield})")

            x = x + 1

        tdSql.query(f"select group_concat(tbcol, '?') from {tb}")
        tdLog.info(f"===> {tdSql.getData(0,0)}")
        tdSql.checkRows(1)
        tdSql.checkData(0, 0, '0?1?2?3?4?5?6?7?8?9')


    def smoking_std_variance(self):
        db = "testdb"
        tb = "testtb"
        rowNum = 5

        tdSql.prepare(db, drop=True)
        tdSql.execute(f"use {db}")
        tdSql.execute(f"create table {tb} (ts timestamp, tbcol int)")

        x = 0
        while x < rowNum:
            ms = 1601481600000 + x * 60000
            tdSql.execute(f"insert into {tb} values ({ms} , {x + 1})")

            x = x + 1

        tdSql.query(f"select std(tbcol) from {tb}")
        tdLog.info(f"===> {tdSql.getData(0,0)}")
        tdSql.checkRows(1)
        tdSql.checkData(0, 0, '1.4142135623730951')

        tdSql.query(f"select variance(tbcol) from {tb}")
        tdLog.info(f"===> {tdSql.getData(0,0)}")
        tdSql.checkRows(1)
        tdSql.checkData(0, 0, '2.0')

        tdSql.query(f"select stddev_samp(tbcol) from {tb}")
        tdLog.info(f"===> {tdSql.getData(0,0)}")
        tdSql.checkRows(1)
        tdSql.checkData(0, 0, '1.5811388300841898')

        tdSql.query(f"select var_samp(tbcol) from {tb}")
        tdLog.info(f"===> {tdSql.getData(0,0)}")
        tdSql.checkRows(1)
        tdSql.checkData(0, 0, '2.5')



    def test_fun_agg_stddev_samp(self):
        """ Fun: stddev_samp()

        1. create normal table with timestamp,int columns
        2. insert 5 rows with int values 1,2,3,4,5
        3. query stddev_samp(int column) and check the result

        Since: v3.3.0.0

        Labels: common,ci,integration,functional

        History:
            - 2025-10-16 Alex Duan add doc
            - 2026-11-20 Alex Merged into test_agg_group_concat.py so the methods share one taosd deployment (CI deploys once per test class)

        """
        pass


    def test_fun_agg_variance(self):
        """ Fun: variance()

        1. create normal table with timestamp,int columns
        2. insert 5 rows with int values 1,2,3,4,5
        3. query variance(int column) and check the result

        Since: v3.3.0.0

        Labels: common,ci,integration,functional

        History:
            - 2025-10-16 Alex Duan add doc
            - 2026-11-20 Alex Merged into test_agg_group_concat.py so the methods share one taosd deployment (CI deploys once per test class)

        """
        pass


    def test_func_agg_var_pop(self):
        """ Fun: var_pop()

        same with variance()

        Since: v3.0.0.0

        Labels: common,ci,integration,functional


        History:
            - 2026-11-20 Alex Merged into test_agg_group_concat.py so the methods share one taosd deployment (CI deploys once per test class)
        """
        pass


    def test_fun_agg_var_samp(self):
        """ Fun: var_samp()

        1. create normal table with timestamp,int columns
        2. insert 5 rows with int values 1,2,3,4,5
        3. query var_samp(int column) and check the result

        Since: v3.3.0.0

        Labels: common,ci,integration,functional

        History:
            - 2025-10-16 Alex Duan add doc
            - 2026-11-20 Alex Merged into test_agg_group_concat.py so the methods share one taosd deployment (CI deploys once per test class)

        """
        pass


    def test_fun_agg_group_concat(self):
        """ Fun: group_concat()

        1. create normal table with timestamp,int columns
        2. insert 10 rows with int values 1,2,3,4,5,6,7,8,9,10
        3. query group_concat(int column) and check the result

        Since: v3.3.0.0

        Labels: common,ci,integration,functional

        History:
            - 2025-10-16 Alex Duan add doc
            - 2026-11-20 Alex Merged into test_agg_group_concat.py so the methods share one taosd deployment (CI deploys once per test class)

        """
        self.smoking_gconcat()


    def test_func_gconcat(self):
        """Agg-basic: group_concat

        Test the GROUP_CONCAT function

        Catalog:
            - Function:Aggregate

        Since: v3.0.0.0

        Labels: common,ci,integration,functional

        Jira: None

        History:
            - 2025-9-18 Stephen Jin
            - 2026-11-20 Alex Merged into test_agg_group_concat.py so the methods share one taosd deployment (CI deploys once per test class)

        """

        self.smoking()
        tdStream.dropAllStreamsAndDbs()


    def smoking(self):
        db = "testdb"
        tb = "testtb"
        rowNum = 10

        tdSql.prepare(db, drop=True)
        tdSql.execute(f"use {db}")
        tdSql.execute(f"create table {tb} (ts timestamp, tbcol varchar(10))")
        tdSql.execute(f"CREATE STABLE s_ptr_data (ts TIMESTAMP, test_value DOUBLE, test_flag INT, hi_limit DOUBLE, lo_limit DOUBLE) TAGS (factory VARCHAR(32), fileid VARCHAR(64), testnum INT, testtxt VARCHAR(256), headnum INT, sitenum INT, productid VARCHAR(64), lotid VARCHAR(64), sublotid VARCHAR(64), jobname VARCHAR(128), flowid VARCHAR(32), datatype VARCHAR(10), nodename VARCHAR(32))")

        x = 0
        while x < rowNum:
            ms = 1601481600000 + x * 60000
            xfield = str(x)
            tdSql.execute(f"insert into {tb} values ({ms} , {xfield})")

            x = x + 1

        tdSql.query(f"select group_concat(tbcol, '?') from {tb}")
        tdLog.info(f"===> {tdSql.getData(0,0)}")
        tdSql.checkRows(1)
        tdSql.checkData(0, 0, '0?1?2?3?4?5?6?7?8?9')

        tdSql.query(f"SELECT _wstart as ws, AVG(test_value) as avg_test_value, GROUP_CONCAT(CAST(test_value AS VARCHAR) , ',') FROM s_ptr_data PARTITION BY lotId, subLotId, headNum, siteNum, jobName, testTxt, testNum count_window(100) ;")
        tdSql.checkRows(0)


    def test_group_concat_regression(self):
        """Agg-basic: group_concat regression

        GROUP_CONCAT extended regression: separator in merge-aligned operators,
        NULL handling, multi-column, nchar/varchar mix, separator variants,
        partition grouping, and edge cases.

        Catalog:
            - Function:Aggregate

        Since: v3.4.1

        Labels: common,ci,integration,functional

        Jira: None

        History:
            - 2026-4-8 xsRen
            - 2026-11-20 Alex Merged into test_agg_group_concat.py so the methods share one taosd deployment (CI deploys once per test class)

        """
        self._separator_merge_aligned()
        self._null_handling()
        self._multi_column()
        self._nchar_varchar_mix()
        self._separator_variants()
        self._group_by()
        self._edge_cases()
        self._length_limit()
        tdStream.dropAllStreamsAndDbs()


    def test_group_concat_overflow(self):
        """Agg-basic: group_concat overflow safety and stream output sizing (#34504)

        1. A group_concat result larger than the max field length must fail
           with a clean error instead of crashing the server.
        2. CREATE STREAM with group_concat plus other columns must not be
           rejected because of the max-length estimate (issue #34504).

        Catalog:
            - Function:Aggregate

        Since: v3.4.5.0

        Labels: common,ci

        Jira: None

        History:
            - 2026-07-17 bestdo77 Fix issue #34504

        """
        self._overflow_clean_error()
        self._declared_width_bound()
        self._stream_out_col_clamp()
        self._stream_out_col_clamp_nchar()
        self._stream_out_col_clamp_shared()
        self._notify_only_width()
        tdStream.dropAllStreamsAndDbs()

    def _stream_out_col_clamp_shared(self):
        self._prepare_db("db_gc_stream_shared")
        tdSql.execute("CREATE STABLE s_pair (ts TIMESTAMP, v DOUBLE, s VARCHAR(16), f INT) TAGS (tb INT)")

        tdSql.query("select * from information_schema.ins_snodes")
        if tdSql.queryRows == 0:
            tdSql.execute("create snode on dnode 1")

        tdSql.execute("CREATE STREAM s_pair_stream COUNT_WINDOW(10) FROM s_pair PARTITION BY tbname INTO out_pair AS SELECT LAST(ts) AS ts, AVG(v) AS avg_v, GROUP_CONCAT(s, ',') AS s_arr, GROUP_CONCAT(CAST(f AS VARCHAR(4)), ',') AS f_arr FROM s_pair")
        tdStream.checkStreamStatus("s_pair_stream")

        # the group_concat columns must share the output row budget instead of the first one taking
        # every byte, otherwise even a two value list cannot be produced
        tdSql.query("desc out_pair")
        widths = {}
        for i in range(tdSql.queryRows):
            widths[tdSql.getData(i, 0)] = tdSql.getData(i, 2)
        assert widths["s_arr"] >= 32755, f"group_concat columns should share the row budget, got {widths}"
        assert widths["f_arr"] >= 32755, f"group_concat columns should share the row budget, got {widths}"

        # both concatenated lists must come out complete
        tdSql.execute("create table ct_pair using s_pair tags(1)")
        t0 = 1700400000000
        rows = ",".join(f"({t0 + i * 1000}, 1.0, '1', 0)" for i in range(10))
        tdSql.execute(f"insert into ct_pair values{rows}")

        deadline = time.monotonic() + 30
        while time.monotonic() < deadline:
            tdSql.query("select s_arr, f_arr from out_pair")
            if tdSql.queryRows == 1:
                break
            time.sleep(0.5)
        tdSql.checkRows(1)
        tdSql.checkData(0, 0, ",".join(["1"] * 10))
        tdSql.checkData(0, 1, ",".join(["0"] * 10))

        tdLog.info("test_stream_out_col_clamp_shared passed")

    def _notify_only_width(self):
        self._prepare_db("db_gc_notify_only")
        tdSql.execute("create table src (ts timestamp, a varchar(16), b varchar(16))")

        tdSql.query("select * from information_schema.ins_snodes")
        if tdSql.queryRows == 0:
            tdSql.execute("create snode on dnode 1")

        # a calc-notify-only stream has no output table, so its group_concat columns must keep the
        # width they declare instead of being clamped to an output row budget
        tdSql.query("describe create stream s_notify count_window(1) from src stream_options(CALC_NOTIFY_ONLY) notify('ws://localhost:12345') on(window_close) as select last(ts) as ts, group_concat(a, ',') as ga, group_concat(b, ',') as gb from src")
        widths = {}
        for i in range(tdSql.queryRows):
            widths[tdSql.getData(i, 0)] = tdSql.getData(i, 2)
        assert widths.get("ga") == 65515, f"notify-only group_concat column must not be clamped, got {widths}"
        assert widths.get("gb") == 65515, f"notify-only group_concat column must not be clamped, got {widths}"

        tdLog.info("test_notify_only_width passed")

    def _declared_width_bound(self):
        self._prepare_db("db_gc_declared")

        # group_concat may not build a value wider than its declared result column (65517 bytes,
        # that is 65515 payload bytes for varchar)
        tdSql.execute("create table t_fit (ts timestamp, v varchar(65515))")
        tdSql.execute(f"insert into t_fit values(1700400000000, '{'a' * 65515}')")
        tdSql.query("select group_concat(v, ',') from t_fit")
        tdSql.checkRows(1)
        assert len(tdSql.getData(0, 0)) == 65515

        tdSql.execute("create table t_over (ts timestamp, v varchar(65516))")
        tdSql.execute(f"insert into t_over values(1700400000000, '{'a' * 65516}')")
        tdSql.error("select group_concat(v, ',') from t_over",
                    expectErrInfo="Query buffer limit has reached", fullMatched=False)

        tdLog.info("test_declared_width_bound passed")

    def _overflow_clean_error(self):
        self._prepare_db("db_gc_toobig")
        t0 = 1700400000000

        tdSql.execute("create table t_big (ts timestamp, v varchar(128))")
        # 600 rows x 121 bytes each exceed the max group_concat payload
        val = "x" * 120
        for b in range(6):
            rows = ",".join(f"({t0 + (b * 100 + i) * 1000}, '{val}')" for i in range(100))
            tdSql.execute(f"insert into t_big values{rows}")

        # used to overflow a fixed buffer and crash the server (#34504)
        tdSql.error("select group_concat(v, ',') from t_big",
                    expectErrInfo="Query buffer limit has reached", fullMatched=False)

        # the server must survive and keep serving queries
        tdSql.query("select count(*) from t_big")
        tdSql.checkData(0, 0, 600)

        tdLog.info("test_overflow_clean_error passed")

    def _stream_out_col_clamp(self):
        self._prepare_db("db_gc_stream")

        # exact schema from issue #34504
        tdSql.execute("CREATE STABLE s_ptr_data (ts TIMESTAMP, test_value DOUBLE, test_value_str VARCHAR(16), test_flag INT, hi_limit DOUBLE, lo_limit DOUBLE) TAGS (factory VARCHAR(32), fileid VARCHAR(64), testnum INT, testtxt VARCHAR(256), headnum INT, sitenum INT, productid VARCHAR(64), lotid VARCHAR(64), sublotid VARCHAR(64), jobname VARCHAR(128), flowid VARCHAR(32), datatype VARCHAR(10), nodename VARCHAR(32), dutindex INT)")

        tdSql.query("select * from information_schema.ins_snodes")
        if tdSql.queryRows == 0:
            tdSql.execute("create snode on dnode 1")

        # used to fail with "Row length exceeds max length 65531" (#34504)
        tdSql.execute("CREATE STREAM s1 COUNT_WINDOW(10) FROM s_ptr_data PARTITION BY tbname INTO output AS SELECT LAST(ts) AS ts, AVG(test_value) AS avg_test_value, GROUP_CONCAT(test_value_str, ',') AS test_value_array FROM s_ptr_data")

        # the group_concat output column must be clamped so the output row fits
        tdSql.query("desc output")
        for i in range(tdSql.queryRows):
            if tdSql.getData(i, 0) == "test_value_array":
                width = tdSql.getData(i, 2)
                assert width < 65515, f"group_concat out col should be clamped below 65515, got {width}"
                break
        else:
            raise Exception("test_value_array column not found in stream output table")

        tdLog.info("test_stream_out_col_clamp passed")

    def _stream_out_col_clamp_nchar(self):
        self._prepare_db("db_gc_stream_nchar")

        tdSql.execute("CREATE STABLE s_nchar (ts TIMESTAMP, v DOUBLE, s NCHAR(16)) TAGS (tb INT)")

        tdSql.query("select * from information_schema.ins_snodes")
        if tdSql.queryRows == 0:
            tdSql.execute("create snode on dnode 1")

        tdSql.execute("CREATE STREAM s2 COUNT_WINDOW(10) FROM s_nchar PARTITION BY tbname INTO output_nchar AS SELECT LAST(ts) AS ts, AVG(v) AS avg_v, GROUP_CONCAT(s, ',') AS gc_s FROM s_nchar")

        # an NCHAR output column must stay a whole number of characters wide, and the clamp has
        # to keep the widest valid width that still fits the row:
        # (65531 - 8 - 8 - VARSTR_HEADER_SIZE) / TSDB_NCHAR_SIZE = 16378 characters
        tdSql.query("desc output_nchar")
        for i in range(tdSql.queryRows):
            if tdSql.getData(i, 0) == "gc_s":
                chars = tdSql.getData(i, 2)
                assert chars == 16378, f"NCHAR group_concat out col should keep 16378 chars, got {chars}"
                break
        else:
            raise Exception("gc_s column not found in stream output table")

        # the clamped width is usable: a value of exactly 16378 characters fits, one more does not
        tdSql.execute("create table t_nchar_bound (ts TIMESTAMP, gc_s NCHAR(16378))")
        tdSql.execute(f"insert into t_nchar_bound values(1700400000000, '{'a' * 16378}')")
        tdSql.error(f"insert into t_nchar_bound values(1700400001000, '{'a' * 16379}')",
                    expectErrInfo="Value too long", fullMatched=False)

        tdLog.info("test_stream_out_col_clamp_nchar passed")


    def test_nchar_result_width(self):
        """GROUP_CONCAT preserves a result at the NCHAR width boundary.

        Check the public character count and the returned value for an
        unaligned result schema width.

        Catalog:
            - Function:Aggregate

        Since: v3.4.4.0

        Labels: common,ci,integration,functional

        Jira: None

        History:
            - 2026-10-20 Codex Add NCHAR result width boundary coverage
            - 2026-11-20 Alex Merged into test_agg_group_concat.py so the methods share one taosd deployment (CI deploys once per test class)

        """
        self._nchar_result_width()


    def _nchar_result_width(self):
        db = "db_gc_width"
        tdSql.execute(f"drop database if exists {db}")
        tdSql.execute(f"create database {db}")
        tdSql.execute(f"use {db}")
        tdSql.execute("create table t (ts timestamp, v nchar(8190))")

        left = "😀" * 8190
        right = "😁" * 8187
        tdSql.execute(f"insert into t values(1700400000000, '{left}')")
        tdSql.execute(f"insert into t values(1700400001000, '{right}')")

        tdSql.query("select group_concat(v, ':') from t")
        tdSql.checkRows(1)
        assert tdSql.cursor._fields[0].bytes == 16378
        value = tdSql.getData(0, 0)
        assert len(value) == 16378
        assert len(value.encode("utf-8")) == 65509
        assert value.count("😀") == 8190
        assert value.count("😁") == 8187
        assert value.count(":") == 1

        tdSql.cursor.execute("select group_concat(v, ':') from t where ts >= ?", [[[1700400000000]]])
        stmt_value = tdSql.cursor.fetchone()[0]
        assert len(stmt_value) == 16378
        assert len(stmt_value.encode("utf-8")) == 65509
        assert stmt_value.count("😀") == 8190
        assert stmt_value.count("😁") == 8187
        tdLog.info("test_nchar_result_width passed")
        tdSql.execute(f"drop database {db}")


    def _separator_merge_aligned(self):
        db = "db_gc_merge"
        tdSql.execute(f"drop database if exists {db}")
        tdSql.execute(f"create database {db}")
        tdSql.execute(f"use {db}")

        # --- schema ---
        tdSql.execute("create stable st_gc (ts timestamp, v int, s1 nchar(20)) tags(t1 int)")
        tdSql.execute("create table ct_gc_1 using st_gc tags(1)")
        tdSql.execute("create table ct_gc_2 using st_gc tags(2)")

        # --- data: two child tables, rows interleaved in time ---
        # Window-0 [t0, t0+300s): ct1 rows at +60s, +120s; ct2 row at +180s
        # Window-1 [t0+300s, t0+600s): ct1 rows at +360s, +420s; ct2 rows at +480s, +540s
        t0 = 1700400000000
        tdSql.execute(f"insert into ct_gc_1 values({t0 + 60000},  10, 'a10')")
        tdSql.execute(f"insert into ct_gc_1 values({t0 + 120000}, 11, 'a11')")
        tdSql.execute(f"insert into ct_gc_1 values({t0 + 360000}, 12, 'a12')")
        tdSql.execute(f"insert into ct_gc_1 values({t0 + 420000}, 13, 'a13')")

        tdSql.execute(f"insert into ct_gc_2 values({t0 + 180000}, 20, 'b20')")
        tdSql.execute(f"insert into ct_gc_2 values({t0 + 480000}, 21, 'b21')")
        tdSql.execute(f"insert into ct_gc_2 values({t0 + 540000}, 22, 'b22')")

        # --- 1) merge-aligned interval: group_concat on supertable with separator ---
        tdSql.query(f"select _wstart, group_concat(s1, ':') as gc from st_gc interval(300s)")
        tdSql.checkRows(2)

        # Each window aggregates rows from both child tables.
        # Verify every value is separated by ':' — no missing separator at child-table boundaries.
        for i in range(tdSql.queryRows):
            gc = tdSql.getData(i, 1)
            parts = gc.split(':')
            tdLog.info(f"interval window {i}: gc={gc}, parts={parts}")
            # Window-0 has 3 values, Window-1 has 4 values
            if i == 0:
                assert len(parts) == 3, f"window-0 expected 3 parts, got {len(parts)}: {gc}"
                assert set(parts) == {'a10', 'a11', 'b20'}, f"window-0 unexpected values: {gc}"
            else:
                assert len(parts) == 4, f"window-1 expected 4 parts, got {len(parts)}: {gc}"
                assert set(parts) == {'a12', 'a13', 'b21', 'b22'}, f"window-1 unexpected values: {gc}"

        # --- 2) merge-aligned interval: group_concat with cast expression ---
        tdSql.query(f"select _wstart, group_concat(cast(v as nchar(12)), ':') as gc from st_gc interval(300s)")
        tdSql.checkRows(2)
        for i in range(tdSql.queryRows):
            gc = tdSql.getData(i, 1)
            parts = gc.split(':')
            tdLog.info(f"interval cast window {i}: gc={gc}, parts={parts}")
            if i == 0:
                assert len(parts) == 3, f"window-0 cast expected 3 parts, got {len(parts)}: {gc}"
                assert set(parts) == {'10', '11', '20'}, f"window-0 cast unexpected values: {gc}"
            else:
                assert len(parts) == 4, f"window-1 cast expected 4 parts, got {len(parts)}: {gc}"
                assert set(parts) == {'12', '13', '21', '22'}, f"window-1 cast unexpected values: {gc}"

        # --- 3) single child table (non-merge path) still works ---
        tdSql.query(f"select group_concat(s1, ':') from ct_gc_1")
        tdSql.checkRows(1)
        gc = tdSql.getData(0, 0)
        assert gc == 'a10:a11:a12:a13', f"single child table unexpected: {gc}"

        tdLog.info("test_separator_merge_aligned passed")


    def _prepare_db(self, db="testdb"):
        tdSql.execute(f"drop database if exists {db}")
        tdSql.execute(f"create database {db}")
        tdSql.execute(f"use {db}")


    def _null_handling(self):
        self._prepare_db("db_gc_null")
        t0 = 1700400000000

        # --- varchar column with no NULLs works normally ---
        tdSql.execute("create table t_nonull (ts timestamp, v varchar(20))")
        tdSql.execute(f"insert into t_nonull values({t0},      'aaa')")
        tdSql.execute(f"insert into t_nonull values({t0+1000}, 'bbb')")
        tdSql.execute(f"insert into t_nonull values({t0+2000}, 'ccc')")
        tdSql.query("select group_concat(v, ',') from t_nonull")
        tdSql.checkRows(1)
        tdSql.checkData(0, 0, 'aaa,bbb,ccc')

        # --- nchar column with no NULLs ---
        tdSql.execute("create table t_ncnn (ts timestamp, v nchar(20))")
        tdSql.execute(f"insert into t_ncnn values({t0},      'AAA')")
        tdSql.execute(f"insert into t_ncnn values({t0+1000}, 'BBB')")
        tdSql.query("select group_concat(v, ',') from t_ncnn")
        tdSql.checkRows(1)
        tdSql.checkData(0, 0, 'AAA,BBB')

        # --- all-NULL rows are skipped ---
        tdSql.execute("create table t_allnull (ts timestamp, v varchar(20))")
        tdSql.execute(f"insert into t_allnull values({t0},      NULL)")
        tdSql.execute(f"insert into t_allnull values({t0+1000}, NULL)")
        tdSql.query("select group_concat(v, ',') from t_allnull")
        tdSql.checkRows(1)
        tdSql.checkData(0, 0, None)

        # --- all-NULL rows are skipped even with more rows ---
        tdSql.execute("create table t_allnull3 (ts timestamp, v varchar(20))")
        tdSql.execute(f"insert into t_allnull3 values({t0},      NULL)")
        tdSql.execute(f"insert into t_allnull3 values({t0+1000}, NULL)")
        tdSql.execute(f"insert into t_allnull3 values({t0+2000}, NULL)")
        tdSql.query("select group_concat(v, ',') from t_allnull3")
        tdSql.checkRows(1)
        tdSql.checkData(0, 0, None)

        # --- empty-string row is preserved as an empty string, not NULL ---
        tdSql.execute("create table t_emptystr (ts timestamp, v varchar(20))")
        tdSql.execute(f"insert into t_emptystr values({t0},      '')")
        tdSql.query("select group_concat(v, ',') from t_emptystr")
        tdSql.checkRows(1)
        tdSql.checkData(0, 0, '')

        # --- mixed NULL/non-NULL rows: separators are emitted only for non-NULL rows ---
        tdSql.execute("create table t_mixednull (ts timestamp, v varchar(20))")
        tdSql.execute(f"insert into t_mixednull values({t0},      'a')")
        tdSql.execute(f"insert into t_mixednull values({t0+1000}, NULL)")
        tdSql.execute(f"insert into t_mixednull values({t0+2000}, 'b')")
        tdSql.execute(f"insert into t_mixednull values({t0+3000}, '')")
        tdSql.execute(f"insert into t_mixednull values({t0+4000}, 'c')")
        tdSql.query("select group_concat(v, ',') from t_mixednull")
        tdSql.checkRows(1)
        tdSql.checkData(0, 0, 'a,b,,c')

        # --- windowed query: windows with only non-NULL data ---
        tdSql.execute("create table t_nullwin (ts timestamp, v varchar(20))")
        tdSql.execute(f"insert into t_nullwin values({t0},       'x')")
        tdSql.execute(f"insert into t_nullwin values({t0+300000}, 'y')")
        tdSql.execute(f"insert into t_nullwin values({t0+600000}, 'z')")
        tdSql.query("select _wstart, group_concat(v, ':') from t_nullwin interval(300s)")
        tdSql.checkRows(3)
        tdSql.checkData(0, 1, 'x')
        tdSql.checkData(1, 1, 'y')
        tdSql.checkData(2, 1, 'z')

        tdLog.info("test_null_handling passed")


    def _multi_column(self):
        self._prepare_db("db_gc_mcol")

        tdSql.execute("create table t_mc (ts timestamp, a varchar(10), b varchar(10))")
        t0 = 1700400000000
        tdSql.execute(f"insert into t_mc values({t0},      'x1', 'y1')")
        tdSql.execute(f"insert into t_mc values({t0+1000}, 'x2', 'y2')")
        tdSql.execute(f"insert into t_mc values({t0+2000}, 'x3', 'y3')")

        # 2 data columns + separator: row = col1+col2, rows joined by separator
        tdSql.query("select group_concat(a, b, '|') from t_mc")
        tdSql.checkRows(1)
        gc = tdSql.getData(0, 0)
        tdLog.info(f"multi-column gc={gc}")
        assert gc == 'x1y1|x2y2|x3y3', f"multi-column unexpected: {gc}"

        # 2 data columns + different separator
        tdSql.query("select group_concat(a, b, '-') from t_mc")
        tdSql.checkRows(1)
        gc = tdSql.getData(0, 0)
        assert gc == 'x1y1-x2y2-x3y3', f"2-col unexpected: {gc}"

        tdLog.info("test_multi_column passed")


    def _nchar_varchar_mix(self):
        self._prepare_db("db_gc_mix")

        tdSql.execute("create table t_mix (ts timestamp, vc varchar(20), nc nchar(20))")
        t0 = 1700400000000
        tdSql.execute(f"insert into t_mix values({t0},      'hello', '你好')")
        tdSql.execute(f"insert into t_mix values({t0+1000}, 'world', '世界')")

        # nchar column only
        tdSql.query("select group_concat(nc, ':') from t_mix")
        tdSql.checkRows(1)
        tdSql.checkData(0, 0, '你好:世界')

        # multi-column: varchar + nchar mixed → result is nchar
        tdSql.query("select group_concat(vc, nc, '|') from t_mix")
        tdSql.checkRows(1)
        gc = tdSql.getData(0, 0)
        tdLog.info(f"nchar-varchar mix gc={gc}")
        assert gc == 'hello你好|world世界', f"nchar-varchar mix unexpected: {gc}"

        # nchar separator with varchar data
        tdSql.execute("create table t_nsep (ts timestamp, v varchar(20))")
        tdSql.execute(f"insert into t_nsep values({t0},      'aaa')")
        tdSql.execute(f"insert into t_nsep values({t0+1000}, 'bbb')")
        # Note: separator is a VARCHAR literal; not testing nchar separator directly (planner limitation)
        tdSql.query("select group_concat(v, '::') from t_nsep")
        tdSql.checkRows(1)
        tdSql.checkData(0, 0, 'aaa::bbb')

        tdLog.info("test_nchar_varchar_mix passed")


    def _separator_variants(self):
        self._prepare_db("db_gc_sep")

        tdSql.execute("create table t_sep (ts timestamp, v varchar(20))")
        t0 = 1700400000000
        tdSql.execute(f"insert into t_sep values({t0},      'a')")
        tdSql.execute(f"insert into t_sep values({t0+1000}, 'b')")
        tdSql.execute(f"insert into t_sep values({t0+2000}, 'c')")

        # multi-character separator
        tdSql.query("select group_concat(v, ' :: ') from t_sep")
        tdSql.checkRows(1)
        tdSql.checkData(0, 0, 'a :: b :: c')

        # pipe separator
        tdSql.query("select group_concat(v, '|') from t_sep")
        tdSql.checkRows(1)
        tdSql.checkData(0, 0, 'a|b|c')

        # long separator
        tdSql.query("select group_concat(v, '---SEP---') from t_sep")
        tdSql.checkRows(1)
        tdSql.checkData(0, 0, 'a---SEP---b---SEP---c')

        # separator same as data content: a + sep(b) + b + sep(b) + c = abbbc
        tdSql.query("select group_concat(v, 'b') from t_sep")
        tdSql.checkRows(1)
        tdSql.checkData(0, 0, 'abbbc')

        # supertable merge-aligned with multi-char separator
        tdSql.execute("create stable st_sep (ts timestamp, v varchar(20)) tags(t1 int)")
        tdSql.execute("create table ct_sep1 using st_sep tags(1)")
        tdSql.execute("create table ct_sep2 using st_sep tags(2)")
        tdSql.execute(f"insert into ct_sep1 values({t0+60000}, 'p')")
        tdSql.execute(f"insert into ct_sep2 values({t0+120000}, 'q')")
        tdSql.query("select group_concat(v, ' | ') from st_sep interval(300s)")
        tdSql.checkRows(1)
        gc = tdSql.getData(0, 0)
        parts = gc.split(' | ')
        assert len(parts) == 2, f"merge multi-char sep expected 2 parts, got {len(parts)}: {gc}"
        assert set(parts) == {'p', 'q'}, f"merge multi-char sep unexpected values: {gc}"

        tdLog.info("test_separator_variants passed")


    def _group_by(self):
        self._prepare_db("db_gc_grp")

        tdSql.execute("create table t_grp (ts timestamp, grp int, v varchar(20))")
        t0 = 1700400000000
        tdSql.execute(f"insert into t_grp values({t0},      1, 'a1')")
        tdSql.execute(f"insert into t_grp values({t0+1000}, 1, 'a2')")
        tdSql.execute(f"insert into t_grp values({t0+2000}, 1, 'a3')")
        tdSql.execute(f"insert into t_grp values({t0+3000}, 2, 'b1')")
        tdSql.execute(f"insert into t_grp values({t0+4000}, 2, 'b2')")
        tdSql.execute(f"insert into t_grp values({t0+5000}, 3, 'c1')")

        tdSql.query("select grp, group_concat(v, ',') from t_grp partition by grp order by grp")
        tdSql.checkRows(3)
        tdSql.checkData(0, 0, 1)
        tdSql.checkData(0, 1, 'a1,a2,a3')
        tdSql.checkData(1, 0, 2)
        tdSql.checkData(1, 1, 'b1,b2')
        tdSql.checkData(2, 0, 3)
        tdSql.checkData(2, 1, 'c1')  # single row group — no separator needed

        # supertable PARTITION BY tag
        tdSql.execute("create stable st_grp (ts timestamp, v varchar(20)) tags(t1 int)")
        tdSql.execute("create table ct_grp1 using st_grp tags(1)")
        tdSql.execute("create table ct_grp2 using st_grp tags(2)")
        tdSql.execute(f"insert into ct_grp1 values({t0}, 'x1')")
        tdSql.execute(f"insert into ct_grp1 values({t0+1000}, 'x2')")
        tdSql.execute(f"insert into ct_grp2 values({t0}, 'y1')")
        tdSql.execute(f"insert into ct_grp2 values({t0+1000}, 'y2')")

        tdSql.query("select t1, group_concat(v, ':') from st_grp partition by t1 order by t1")
        tdSql.checkRows(2)
        tdSql.checkData(0, 0, 1)
        tdSql.checkData(0, 1, 'x1:x2')
        tdSql.checkData(1, 0, 2)
        tdSql.checkData(1, 1, 'y1:y2')

        tdLog.info("test_group_by passed")


    def _edge_cases(self):
        self._prepare_db("db_gc_edge")
        t0 = 1700400000000

        # --- empty table ---
        tdSql.execute("create table t_empty (ts timestamp, v varchar(20))")
        tdSql.query("select group_concat(v, ',') from t_empty")
        tdSql.checkRows(0)

        # --- single row (no separator emitted) ---
        tdSql.execute("create table t_one (ts timestamp, v varchar(20))")
        tdSql.execute(f"insert into t_one values({t0}, 'only')")
        tdSql.query("select group_concat(v, ',') from t_one")
        tdSql.checkRows(1)
        tdSql.checkData(0, 0, 'only')

        # --- session window ---
        tdSql.execute("create table t_sess (ts timestamp, v varchar(20))")
        tdSql.execute(f"insert into t_sess values({t0},       'a')")
        tdSql.execute(f"insert into t_sess values({t0+1000},  'b')")  # within 5s gap
        tdSql.execute(f"insert into t_sess values({t0+2000},  'c')")  # within 5s gap
        tdSql.execute(f"insert into t_sess values({t0+60000}, 'd')")  # >5s gap → new session
        tdSql.execute(f"insert into t_sess values({t0+61000}, 'e')")
        tdSql.query("select _wstart, group_concat(v, '-') from t_sess session(ts, 5s)")
        tdSql.checkRows(2)
        tdSql.checkData(0, 1, 'a-b-c')
        tdSql.checkData(1, 1, 'd-e')

        # --- supertable + session window (merge-aligned session) ---
        tdSql.execute("create stable st_sess (ts timestamp, v varchar(20)) tags(t1 int)")
        tdSql.execute("create table ct_sess1 using st_sess tags(1)")
        tdSql.execute("create table ct_sess2 using st_sess tags(2)")
        tdSql.execute(f"insert into ct_sess1 values({t0},      'p')")
        tdSql.execute(f"insert into ct_sess2 values({t0+1000}, 'q')")
        tdSql.execute(f"insert into ct_sess1 values({t0+2000}, 'r')")
        tdSql.execute(f"insert into ct_sess1 values({t0+60000},'s')")  # gap → new session
        tdSql.query("select _wstart, group_concat(v, ':') from st_sess partition by tbname session(ts, 5s) order by tbname, _wstart")
        tdSql.checkRows(3)
        # ct_sess1: session-0 [p, r], session-1 [s]
        tdSql.checkData(0, 1, 'p:r')
        tdSql.checkData(1, 1, 's')
        # ct_sess2: session-0 [q]
        tdSql.checkData(2, 1, 'q')

        # --- interval with different time units ---
        tdSql.execute("create table t_intv (ts timestamp, v varchar(10))")
        for i in range(6):
            tdSql.execute(f"insert into t_intv values({t0 + i * 60000}, 'v{i}')")
        # 10m interval: rows at 0,1,2,3,4,5 min — all within first 10min window
        tdSql.query("select group_concat(v, ',') from t_intv interval(10m)")
        tdSql.checkRows(1)
        tdSql.checkData(0, 0, 'v0,v1,v2,v3,v4,v5')

        tdLog.info("test_edge_cases passed")


    def _length_limit(self):
        self._prepare_db("db_gc_length")
        tdSql.execute("create table t_limit (ts timestamp, v varchar(40000))")
        first_value = "a" * 30000
        second_value = "b" * 30000
        tdSql.execute(
            f"insert into t_limit values "
            f"(1700000000000, '{first_value}') "
            f"(1700000000001, '{second_value}')"
        )
        tdSql.query("select char_length(group_concat(v, ',')) from t_limit")
        tdSql.checkData(0, 0, 60001)
        third_value = "c" * 6000
        tdSql.execute(
            f"insert into t_limit values (1700000000002, '{third_value}')"
        )
        tdSql.error("select group_concat(v, ',') from t_limit")

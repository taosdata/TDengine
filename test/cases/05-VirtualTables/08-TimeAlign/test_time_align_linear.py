# Copyright (c) 2016 TAOS Data, Inc. <jhtao@taosdata.com>
#
# SPDX-License-Identifier: AGPL-3.0-or-later
#
# This program is free software: you can use, redistribute, and/or modify
# it under the terms of the GNU Affero General Public License, version 3
# or later ("AGPL-3.0-or-later").
#
# This program is distributed in the hope that it will be useful, but WITHOUT
# ANY WARRANTY; without even the implied warranty of MERCHANTABILITY or
# FITNESS FOR A PARTICULAR PURPOSE.  See the GNU Affero General Public License
# for more details.
#
# You should have received a copy of the GNU Affero General Public License
# along with this program. If not, see <http://www.gnu.org/licenses/>.

# -*- coding: utf-8 -*-
"""System tests for TIME_ALIGN LINEAR interpolation (query phase only).

Covers the TIME_ALIGN LINEAR functional spec checklist L-01..L-11:
syntax and schema variants, linear interpolation values, endpoint lookup
(skipping NULL rows), single-sided/unbounded/degenerate cases, query time
range independence (scan pruning, boundary seeds and LINEAR(duration) scan
range extension), calendar and fixed duration units, ms/us/ns precisions,
ordinary/child/super tables, virtual tables and virtual super tables,
composite primary keys, aggregation/window/JOIN/UNION/DESC/EXPLAIN
interactions, SELECT permission, large pending row sets, view/stream/unsupported
statement negatives, and linear interpolation over primary-key external
tables (see test_time_align_ext_source.py).
"""

import datetime
import math
from decimal import Decimal

import taos

from new_test_framework.utils import TDSql, tdLog, tdSql

DB = "ta_align_linear"
BASE_TS = 1767225600000

SEC = 1000
MIN = 60000
DAY = 86400000

PAR_SYNTAX_ERROR = 0x80002600
PAR_INVALID_COLUMN = 0x80002602
PAR_DUPLICATED_COLUMN = 0x8000263C
PAR_PERMISSION_DENIED = 0x80002644
PAR_NOT_ALLOWED_FUNC = 0x8000264F
PAR_INVALID_OPTR_USAGE = 0x80002667
PAR_INVALID_TABLE_TYPE = 0x8000268E
PAR_INVALID_REF_COLUMN_TYPE = 0x8000268F
VTABLE_TOPIC_REJECT = 0x80002639
STREAM_INVALID_TRIGGER = 0x410E


def ts(offset):
    return BASE_TS + offset


def utc_ms(year, month, day, hour=12):
    return int(
        datetime.datetime(year, month, day, hour, tzinfo=datetime.timezone.utc).timestamp() * 1000
    )


def ts_ms(value):
    if isinstance(value, (int, float)):
        return int(value)
    return int(value.timestamp() * 1000)


class TestTimeAlignLinear:
    @classmethod
    def setup_class(cls):
        tdLog.debug(f"start to execute {__file__}")
        tdSql.execute(f"drop database if exists {DB}")
        tdSql.execute(f"create database {DB} vgroups 2")
        tdSql.execute(f"use {DB}")

        # FS 9.1/9.4 meter data: stable + child tables.
        tdSql.execute(
            "create stable meters(ts timestamp, current float, voltage int, phase float) "
            "tags(groupid int, location varchar(24))"
        )
        tdSql.execute("create table d1001 using meters tags(1, 'Beijing')")
        tdSql.execute(
            f"insert into d1001 values "
            f"({ts(-5 * MIN)}, NULL, 220, 1.0) "
            f"({ts(0)}, 100, 220, 1.0) "
            f"({ts(5 * MIN)}, NULL, NULL, NULL) "
            f"({ts(10 * MIN)}, 200, NULL, NULL) "
            f"({ts(15 * MIN)}, NULL, 222, 4.0)"
        )
        tdSql.execute("create table d_a using meters tags(1, 'Beijing')")
        tdSql.execute(
            f"insert into d_a values "
            f"({ts(0)}, 100, 20, 0) "
            f"({ts(5 * MIN)}, NULL, NULL, 0) "
            f"({ts(10 * MIN)}, 200, NULL, 0) "
            f"({ts(20 * MIN)}, NULL, 40, 0)"
        )

        # Syntax / basic query source.
        tdSql.execute("create table t_syn(ts timestamp, v int, w int)")
        tdSql.execute(
            f"insert into t_syn values "
            f"({ts(0)}, 0, 100) "
            f"({ts(10 * SEC)}, NULL, NULL) "
            f"({ts(20 * SEC)}, 20, 300)"
        )
        tdSql.execute("create table t_plain(ts timestamp, v int)")
        tdSql.execute(
            f"insert into t_plain values ({ts(0)}, 0) ({ts(1000)}, NULL) ({ts(2000)}, 20)"
        )

    @classmethod
    def teardown_class(cls):
        tdSql.execute(f"drop database if exists {DB}")

    @staticmethod
    def _expect(sql, expected, cols=None):
        tdSql.query(sql)
        tdSql.checkRows(len(expected))
        if expected:
            width = len(expected[0])
            for row in expected:
                assert len(row) == width, f"{sql}: ragged expected rows"
            if cols is None:
                cols = width
        if cols is not None:
            assert tdSql.queryCols == cols, (
                f"{sql}: expected {cols} columns, got {tdSql.queryCols}"
            )
        for row_index, row in enumerate(expected):
            for col_index, value in enumerate(row):
                tdSql.checkData(row_index, col_index, value)

    @staticmethod
    def _expect_loose(sql, expected, tol=1e-6, cols=None):
        tdSql.query(sql)
        tdSql.checkRows(len(expected))
        if expected:
            width = len(expected[0])
            for row in expected:
                assert len(row) == width, f"{sql}: ragged expected rows"
            if cols is None:
                cols = width
        if cols is not None:
            assert tdSql.queryCols == cols, (
                f"{sql}: expected {cols} columns, got {tdSql.queryCols}"
            )
        for row_index, row in enumerate(expected):
            for col_index, value in enumerate(row):
                got = tdSql.queryResult[row_index][col_index]
                if isinstance(got, datetime.datetime):
                    got = ts_ms(got)
                if value is None:
                    assert got is None, (
                        f"{sql}: row {row_index} col {col_index}: {got!r} != None"
                    )
                elif isinstance(value, (int, float)) and not isinstance(value, bool):
                    assert got is not None and abs(float(got) - float(value)) <= tol, (
                        f"{sql}: row {row_index} col {col_index}: {got!r} != {value!r}"
                    )
                else:
                    assert got == value, (
                        f"{sql}: row {row_index} col {col_index}: {got!r} != {value!r}"
                    )

    @staticmethod
    def _expect_exact(sql, expected, decimal_cols=()):
        tdSql.query(sql)
        tdSql.checkRows(len(expected))
        assert tdSql.queryCols == len(expected[0]), (
            f"{sql}: expected {len(expected[0])} columns, got {tdSql.queryCols}"
        )
        for row_index, exp_row in enumerate(expected):
            for col_index, exp in enumerate(exp_row):
                got = tdSql.queryResult[row_index][col_index]
                if isinstance(got, datetime.datetime):
                    got = ts_ms(got)
                if exp is None:
                    assert got is None, (
                        f"{sql}: row {row_index} col {col_index}: {got!r} != None"
                    )
                elif col_index in decimal_cols:
                    assert got is not None and Decimal(str(got)) == Decimal(str(exp)), (
                        f"{sql}: row {row_index} col {col_index}: {got!r} != {exp!r}"
                    )
                else:
                    assert got == exp, (
                        f"{sql}: row {row_index} col {col_index}: {got!r} != {exp!r}"
                    )

    def test_basic_semantics(self):
        """FS 9.1, 9.2, 9.4, 9.5: per-column LINEAR, mixed methods and WHERE.

        LINEAR interpolates NULL rows between the nearest non-NULL values,
        keeps non-NULL rows, mixes with PREV/NEXT on the same or other columns,
        supports output_raw and sums with stepped columns, and outer WHERE
        never removes interpolation endpoints.

        Catalog:
            - VirtualTable

        Since: v3.5.0.0

        Labels: virtual, time_align, linear, basic, ci
        """
        # FS 9.1: LINEAR on current and phase, PREV on voltage.
        self._expect(
            "select ts, current_l, phase_l, voltage_p from table(time_align(table d1001, "
            "'current:LINEAR:_l;phase:LINEAR:_l;voltage:PREV:_p')) as t "
            f"where ts >= {ts(-5 * MIN)} and ts <= {ts(15 * MIN)} order by ts",
            [
                [ts(-5 * MIN), None, 1.0, 220],
                [ts(0), 100.0, 1.0, 220],
                [ts(5 * MIN), 150.0, 2.0, 220],
                [ts(10 * MIN), 200.0, 3.0, 220],
                [ts(15 * MIN), None, 4.0, 222],
            ],
        )

        # FS 9.2: same source column with LINEAR/PREV/NEXT output columns.
        self._expect(
            "select ts, current_lin, current_prev, current_next from table(time_align(table "
            "d1001, 'current:LINEAR:_lin;current:PREV:_prev;current:NEXT:_next')) order by ts",
            [
                [ts(-5 * MIN), None, None, 100.0],
                [ts(0), 100.0, 100.0, 100.0],
                [ts(5 * MIN), 150.0, 100.0, 200.0],
                [ts(10 * MIN), 200.0, 200.0, 200.0],
                [ts(15 * MIN), None, 200.0, None],
            ],
        )

        # FS 9.2: output_raw=TRUE exposes raw columns then the aligned column.
        self._expect(
            "select ts, current, voltage, phase, current_l from table(time_align(table d1001, "
            "TRUE, 'current:LINEAR:_l;voltage:PREV:_p;phase:PREV:_p')) order by ts",
            [
                [ts(-5 * MIN), None, 220, 1.0, None],
                [ts(0), 100.0, 220, 1.0, 100.0],
                [ts(5 * MIN), None, None, None, 150.0],
                [ts(10 * MIN), 200.0, None, None, 200.0],
                [ts(15 * MIN), None, 222, 4.0, None],
            ],
        )

        # FS 9.4: customer acceptance, LINEAR current + stepped voltage = 170.
        self._expect(
            "select ts, current_cur + voltage_vol as total from table(time_align(table d_a, "
            "TRUE, 'current:LINEAR:_cur;voltage:PREV:_vol')) "
            f"where ts = {ts(5 * MIN)}",
            [[ts(5 * MIN), 170.0]],
        )
        # Compare with PREV on both columns: 100 + 20 = 120.
        self._expect(
            "select ts, current_cur + voltage_vol as total from table(time_align(table d_a, "
            "TRUE, 'current:PREV:_cur;voltage:PREV:_vol')) "
            f"where ts = {ts(5 * MIN)}",
            [[ts(5 * MIN), 120.0]],
        )
        # Switch current back to LINEAR: 170 again.
        self._expect(
            "select ts, current_cur + voltage_vol as total from table(time_align(table d_a, "
            "TRUE, 'current:LINEAR:_cur;voltage:PREV:_vol')) "
            f"where ts = {ts(5 * MIN)}",
            [[ts(5 * MIN), 170.0]],
        )

        # FS 9.5: WHERE keeps only the middle row; endpoints are still used.
        self._expect(
            "select ts, current_l from table(time_align(table d1001, 'current:LINEAR:_l')) "
            f"where ts = {ts(5 * MIN)}",
            [[ts(5 * MIN), 150.0]],
        )

    def test_single_sided_and_gaps(self):
        """FS 4.3.4-6 / L-04: single-sided, all-NULL, skipped NULL endpoints.

        Leading/trailing gaps, a single value, all-NULL columns, only-prev and
        only-next sources return NULL; NULL rows between non-NULL endpoints are
        interpolated even when several NULL rows are consecutive.

        Catalog:
            - VirtualTable

        Since: v3.5.0.0

        Labels: virtual, time_align, linear, edge, ci
        """
        tdSql.execute("drop table if exists t_edge")
        tdSql.execute("create table t_edge(ts timestamp, v int, w double)")
        tdSql.execute(
            f"insert into t_edge values "
            f"({ts(0)}, NULL, NULL) "
            f"({ts(1000)}, NULL, NULL) "
            f"({ts(2000)}, 10, NULL) "
            f"({ts(3000)}, NULL, 5.0) "
            f"({ts(4000)}, 20, NULL) "
            f"({ts(5000)}, NULL, NULL) "
            f"({ts(6000)}, NULL, NULL) "
            f"({ts(7000)}, NULL, NULL)"
        )
        # v: leading NULLs, 10 -> 20 gap gives 15 at 3s, trailing NULLs.
        # w: only one non-NULL value, no two-sided endpoint anywhere.
        self._expect(
            "select ts, v_l, w_l from table(time_align(table t_edge, "
            "'v:LINEAR:_l;w:LINEAR:_l')) order by ts",
            [
                [ts(0), None, None],
                [ts(1000), None, None],
                [ts(2000), 10, None],
                [ts(3000), 15, 5.0],
                [ts(4000), 20, None],
                [ts(5000), None, None],
                [ts(6000), None, None],
                [ts(7000), None, None],
            ],
        )

        # Only predecessor data.
        tdSql.execute("drop table if exists t_prev_only")
        tdSql.execute("create table t_prev_only(ts timestamp, v int)")
        tdSql.execute(
            f"insert into t_prev_only values ({ts(0)}, 1) ({ts(1000)}, NULL) ({ts(2000)}, NULL)"
        )
        self._expect(
            "select ts, v_l from table(time_align(table t_prev_only, 'v:LINEAR:_l')) order by ts",
            [[ts(0), 1], [ts(1000), None], [ts(2000), None]],
        )

        # Only successor data.
        tdSql.execute("drop table if exists t_next_only")
        tdSql.execute("create table t_next_only(ts timestamp, v int)")
        tdSql.execute(
            f"insert into t_next_only values ({ts(0)}, NULL) ({ts(1000)}, NULL) ({ts(2000)}, 7)"
        )
        self._expect(
            "select ts, v_l from table(time_align(table t_next_only, 'v:LINEAR:_l')) order by ts",
            [[ts(0), None], [ts(1000), None], [ts(2000), 7]],
        )

        # All-NULL source column.
        tdSql.execute("drop table if exists t_all_null")
        tdSql.execute("create table t_all_null(ts timestamp, v int)")
        tdSql.execute(
            f"insert into t_all_null values ({ts(0)}, NULL) ({ts(1000)}, NULL) ({ts(2000)}, NULL)"
        )
        self._expect(
            "select ts, v_l from table(time_align(table t_all_null, 'v:LINEAR:_l')) order by ts",
            [[ts(0), None], [ts(1000), None], [ts(2000), None]],
        )

        # A single non-NULL value has no two-sided endpoints.
        tdSql.execute("drop table if exists t_one_value")
        tdSql.execute("create table t_one_value(ts timestamp, v int)")
        tdSql.execute(
            f"insert into t_one_value values ({ts(0)}, NULL) ({ts(1000)}, 5) ({ts(2000)}, NULL)"
        )
        self._expect(
            "select ts, v_l from table(time_align(table t_one_value, 'v:LINEAR:_l')) order by ts",
            [[ts(0), None], [ts(1000), 5], [ts(2000), None]],
        )

        # Consecutive NULL rows between endpoints interpolate independently.
        tdSql.execute("drop table if exists t_dense_gap")
        tdSql.execute("create table t_dense_gap(ts timestamp, v int)")
        tdSql.execute(
            f"insert into t_dense_gap values "
            f"({ts(0)}, 0) ({ts(1000)}, NULL) ({ts(2000)}, NULL) "
            f"({ts(3000)}, NULL) ({ts(4000)}, 40)"
        )
        self._expect(
            "select ts, v_l from table(time_align(table t_dense_gap, 'v:LINEAR:_l')) order by ts",
            [[ts(0), 0], [ts(1000), 10], [ts(2000), 20], [ts(3000), 30], [ts(4000), 40]],
        )

        # Non-uniform spacing and skipped NULL endpoints.
        tdSql.execute("drop table if exists t_nonuniform")
        tdSql.execute("create table t_nonuniform(ts timestamp, v int)")
        tdSql.execute(
            f"insert into t_nonuniform values "
            f"({ts(0)}, 0) ({ts(3000)}, NULL) ({ts(5000)}, NULL) ({ts(10000)}, 100)"
        )
        self._expect(
            "select ts, v_l from table(time_align(table t_nonuniform, 'v:LINEAR:_l')) order by ts",
            [[ts(0), 0], [ts(3000), 30], [ts(5000), 50], [ts(10000), 100]],
        )

        # Query in descending order returns the same values, only reversed.
        self._expect(
            "select ts, v_l from table(time_align(table t_dense_gap, 'v:LINEAR:_l')) "
            "order by ts desc",
            [[ts(4000), 40], [ts(3000), 30], [ts(2000), 20], [ts(1000), 10], [ts(0), 0]],
        )

        # Empty source table: no rows, no error.
        tdSql.execute("drop table if exists t_empty_lin")
        tdSql.execute("create table t_empty_lin(ts timestamp, v int)")
        tdSql.query("select ts, v_l from table(time_align(table t_empty_lin, 'v:LINEAR:_l'))")
        tdSql.checkRows(0)
        assert tdSql.queryCols == 2

        # Single row: no two-sided endpoint, the row keeps its own value.
        tdSql.execute("drop table if exists t_single_lin")
        tdSql.execute("create table t_single_lin(ts timestamp, v int)")
        tdSql.execute(f"insert into t_single_lin values ({ts(0)}, 7)")
        self._expect(
            "select ts, v_l from table(time_align(table t_single_lin, 'v:LINEAR:_l'))",
            [[ts(0), 7]],
        )

        # Dense source without NULLs: LINEAR is a pass-through for every row.
        tdSql.execute("drop table if exists t_dense_nn")
        tdSql.execute("create table t_dense_nn(ts timestamp, v int)")
        tdSql.execute(
            f"insert into t_dense_nn values ({ts(0)}, 1) ({ts(1000)}, 2) ({ts(2000)}, 3)"
        )
        self._expect(
            "select ts, v_l from table(time_align(table t_dense_nn, 'v:LINEAR:_l')) order by ts",
            [[ts(0), 1], [ts(1000), 2], [ts(2000), 3]],
        )

    def test_formula_and_types(self):
        """FS 4.3.2/4.3.10 / L-03: formula, numeric types, non-numeric types.

        Numeric and TIMESTAMP data columns interpolate with the FILL(LINEAR)
        conversion and keep the source column type; BOOL, strings, binary,
        varbinary, geometry and blob columns keep non-NULL values unchanged and
        leave NULL rows NULL.  An empty string is a value, not NULL.

        Catalog:
            - VirtualTable

        Since: v3.5.0.0

        Labels: virtual, time_align, linear, datatype, ci
        """
        type_columns = [
            ("c_bool", "bool"),
            ("c_ts", "timestamp"),
            ("c_tint", "tinyint"),
            ("c_utint", "tinyint unsigned"),
            ("c_sint", "smallint"),
            ("c_usint", "smallint unsigned"),
            ("c_int", "int"),
            ("c_uint", "int unsigned"),
            ("c_bint", "bigint"),
            ("c_ubint", "bigint unsigned"),
            ("c_float", "float"),
            ("c_double", "double"),
            ("c_bin", "binary(8)"),
            ("c_nchar", "nchar(8)"),
            ("c_vbin", "varbinary(8)"),
            ("c_geo", "geometry(64)"),
            ("c_dec", "decimal(10,2)"),
            ("c_dec38", "decimal(38,4)"),
            ("c_blob", "blob"),
        ]
        tdSql.execute("drop table if exists t_types")
        column_ddl = ", ".join(f"{name} {typ}" for name, typ in type_columns)
        tdSql.execute(f"create table t_types(ts timestamp, {column_ddl})")
        null_cells = ", ".join("NULL" for _ in type_columns)
        row0 = (
            "true, "
            f"{ts(0)}, 10, 10, 100, 100, 1000, 1000, 10000, 10000, "
            "1.5, 10.5, 'abc', 'na', 'vb', \"POINT(1.0 1.0)\", "
            "10.50, 1.0000, \"aB\""
        )
        row2 = (
            "false, "
            f"{ts(2000)}, 20, 20, 200, 200, 2000, 2000, 20000, 20000, "
            "4.5, 20.5, 'def', 'nb', 'vd', \"POINT(2.0 2.0)\", "
            "20.50, 3.0000, \"cD\""
        )
        tdSql.execute(
            f"insert into t_types values "
            f"({ts(0)}, {row0}) ({ts(1000)}, {null_cells}) "
            f"({ts(2000)}, {row2}) ({ts(3000)}, {null_cells})"
        )

        tdSql.query("select * from t_types order by ts")
        raw_rows = [list(row) for row in tdSql.queryResult]
        tdSql.checkRows(4)
        assert tdSql.queryCols == 1 + len(type_columns)

        tdSql.query("select * from table(time_align(table t_types, '*:LINEAR:_l')) order by ts")
        tdSql.checkRows(4)
        assert tdSql.queryCols == 1 + len(type_columns), (
            f"expected {1 + len(type_columns)} columns, got {tdSql.queryCols}"
        )
        aligned_rows = [list(row) for row in tdSql.queryResult]

        # Literal values for representative non-numeric raw columns.
        assert bool(raw_rows[0][1]) is True
        assert bool(raw_rows[2][1]) is False
        assert raw_rows[0][19] == bytes.fromhex("6142")   # c_blob "aB"
        assert raw_rows[2][19] == bytes.fromhex("6344")   # c_blob "cD"
        # Row 0 and row 2 (non-NULL current rows) are unchanged for every type;
        # trailing NULL row 3 has no successor and stays NULL.
        for row_index in (0, 2):
            for col_index in range(len(type_columns)):
                got = aligned_rows[row_index][1 + col_index]
                exp = raw_rows[row_index][1 + col_index]
                assert got == exp, (
                    f"row {row_index} col {type_columns[col_index][0]}: {got!r} != {exp!r}"
                )
                if type_columns[col_index][0] in (
                    "c_bool", "c_bin", "c_nchar", "c_vbin", "c_geo", "c_blob"
                ):
                    assert exp is not None, (
                        f"raw non-numeric value missing: row {row_index} "
                        f"{type_columns[col_index][0]}"
                    )
        for col_index in range(len(type_columns)):
            assert aligned_rows[3][1 + col_index] is None, (
                f"trailing row col {type_columns[col_index][0]}: {aligned_rows[3][col_index + 1]!r}"
            )

        # Non-numeric columns are not interpolated: the middle NULL row stays NULL.
        nonnumeric = {"c_bool", "c_bin", "c_nchar", "c_vbin", "c_geo", "c_blob"}
        for col_index, (name, _) in enumerate(type_columns):
            if name in nonnumeric:
                got = aligned_rows[1][1 + col_index]
                assert got is None, f"non-numeric column {name} must stay NULL, got {got!r}"

        # Numeric / TIMESTAMP values at the midpoint: all are exact midpoints.
        self._expect_loose(
            "select ts, cast(c_ts_l as bigint) as c_ts_l, c_tint_l, c_utint_l, "
            "c_sint_l, c_usint_l, c_int_l, c_uint_l, c_bint_l, c_ubint_l, "
            "c_float_l, c_double_l, cast(c_dec_l as double) as c_dec_l, "
            "cast(c_dec38_l as double) as c_dec38_l "
            "from table(time_align(table t_types, '*:LINEAR:_l')) order by ts",
            [
                [ts(0), ts(0), 10, 10, 100, 100, 1000, 1000, 10000, 10000,
                 1.5, 10.5, 10.5, 1.0],
                [ts(1000), ts(1000), 15, 15, 150, 150, 1500, 1500, 15000, 15000,
                 3.0, 15.5, 15.5, 2.0],
                [ts(2000), ts(2000), 20, 20, 200, 200, 2000, 2000, 20000, 20000,
                 4.5, 20.5, 20.5, 3.0],
                [ts(3000), None, None, None, None, None, None, None, None, None,
                 None, None, None, None],
            ],
        )

        # Empty string is a value and is not treated as NULL; no interpolation
        # is attempted for variable-length columns.
        tdSql.execute("drop table if exists t_str")
        tdSql.execute("create table t_str(ts timestamp, s varchar(8))")
        tdSql.execute(f"insert into t_str values ({ts(0)}, 'aa') ({ts(1000)}, NULL) ({ts(2000)}, '')")
        self._expect(
            "select ts, s_l from table(time_align(table t_str, 's:LINEAR:_l')) order by ts",
            [[ts(0), "aa"], [ts(1000), None], [ts(2000), ""]],
        )

        # The same types through a virtual table (BLOB last column excluded:
        # the real-table query above already covers BLOB).
        vtable_types = [item for item in type_columns if item[0] != "c_blob"]
        vtable_ddl = ", ".join(
            f"{name} {typ} from t_types.{name}" for name, typ in vtable_types
        )
        tdSql.execute("drop vtable if exists vt_types_lin")
        tdSql.execute(f"create vtable vt_types_lin(ts timestamp, {vtable_ddl})")
        tdSql.query(
            "select * from table(time_align(table vt_types_lin, '*:LINEAR:_l')) order by ts"
        )
        tdSql.checkRows(4)
        assert tdSql.queryCols == 1 + len(vtable_types), tdSql.queryCols
        vt_rows = [list(row) for row in tdSql.queryResult]
        for row_index in range(4):
            for col_index in range(0, 1 + len(vtable_types)):
                assert vt_rows[row_index][col_index] == aligned_rows[row_index][col_index], (
                    f"vt row {row_index} col {col_index}: "
                    f"{vt_rows[row_index][col_index]!r} != "
                    f"{aligned_rows[row_index][col_index]!r}"
                )

    def test_type_conversion_and_duration_matrix(self):
        """FS 4.3.2/4.3.10 / L-03: non-midpoint conversion with duration.

        Non-divisible interpolation truncates integer/timestamp results toward
        zero (including negative and large BIGINT values), FLOAT/DOUBLE keep
        fractional values, DECIMAL/DECIMAL64 preserve sign and scale, and
        non-numeric types stay NULL on NULL rows.  The same matrix is checked
        with durations whose bounds leave both middle rows valid (2s, closed
        equality on both sides) and invalid (1s, one side out on each row).

        Catalog:
            - VirtualTable

        Since: v3.5.0.0

        Labels: virtual, time_align, linear, datatype, time_range, ci
        """
        columns = (
            "i int, i1 int, ui int unsigned, ut tinyint unsigned, "
            "big bigint, bigv bigint, f float, d double, "
            "dec1 decimal(10,2), dec2 decimal(38,4), t timestamp, "
            "b bool, s varchar(8)"
        )
        left = [
            "0", "0", "0", "0", "0", "0", "0.0", "0.0",
            "0.00", "-0.3000", "0", "true", "'aa'",
        ]
        right = [
            "10", "-10", "10", "10", "10", "-100000000000", "10.0", "10.0",
            "0.30", "0.3000", "3000", "false", "'cc'",
        ]
        nulls = ["NULL"] * len(left)
        tdSql.execute("drop table if exists t_type_dur_lin")
        tdSql.execute(f"create table t_type_dur_lin(ts timestamp, {columns})")
        tdSql.execute(
            "insert into t_type_dur_lin values "
            f"({ts(0)}, {', '.join(left)}) "
            f"({ts(1000)}, {', '.join(nulls)}) "
            f"({ts(2000)}, {', '.join(nulls)}) "
            f"({ts(3000)}, {', '.join(right)})"
        )

        # The suffix slot is also the duration specification; helper builds it
        # explicitly per case below.
        expected_unlimited = [
            [ts(0), 0, 0, 0, 0, 0, 0, 0.0, 0.0, 0.0, -0.3, 0, True, "aa"],
            [ts(1000), 3, -3, 3, 3, 3, -33333333333, 10.0 / 3, 10.0 / 3,
             0.10, -0.10, 1000, None, None],
            [ts(2000), 6, -6, 6, 6, 6, -66666666666, 20.0 / 3, 20.0 / 3,
             0.20, 0.10, 2000, None, None],
            [ts(3000), 10, -10, 10, 10, 10, -100000000000, 10.0, 10.0,
             0.3, 0.3, 3000, False, "cc"],
        ]
        expected_1s = [
            expected_unlimited[0],
            [ts(1000)] + [None] * 13,
            [ts(2000)] + [None] * 13,
            expected_unlimited[3],
        ]

        def rule(duration, suffix):
            spec = f"LINEAR({duration})" if duration else "LINEAR"
            return (
                "select cast(ts as bigint), "
                f"i{suffix}, i1{suffix}, ui{suffix}, ut{suffix}, big{suffix}, "
                f"bigv{suffix}, f{suffix}, d{suffix}, "
                f"cast(dec1{suffix} as double), cast(dec2{suffix} as double), "
                f"cast(t{suffix} as bigint), b{suffix}, s{suffix} "
                "from table(time_align(table t_type_dur_lin, "
                f"'*:{spec}:{suffix}')) order by ts"
            )

        # Non-midpoint unlimited conversion, 2s (both rows pass with closed
        # equality on the far side), and 1s (each row has the other side out).
        self._expect_loose(rule(None, "_l"), expected_unlimited)
        self._expect_loose(rule("2s", "_l2"), expected_unlimited)
        self._expect_loose(rule("1s", "_l1"), expected_1s)

    def test_integer_decimal_precision(self):
        """FS 4.3 / L-03, L-10: exact integer and DECIMAL interpolation.

        Integer, unsigned integer and DECIMAL/DECIMAL64 columns keep exact
        endpoints and intermediate values without a double round-trip:
        constant endpoints preserve boundary values, non-constant endpoints
        above 2^53 and at 38-digit precision stay exact, integer fractions
        truncate toward zero, DECIMAL fractions round half away from zero, and
        DESC scans and LINEAR(duration) ranges produce the same values.

        Catalog:
            - VirtualTable

        Since: v3.5.0.0

        Labels: virtual, time_align, linear, datatype, precision, time_range, ci
        """
        tdSql.execute("drop table if exists t_exact_const")
        tdSql.execute(
            "create table t_exact_const(ts timestamp, b bigint, "
            "u bigint unsigned, dec0 decimal(38,0), dec4 decimal(38,4), "
            "d64 decimal(18,0), d64s decimal(18,2), bmin bigint)"
        )
        const_vals = (
            "9223372036854775807, 18446744073709551615, "
            "'99999999999999999999999999999999999999', "
            "'9999999999999999999999999999999999.9999', "
            "'999999999999999999', '9999999999999999.99', -9223372036854775808"
        )
        const_nulls = "NULL, NULL, NULL, NULL, NULL, NULL, NULL"
        tdSql.execute(
            "insert into t_exact_const values "
            f"({ts(0)}, {const_vals}) ({ts(1000)}, {const_nulls}) "
            f"({ts(2000)}, {const_vals}) ({ts(3000)}, {const_nulls})"
        )
        const_row = [
            9223372036854775807,
            18446744073709551615,
            "99999999999999999999999999999999999999",
            "9999999999999999999999999999999999.9999",
            "999999999999999999",
            "9999999999999999.99",
            -9223372036854775808,
        ]
        const_expected = [
            [ts(0)] + const_row,
            [ts(1000)] + const_row,
            [ts(2000)] + const_row,
            [ts(3000)] + [None] * 7,
        ]
        const_dec_cols = (3, 4, 5, 6)
        const_sql = (
            "select cast(ts as bigint), b_l, u_l, dec0_l, dec4_l, d64_l, d64s_l, bmin_l "
            "from table(time_align(table t_exact_const, '*:LINEAR:_l')) order by ts"
        )
        self._expect_exact(const_sql, const_expected, const_dec_cols)
        self._expect_exact(
            "select cast(ts as bigint), b_l, u_l, dec0_l, dec4_l, d64_l, d64s_l, bmin_l "
            "from table(time_align(table t_exact_const, '*:LINEAR:_l')) order by ts desc",
            list(reversed(const_expected)),
            const_dec_cols,
        )
        # Closed boundary: 1000ms distances fit in 1s exactly, but not in 999ms.
        self._expect_exact(
            "select cast(ts as bigint), b_l, u_l, dec0_l, dec4_l, d64_l, d64s_l, bmin_l "
            "from table(time_align(table t_exact_const, '*:LINEAR(1s):_l')) order by ts",
            const_expected,
            const_dec_cols,
        )
        self._expect_exact(
            "select cast(ts as bigint), b_l, u_l, dec0_l, dec4_l, d64_l, d64s_l, bmin_l "
            "from table(time_align(table t_exact_const, '*:LINEAR(999a):_l')) order by ts",
            [
                [ts(0)] + const_row,
                [ts(1000)] + [None] * 7,
                [ts(2000)] + const_row,
                [ts(3000)] + [None] * 7,
            ],
            const_dec_cols,
        )

        tdSql.execute("drop table if exists t_exact_var")
        tdSql.execute(
            "create table t_exact_var(ts timestamp, b bigint, "
            "u bigint unsigned, dec0 decimal(38,0), dec4 decimal(38,4), "
            "d64 decimal(18,0), d64s decimal(18,2), bneg bigint)"
        )
        left = (
            "9007199254740992, 18446744073709551612, "
            "'10000000000000000000000000000000000000', "
            "'1000000000000000000000000000000000.0001', "
            "'999999999999999996', '0.00', -9223372036854775808"
        )
        right = (
            "9007199254740995, 18446744073709551615, "
            "'10000000000000000000000000000000000003', "
            "'1000000000000000000000000000000000.0004', "
            "'999999999999999999', '0.11', -9223372036854775805"
        )
        nulls = "NULL, NULL, NULL, NULL, NULL, NULL, NULL"
        tdSql.execute(
            "insert into t_exact_var values "
            f"({ts(0)}, {left}) ({ts(1000)}, {nulls}) "
            f"({ts(2000)}, {nulls}) ({ts(3000)}, {right})"
        )
        var_expected = [
            [ts(0), 9007199254740992, 18446744073709551612,
             "10000000000000000000000000000000000000",
             "1000000000000000000000000000000000.0001",
             "999999999999999996", "0.00", -9223372036854775808],
            [ts(1000), 9007199254740993, 18446744073709551613,
             "10000000000000000000000000000000000001",
             "1000000000000000000000000000000000.0002",
             "999999999999999997", "0.04", -9223372036854775807],
            [ts(2000), 9007199254740994, 18446744073709551614,
             "10000000000000000000000000000000000002",
             "1000000000000000000000000000000000.0003",
             "999999999999999998", "0.07", -9223372036854775806],
            [ts(3000), 9007199254740995, 18446744073709551615,
             "10000000000000000000000000000000000003",
             "1000000000000000000000000000000000.0004",
             "999999999999999999", "0.11", -9223372036854775805],
        ]
        var_sql = (
            "select cast(ts as bigint), b_l, u_l, dec0_l, dec4_l, d64_l, d64s_l, bneg_l "
            "from table(time_align(table t_exact_var, '*:LINEAR:_l')) order by ts"
        )
        self._expect_exact(var_sql, var_expected, const_dec_cols)
        self._expect_exact(
            "select cast(ts as bigint), b_l, u_l, dec0_l, dec4_l, d64_l, d64s_l, bneg_l "
            "from table(time_align(table t_exact_var, '*:LINEAR:_l')) order by ts desc",
            list(reversed(var_expected)),
            const_dec_cols,
        )
        self._expect_exact(
            "select cast(ts as bigint), b_l, u_l, dec0_l, dec4_l, d64_l, d64s_l, bneg_l "
            "from table(time_align(table t_exact_var, '*:LINEAR(2s):_l')) order by ts",
            var_expected,
            const_dec_cols,
        )
        self._expect_exact(
            "select cast(ts as bigint), b_l, u_l, dec0_l, dec4_l, d64_l, d64s_l, bneg_l "
            "from table(time_align(table t_exact_var, '*:LINEAR(1s):_l')) order by ts",
            [
                [ts(0), 9007199254740992, 18446744073709551612,
                 "10000000000000000000000000000000000000",
                 "1000000000000000000000000000000000.0001",
                 "999999999999999996", "0.00", -9223372036854775808],
                [ts(1000)] + [None] * 7,
                [ts(2000)] + [None] * 7,
                [ts(3000), 9007199254740995, 18446744073709551615,
                 "10000000000000000000000000000000000003",
                 "1000000000000000000000000000000000.0004",
                 "999999999999999999", "0.11", -9223372036854775805],
            ],
            const_dec_cols,
        )

        tdSql.execute("drop table if exists t_dec_round")
        tdSql.execute(
            "create table t_dec_round(ts timestamp, dpos decimal(18,2), dneg decimal(18,2))"
        )
        tdSql.execute(
            "insert into t_dec_round values "
            f"({ts(0)}, '0.00', '-0.11') ({ts(1000)}, NULL, NULL) "
            f"({ts(2000)}, '0.11', '0.00')"
        )
        self._expect_exact(
            "select cast(ts as bigint), dpos_l, dneg_l "
            "from table(time_align(table t_dec_round, '*:LINEAR:_l')) order by ts",
            [
                [ts(0), "0.00", "-0.11"],
                [ts(1000), "0.06", "-0.06"],
                [ts(2000), "0.11", "0.00"],
            ],
            (1, 2),
        )

    def test_double_opposite_sign_extremes(self):
        """FS 4.3 / L-03, L-10: finite opposite-sign DOUBLE extremes.

        Finite DOUBLE endpoints near +/-DBL_MAX interpolate without overflow:
        midpoint and non-midpoint rows use a stable weighted form, DESC output
        matches ASC, and LINEAR(duration) keeps the same in-range values while
        out-of-range rows stay NULL.

        Catalog:
            - VirtualTable

        Since: v3.5.0.0

        Labels: virtual, time_align, linear, datatype, float, time_range, ci
        """
        tdSql.execute("drop table if exists t_dbl_edge")
        tdSql.execute(
            "create table t_dbl_edge(ts timestamp, dpos double, dneg double)"
        )
        tdSql.execute(
            "insert into t_dbl_edge values "
            f"({ts(0)}, -1e308, 1e308) ({ts(1000)}, NULL, NULL) "
            f"({ts(2000)}, NULL, NULL) ({ts(3000)}, NULL, NULL) "
            f"({ts(4000)}, 1e308, -1e308)"
        )
        full_expected = [
            [ts(0), -1e308, 1e308],
            [ts(1000), -5e307, 5e307],
            [ts(2000), 0.0, 0.0],
            [ts(3000), 5e307, -5e307],
            [ts(4000), 1e308, -1e308],
        ]

        def check_double_rows(sql, expected):
            tdSql.query(sql)
            tdSql.checkRows(len(expected))
            assert tdSql.queryCols == 3, f"{sql}: expected 3 columns, got {tdSql.queryCols}"
            for row_index, exp_row in enumerate(expected):
                got_ts = tdSql.queryResult[row_index][0]
                got_pos = tdSql.queryResult[row_index][1]
                got_neg = tdSql.queryResult[row_index][2]
                assert int(got_ts) == exp_row[0], (
                    f"{sql}: row {row_index} ts {got_ts!r} != {exp_row[0]!r}"
                )
                for col_index, got, exp in (
                    (1, got_pos, exp_row[1]),
                    (2, got_neg, exp_row[2]),
                ):
                    if exp is None:
                        assert got is None, (
                            f"{sql}: row {row_index} col {col_index}: {got!r} != None"
                        )
                    elif exp == 0.0:
                        assert got == 0.0, (
                            f"{sql}: row {row_index} col {col_index}: {got!r} != 0.0"
                        )
                    else:
                        assert got is not None and math.isfinite(got), (
                            f"{sql}: row {row_index} col {col_index}: non-finite {got!r}"
                        )
                        assert math.isclose(got, exp, rel_tol=1e-12), (
                            f"{sql}: row {row_index} col {col_index}: {got!r} != {exp!r}"
                        )

        check_double_rows(
            "select cast(ts as bigint), dpos_l, dneg_l "
            "from table(time_align(table t_dbl_edge, '*:LINEAR:_l')) order by ts",
            full_expected,
        )
        check_double_rows(
            "select cast(ts as bigint), dpos_l, dneg_l "
            "from table(time_align(table t_dbl_edge, '*:LINEAR:_l')) order by ts desc",
            list(reversed(full_expected)),
        )
        check_double_rows(
            "select cast(ts as bigint), dpos_l, dneg_l "
            "from table(time_align(table t_dbl_edge, '*:LINEAR(3s):_l')) order by ts",
            full_expected,
        )
        check_double_rows(
            "select cast(ts as bigint), dpos_l, dneg_l "
            "from table(time_align(table t_dbl_edge, '*:LINEAR(2s):_l')) order by ts",
            [
                [ts(0), -1e308, 1e308],
                [ts(1000), None, None],
                [ts(2000), 0.0, 0.0],
                [ts(3000), None, None],
                [ts(4000), 1e308, -1e308],
            ],
        )

        tdSql.execute("drop table if exists t_dbl_third")
        tdSql.execute("create table t_dbl_third(ts timestamp, d double)")
        tdSql.execute(
            f"insert into t_dbl_third values ({ts(0)}, -1e308) "
            f"({ts(1000)}, NULL) ({ts(3000)}, 1e308)"
        )
        tdSql.query(
            "select cast(ts as bigint), d_l from table(time_align("
            "table t_dbl_third, '*:LINEAR:_l')) order by ts"
        )
        tdSql.checkRows(3)
        got = tdSql.queryResult[1][1]
        assert got is not None and math.isfinite(got), f"non-finite result: {got!r}"
        assert math.isclose(got, -1e308 / 3, rel_tol=1e-12), f"{got!r} != {-1e308 / 3!r}"

    def test_syntax_and_schema(self):
        """FS 4.2 / L-01, L-05, L-06: syntax variants, '*' and output schema.

        Column definition forms with and without suffix/duration, case
        insensitive methods/units, whitespace and quoted identifiers, '*'
        expansion, output_raw schema, default PREV behavior, multiple methods
        and ranges on the same source column, and virtual-table syntax.

        Catalog:
            - VirtualTable

        Since: v3.5.0.0

        Labels: virtual, time_align, linear, syntax, schema, ci
        """
        rows = [[ts(0), 0, 100], [ts(10 * SEC), 10, 200], [ts(20 * SEC), 20, 300]]
        # Four defined forms.
        self._expect(
            "select ts, v from table(time_align(table t_syn, 'v:LINEAR')) order by ts",
            [[ts(0), 0], [ts(10 * SEC), 10], [ts(20 * SEC), 20]],
        )
        self._expect(
            "select ts, v_l from table(time_align(table t_syn, 'v:LINEAR:_l')) order by ts",
            [[ts(0), 0], [ts(10 * SEC), 10], [ts(20 * SEC), 20]],
        )
        self._expect(
            "select ts, v from table(time_align(table t_syn, 'v:LINEAR(10s)')) order by ts",
            [[ts(0), 0], [ts(10 * SEC), 10], [ts(20 * SEC), 20]],
        )
        self._expect(
            "select ts, v_l from table(time_align(table t_syn, 'v:LINEAR(10s):_l')) order by ts",
            [[ts(0), 0], [ts(10 * SEC), 10], [ts(20 * SEC), 20]],
        )
        self._expect(
            "select ts, v_l from table(time_align(table t_syn, 'v:LINEAR(5s):_l')) order by ts",
            [[ts(0), 0], [ts(10 * SEC), None], [ts(20 * SEC), 20]],
        )

        # Case insensitive method/unit and keywords; whitespace trimming;
        # optional spaces around parentheses and separators.
        for definition in (
            "V:linear:_l",
            "v:LiNeAr(10S):_l",
            " v : LINEAR : _l ",
            "v:LINEAR (10s):_l",
            "v:LINEAR( 10s ):_l",
            "`v`:LINEAR:_l",
        ):
            self._expect(
                f"select ts, v_l from table(time_align(table t_syn, '{definition}')) order by ts",
                [[ts(0), 0], [ts(10 * SEC), 10], [ts(20 * SEC), 20]],
            )
        self._expect(
            "SeLeCt ts, v_l FrOm TaBlE(tImE_aLiGn(TaBlE t_syn, 'v:linear:_l')) OrDeR bY ts",
            [[ts(0), 0], [ts(10 * SEC), 10], [ts(20 * SEC), 20]],
        )

        # '*' expands every data column; the primary timestamp is not a source.
        self._expect(
            "select ts, v_l, w_l from table(time_align(table t_syn, '*:LINEAR:_l')) order by ts",
            [[ts(0), 0, 100], [ts(10 * SEC), 10, 200], [ts(20 * SEC), 20, 300]],
        )
        self._expect(
            "select ts, v_l, w_l from table(time_align(table t_syn, '*:LINEAR(10s):_l')) order by ts",
            [[ts(0), 0, 100], [ts(10 * SEC), 10, 200], [ts(20 * SEC), 20, 300]],
        )
        self._expect(
            "select ts, v_l, w_l from table(time_align(table t_syn, '*:LINEAR(5s):_l')) order by ts",
            [[ts(0), 0, 100], [ts(10 * SEC), None, None], [ts(20 * SEC), 20, 300]],
        )

        # output_raw=TRUE puts raw columns first, then aligned columns, per
        # column definition or '*' expansion.
        tdSql.query("select * from table(time_align(table t_syn, TRUE, 'v:LINEAR:_l')) order by ts")
        tdSql.checkRows(3)
        assert tdSql.queryCols == 3, f"expected ts, v, v_l, got {tdSql.queryCols}"
        expected_raw = [
            [ts(0), 0, 0],
            [ts(10 * SEC), None, 10],
            [ts(20 * SEC), 20, 20],
        ]
        for r, row in enumerate(expected_raw):
            for c, value in enumerate(row):
                tdSql.checkData(r, c, value)
        tdSql.query(
            "select * from table(time_align(table t_syn, TRUE, '*:LINEAR:_l')) order by ts"
        )
        tdSql.checkRows(3)
        assert tdSql.queryCols == 5, f"expected ts, v, w, v_l, w_l, got {tdSql.queryCols}"
        expected_all = [
            [ts(0), 0, 100, 0, 100],
            [ts(10 * SEC), None, None, 10, 200],
            [ts(20 * SEC), 20, 300, 20, 300],
        ]
        for r, row in enumerate(expected_all):
            for c, value in enumerate(row):
                tdSql.checkData(r, c, value)

        # Default definitions stay PREV: omitted definitions, 'col', 'col::'.
        self._expect(
            "select ts, v, w from table(time_align(table t_syn)) order by ts",
            [[ts(0), 0, 100], [ts(10 * SEC), 0, 100], [ts(20 * SEC), 20, 300]],
        )
        for definition in ("v", "v:", "v::"):
            self._expect(
                f"select ts, v from table(time_align(table t_syn, '{definition}')) order by ts",
                [[ts(0), 0], [ts(10 * SEC), 0], [ts(20 * SEC), 20]],
            )
        self._expect(
            "select ts, v_p from table(time_align(table t_syn, 'v::_p')) order by ts",
            [[ts(0), 0], [ts(10 * SEC), 0], [ts(20 * SEC), 20]],
        )

        # Multiple ranges/methods on the same source column compute independently.
        self._expect(
            "select ts, v_l, v_l5, v_l10, v_p, v_n from table(time_align(table t_syn, "
            "'v:LINEAR:_l;v:LINEAR(5s):_l5;v:LINEAR(10s):_l10;v:PREV:_p;v:NEXT:_n')) order by ts",
            [
                [ts(0), 0, 0, 0, 0, 0],
                [ts(10 * SEC), 10, None, 10, 0, 20],
                [ts(20 * SEC), 20, 20, 20, 20, 20],
            ],
        )

        # Same syntax works on a virtual table.
        tdSql.execute("drop vtable if exists vt_syn_lin")
        tdSql.execute("create vtable vt_syn_lin(ts timestamp, v int from t_syn.v, w int from t_syn.w)")
        self._expect(
            "select ts, v_l, w_l from table(time_align(table vt_syn_lin, '*:LINEAR:_l')) order by ts",
            rows,
        )

        # Default definitions on the virtual table stay PREV.
        self._expect(
            "select ts, v, w from table(time_align(table vt_syn_lin)) order by ts",
            [[ts(0), 0, 100], [ts(10 * SEC), 0, 100], [ts(20 * SEC), 20, 300]],
        )

        # Different ranges on different source columns are independent.
        self._expect(
            "select ts, v_5, w_10 from table(time_align(table t_syn, "
            "'v:LINEAR(5s):_5;w:LINEAR(10s):_10')) order by ts",
            [
                [ts(0), 0, 100],
                [ts(10 * SEC), None, 200],
                [ts(20 * SEC), 20, 300],
            ],
        )

        # Repeated '*' plus an explicit definition; definition order wins.
        self._expect(
            "select * from table(time_align(table t_syn, '*:LINEAR:_a;v:PREV:_b')) order by ts",
            [
                [ts(0), 0, 100, 0],
                [ts(10 * SEC), 10, 200, 0],
                [ts(20 * SEC), 20, 300, 20],
            ],
        )
        assert [desc[0] for desc in tdSql.cursor.description] == ["ts", "v_a", "w_a", "v_b"]
        self._expect(
            "select * from table(time_align(table t_syn, '*:LINEAR:_a;*:PREV:_b')) order by ts",
            [
                [ts(0), 0, 100, 0, 100],
                [ts(10 * SEC), 10, 200, 0, 100],
                [ts(20 * SEC), 20, 300, 20, 300],
            ],
        )
        assert [desc[0] for desc in tdSql.cursor.description] == [
            "ts", "v_a", "w_a", "v_b", "w_b"
        ]

        # Quoted identifiers may contain the definition separators ':' and ';';
        # doubled backticks escape a backtick.
        tdSql.execute("drop table if exists t_quote_lin")
        tdSql.execute("create table t_quote_lin(ts timestamp, `a:b` int, `c;d` int)")
        tdSql.execute(
            f"insert into t_quote_lin values ({ts(0)}, 1, 2) ({ts(1000)}, NULL, NULL) "
            f"({ts(2000)}, 3, 4)"
        )
        self._expect(
            "select ts, `a:b_l`, `c;d_l` from table(time_align(table t_quote_lin, "
            "'`a:b`:LINEAR:_l;`c;d`:LINEAR:_l')) order by ts",
            [[ts(0), 1, 2], [ts(1000), 2, 3], [ts(2000), 3, 4]],
        )
        tdSql.execute("drop table if exists t_bt_lin")
        tdSql.execute("create table t_bt_lin(ts timestamp, `a``b` int)")
        tdSql.execute(
            f"insert into t_bt_lin values ({ts(0)}, 7) ({ts(1000)}, NULL) ({ts(2000)}, 9)"
        )
        self._expect(
            "select ts, `a``b_l` from table(time_align(table t_bt_lin, '`a``b`:LINEAR:_l')) "
            "order by ts",
            [[ts(0), 7], [ts(1000), 8], [ts(2000), 9]],
        )

        # Quoted cross-database table reference.
        tdSql.execute("use information_schema")
        try:
            self._expect(
                f"select ts, v_l from table(time_align(table `{DB}`.`t_syn`, "
                "'v:LINEAR:_l')) order by ts",
                [[ts(0), 0], [ts(10 * SEC), 10], [ts(20 * SEC), 20]],
            )
        finally:
            tdSql.execute(f"use {DB}")

        # Nested virtual table (a vtable column referencing another vtable).
        tdSql.execute("drop vtable if exists vt_nested_lin")
        tdSql.execute("create vtable vt_nested_lin(ts timestamp, v int from vt_syn_lin.v)")
        self._expect(
            "select ts, v_l from table(time_align(table vt_nested_lin, 'v:LINEAR:_l')) "
            "order by ts",
            [[ts(0), 0], [ts(10 * SEC), 10], [ts(20 * SEC), 20]],
        )

    def test_time_range_basic(self):
        """FS 4.3.3, 9.6 / L-02, L-10: duration bounds both sides (closed).

        LINEAR(duration) requires both the predecessor distance and successor
        distance to be at most duration; equality is valid, either side beyond
        returns NULL without using a farther candidate, and non-NULL rows are
        never changed.  Outer WHERE / LIMIT / DESC do not change the bound.

        Catalog:
            - VirtualTable

        Since: v3.5.0.0

        Labels: virtual, time_align, linear, time_range, ci
        """
        tdSql.execute("drop table if exists t_dr")
        tdSql.execute("create table t_dr(ts timestamp, v int)")
        tdSql.execute(
            f"insert into t_dr values "
            f"({ts(0)}, 100) ({ts(5 * MIN)}, NULL) ({ts(30 * MIN)}, 400)"
        )
        # FS 9.6: query range 10:05-10:08 only; both endpoints are outside it.
        self._expect(
            "select ts, v_l30 from table(time_align(table t_dr, 'v:LINEAR(30m):_l30')) "
            f"where ts >= {ts(5 * MIN)} and ts <= {ts(8 * MIN)} order by ts",
            [[ts(5 * MIN), 150]],
        )
        self._expect(
            "select ts, v_l10 from table(time_align(table t_dr, 'v:LINEAR(10m):_l10')) "
            f"where ts = {ts(5 * MIN)}",
            [[ts(5 * MIN), None]],
        )
        # Closed interval on the successor side: 25m == duration passes,
        # 24m fails.  The predecessor side is 5m in both cases.
        for duration, expected in (
            ("30m", 150),
            ("25m", 150),
            ("24m", None),
            ("10m", None),
            ("5m", None),
            ("0s", None),
        ):
            self._expect(
                f"select ts, v_l from table(time_align(table t_dr, 'v:LINEAR({duration}):_l')) "
                f"where ts = {ts(5 * MIN)}",
                [[ts(5 * MIN), expected]],
            )
        # Non-NULL rows are never replaced, even with duration shorter than a gap.
        self._expect(
            "select ts, v_l from table(time_align(table t_dr, 'v:LINEAR(1s):_l')) order by ts",
            [[ts(0), 100], [ts(5 * MIN), None], [ts(30 * MIN), 400]],
        )
        self._expect(
            "select ts, v_l from table(time_align(table t_dr, 'v:LINEAR:_l')) order by ts",
            [[ts(0), 100], [ts(5 * MIN), 150], [ts(30 * MIN), 400]],
        )

        # Several NULL rows are checked independently against both endpoints.
        tdSql.execute("drop table if exists t_multi_range")
        tdSql.execute("create table t_multi_range(ts timestamp, v int)")
        tdSql.execute(
            f"insert into t_multi_range values "
            f"({ts(0)}, 0) ({ts(2 * MIN)}, NULL) ({ts(4 * MIN)}, NULL) "
            f"({ts(7 * MIN)}, NULL) ({ts(10 * MIN)}, 100)"
        )
        for duration, expected in (
            ("6m", [0, None, 40, None, 100]),
            ("8m", [0, 20, 40, 70, 100]),
            ("7m", [0, None, 40, 70, 100]),
            ("5m", [0, None, None, None, 100]),
            ("2m", [0, None, None, None, 100]),
            ("10m", [0, 20, 40, 70, 100]),
        ):
            self._expect(
                f"select ts, v_l from table(time_align(table t_multi_range, "
                f"'v:LINEAR({duration}):_l')) order by ts",
                [[ts(0), expected[0]], [ts(2 * MIN), expected[1]],
                 [ts(4 * MIN), expected[2]], [ts(7 * MIN), expected[3]],
                 [ts(10 * MIN), expected[4]]],
            )

        # WHERE range is independent from duration and output row filtering.
        self._expect(
            "select ts, v_l from table(time_align(table t_multi_range, 'v:LINEAR(6m):_l')) "
            f"where ts >= {ts(4 * MIN)} and ts <= {ts(7 * MIN)} order by ts",
            [[ts(4 * MIN), 40], [ts(7 * MIN), None]],
        )
        self._expect(
            "select ts, v_l from table(time_align(table t_multi_range, 'v:LINEAR(8m):_l')) "
            f"where ts >= {ts(4 * MIN)} and ts <= {ts(7 * MIN)} order by ts",
            [[ts(4 * MIN), 40], [ts(7 * MIN), 70]],
        )
        self._expect(
            "select ts, v_l from table(time_align(table t_multi_range, 'v:LINEAR(8m):_l')) "
            f"where ts = {ts(2 * MIN)}",
            [[ts(2 * MIN), 20]],
        )
        self._expect(
            "select ts, v_l from table(time_align(table t_multi_range, 'v:LINEAR(7m):_l')) "
            f"where ts = {ts(2 * MIN)}",
            [[ts(2 * MIN), None]],
        )
        self._expect(
            "select ts, v_l from table(time_align(table t_multi_range, 'v:LINEAR(8m):_l')) "
            f"where ts = {ts(2 * MIN)} or ts = {ts(7 * MIN)} order by ts",
            [[ts(2 * MIN), 20], [ts(7 * MIN), 70]],
        )
        self._expect(
            "select ts, v_l from table(time_align(table t_multi_range, 'v:LINEAR(8m):_l')) "
            f"where ts >= {ts(2 * MIN)} and ts <= {ts(7 * MIN)} order by ts desc",
            [[ts(7 * MIN), 70], [ts(4 * MIN), 40], [ts(2 * MIN), 20]],
        )
        self._expect(
            "select ts, v_l from table(time_align(table t_multi_range, 'v:LINEAR(8m):_l')) "
            "order by ts limit 1 offset 1",
            [[ts(2 * MIN), 20]],
        )
        self._expect(
            "select ts, v_l from table(time_align(table t_multi_range, 'v:LINEAR(8m):_l')) "
            "where v_l = 40 order by ts",
            [[ts(4 * MIN), 40]],
        )
        self._expect(
            "select ts, v_l from table(time_align(table t_multi_range, 'v:LINEAR(6m):_l')) "
            "where v_l is null order by ts",
            [[ts(2 * MIN), None], [ts(7 * MIN), None]],
        )

        # Very large gap: unlimited interpolates; generous duration works;
        # closed 5-day boundary works; 4 days fails.
        tdSql.execute("drop table if exists t_far")
        tdSql.execute("create table t_far(ts timestamp, v double)")
        tdSql.execute(
            f"insert into t_far values ({ts(0)}, 0.0) ({ts(5 * DAY)}, NULL) ({ts(10 * DAY)}, 100.0)"
        )
        self._expect_loose(
            "select ts, v_l from table(time_align(table t_far, 'v:LINEAR:_l')) order by ts",
            [[ts(0), 0.0], [ts(5 * DAY), 50.0], [ts(10 * DAY), 100.0]],
        )
        self._expect_loose(
            "select ts, v_l from table(time_align(table t_far, 'v:LINEAR(5d):_l')) order by ts",
            [[ts(0), 0.0], [ts(5 * DAY), 50.0], [ts(10 * DAY), 100.0]],
        )
        self._expect_loose(
            "select ts, v_l from table(time_align(table t_far, 'v:LINEAR(4d):_l')) order by ts",
            [[ts(0), 0.0], [ts(5 * DAY), None], [ts(10 * DAY), 100.0]],
        )
        self._expect_loose(
            "select ts, v_l from table(time_align(table t_far, 'v:LINEAR(5d):_l')) "
            f"where ts = {ts(5 * DAY)}",
            [[ts(5 * DAY), 50.0]],
        )

    def test_time_range_combination_matrix(self):
        """FS 4.3.3/4.3.4 / L-02, L-04: endpoint presence x duration matrix.

        Explicitly enumerates both endpoints present with (1) both distances
        in range, (2) predecessor in range / successor out, (3) predecessor
        out / successor in range, (4) both out, plus closed equality on each
        side and non-NULL pass-through.  Endpoint presence cases with duration
        cover only predecessor, only successor and all-NULL columns.  The
        distance matrix is repeated on a virtual child and a virtual super
        table over the same source.

        Catalog:
            - VirtualTable

        Since: v3.5.0.0

        Labels: virtual, time_align, linear, time_range, edge, ci
        """
        tdSql.execute(f"use {DB}")
        tdSql.execute("drop table if exists t_tr_combo")
        tdSql.execute("drop table if exists t_tr_one_side")
        tdSql.execute("drop table if exists t_tr_all_null")
        tdSql.execute("drop vtable if exists vt_tr_combo")
        tdSql.execute("drop vtable if exists vc_tr_combo")
        tdSql.execute("drop stable if exists vs_tr_combo")

        # ts 0s=0, 10s=NULL, 15s=NULL, 25s=100.
        # At 10s: predecessor 10s away, successor 15s away, linear value 40.
        # At 15s: predecessor 15s away, successor 10s away, linear value 60.
        tdSql.execute("create table t_tr_combo(ts timestamp, v int)")
        tdSql.execute(
            f"insert into t_tr_combo values "
            f"({ts(0)}, 0) ({ts(10 * SEC)}, NULL) ({ts(15 * SEC)}, NULL) "
            f"({ts(25 * SEC)}, 100)"
        )
        tdSql.execute(
            "create vtable vt_tr_combo(ts timestamp, v int from t_tr_combo.v)"
        )
        tdSql.execute(
            "create stable vs_tr_combo(ts timestamp, v int) tags(site int) virtual 1"
        )
        tdSql.execute(
            "create vtable vc_tr_combo(v from t_tr_combo.v) using vs_tr_combo tags(1)"
        )

        def check_combo(table):
            # Unlimited and both distances in range.  duration=15s also checks
            # closed equality: 10s has succ==15s while pred<15s; 15s has
            # pred==15s while succ<15s.  duration=25s has both strictly inside.
            for duration in (None, "25s", "15s"):
                definition = (
                    "v:LINEAR:_l" if duration is None
                    else f"v:LINEAR({duration}):_l"
                )
                self._expect(
                    f"select ts, v_l from table(time_align(table {table}, "
                    f"'{definition}')) where ts = {ts(10 * SEC)}",
                    [[ts(10 * SEC), 40]],
                )
                self._expect(
                    f"select ts, v_l from table(time_align(table {table}, "
                    f"'{definition}')) where ts = {ts(15 * SEC)}",
                    [[ts(15 * SEC), 60]],
                )
            # Predecessor in range, successor out:
            # at 10s, pred=10s <= 14s/10s, succ=15s > 14s/10s.
            # duration=10s also checks equality on the in-range side
            # (pred==10s) while the successor is still out of range.
            for duration in ("14s", "10s"):
                self._expect(
                    f"select ts, v_l from table(time_align(table {table}, "
                    f"'v:LINEAR({duration}):_l')) where ts = {ts(10 * SEC)}",
                    [[ts(10 * SEC), None]],
                )
            # Predecessor out, successor in range:
            # at 15s, pred=15s > 14s/10s, succ=10s <= 14s/10s.
            # duration=10s also checks equality on the in-range side
            # (succ==10s) while the predecessor is out of range.
            for duration in ("14s", "10s"):
                self._expect(
                    f"select ts, v_l from table(time_align(table {table}, "
                    f"'v:LINEAR({duration}):_l')) where ts = {ts(15 * SEC)}",
                    [[ts(15 * SEC), None]],
                )
            # Both distances out of range (9s and 0s are below both 10s/15s).
            for duration in ("9s", "0s"):
                self._expect(
                    f"select ts, v_l from table(time_align(table {table}, "
                    f"'v:LINEAR({duration}):_l')) order by ts",
                    [[ts(0), 0], [ts(10 * SEC), None], [ts(15 * SEC), None],
                     [ts(25 * SEC), 100]],
                )
            # Unlimited interpolation and non-NULL pass-through under 0s.
            self._expect(
                f"select ts, v_l from table(time_align(table {table}, 'v:LINEAR:_l')) "
                "order by ts",
                [[ts(0), 0], [ts(10 * SEC), 40], [ts(15 * SEC), 60],
                 [ts(25 * SEC), 100]],
            )

        check_combo("t_tr_combo")
        check_combo("vt_tr_combo")
        check_combo("vs_tr_combo")

        # Endpoint presence with duration: only successor at 0s (distance 10s)
        # and 5s (distance 5s); only predecessor at 20s (distance 10s) and
        # 25s (distance 15s); 10s is the only non-NULL row.  Every one-sided
        # NULL row stays NULL even when its existing endpoint is inside the
        # duration bound.
        tdSql.execute("create table t_tr_one_side(ts timestamp, v int)")
        tdSql.execute(
            f"insert into t_tr_one_side values "
            f"({ts(0)}, NULL) ({ts(5 * SEC)}, NULL) ({ts(10 * SEC)}, 50) "
            f"({ts(20 * SEC)}, NULL) ({ts(25 * SEC)}, NULL)"
        )
        for definition in (
            "v:LINEAR:_l",
            "v:LINEAR(1s):_l",
            "v:LINEAR(5s):_l",
            "v:LINEAR(10s):_l",
            "v:LINEAR(15s):_l",
            "v:LINEAR(100s):_l",
        ):
            self._expect(
                f"select ts, v_l from table(time_align(table t_tr_one_side, "
                f"'{definition}')) order by ts",
                [[ts(0), None], [ts(5 * SEC), None], [ts(10 * SEC), 50],
                 [ts(20 * SEC), None], [ts(25 * SEC), None]],
            )

        # Neither predecessor nor successor exists (all-NULL column), with and
        # without duration.
        tdSql.execute("create table t_tr_all_null(ts timestamp, v int)")
        tdSql.execute(
            f"insert into t_tr_all_null values "
            f"({ts(0)}, NULL) ({ts(5 * SEC)}, NULL) ({ts(10 * SEC)}, NULL)"
        )
        for definition in (
            "v:LINEAR:_l",
            "v:LINEAR(5s):_l",
            "v:LINEAR(100s):_l",
        ):
            self._expect(
                f"select ts, v_l from table(time_align(table t_tr_all_null, "
                f"'{definition}')) order by ts",
                [[ts(0), None], [ts(5 * SEC), None], [ts(10 * SEC), None]],
            )

    def test_calendar_units(self):
        """FS 4.3.3: calendar units n/q/y and their endpoint base rules.

        q is 3 months and uppercase units are accepted.  Predecessor duration
        is measured from the predecessor timestamp t1; successor duration is
        measured from the current row timestamp t.  Month-end dates verify
        both bases.

        Catalog:
            - VirtualTable

        Since: v3.5.0.0

        Labels: virtual, time_align, linear, time_range, calendar, ci
        """
        # Feb 15 -> Mar 15 is 28 days; Apr 12 is within one month from Mar 15.
        tdSql.execute("drop table if exists t_cal")
        tdSql.execute("create table t_cal(ts timestamp, v double)")
        tdSql.execute(
            f"insert into t_cal values "
            f"({utc_ms(2023, 2, 15)}, 100.0) "
            f"({utc_ms(2023, 3, 15)}, NULL) "
            f"({utc_ms(2023, 4, 12)}, 200.0)"
        )
        mid = utc_ms(2023, 3, 15)
        for duration in ("1n", "1N", "2n", "1q", "3n", "1y", "12n"):
            self._expect_loose(
                f"select ts, v_l from table(time_align(table t_cal, 'v:LINEAR({duration}):_l')) "
                "order by ts",
                [[utc_ms(2023, 2, 15), 100.0], [mid, 150.0], [utc_ms(2023, 4, 12), 200.0]],
            )
        self._expect_loose(
            "select ts, v_l from table(time_align(table t_cal, 'v:LINEAR(0n):_l')) order by ts",
            [[utc_ms(2023, 2, 15), 100.0], [mid, None], [utc_ms(2023, 4, 12), 200.0]],
        )

        # 1q == 3n: successor May 25 is beyond current+2n (May 15) but within
        # current+3n (Jun 15); predecessor base Feb 15+1q is also valid.
        tdSql.execute("drop table if exists t_cal_q")
        tdSql.execute("create table t_cal_q(ts timestamp, v double)")
        tdSql.execute(
            f"insert into t_cal_q values "
            f"({utc_ms(2023, 2, 15)}, 0.0) "
            f"({utc_ms(2023, 3, 15)}, NULL) "
            f"({utc_ms(2023, 5, 25)}, 99.0)"
        )
        self._expect_loose(
            "select ts, v_l from table(time_align(table t_cal_q, 'v:LINEAR(1q):_l')) order by ts",
            [[utc_ms(2023, 2, 15), 0.0], [mid, 28.0], [utc_ms(2023, 5, 25), 99.0]],
        )
        self._expect_loose(
            "select ts, v_l from table(time_align(table t_cal_q, 'v:LINEAR(1Q):_l')) order by ts",
            [[utc_ms(2023, 2, 15), 0.0], [mid, 28.0], [utc_ms(2023, 5, 25), 99.0]],
        )
        self._expect_loose(
            "select ts, v_l from table(time_align(table t_cal_q, 'v:LINEAR(2n):_l')) order by ts",
            [[utc_ms(2023, 2, 15), 0.0], [mid, None], [utc_ms(2023, 5, 25), 99.0]],
        )
        expected_q = [
            [utc_ms(2023, 2, 15), 0.0],
            [mid, 28.0],
            [utc_ms(2023, 5, 25), 99.0],
        ]
        self._expect_loose(
            "select ts, v_l from table(time_align(table t_cal_q, 'v:LINEAR(1q):_l')) order by ts",
            expected_q,
        )
        self._expect_loose(
            "select ts, v_l from table(time_align(table t_cal_q, 'v:LINEAR(3n):_l')) order by ts",
            expected_q,
        )

        # Predecessor base is t1: Jan 31 2024 + 1n == Feb 29 2024 (closed).
        # Using t-1n (Jan 29) would wrongly reject this row.
        tdSql.execute("drop table if exists t_cal_prev_base")
        tdSql.execute("create table t_cal_prev_base(ts timestamp, v double)")
        tdSql.execute(
            f"insert into t_cal_prev_base values "
            f"({utc_ms(2024, 1, 31)}, 0.0) "
            f"({utc_ms(2024, 2, 29)}, NULL) "
            f"({utc_ms(2024, 3, 5)}, 34.0)"
        )
        self._expect_loose(
            "select ts, v_l from table(time_align(table t_cal_prev_base, "
            "'v:LINEAR(1n):_l')) order by ts",
            [[utc_ms(2024, 1, 31), 0.0], [utc_ms(2024, 2, 29), 29.0],
             [utc_ms(2024, 3, 5), 34.0]],
        )

        # Successor base is t: Feb 29 2024 + 1n == Mar 29 2024; Mar 31 is out
        # of range even though Mar 31 - 1n == Feb 29.
        tdSql.execute("drop table if exists t_cal_next_base")
        tdSql.execute("create table t_cal_next_base(ts timestamp, v double)")
        tdSql.execute(
            f"insert into t_cal_next_base values "
            f"({utc_ms(2024, 1, 31)}, 0.0) "
            f"({utc_ms(2024, 2, 29)}, NULL) "
            f"({utc_ms(2024, 3, 31)}, 34.0)"
        )
        self._expect_loose(
            "select ts, v_l from table(time_align(table t_cal_next_base, "
            "'v:LINEAR(1n):_l')) order by ts",
            [[utc_ms(2024, 1, 31), 0.0], [utc_ms(2024, 2, 29), None],
             [utc_ms(2024, 3, 31), 34.0]],
        )
        tdSql.execute("drop table if exists t_cal_next_ok")
        tdSql.execute("create table t_cal_next_ok(ts timestamp, v double)")
        tdSql.execute(
            f"insert into t_cal_next_ok values "
            f"({utc_ms(2024, 1, 31)}, 0.0) "
            f"({utc_ms(2024, 2, 29)}, NULL) "
            f"({utc_ms(2024, 3, 29)}, 58.0)"
        )
        self._expect_loose(
            "select ts, v_l from table(time_align(table t_cal_next_ok, "
            "'v:LINEAR(1n):_l')) order by ts",
            [[utc_ms(2024, 1, 31), 0.0], [utc_ms(2024, 2, 29), 29.0],
             [utc_ms(2024, 3, 29), 58.0]],
        )

        # 1y == 12n on a one-year span.
        tdSql.execute("drop table if exists t_cal_y")
        tdSql.execute("create table t_cal_y(ts timestamp, v double)")
        tdSql.execute(
            f"insert into t_cal_y values "
            f"({utc_ms(2025, 1, 15)}, 10.0) "
            f"({utc_ms(2025, 7, 15)}, NULL) "
            f"({utc_ms(2026, 1, 10)}, 50.0)"
        )
        mid_y = (
            10.0
            + 40.0 * (utc_ms(2025, 7, 15) - utc_ms(2025, 1, 15))
            / (utc_ms(2026, 1, 10) - utc_ms(2025, 1, 15))
        )
        expected_y = [
            [utc_ms(2025, 1, 15), 10.0],
            [utc_ms(2025, 7, 15), mid_y],
            [utc_ms(2026, 1, 10), 50.0],
        ]
        self._expect_loose(
            "select ts, v_l from table(time_align(table t_cal_y, 'v:LINEAR(1Y):_l')) order by ts",
            expected_y,
        )
        self._expect_loose(
            "select ts, v_l from table(time_align(table t_cal_y, 'v:LINEAR(12n):_l')) order by ts",
            expected_y,
        )

    def test_calendar_scan_pruning_and_precision(self):
        """FS 4.3.3/4.3.7 / L-08, L-11: calendar bounds with pruning and precision.

        Month-end successor/predecessor bases are preserved when a query only
        reads a middle row, a prefix, a suffix or a narrow range (scan pruning
        and boundary seeds) on physical, virtual-child and virtual-super
        tables and in both scan orders.  Quarter durations use the same seeds,
        and calendar durations hold on us/ns time axes.

        Catalog:
            - VirtualTable

        Since: v3.5.0.0

        Labels: virtual, time_align, linear, time_range, calendar, precision, ci
        """
        tdSql.execute(f"use {DB}")
        start = utc_ms(2024, 1, 31)
        mid = utc_ms(2024, 2, 29)
        end = utc_ms(2024, 3, 5)

        tdSql.execute("drop table if exists t_cal_scan")
        tdSql.execute("create table t_cal_scan(ts timestamp, v double)")
        tdSql.execute(
            f"insert into t_cal_scan values ({start}, 0.0) ({mid}, NULL) ({end}, 34.0)"
        )
        tdSql.execute("drop vtable if exists vt_cal_scan")
        tdSql.execute(
            "create vtable vt_cal_scan(ts timestamp, v double from t_cal_scan.v)"
        )
        tdSql.execute("drop stable if exists vs_cal_scan")
        tdSql.execute("drop vtable if exists vc_cal_scan")
        tdSql.execute(
            "create stable vs_cal_scan(ts timestamp, v double) tags(site int) virtual 1"
        )
        tdSql.execute(
            "create vtable vc_cal_scan(v from t_cal_scan.v) using vs_cal_scan tags(1)"
        )

        def check_cal_table(table):
            scan = f"table(time_align(table {table}, 'v:LINEAR(1n):_l'))"
            self._expect_loose(
                f"select cast(ts as bigint), v_l from {scan} order by ts",
                [[start, 0.0], [mid, 29.0], [end, 34.0]],
            )
            for clause, expected in (
                (f"where ts = {mid}", [[mid, 29.0]]),
                (
                    f"where ts >= {mid} and ts <= {utc_ms(2024, 3, 1)} order by ts",
                    [[mid, 29.0]],
                ),
                (f"where ts <= {mid} order by ts", [[start, 0.0], [mid, 29.0]]),
                (f"where ts >= {mid} order by ts", [[mid, 29.0], [end, 34.0]]),
                ("order by ts desc", [[end, 34.0], [mid, 29.0], [start, 0.0]]),
                (
                    f"where ts >= {mid} and ts <= {utc_ms(2024, 3, 1)} "
                    "order by ts desc",
                    [[mid, 29.0]],
                ),
            ):
                self._expect_loose(
                    f"select cast(ts as bigint), v_l from {scan} {clause}", expected
                )
            self._expect_loose(
                f"select cast(ts as bigint), v_l from table(time_align(table {table}, "
                "'v:LINEAR(0n):_l')) order by ts",
                [[start, 0.0], [mid, None], [end, 34.0]],
            )
            self._expect_loose(
                f"select cast(ts as bigint), v_l from table(time_align(table {table}, "
                f"'v:LINEAR(0n):_l')) where ts = {mid}",
                [[mid, None]],
            )

        for table in ("t_cal_scan", "vt_cal_scan", "vs_cal_scan"):
            check_cal_table(table)

        # Successor base is the current row: 2024-02-29 + 1n = 2024-03-29, so
        # 2024-03-31 is out of range, while 2024-03-29 is the closed boundary.
        bad_end = utc_ms(2024, 3, 31)
        ok_end = utc_ms(2024, 3, 29)
        for name, end_ts, end_value in (
            ("t_cal_scan_bad", bad_end, 34.0),
            ("t_cal_scan_ok", ok_end, 58.0),
        ):
            tdSql.execute(f"drop table if exists {name}")
            tdSql.execute(f"create table {name}(ts timestamp, v double)")
            tdSql.execute(
                f"insert into {name} values ({start}, 0.0) ({mid}, NULL) ({end_ts}, {end_value})"
            )
        tdSql.execute("drop vtable if exists vt_cal_scan_bad")
        tdSql.execute(
            "create vtable vt_cal_scan_bad(ts timestamp, v double from t_cal_scan_bad.v)"
        )
        for table in ("t_cal_scan_bad", "vt_cal_scan_bad"):
            scan = f"table(time_align(table {table}, 'v:LINEAR(1n):_l'))"
            self._expect_loose(
                f"select cast(ts as bigint), v_l from {scan} order by ts",
                [[start, 0.0], [mid, None], [bad_end, 34.0]],
            )
            self._expect_loose(
                f"select cast(ts as bigint), v_l from {scan} where ts = {mid}",
                [[mid, None]],
            )
            self._expect_loose(
                f"select cast(ts as bigint), v_l from {scan} "
                f"where ts <= {mid} order by ts",
                [[start, 0.0], [mid, None]],
            )
            self._expect_loose(
                f"select cast(ts as bigint), v_l from {scan} "
                f"where ts >= {mid} order by ts desc",
                [[bad_end, 34.0], [mid, None]],
            )
        tdSql.execute("drop vtable if exists vt_cal_scan_ok")
        tdSql.execute(
            "create vtable vt_cal_scan_ok(ts timestamp, v double from t_cal_scan_ok.v)"
        )
        for table in ("t_cal_scan_ok", "vt_cal_scan_ok"):
            scan = f"table(time_align(table {table}, 'v:LINEAR(1n):_l'))"
            self._expect_loose(
                f"select cast(ts as bigint), v_l from {scan} where ts = {mid}",
                [[mid, 29.0]],
            )
            self._expect_loose(
                f"select cast(ts as bigint), v_l from {scan} "
                f"where ts >= {mid} order by ts desc",
                [[ok_end, 58.0], [mid, 29.0]],
            )

        # Quarter duration (1q == 3 months) through a single-point seed.
        q_start = utc_ms(2023, 2, 15)
        q_mid = utc_ms(2023, 3, 15)
        q_end = utc_ms(2023, 5, 25)
        tdSql.execute("drop table if exists t_cal_scan_q")
        tdSql.execute("create table t_cal_scan_q(ts timestamp, v double)")
        tdSql.execute(
            f"insert into t_cal_scan_q values ({q_start}, 0.0) ({q_mid}, NULL) ({q_end}, 99.0)"
        )
        tdSql.execute("drop vtable if exists vt_cal_scan_q")
        tdSql.execute(
            "create vtable vt_cal_scan_q(ts timestamp, v double from t_cal_scan_q.v)"
        )
        for table in ("t_cal_scan_q", "vt_cal_scan_q"):
            self._expect_loose(
                f"select cast(ts as bigint), v_l from table(time_align(table {table}, "
                f"'v:LINEAR(1q):_l')) where ts = {q_mid}",
                [[q_mid, 28.0]],
            )
            self._expect_loose(
                f"select cast(ts as bigint), v_l from table(time_align(table {table}, "
                f"'v:LINEAR(2n):_l')) where ts = {q_mid}",
                [[q_mid, None]],
            )

        # Calendar duration on us/ns precision axes.
        for unit, factor in (("us", 1000), ("ns", 1000000)):
            db = f"ta_align_linear_cal_scan_{unit}"
            tdSql.execute(f"drop database if exists {db}")
            tdSql.execute(f"create database {db} precision '{unit}'")
            tdSql.execute(f"use {db}")
            try:
                p_start = start * factor
                p_mid = mid * factor
                p_end = end * factor
                tdSql.execute("create table t_prec_cal(ts timestamp, v double)")
                tdSql.execute(
                    f"insert into t_prec_cal values "
                    f"({p_start}, 0.0) ({p_mid}, NULL) ({p_end}, 34.0)"
                )
                self._expect_loose(
                    "select cast(ts as bigint), v_l from table(time_align("
                    "table t_prec_cal, 'v:LINEAR(1n):_l')) order by ts",
                    [[p_start, 0.0], [p_mid, 29.0], [p_end, 34.0]],
                    tol=1e-4,
                )
                self._expect_loose(
                    "select cast(ts as bigint), v_l from table(time_align("
                    f"table t_prec_cal, 'v:LINEAR(1n):_l')) where ts = {p_mid}",
                    [[p_mid, 29.0]],
                    tol=1e-4,
                )
            finally:
                tdSql.execute(f"use {DB}")
                tdSql.execute(f"drop database if exists {db}")

    def test_negative_timestamps_and_epoch_linear(self):
        """FS 4.3.3/4.3.7: LINEAR around negative timestamps and epoch zero.

        With a retention window long enough to accept pre-epoch rows,
        interpolation and two-sided duration checks use signed timestamps on
        both sides of 1970-01-01, including asymmetric boundaries, single-point
        scans, DESC delivery and a calendar duration across the epoch; the same
        checks run on virtual child and virtual super tables.

        Catalog:
            - VirtualTable

        Since: v3.5.0.0

        Labels: virtual, time_align, linear, time_range, negative, vtable, ci
        """
        neg_db = "ta_align_linear_neg"
        tdSql.execute(f"drop database if exists {neg_db}")
        tdSql.execute(f"create database {neg_db} keep 365000")
        tdSql.execute(f"use {neg_db}")
        try:
            tdSql.execute("create table t_neg_ts(ts timestamp, v double)")
            tdSql.execute(
                "insert into t_neg_ts values "
                "(-2000, -2.0) (-1000, NULL) (0, NULL) (1000, NULL) (2000, 2.0)"
            )
            tdSql.execute(
                "create vtable vt_neg_ts(ts timestamp, v double from t_neg_ts.v)"
            )
            tdSql.execute(
                "create stable vs_neg_ts(ts timestamp, v double) "
                "tags(site int) virtual 1"
            )
            tdSql.execute(
                "create vtable vc_neg_ts(v from t_neg_ts.v) using vs_neg_ts tags(1)"
            )

            full = [[-2000, -2.0], [-1000, -1.0], [0, 0.0], [1000, 1.0], [2000, 2.0]]

            def check_neg_table(table):
                self._expect_loose(
                    f"select cast(ts as bigint), v_l from table(time_align("
                    f"table {table}, 'v:LINEAR:_l')) order by ts",
                    full,
                )
                # Nearest non-NULL endpoints are -2000 and 2000: row -1000 is
                # (1s from predecessor, 3s from successor), row 0 is (2s, 2s),
                # row 1000 is (3s, 1s).
                self._expect_loose(
                    f"select cast(ts as bigint), v_l from table(time_align("
                    f"table {table}, 'v:LINEAR(1s):_l')) order by ts",
                    [[-2000, -2.0], [-1000, None], [0, None], [1000, None], [2000, 2.0]],
                )
                self._expect_loose(
                    f"select cast(ts as bigint), v_l from table(time_align("
                    f"table {table}, 'v:LINEAR(2s):_l')) order by ts",
                    [[-2000, -2.0], [-1000, None], [0, 0.0], [1000, None], [2000, 2.0]],
                )
                self._expect_loose(
                    f"select cast(ts as bigint), v_l from table(time_align("
                    f"table {table}, 'v:LINEAR(3s):_l')) order by ts",
                    full,
                )
                self._expect_loose(
                    f"select cast(ts as bigint), v_l from table(time_align("
                    f"table {table}, 'v:LINEAR(2s):_l')) where ts = 0",
                    [[0, 0.0]],
                )
                self._expect_loose(
                    f"select cast(ts as bigint), v_l from table(time_align("
                    f"table {table}, 'v:LINEAR(1s):_l')) where ts = 1000",
                    [[1000, None]],
                )
                self._expect_loose(
                    f"select cast(ts as bigint), v_l from table(time_align("
                    f"table {table}, 'v:LINEAR(3s):_l')) where ts = 1000",
                    [[1000, 1.0]],
                )
                self._expect_loose(
                    f"select cast(ts as bigint), v_l from table(time_align("
                    f"table {table}, 'v:LINEAR(2s):_l')) order by ts desc",
                    [
                        [2000, 2.0], [1000, None], [0, 0.0],
                        [-1000, None], [-2000, -2.0],
                    ],
                )

            for table in ("t_neg_ts", "vt_neg_ts", "vs_neg_ts"):
                check_neg_table(table)

            # Epoch-zero timestamp as a single-point target with fixed and
            # calendar durations: both endpoints are one day away.
            day = 86400000
            tdSql.execute("create table t_epoch_lin(ts timestamp, v double)")
            tdSql.execute(
                f"insert into t_epoch_lin values ({-day}, 0.0) (0, NULL) ({day}, 20.0)"
            )
            tdSql.execute(
                "create vtable vt_epoch_lin(ts timestamp, v double from t_epoch_lin.v)"
            )
            for table in ("t_epoch_lin", "vt_epoch_lin"):
                for definition in ("LINEAR", "LINEAR(1n)", "LINEAR(86400s)"):
                    self._expect_loose(
                        f"select cast(ts as bigint), v_l from table(time_align("
                        f"table {table}, 'v:{definition}:_l')) order by ts",
                        [[-day, 0.0], [0, 10.0], [day, 20.0]],
                    )
                    self._expect_loose(
                        f"select cast(ts as bigint), v_l from table(time_align("
                        f"table {table}, 'v:{definition}:_l')) where ts = 0",
                        [[0, 10.0]],
                    )
                self._expect_loose(
                    f"select cast(ts as bigint), v_l from table(time_align("
                    f"table {table}, 'v:LINEAR(86399s):_l')) order by ts",
                    [[-day, 0.0], [0, None], [day, 20.0]],
                )
                self._expect_loose(
                    f"select cast(ts as bigint), v_l from table(time_align("
                    f"table {table}, 'v:LINEAR(86399s):_l')) where ts = 0",
                    [[0, None]],
                )
                self._expect_loose(
                    f"select cast(ts as bigint), v_l from table(time_align("
                    f"table {table}, 'v:LINEAR(1n):_l')) where ts = 0 order by ts desc",
                    [[0, 10.0]],
                )
                self._expect_loose(
                    f"select cast(ts as bigint), v_l from table(time_align("
                    f"table {table}, 'v:LINEAR(1n):_l')) order by ts desc",
                    [[day, 20.0], [0, 10.0], [-day, 0.0]],
                )
        finally:
            tdSql.execute(f"use {DB}")
            tdSql.execute(f"drop database if exists {neg_db}")

    def test_fixed_units_and_precision(self):
        """FS 4.3.3: fixed units b/u/a/s/m/h/d/w and ms/us/ns precision.

        Fixed units convert by the input time axis precision; units below the
        precision round to zero ticks.  The same LINEAR results hold at ms, us
        and ns precision, including duration boundaries and WHERE filtering.

        Catalog:
            - VirtualTable

        Since: v3.5.0.0

        Labels: virtual, time_align, linear, time_range, precision, ci
        """
        # Fixed units: a(ms), s, m, h, d, w on an ms table.
        units = [
            ("a", 1),
            ("s", 1000),
            ("m", 60000),
            ("h", 3600000),
            ("d", 86400000),
            ("w", 604800000),
        ]
        for unit, step in units:
            table = f"t_unit_{unit}"
            tdSql.execute(f"drop table if exists {table}")
            tdSql.execute(f"create table {table}(ts timestamp, v int)")
            cells = " ".join(
                f"({ts(i * step)}, {'NULL' if val is None else val})"
                for i, val in enumerate([1, None, None, None, 9])
            )
            tdSql.execute(f"insert into {table} values {cells}")
            full = [[ts(0), 1], [ts(step), 3], [ts(2 * step), 5],
                    [ts(3 * step), 7], [ts(4 * step), 9]]
            limited = [[ts(0), 1], [ts(step), None], [ts(2 * step), 5],
                       [ts(3 * step), None], [ts(4 * step), 9]]
            self._expect(
                f"select ts, v_l from table(time_align(table {table}, 'v:LINEAR:_l')) order by ts",
                full,
            )
            self._expect(
                f"select ts, v_l from table(time_align(table {table}, "
                f"'v:LINEAR(2{unit}):_l')) order by ts",
                limited,
            )
            self._expect(
                f"select ts, v_l from table(time_align(table {table}, "
                f"'v:LINEAR(4{unit.upper()}):_l')) order by ts",
                full,
            )
            self._expect(
                f"select ts, v_l from table(time_align(table {table}, "
                f"'v:LINEAR(1{unit}):_l')) order by ts",
                [[ts(0), 1], [ts(step), None], [ts(2 * step), None],
                 [ts(3 * step), None], [ts(4 * step), 9]],
            )

        # Units below the ms precision convert to zero ticks.
        tdSql.execute("drop table if exists t_ms_unit")
        tdSql.execute("create table t_ms_unit(ts timestamp, v int)")
        tdSql.execute(
            f"insert into t_ms_unit values "
            f"({ts(0)}, 1) ({ts(1)}, NULL) ({ts(2)}, NULL) ({ts(3)}, NULL) ({ts(4)}, 9)"
        )
        self._expect(
            "select ts, v_l from table(time_align(table t_ms_unit, 'v:LINEAR(2a):_l')) order by ts",
            [[ts(0), 1], [ts(1), None], [ts(2), 5], [ts(3), None], [ts(4), 9]],
        )
        # 2000u == 2ms.
        self._expect(
            "select ts, v_l from table(time_align(table t_ms_unit, 'v:LINEAR(2000u):_l')) order by ts",
            [[ts(0), 1], [ts(1), None], [ts(2), 5], [ts(3), None], [ts(4), 9]],
        )
        for duration in ("500u", "500b", "0s"):
            self._expect(
                f"select ts, v_l from table(time_align(table t_ms_unit, "
                f"'v:LINEAR({duration}):_l')) order by ts",
                [[ts(0), 1], [ts(1), None], [ts(2), None], [ts(3), None], [ts(4), 9]],
            )

        # us and ns precision databases.
        for unit, tpm in (("us", 1000), ("ns", 1000000)):
            prec_db = f"ta_align_linear_prec_{unit}"
            tdSql.execute(f"drop database if exists {prec_db}")
            tdSql.execute(f"create database {prec_db} precision '{unit}'")
            tdSql.execute(f"use {prec_db}")
            try:
                base = BASE_TS * tpm
                step = tpm  # 1 ms in ticks
                tdSql.execute("create table t_prec(ts timestamp, v int)")
                cells = " ".join(
                    f"({base + i * step}, {'NULL' if val is None else val})"
                    for i, val in enumerate([1, None, None, None,9])
                )
                tdSql.execute(f"insert into t_prec values {cells}")
                expected_full = [[base + i * step, v] for i, v in enumerate([1, 3, 5, 7, 9])]
                expected_half = [[base + i * step, v] for i, v in enumerate([1, None, 5, None, 9])]
                self._expect(
                    "select cast(ts as bigint), v_l from table(time_align(table t_prec, "
                    "'v:LINEAR(2a):_l')) order by ts",
                    expected_half,
                )
                self._expect(
                    "select cast(ts as bigint), v_l from table(time_align(table t_prec, "
                    "'v:LINEAR:_l')) order by ts",
                    expected_full,
                )
                self._expect(
                    "select cast(ts as bigint), v_l from table(time_align(table t_prec, "
                    "'v:LINEAR(2a):_l')) "
                    f"where ts = {base + 2 * step}",
                    [[base + 2 * step, 5]],
                )
                if unit == "us":
                    # 2ms in microseconds; 500ns is below the us tick -> 0.
                    self._expect(
                        "select cast(ts as bigint), v_l from table(time_align(table t_prec, "
                        "'v:LINEAR(2000u):_l')) order by ts",
                        expected_half,
                    )
                    self._expect(
                        "select cast(ts as bigint), v_l from table(time_align(table t_prec, "
                        "'v:LINEAR(500b):_l')) order by ts",
                        [[base, 1], [base + step, None], [base + 2 * step, None],
                         [base + 3 * step, None], [base + 4 * step, 9]],
                    )
                    # Tight microsecond ticks: 2u works, 1b (below tick) does not.
                    tdSql.execute("create table t_prec_small(ts timestamp, v int)")
                    cells = " ".join(
                        f"({base + i}, {'NULL' if val is None else val})"
                        for i, val in enumerate([1, None, None, None, 9])
                    )
                    tdSql.execute(f"insert into t_prec_small values {cells}")
                    self._expect(
                        "select cast(ts as bigint), v_l from table(time_align(table t_prec_small, "
                        "'v:LINEAR(2u):_l')) order by ts",
                        [[base, 1], [base + 1, None], [base + 2, 5],
                         [base + 3, None], [base + 4, 9]],
                    )
                    self._expect(
                        "select cast(ts as bigint), v_l from table(time_align(table t_prec_small, "
                        "'v:LINEAR(1b):_l')) order by ts",
                        [[base, 1], [base + 1, None], [base + 2, None],
                         [base + 3, None], [base + 4, 9]],
                    )
                else:
                    # 2ms expressed in nanoseconds.
                    self._expect(
                        "select cast(ts as bigint), v_l from table(time_align(table t_prec, "
                        "'v:LINEAR(2000000b):_l')) order by ts",
                        expected_half,
                    )
                    # Tight nanosecond ticks: 2b works.
                    tdSql.execute("create table t_prec_small(ts timestamp, v int)")
                    cells = " ".join(
                        f"({base + i}, {'NULL' if val is None else val})"
                        for i, val in enumerate([1, None, None, None, 9])
                    )
                    tdSql.execute(f"insert into t_prec_small values {cells}")
                    self._expect(
                        "select cast(ts as bigint), v_l from table(time_align(table t_prec_small, "
                        "'v:LINEAR(2b):_l')) order by ts",
                        [[base, 1], [base + 1, None], [base + 2, 5],
                         [base + 3, None], [base + 4, 9]],
                    )
            finally:
                tdSql.execute(f"use {DB}")
                tdSql.execute(f"drop database if exists {prec_db}")

    def test_query_range_independence(self):
        """FS 4.3.7, 5 / L-08, L-11: WHERE/scan prune/seed and duration.

        Queries over any outer range (single middle points, prefixes, suffixes,
        DESC, LIMIT/OFFSET, OR conditions, aggregates) return the same
        interpolated values as the unfiltered query; boundary seeding and
        duration range expansion both preserve the two-sided endpoints.

        Catalog:
            - VirtualTable

        Since: v3.5.0.0

        Labels: virtual, time_align, linear, filter, seed, ci
        """
        tdSql.execute("drop table if exists t_seed")
        tdSql.execute("create table t_seed(ts timestamp, v int)")
        tdSql.execute(
            f"insert into t_seed values "
            f"({ts(0)}, 0) ({ts(1000)}, NULL) ({ts(2000)}, NULL) "
            f"({ts(3000)}, NULL) ({ts(4000)}, 40)"
        )
        tdSql.execute("drop vtable if exists vt_lin_seed")
        tdSql.execute("create vtable vt_lin_seed(ts timestamp, v int from t_seed.v)")

        def check_source(table):
            full = [[ts(i * 1000), i * 10] for i in range(5)]
            cases = [
                ("", full),
                (f"where ts >= {ts(1000)} and ts <= {ts(3000)}",
                 [[ts(1000), 10], [ts(2000), 20], [ts(3000), 30]]),
                (f"where ts = {ts(1000)}", [[ts(1000), 10]]),
                (f"where ts = {ts(2000)}", [[ts(2000), 20]]),
                (f"where ts = {ts(3000)}", [[ts(3000), 30]]),
                (f"where ts >= {ts(1000)} and ts <= {ts(2000)}",
                 [[ts(1000), 10], [ts(2000), 20]]),
                (f"where ts <= {ts(1000)}", [[ts(0), 0], [ts(1000), 10]]),
                (f"where ts >= {ts(3000)}", [[ts(3000), 30], [ts(4000), 40]]),
                (f"where ts = {ts(0)} or ts = {ts(2000)} or ts = {ts(4000)}",
                 [[ts(0), 0], [ts(2000), 20], [ts(4000), 40]]),
                (f"where ts = {ts(1000)} or ts >= {ts(3000)}",
                 [[ts(1000), 10], [ts(3000), 30], [ts(4000), 40]]),
                (f"where ts != {ts(0)}",
                 [[ts(1000), 10], [ts(2000), 20], [ts(3000), 30], [ts(4000), 40]]),
                (f"where ts between {ts(1000)} and {ts(3000)}",
                 [[ts(1000), 10], [ts(2000), 20], [ts(3000), 30]]),
                (f"where v_l = 20", [[ts(2000), 20]]),
                (f"where v_l >= 20", [[ts(2000), 20], [ts(3000), 30], [ts(4000), 40]]),
            ]
            for where, expected in cases:
                self._expect(
                    f"select ts, v_l from table(time_align(table {table}, 'v:LINEAR:_l')) "
                    f"{where} order by ts",
                    expected,
                )
            self._expect(
                f"select ts, v_l from table(time_align(table {table}, 'v:LINEAR:_l')) "
                f"where ts >= {ts(1000)} and ts <= {ts(3000)} order by ts desc",
                [[ts(3000), 30], [ts(2000), 20], [ts(1000), 10]],
            )
            # LIMIT/OFFSET run after align: endpoints outside the limit are used.
            self._expect(
                f"select ts, v_l from table(time_align(table {table}, 'v:LINEAR:_l')) "
                "order by ts limit 2 offset 1",
                [[ts(1000), 10], [ts(2000), 20]],
            )
            self._expect(
                f"select ts, v_l from table(time_align(table {table}, 'v:LINEAR:_l')) "
                "order by ts desc limit 2",
                [[ts(4000), 40], [ts(3000), 30]],
            )
            # Aggregates over a filtered middle window use range-external endpoints.
            self._expect(
                f"select sum(v_l), count(v_l) from table(time_align(table {table}, "
                f"'v:LINEAR:_l')) where ts >= {ts(1000)} and ts <= {ts(3000)}",
                [[60, 3]],
            )

        check_source("t_seed")
        check_source("vt_lin_seed")

        # Duration range expands the scan on both sides; outer range never
        # shortens duration or removes endpoints.
        tdSql.execute("drop table if exists t_seed_dur")
        tdSql.execute("create table t_seed_dur(ts timestamp, v double)")
        tdSql.execute(
            f"insert into t_seed_dur values "
            f"({ts(0)}, 0.0) ({ts(5000)}, NULL) ({ts(10000)}, 100.0)"
        )
        self._expect_loose(
            "select ts, v_l from table(time_align(table t_seed_dur, 'v:LINEAR(5s):_l')) "
            "order by ts",
            [[ts(0), 0.0], [ts(5000), 50.0], [ts(10000), 100.0]],
        )
        self._expect_loose(
            "select ts, v_l from table(time_align(table t_seed_dur, 'v:LINEAR(5s):_l')) "
            f"where ts = {ts(5000)}",
            [[ts(5000), 50.0]],
        )
        self._expect_loose(
            "select ts, v_l from table(time_align(table t_seed_dur, 'v:LINEAR(4s):_l')) "
            f"where ts = {ts(5000)}",
            [[ts(5000), None]],
        )
        self._expect_loose(
            "select ts, v_l from table(time_align(table t_seed_dur, 'v:LINEAR(5s):_l')) "
            f"where ts >= {ts(5000)} and ts <= {ts(6000)} order by ts",
            [[ts(5000), 50.0]],
        )
        self._expect_loose(
            "select ts, v_l from table(time_align(table t_seed_dur, 'v:LINEAR(5s):_l')) "
            f"where ts <= {ts(5000)} order by ts",
            [[ts(0), 0.0], [ts(5000), 50.0]],
        )
        self._expect_loose(
            "select ts, v_l from table(time_align(table t_seed_dur, 'v:LINEAR(5s):_l')) "
            f"where ts <= {ts(5000)} order by ts desc",
            [[ts(5000), 50.0], [ts(0), 0.0]],
        )
        self._expect_loose(
            "select ts, v_l from table(time_align(table t_seed_dur, 'v:LINEAR(0s):_l')) "
            "order by ts",
            [[ts(0), 0.0], [ts(5000), None], [ts(10000), 100.0]],
        )

    def test_sequences_and_virtual_tables(self):
        """FS 4.3.8/4.3.9 / L-05, L-09: sequence isolation and all input shapes.

        Ordinary/child/super tables, virtual normal tables (single and
        multi-source), and virtual super tables keep per-series state; NULL
        endpoints never cross children.  output_raw schema/order is preserved.

        Catalog:
            - VirtualTable

        Since: v3.5.0.0

        Labels: virtual, time_align, linear, vtable, super_table, ci
        """
        tdSql.execute("drop stable if exists st_lin")
        tdSql.execute("create stable st_lin(ts timestamp, v int) tags(site int)")
        tdSql.execute("create table s1 using st_lin tags(1)")
        tdSql.execute("create table s2 using st_lin tags(2)")
        tdSql.execute("create table s3 using st_lin tags(3)")
        tdSql.execute(
            f"insert into s1 values ({ts(0)}, 10) ({ts(1000)}, NULL) ({ts(2000)}, NULL)"
        )
        tdSql.execute(
            f"insert into s2 values ({ts(0)}, NULL) ({ts(1000)}, NULL) ({ts(2000)}, 20)"
        )
        tdSql.execute(
            f"insert into s3 values ({ts(0)}, 10) ({ts(1000)}, NULL) ({ts(2000)}, 30)"
        )

        expected = [
            [1, ts(0), 10], [1, ts(1000), None], [1, ts(2000), None],
            [2, ts(0), None], [2, ts(1000), None], [2, ts(2000), 20],
            [3, ts(0), 10], [3, ts(1000), 20], [3, ts(2000), 30],
        ]
        self._expect(
            "select site, ts, v_l from table(time_align(table st_lin, 'v:LINEAR:_l')) "
            "order by site, ts",
            expected,
        )
        # Order by ts only (ties across children are mapped by series/timestamp).
        tdSql.query(
            "select site, ts, v_l from table(time_align(table st_lin, 'v:LINEAR:_l')) order by ts"
        )
        tdSql.checkRows(9)
        assert tdSql.queryCols == 3
        got = {(row[0], ts_ms(row[1])): row[2] for row in tdSql.queryResult}
        expected_map = {(r[0], r[1]): r[2] for r in expected}
        assert got == expected_map, f"pushed merge scan leaked across children: {got}"
        # Partition by site preserves one sequence per child and keeps the
        # range per child.
        self._expect(
            "select site, ts, v_l from table(time_align(table st_lin, 'v:LINEAR(2s):_l')) "
            "partition by site order by site, ts",
            expected,
        )
        self._expect(
            "select ts, v_l from table(time_align(table st_lin, 'v:LINEAR:_l')) "
            "where site = 1 order by ts",
            [[ts(0), 10], [ts(1000), None], [ts(2000), None]],
        )

        # Direct child table.
        self._expect(
            "select ts, v_l from table(time_align(table s3, 'v:LINEAR:_l')) order by ts",
            [[ts(0), 10], [ts(1000), 20], [ts(2000), 30]],
        )
        # Child output_raw=TRUE: ts, raw v, aligned v_l (no tag).
        self._expect(
            "select * from table(time_align(table s3, TRUE, 'v:LINEAR:_l')) order by ts",
            [[ts(0), 10, 10], [ts(1000), None, 20], [ts(2000), 30, 30]],
        )
        # Stable output_raw=TRUE: ts, raw v, aligned v_l, tag site at the end.
        tdSql.query(
            "select * from table(time_align(table st_lin, TRUE, 'v:LINEAR:_l')) "
            "order by site, ts"
        )
        assert tdSql.queryCols == 4, f"stable raw columns: {tdSql.queryCols}"
        tdSql.checkRows(9)
        for row_index, row in enumerate(expected):
            tdSql.checkData(row_index, 0, row[1])
            if row[0] == 1:
                raw = [10, None, None][row_index]
            elif row[0] == 2:
                raw = [None, None, 20][row_index - 3]
            else:
                raw = [10, None, 30][row_index - 6]
            tdSql.checkData(row_index, 1, raw)
            tdSql.checkData(row_index, 2, row[2])
            tdSql.checkData(row_index, 3, row[0])

        # Virtual normal table over a real child table.
        tdSql.execute("drop vtable if exists vt_s3_lin")
        tdSql.execute("create vtable vt_s3_lin(ts timestamp, v int from s3.v)")
        self._expect(
            "select ts, v_l from table(time_align(table vt_s3_lin, 'v:LINEAR:_l')) order by ts",
            [[ts(0), 10], [ts(1000), 20], [ts(2000), 30]],
        )
        self._expect(
            "select ts, v_l from table(time_align(table vt_s3_lin, 'v:LINEAR(1s):_l')) "
            f"where ts >= {ts(1000)} and ts <= {ts(2000)} order by ts",
            [[ts(1000), 20], [ts(2000), 30]],
        )
        self._expect(
            "select ts, v_l from table(time_align(table vt_s3_lin, 'v:LINEAR(0s):_l')) "
            f"where ts = {ts(1000)}",
            [[ts(1000), None]],
        )

        # Virtual normal table with two sources: row sets merge on ts and each
        # aligned column keeps its own endpoint state.
        tdSql.execute("drop table if exists m1")
        tdSql.execute("drop table if exists m2")
        tdSql.execute("create table m1(ts timestamp, v int)")
        tdSql.execute("create table m2(ts timestamp, w int)")
        tdSql.execute(f"insert into m1 values ({ts(0)}, 10) ({ts(4000)}, 50)")
        tdSql.execute(f"insert into m2 values ({ts(1000)}, 100) ({ts(3000)}, 300)")
        tdSql.execute("drop vtable if exists vt_mix_lin")
        tdSql.execute("create vtable vt_mix_lin(ts timestamp, v int from m1.v, w int from m2.w)")
        self._expect(
            "select ts, v_l, w_l from table(time_align(table vt_mix_lin, "
            "'v:LINEAR:_l;w:LINEAR:_l')) order by ts",
            [
                [ts(0), 10, None],
                [ts(1000), 20, 100],
                [ts(3000), 40, 300],
                [ts(4000), 50, None],
            ],
        )
        self._expect(
            "select ts, v_l, w_l from table(time_align(table vt_mix_lin, "
            "'v:LINEAR(2s):_l;w:LINEAR:_l')) order by ts",
            [
                [ts(0), 10, None],
                [ts(1000), None, 100],
                [ts(3000), None, 300],
                [ts(4000), 50, None],
            ],
        )

        # Virtual super table: each virtual child is its own series.
        tdSql.execute("drop table if exists sv1")
        tdSql.execute("drop table if exists sv2")
        tdSql.execute("drop table if exists sv3")
        tdSql.execute("create table sv1(ts timestamp, v int)")
        tdSql.execute("create table sv2(ts timestamp, v int)")
        tdSql.execute("create table sv3(ts timestamp, v int)")
        tdSql.execute(f"insert into sv1 values ({ts(0)}, 1) ({ts(1000)}, NULL) ({ts(2000)}, 3)")
        tdSql.execute(f"insert into sv2 values ({ts(0)}, NULL) ({ts(1000)}, NULL) ({ts(2000)}, 20)")
        tdSql.execute(f"insert into sv3 values ({ts(0)}, 10) ({ts(1000)}, NULL) ({ts(2000)}, NULL)")
        tdSql.execute("drop stable if exists vs_lin")
        tdSql.execute("create stable vs_lin(ts timestamp, v int) tags(site int) virtual 1")
        tdSql.execute("drop vtable if exists vc1_lin")
        tdSql.execute("drop vtable if exists vc2_lin")
        tdSql.execute("drop vtable if exists vc3_lin")
        tdSql.execute("create vtable vc1_lin(v from sv1.v) using vs_lin tags(1)")
        tdSql.execute("create vtable vc2_lin(v from sv2.v) using vs_lin tags(2)")
        tdSql.execute("create vtable vc3_lin(v from sv3.v) using vs_lin tags(3)")
        expected_vs = [
            [1, ts(0), 1], [1, ts(1000), 2], [1, ts(2000), 3],
            [2, ts(0), None], [2, ts(1000), None], [2, ts(2000), 20],
            [3, ts(0), 10], [3, ts(1000), None], [3, ts(2000), None],
        ]
        self._expect(
            "select site, ts, v_l from table(time_align(table vs_lin, 'v:LINEAR:_l')) "
            "order by site, ts",
            expected_vs,
        )
        # Interleaved order must not leak state between virtual children.
        tdSql.query(
            "select site, ts, v_l from table(time_align(table vs_lin, 'v:LINEAR:_l')) order by ts"
        )
        tdSql.checkRows(9)
        assert tdSql.queryCols == 3
        got = {(row[0], ts_ms(row[1])): row[2] for row in tdSql.queryResult}
        expected_map = {(r[0], r[1]): r[2] for r in expected_vs}
        assert got == expected_map, f"virtual stable state leaked across children: {got}"
        self._expect(
            "select site, ts, v_l from table(time_align(table vs_lin, 'v:LINEAR(2s):_l')) "
            "partition by site order by site, ts",
            expected_vs,
        )
        # A single middle row must still be seeded per child on both ordinary
        # super-table merge scans and virtual super-table scans.
        self._expect(
            "select site, ts, v_l from table(time_align(table st_lin, 'v:LINEAR:_l')) "
            f"where ts = {ts(1000)} order by site",
            [[1, ts(1000), None], [2, ts(1000), None], [3, ts(1000), 20]],
        )
        self._expect(
            "select site, ts, v_l from table(time_align(table vs_lin, 'v:LINEAR:_l')) "
            f"where ts = {ts(1000)} order by site",
            [[1, ts(1000), 2], [2, ts(1000), None], [3, ts(1000), None]],
        )

        # Direct query on a virtual child table and virtual stable raw schema.
        self._expect(
            "select ts, v_l from table(time_align(table vc1_lin, 'v:LINEAR:_l')) order by ts",
            [[ts(0), 1], [ts(1000), 2], [ts(2000), 3]],
        )
        self._expect(
            "select site, ts, v_l from table(time_align(table vc1_lin, 'v:LINEAR:_l')) "
            "where site = 1 order by ts",
            [[1, ts(0), 1], [1, ts(1000), 2], [1, ts(2000), 3]],
        )
        tdSql.query(
            "select * from table(time_align(table vc1_lin, TRUE, 'v:LINEAR:_l')) order by ts"
        )
        assert tdSql.queryCols == 3, f"virtual child raw columns: {tdSql.queryCols}"
        tdSql.checkRows(3)
        exp_child_raw = [[ts(0), 1, 1], [ts(1000), None, 2], [ts(2000), 3, 3]]
        for r, row in enumerate(exp_child_raw):
            for c, value in enumerate(row):
                tdSql.checkData(r, c, value)

        tdSql.query(
            "select * from table(time_align(table vs_lin, TRUE, 'v:LINEAR:_l')) "
            "order by site, ts"
        )
        assert tdSql.queryCols == 4, f"vstable raw columns: {tdSql.queryCols}"
        tdSql.checkRows(9)
        raw_by_site = {1: [1, None, 3], 2: [None, None, 20], 3: [10, None, None]}
        counts = {1: 0, 2: 0, 3: 0}
        for r in range(9):
            site = expected_vs[r][0]
            idx = counts[site]
            counts[site] += 1
            tdSql.checkData(r, 0, expected_vs[r][1])
            tdSql.checkData(r, 1, raw_by_site[site][idx])
            tdSql.checkData(r, 2, expected_vs[r][2])
            tdSql.checkData(r, 3, site)

        # tbname pseudo column filters one child.
        self._expect(
            "select ts, v_l from table(time_align(table vs_lin, 'v:LINEAR:_l')) "
            "where tbname = 'vc1_lin' order by ts",
            [[ts(0), 1], [ts(1000), 2], [ts(2000), 3]],
        )
        self._expect(
            "select ts, v_l from table(time_align(table st_lin, 'v:LINEAR:_l')) "
            "where tbname = 's3' order by ts",
            [[ts(0), 10], [ts(1000), 20], [ts(2000), 30]],
        )

        # Owned tags on a virtual normal table are selectable/filterable but
        # never part of the TIME_ALIGN output columns.
        tdSql.execute("drop table if exists t_owned_src")
        tdSql.execute("create table t_owned_src(ts timestamp, v int)")
        tdSql.execute(
            f"insert into t_owned_src values ({ts(0)}, 10) ({ts(1000)}, NULL) ({ts(2000)}, 30)"
        )
        tdSql.execute("drop vtable if exists vt_owned_lin")
        tdSql.execute(
            "create vtable vt_owned_lin (ts timestamp, v int from t_owned_src.v) "
            "TAGS (name nchar(16) = 'alpha', cnt int = 7)"
        )
        self._expect(
            "select name, cnt, ts, v_l from table(time_align(table vt_owned_lin, "
            "'v:LINEAR:_l')) where name = 'alpha' and cnt = 7 order by ts",
            [["alpha", 7, ts(0), 10], ["alpha", 7, ts(1000), 20],
             ["alpha", 7, ts(2000), 30]],
        )
        self._expect(
            "select * from table(time_align(table vt_owned_lin, TRUE, 'v:LINEAR:_l')) "
            "order by ts",
            [[ts(0), 10, 10], [ts(1000), None, 20], [ts(2000), 30, 30]],
        )

        # Two children sharing one tag are still two series: PARTITION BY tag
        # must not share LINEAR state between them.
        tdSql.execute("drop stable if exists st_ptag_lin")
        tdSql.execute("create stable st_ptag_lin(ts timestamp, v int) tags(site int)")
        tdSql.execute("create table ptag1 using st_ptag_lin tags(1)")
        tdSql.execute("create table ptag2 using st_ptag_lin tags(1)")
        tdSql.execute(
            f"insert into ptag1 values ({ts(0)}, 1) ({ts(1000)}, NULL) ({ts(2000)}, NULL)"
        )
        tdSql.execute(
            f"insert into ptag2 values ({ts(500)}, 10) ({ts(1500)}, NULL) ({ts(2500)}, 20)"
        )
        self._expect(
            "select site, ts, v_l from table(time_align(table st_ptag_lin, 'v:LINEAR:_l')) "
            "partition by site order by ts",
            [[1, ts(0), 1], [1, ts(500), 10], [1, ts(1000), None],
             [1, ts(1500), 15], [1, ts(2000), None], [1, ts(2500), 20]],
        )

        # '*' expands only data columns on virtual child and virtual stable.
        self._expect(
            "select * from table(time_align(table vs_lin, '*:LINEAR:_l')) order by site, ts",
            [
                [ts(0), 1], [ts(1000), 2], [ts(2000), 3],
                [ts(0), None], [ts(1000), None], [ts(2000), 20],
                [ts(0), 10], [ts(1000), None], [ts(2000), None],
            ],
        )
        self._expect(
            "select * from table(time_align(table vc1_lin, '*:LINEAR:_l')) order by ts",
            [[ts(0), 1], [ts(1000), 2], [ts(2000), 3]],
        )

    def test_composite_primary_key(self):
        """FS 4.3.3/4.3.5: composite primary key rows and strict interval.

        A table with (ts, pk) primary keys orders rows by the composite key.
        Endpoints on the same timestamp do not satisfy the strict interval
        t1 < t < t2 and yield NULL; NULL rows strictly between timestamp
        endpoints are interpolated; state is isolated per child super table.

        Catalog:
            - VirtualTable

        Since: v3.5.0.0

        Labels: virtual, time_align, linear, composite_pk, desc, ci
        """
        tdSql.execute("drop table if exists d_pk_lin")
        tdSql.execute("create table d_pk_lin(ts timestamp, pk int primary key, v int)")
        tdSql.execute(
            f"insert into d_pk_lin values "
            f"({ts(0)}, 1, 10) ({ts(0)}, 2, NULL) ({ts(0)}, 3, 30) "
            f"({ts(1000)}, 1, NULL) ({ts(1000)}, 2, NULL) "
            f"({ts(2000)}, 1, NULL) ({ts(2000)}, 2, 20) "
            f"({ts(3000)}, 1, NULL) ({ts(3000)}, 2, NULL)"
        )
        expected = {
            (ts(0), 1): 10,
            (ts(0), 2): None,
            (ts(0), 3): 30,
            (ts(1000), 1): 25,
            (ts(1000), 2): 25,
            (ts(2000), 1): None,
            (ts(2000), 2): 20,
            (ts(3000), 1): None,
            (ts(3000), 2): None,
        }

        def query_map(sql):
            tdSql.query(sql)
            tdSql.checkRows(len(expected))
            assert tdSql.queryCols == 3, f"{sql}: cols {tdSql.queryCols}"
            out = {}
            for row in tdSql.queryResult:
                out[(ts_ms(row[0]), row[1])] = row[2]
            return out

        got = query_map(
            "select ts, pk, v_l from table(time_align(table d_pk_lin, TRUE, 'pk:PREV:_raw_pk;v:LINEAR:_l')) "
            "order by ts, pk"
        )
        assert got == expected, f"ascending composite key: {got}"
        got = query_map(
            "select ts, pk, v_l from table(time_align(table d_pk_lin, TRUE, 'pk:PREV:_raw_pk;v:LINEAR:_l')) "
            "order by ts desc"
        )
        assert got == expected, f"descending composite key: {got}"

        # Super table with composite-key children: state per child.
        tdSql.execute("drop stable if exists d_pks_lin")
        tdSql.execute("create stable d_pks_lin(ts timestamp, pk int primary key, v int) tags(site int)")
        tdSql.execute("create table dk1_lin using d_pks_lin tags(1)")
        tdSql.execute("create table dk2_lin using d_pks_lin tags(2)")
        tdSql.execute(
            f"insert into dk1_lin values "
            f"({ts(0)}, 1, 10) ({ts(0)}, 2, NULL) ({ts(0)}, 3, 30) "
            f"({ts(1000)}, 1, NULL) ({ts(1000)}, 2, NULL) "
            f"({ts(2000)}, 1, NULL) ({ts(2000)}, 2, 20)"
        )
        tdSql.execute(
            f"insert into dk2_lin values "
            f"({ts(0)}, 1, 110) ({ts(0)}, 2, NULL) ({ts(0)}, 3, 130) "
            f"({ts(1000)}, 1, NULL) ({ts(1000)}, 2, NULL) "
            f"({ts(2000)}, 1, NULL) ({ts(2000)}, 2, 120)"
        )
        tdSql.query(
            "select site, ts, pk, v_l from table(time_align(table d_pks_lin, TRUE, "
            "'pk:PREV:_raw_pk;v:LINEAR:_l')) order by site, ts, pk"
        )
        tdSql.checkRows(14)
        assert tdSql.queryCols == 4
        expected_stable = {
            (1, ts(0), 1): 10, (1, ts(0), 2): None, (1, ts(0), 3): 30,
            (1, ts(1000), 1): 25, (1, ts(1000), 2): 25,
            (1, ts(2000), 1): None, (1, ts(2000), 2): 20,
            (2, ts(0), 1): 110, (2, ts(0), 2): None, (2, ts(0), 3): 130,
            (2, ts(1000), 1): 125, (2, ts(1000), 2): 125,
            (2, ts(2000), 1): None, (2, ts(2000), 2): 120,
        }
        got = {}
        for row in tdSql.queryResult:
            got[(row[0], ts_ms(row[1]), row[2])] = row[3]
        assert got == expected_stable, f"composite super table: {got}"

        # Duration limits on the composite primary key and unordered output.
        expected_zero = dict(expected)
        expected_zero[(ts(1000), 1)] = None
        expected_zero[(ts(1000), 2)] = None
        got = {}
        tdSql.query(
            "select ts, pk, v_l from table(time_align(table d_pk_lin, TRUE, "
            "'pk:PREV:_raw_pk;v:LINEAR(0s):_l'))"
        )
        tdSql.checkRows(len(expected))
        assert tdSql.queryCols == 3
        for row in tdSql.queryResult:
            got[(ts_ms(row[0]), row[1])] = row[2]
        assert got == expected_zero, f"LINEAR(0s) composite key: {got}"
        for duration in ("1s", "2s"):
            got = query_map(
                f"select ts, pk, v_l from table(time_align(table d_pk_lin, TRUE, "
                f"'pk:PREV:_raw_pk;v:LINEAR({duration}):_l')) order by ts, pk"
            )
            assert got == expected, f"LINEAR({duration}) composite key: {got}"
            got = query_map(
                f"select ts, pk, v_l from table(time_align(table d_pk_lin, TRUE, "
                f"'pk:PREV:_raw_pk;v:LINEAR({duration}):_l')) order by ts desc"
            )
            assert got == expected, f"LINEAR({duration}) desc composite key: {got}"
        # Without ORDER BY rows keep the composite-key order and values.
        got = {}
        tdSql.query(
            "select ts, pk, v_l from table(time_align(table d_pk_lin, TRUE, 'pk:PREV:_raw_pk;v:LINEAR:_l'))"
        )
        tdSql.checkRows(len(expected))
        assert tdSql.queryCols == 3
        for row in tdSql.queryResult:
            got[(ts_ms(row[0]), row[1])] = row[2]
        assert got == expected, f"unordered composite key: {got}"
        tdSql.query(
            "explain select ts, v_l from table(time_align(table d_pk_lin, "
            "'v:LINEAR:_l')) order by ts desc"
        )
        assert tdSql.queryRows > 0 and tdSql.queryCols > 0
        plan = "\n".join(str(row[0]) for row in tdSql.queryResult)
        assert plan.strip()
        assert "Sort" not in plan, plan
        # Composite-key super table with the parallel-tables-sort hint.
        self._expect(
            "select /*+ para_tables_sort() */ site, ts, pk, v_l from "
            "table(time_align(table d_pks_lin, TRUE, 'pk:PREV:_raw_pk;v:LINEAR:_l')) "
            f"where ts = {ts(1000)} order by site, pk",
            [
                [1, ts(1000), 1, 25],
                [1, ts(1000), 2, 25],
                [2, ts(1000), 1, 125],
                [2, ts(1000), 2, 125],
            ],
        )

    def test_query_ops_and_desc(self):
        """FS 4.1: aggregates, windows, grouping, JOIN/UNION/subquery, DESC.

        LINEAR columns behave like ordinary aligned columns in later operators:
        aggregates, top/percentile, INTERVAL windows, GROUP BY/HAVING,
        expressions, JOIN, UNION ALL, subqueries, a view over the aligned
        result, ORDER BY and DESC pushed/retained plans, last/first, EXPLAIN
        and EXPLAIN ANALYZE.

        Catalog:
            - VirtualTable

        Since: v3.5.0.0

        Labels: virtual, time_align, linear, query, desc, explain, ci
        """
        tdSql.execute("drop table if exists t_q")
        tdSql.execute("create table t_q(ts timestamp, v int)")
        tdSql.execute(
            f"insert into t_q values "
            f"({ts(0)}, 0) ({ts(1000)}, NULL) ({ts(2000)}, NULL) "
            f"({ts(3000)}, NULL) ({ts(4000)}, 40)"
        )
        tdSql.execute("drop table if exists t_aux")
        tdSql.execute("create table t_aux(ts timestamp, a int)")
        tdSql.execute(
            f"insert into t_aux values "
            f"({ts(0)}, 1) ({ts(1000)}, 2) ({ts(2000)}, 3) ({ts(3000)}, 4) ({ts(4000)}, 5)"
        )

        def plan_of(sql):
            tdSql.query("explain " + sql)
            assert tdSql.queryRows > 0 and tdSql.queryCols > 0
            plan = "\n".join(str(row[0]) for row in tdSql.queryResult)
            assert plan.strip(), f"empty plan for {sql}"
            return plan

        self._expect(
            "select count(v_l), sum(v_l), min(v_l), max(v_l), avg(v_l) from "
            "table(time_align(table t_q, 'v:LINEAR:_l'))",
            [[5, 100, 0, 40, 20]],
        )
        self._expect(
            "select top(v_l, 2) from table(time_align(table t_q, 'v:LINEAR:_l'))",
            [[30], [40]],
        )
        self._expect(
            "select bottom(v_l, 2) from table(time_align(table t_q, 'v:LINEAR:_l'))",
            [[10], [0]],
        )
        self._expect(
            "select count(distinct v_l), count(*), count(v), count(v_l) from "
            "table(time_align(table t_q, TRUE, 'v:LINEAR:_l'))",
            [[5, 5, 2, 5]],
        )
        self._expect(
            "select percentile(v_l, 50) from table(time_align(table t_q, 'v:LINEAR:_l'))",
            [[20]],
        )
        self._expect(
            "select percentile(v_l, 0), percentile(v_l, 25) from "
            "table(time_align(table t_q, 'v:LINEAR:_l'))",
            [[0, 10]],
        )
        self._expect(
            "select ts, v_l + 1 as x from table(time_align(table t_q, 'v:LINEAR:_l')) "
            "order by ts",
            [[ts(i * 1000), i * 10 + 1] for i in range(5)],
        )

        # INTERVAL windows over the aligned column.
        self._expect(
            "select _wstart, count(*), sum(v_l) from table(time_align(table t_q, "
            "'v:LINEAR:_l')) interval(2s) order by _wstart",
            [[ts(0), 2, 10], [ts(2000), 2, 50], [ts(4000), 1, 40]],
        )
        # Per-window raw vs aligned counts, and COUNT_WINDOW over the same rows.
        self._expect(
            "select _wstart, count(*), count(v), count(v_l) from "
            "table(time_align(table t_q, TRUE, 'v:LINEAR:_l')) interval(2s) order by _wstart",
            [[ts(0), 2, 1, 2], [ts(2000), 2, 0, 2], [ts(4000), 1, 1, 1]],
        )
        self._expect(
            "select _wstart, count(*), sum(v_l) from table(time_align(table t_q, "
            "'v:LINEAR:_l')) count_window(2) order by _wstart",
            [[ts(0), 2, 10], [ts(2000), 2, 50], [ts(4000), 1, 40]],
        )

        # GROUP BY / HAVING on a super table.
        tdSql.execute("drop stable if exists st_lin_q")
        tdSql.execute("create stable st_lin_q(ts timestamp, v int) tags(site int)")
        tdSql.execute("create table sq1 using st_lin_q tags(1)")
        tdSql.execute("create table sq2 using st_lin_q tags(2)")
        tdSql.execute(f"insert into sq1 values ({ts(0)}, 1) ({ts(1000)}, NULL) ({ts(2000)}, 3)")
        tdSql.execute(f"insert into sq2 values ({ts(0)}, 10) ({ts(1000)}, NULL) ({ts(2000)}, 30)")
        self._expect(
            "select site, sum(v_l), count(v_l) from table(time_align(table st_lin_q, "
            "'v:LINEAR:_l')) group by site order by site",
            [[1, 6, 3], [2, 60, 3]],
        )
        self._expect(
            "select site, sum(v_l) from table(time_align(table st_lin_q, 'v:LINEAR:_l')) "
            "group by site having sum(v_l) > 10",
            [[2, 60]],
        )

        # JOIN with a plain table.
        self._expect(
            "select t.ts, t.v_l, a.a from table(time_align(table t_q, 'v:LINEAR:_l')) t "
            "join t_aux a on t.ts = a.ts order by t.ts",
            [[ts(i * 1000), i * 10, i + 1] for i in range(5)],
        )
        # UNION ALL through a view (the same pattern as the existing UNION views).
        tdSql.execute("drop view if exists v_lin_union")
        tdSql.execute(
            "create view v_lin_union as select ts, v_l from table(time_align(table t_q, "
            "'v:LINEAR:_l')) union all select ts, a from t_aux"
        )
        self._expect("select count(*) from v_lin_union", [[10]])
        tdSql.execute("drop view if exists v_lin_union")
        self._expect(
            "select s.ts, s.v_l from (select ts, v_l from table(time_align(table t_q, "
            "'v:LINEAR:_l'))) s where s.v_l >= 20 order by s.ts",
            [[ts(2000), 20], [ts(3000), 30], [ts(4000), 40]],
        )
        # DISTINCT.
        self._expect(
            "select distinct v_l from table(time_align(table t_q, 'v:LINEAR:_l')) order by v_l",
            [[0], [10], [20], [30], [40]],
        )

        # GROUP BY / HAVING on aligned and raw columns, and DISTINCT on the
        # raw+aligned pair.
        tdSql.execute("drop table if exists t_gh")
        tdSql.execute("create table t_gh(ts timestamp, v int)")
        tdSql.execute(
            f"insert into t_gh values ({ts(0)}, 0) ({ts(1000)}, NULL) ({ts(2000)}, 20) "
            f"({ts(3000)}, NULL) ({ts(4000)}, 20)"
        )
        self._expect(
            "select v_l, count(*), sum(v_l) from table(time_align(table t_gh, "
            "'v:LINEAR:_l')) group by v_l having count(*) >= 2 order by v_l",
            [[20, 3, 60]],
        )
        self._expect(
            "select v, count(*), sum(v_l) from table(time_align(table t_gh, TRUE, "
            "'v:LINEAR:_l')) group by v order by v",
            [[None, 2, 30], [0, 1, 0], [20, 2, 40]],
        )
        self._expect(
            "select distinct v, v_l from table(time_align(table t_gh, TRUE, "
            "'v:LINEAR:_l')) order by v, v_l",
            [[None, 10], [None, 20], [0, 0], [20, 20]],
        )
        # A raw-column predicate with output_raw=TRUE does not truncate the
        # LINEAR input: the filtered-out raw rows still supply both endpoints.
        self._expect(
            "select ts, v, v_l from table(time_align(table t_gh, TRUE, 'v:LINEAR:_l')) "
            "where v is null order by ts",
            [[ts(1000), None, 10], [ts(3000), None, 20]],
        )

        # LEFT JOIN and IN subquery over LINEAR output.
        self._expect(
            "select t.ts, t.v_l, a.a from table(time_align(table t_q, 'v:LINEAR:_l')) t "
            "left join t_aux a on t.ts = a.ts order by t.ts",
            [[ts(i * 1000), i * 10, i + 1] for i in range(5)],
        )
        self._expect(
            "select ts, v_l from table(time_align(table t_q, 'v:LINEAR:_l')) "
            "where v_l in (select v_l from table(time_align(table t_q, 'v:LINEAR:_l')) "
            "where v_l > 20) order by ts",
            [[ts(3000), 30], [ts(4000), 40]],
        )
        tdSql.execute("drop view if exists v_lin_union2")
        tdSql.execute(
            "create view v_lin_union2 as "
            "select ts, v_l from table(time_align(table t_q, 'v:LINEAR:_l')) union all "
            "select ts, v_l from table(time_align(table t_q, 'v:LINEAR:_l'))"
        )
        self._expect("select count(*) from v_lin_union2", [[10]])
        tdSql.execute("drop view if exists v_lin_union2")

        # A view over the TIME_ALIGN LINEAR result.
        tdSql.execute("drop view if exists v_lin_q")
        tdSql.execute(
            "create view v_lin_q as select * from table(time_align(table t_q, 'v:LINEAR:_l'))"
        )
        self._expect(
            "select ts, v_l from v_lin_q order by ts",
            [[ts(i * 1000), i * 10] for i in range(5)],
        )
        tdSql.execute("drop view if exists v_lin_q")

        # DESC scanning is pushed for plain/virtual/stable scans; values match
        # the ascending result and only row order changes.
        tdSql.execute("drop vtable if exists vt_q_lin")
        tdSql.execute("create vtable vt_q_lin(ts timestamp, v int from t_q.v)")
        self._expect(
            "select ts, v_l from table(time_align(table t_q, 'v:LINEAR:_l')) "
            "order by ts desc",
            [[ts(i * 1000), i * 10] for i in range(4, -1, -1)],
        )
        self._expect(
            "select ts, v_l from table(time_align(table t_q, 'v:LINEAR:_l')) "
            "order by ts desc limit 2",
            [[ts(4000), 40], [ts(3000), 30]],
        )
        self._expect(
            "select ts, v_l from table(time_align(table vt_q_lin, 'v:LINEAR:_l')) "
            "order by ts desc",
            [[ts(i * 1000), i * 10] for i in range(4, -1, -1)],
        )
        for sql in (
            "select ts, v_l from table(time_align(table t_q, 'v:LINEAR:_l')) order by ts desc",
            "select ts, v_l from table(time_align(table vt_q_lin, 'v:LINEAR:_l')) "
            "order by ts desc",
            "select site, ts, v_l from table(time_align(table st_lin_q, 'v:LINEAR:_l')) "
            "order by ts desc",
        ):
            plan = plan_of(sql)
            assert "Sort" not in plan, f"DESC should be pushed into scan: {plan}"
        # ORDER BY an aligned value keeps the sort above the align stage.
        self._expect(
            "select ts, v_l from table(time_align(table t_q, 'v:LINEAR:_l')) "
            "order by v_l desc limit 2",
            [[ts(4000), 40], [ts(3000), 30]],
        )
        plan = plan_of(
            "select ts, v_l from table(time_align(table t_q, 'v:LINEAR:_l')) order by v_l desc"
        )
        assert "Sort" in plan, f"ORDER BY aligned value must sort above align: {plan}"
        # LAST()/FIRST() may request descending scan order.
        self._expect(
            "select last(v_l), first(v_l) from table(time_align(table t_q, 'v:LINEAR:_l'))",
            [[40, 0]],
        )

        # EXPLAIN / EXPLAIN ANALYZE show the expected scan host and no Sort
        # for a plain timestamp-ordered projection.
        for explain in (
            "explain select ts, v_l from table(time_align(table t_q, 'v:LINEAR:_l'))",
            "explain analyze verbose true select ts, v_l from "
            "table(time_align(table t_q, 'v:LINEAR:_l'))",
        ):
            tdSql.query(explain)
            assert tdSql.queryRows > 0 and tdSql.queryCols > 0
            plan = "\n".join(str(row[0]) for row in tdSql.queryResult)
            assert "Table Scan" in plan, plan
            assert "Sort" not in plan, plan

    def test_cross_block_and_duration_scan(self):
        """FS 5 / L-08: interpolation across scan blocks and duration bounds.

        A NULL gap crossing the 4096-row scan block boundary still resolves from
        both endpoints; single-row middle queries seed both sides; LINEAR
        duration bounds work across blocks and release out-of-range rows as
        NULL.

        Catalog:
            - VirtualTable

        Since: v3.5.0.0

        Labels: virtual, time_align, linear, block, time_range, ci
        """
        total = 4200
        tdSql.execute("drop table if exists t_big_lin")
        tdSql.execute("create table t_big_lin(ts timestamp, d double)")
        batch = []
        for i in range(total):
            value = 0.0 if i == 0 else (float(total - 1) if i == total - 1 else None)
            batch.append(f"({ts(i * 1000)}, {'NULL' if value is None else value})")
            if len(batch) == 500:
                tdSql.execute("insert into t_big_lin values " + " ".join(batch))
                batch = []
        if batch:
            tdSql.execute("insert into t_big_lin values " + " ".join(batch))

        self._expect(
            "select count(*), count(d_l), min(d_l), max(d_l) from "
            "table(time_align(table t_big_lin, 'd:LINEAR:_l'))",
            [[total, total, 0.0, float(total - 1)]],
        )
        for row in (0, 1, 2099, 4094, 4095, 4096, 4097, 4198, 4199):
            self._expect_loose(
                "select cast(ts as bigint), d_l from table(time_align(table t_big_lin, "
                f"'d:LINEAR:_l')) where ts = {ts(row * 1000)}",
                [[ts(row * 1000), float(row)]],
            )
        # Query only around the block boundary: both endpoints are outside.
        self._expect_loose(
            "select cast(ts as bigint), d_l from table(time_align(table t_big_lin, "
            "'d:LINEAR:_l')) "
            f"where ts >= {ts(4094 * 1000)} and ts <= {ts(4098 * 1000)} order by ts",
            [[ts(i * 1000), float(i)] for i in range(4094, 4099)],
        )
        self._expect_loose(
            "select cast(ts as bigint), d_l from table(time_align(table t_big_lin, "
            "'d:LINEAR:_l')) order by ts desc limit 3",
            [[ts(i * 1000), float(i)] for i in (4199, 4198, 4197)],
        )

        # Duration boundary across blocks: endpoints at row 0 and row 4096;
        # LINEAR(3000s) keeps rows 1096..3000 (both distances <= 3000s).
        n_dur = 4097
        tdSql.execute("drop table if exists t_big_dur")
        tdSql.execute("create table t_big_dur(ts timestamp, v double)")
        batch = []
        for i in range(n_dur):
            value = 0.0 if i == 0 else (float(n_dur - 1) if i == n_dur - 1 else None)
            batch.append(f"({ts(i * 1000)}, {'NULL' if value is None else value})")
            if len(batch) == 500:
                tdSql.execute("insert into t_big_dur values " + " ".join(batch))
                batch = []
        if batch:
            tdSql.execute("insert into t_big_dur values " + " ".join(batch))

        self._expect(
            "select count(v_l) from table(time_align(table t_big_dur, 'v:LINEAR(3000s):_l'))",
            [[2 + (3000 - 1096 + 1)]],
        )
        self._expect(
            "select count(v_l) from table(time_align(table t_big_dur, 'v:LINEAR:_l'))",
            [[n_dur]],
        )
        for row, expected in (
            (0, 0.0),
            (1095, None),
            (1096, 1096.0),
            (3000, 3000.0),
            (3001, None),
            (4095, None),
            (4096, 4096.0),
        ):
            self._expect_loose(
                "select cast(ts as bigint), v_l from table(time_align(table t_big_dur, "
                f"'v:LINEAR(3000s):_l')) where ts = {ts(row * 1000)}",
                [[ts(row * 1000), expected]],
            )
        self._expect_loose(
            "select cast(ts as bigint), v_l from table(time_align(table t_big_dur, "
            "'v:LINEAR(3000s):_l')) "
            f"where ts >= {ts(1095 * 1000)} and ts <= {ts(1096 * 1000)} order by ts",
            [[ts(1095 * 1000), None], [ts(1096 * 1000), 1096.0]],
        )
        self._expect_loose(
            "select cast(ts as bigint), v_l from table(time_align(table t_big_dur, "
            "'v:LINEAR(3000s):_l')) "
            f"where ts >= {ts(3000 * 1000)} and ts <= {ts(3001 * 1000)} order by ts desc",
            [[ts(3001 * 1000), None], [ts(3000 * 1000), 3000.0]],
        )
        # Query range independence with duration on the large table.
        self._expect_loose(
            "select cast(ts as bigint), v_l from table(time_align(table t_big_dur, "
            f"'v:LINEAR(3000s):_l')) where ts = {ts(2000 * 1000)}",
            [[ts(2000 * 1000), 2000.0]],
        )
        self._expect_loose(
            "select cast(ts as bigint), v_l from table(time_align(table t_big_dur, "
            f"'v:LINEAR(1000s):_l')) where ts = {ts(2000 * 1000)}",
            [[ts(2000 * 1000), None]],
        )

    def test_negative_syntax(self):
        """FS 4.2, 4.3, 11 / L-01, L-02, L-05: syntax and definition errors.

        Unknown methods, invalid durations (empty, negative, decimal, compound,
        missing/unknown unit, overflow, malformed parentheses), primary
        timestamp/tag/nonexistent source columns, duplicate output names,
        output_raw conflicts, colon in suffix, long output names, hidden source
        columns and argument order all keep the documented error codes.

        Catalog:
            - VirtualTable

        Since: v3.5.0.0

        Labels: virtual, time_align, linear, negative, syntax, ci
        """
        tdSql.execute("drop table if exists t_neg")
        tdSql.execute("create table t_neg(ts timestamp, v int, w int)")
        tdSql.execute(
            f"insert into t_neg values ({ts(0)}, 0, 10) ({ts(1000)}, NULL, NULL) "
            f"({ts(2000)}, 20, 30)"
        )
        tdSql.execute("drop stable if exists st_neg")
        tdSql.execute("create stable st_neg(ts timestamp, v int) tags(site int)")
        tdSql.execute("create table sn1_neg using st_neg tags(1)")
        tdSql.execute(f"insert into sn1_neg values ({ts(0)}, 0) ({ts(1000)}, NULL)")

        # Unknown method names.
        for method in ("LINER", "LINEARX", "ALINEAR", "LIN", "LINear2", "LINEAR_", "PREVX"):
            tdSql.error(
                f"select * from table(time_align(table t_neg, 'v:{method}:_a'))",
                PAR_NOT_ALLOWED_FUNC,
            )
        tdSql.error(
            "select * from table(time_align(table t_neg, 'v:LINER(10s):_a'))",
            PAR_NOT_ALLOWED_FUNC,
        )
        tdSql.error(
            "select * from table(time_align(table t_neg, 'v:_a'))",
            PAR_NOT_ALLOWED_FUNC,
        )
        tdSql.error(
            "select * from table(time_align(table t_neg, 'v:(8s):_a'))",
            PAR_NOT_ALLOWED_FUNC,
        )

        # Invalid duration syntax shares PREV/NEXT duration parsing errors.
        bad_durations = [
            "",
            "-1s",
            "+1s",
            "1.5s",
            "1.5m",
            "1m30s",
            "1s30m",
            "10",
            "10x",
            "d",
            "10 m",
            "s",
            "1ss",
            "1s,2s",
            "(1s)",
            "(1s))",
            "((1s))",
            "9223372036854775808s",
            "9999999999999999999999999999999999999999s",
        ]
        for duration in bad_durations:
            tdSql.error(
                f"select * from table(time_align(table t_neg, "
                f"'v:LINEAR({duration}):_a'))",
                PAR_NOT_ALLOWED_FUNC,
            )
        # Malformed method parentheses.
        for token in (
            "v:LINEAR(10s",
            "v:LINEAR10s)",
            "v:LINEAR()",
            "v:LINEAR(()",
            "v:LINEAR(10s)):_a",
        ):
            tdSql.error(
                f"select * from table(time_align(table t_neg, '{token}'))",
                PAR_NOT_ALLOWED_FUNC,
            )

        # Reserved columns and tags cannot be linear-interpolated.
        tdSql.error(
            "select * from table(time_align(table t_neg, 'ts:LINEAR:_a'))",
            PAR_INVALID_COLUMN,
        )
        tdSql.error(
            "select * from table(time_align(table st_neg, 'site:LINEAR:_a'))",
            PAR_INVALID_COLUMN,
        )
        tdSql.error(
            "select * from table(time_align(table sn1_neg, 'site:LINEAR:_a'))",
            PAR_INVALID_COLUMN,
        )
        tdSql.error(
            "select * from table(time_align(table t_neg, 'nocol:LINEAR:_a'))",
            PAR_INVALID_COLUMN,
        )
        # Output name conflicts with a tag column; rejected both with and
        # without output_raw.
        tdSql.execute("drop stable if exists st_tagconf_lin")
        tdSql.execute("create stable st_tagconf_lin(ts timestamp, v int) tags(v_l int)")
        for raw_arg in ("", "TRUE, "):
            tdSql.error(
                f"select * from table(time_align(table st_tagconf_lin, {raw_arg}"
                "'v:LINEAR:_l'))",
                PAR_DUPLICATED_COLUMN,
            )
        # Two source columns producing the same final output name.
        tdSql.execute("drop table if exists t_dup_lin")
        tdSql.execute("create table t_dup_lin(ts timestamp, a int, a_b int)")
        tdSql.error(
            "select * from table(time_align(table t_dup_lin, 'a:LINEAR:_b;a_b:LINEAR'))",
            PAR_DUPLICATED_COLUMN,
        )
        tdSql.execute("drop vtable if exists vt_pkname_lin")
        tdSql.execute("create vtable vt_pkname_lin(ts timestamp, t int from t_neg.v)")
        tdSql.error(
            "select * from table(time_align(table vt_pkname_lin, 't:LINEAR:s'))",
            PAR_DUPLICATED_COLUMN,
        )
        # Quoted identifiers with separators are accepted, but an unterminated
        # quote or a separator inside a quoted suffix is a syntax error.
        tdSql.execute("drop table if exists t_quote_neg_lin")
        tdSql.execute("create table t_quote_neg_lin(ts timestamp, `a:b` int)")
        for definition in (
            "`a:b:LINEAR:_x",
            "`a:b`:LINEAR:`x:y`",
            "`a:b`:LINEAR:`x;y`",
        ):
            tdSql.error(
                f"select * from table(time_align(table t_quote_neg_lin, '{definition}'))",
                PAR_SYNTAX_ERROR,
            )

        # Duplicate output names and output_raw name conflicts.
        for definition in (
            "v:LINEAR:_a;v:LINEAR:_a",
            "v:LINEAR:_a;v:PREV:_a",
            "v:LINEAR:_a;v:LINEAR:_a;w:LINEAR:_b",
        ):
            tdSql.error(
                f"select * from table(time_align(table t_neg, '{definition}'))",
                PAR_DUPLICATED_COLUMN,
            )
        for definition in ("v:LINEAR", "v:LINEAR:", "*:LINEAR", "*:LINEAR:"):
            tdSql.error(
                f"select * from table(time_align(table t_neg, TRUE, '{definition}'))",
                PAR_DUPLICATED_COLUMN,
            )
        # Explicit output_raw duplication with an existing raw column.
        tdSql.error(
            "select * from table(time_align(table t_neg, TRUE, 'v:LINEAR:_a;v:LINEAR:_a'))",
            PAR_DUPLICATED_COLUMN,
        )

        # Suffix with ':' is invalid, not part of the method.
        for definition in (
            "v:LINEAR:_a:b",
            "v:LINEAR(1s):_a:b",
        ):
            tdSql.error(
                f"select * from table(time_align(table t_neg, '{definition}'))",
                PAR_SYNTAX_ERROR,
            )
        # Empty definitions and argument-order/type errors.
        for sql in (
            "select * from table(time_align(table t_neg, ''))",
            "select * from table(time_align(table t_neg, ';'))",
            "select * from table(time_align(table t_neg, 'v:LINEAR:_a;'))",
            "select * from table(time_align(table t_neg, 'v:LINEAR:_a;v:LINEAR:_b', TRUE))",
            "select * from table(time_align(table t_neg, 'v:LINEAR:_a', 'v:LINEAR:_b'))",
            "select * from table(time_align(table t_neg, 123))",
        ):
            tdSql.error(sql, PAR_SYNTAX_ERROR)
        # Output name length limit.
        tdSql.error(
            "select * from table(time_align(table t_neg, "
            f"'v:LINEAR:{'x' * 70}'))",
            PAR_INVALID_COLUMN,
        )
        # Hidden source columns are not readable with output_raw=FALSE.
        tdSql.error(
            "select v from table(time_align(table t_neg, 'w:LINEAR:_w'))",
            PAR_INVALID_COLUMN,
        )
        tdSql.error(
            "select ts from table(time_align(table t_neg, 'v:LINEAR:_l')) where w > 1",
            PAR_INVALID_COLUMN,
        )
        tdSql.error(
            "select sum(w) from table(time_align(table t_neg, 'v:LINEAR:_l'))",
            PAR_INVALID_COLUMN,
        )

    def test_unsupported_inputs_and_positions(self):
        """FS 4.5, 9.3, 11 / L-07, L-09: views, statements and stream rejection.

        View inputs have no primary timestamp and reject LINEAR (with and
        without duration/star/output_raw), while PREV/NEXT on the same view
        keep working.  Existing unsupported statement positions reject LINEAR
        too; stream TIME_ALIGN (PREV-only) rejects LINEAR.

        Catalog:
            - VirtualTable

        Since: v3.5.0.0

        Labels: virtual, time_align, linear, negative, view, stream, ci
        """
        tdSql.execute("drop view if exists vw_lin_src")
        tdSql.execute("drop table if exists t_vsrc_lin")
        tdSql.execute("create table t_vsrc_lin(ts timestamp, v int)")
        tdSql.execute(
            f"insert into t_vsrc_lin values ({ts(0)}, 0) ({ts(1000)}, NULL) ({ts(2000)}, 30)"
        )
        tdSql.execute("create view vw_lin_src as select ts, v from t_vsrc_lin")
        for definition in (
            "v:LINEAR:_l",
            "v:LINEAR(10s):_l",
            "*:LINEAR:_l",
            "v:LINEAR:_l;v:PREV:_p",
        ):
            tdSql.error(
                f"select * from table(time_align(table vw_lin_src, '{definition}'))",
                PAR_NOT_ALLOWED_FUNC,
            )
        tdSql.error(
            "select * from table(time_align(table vw_lin_src, TRUE, 'v:LINEAR:_l'))",
            PAR_NOT_ALLOWED_FUNC,
        )
        # FS 9.3: view over a super table with a WHERE filter.
        tdSql.execute("drop view if exists v_d1001")
        tdSql.execute(
            "create view v_d1001 as select ts, current, phase from meters where groupid = 1"
        )
        tdSql.error(
            "select ts, current_l from table(time_align(table v_d1001, 'current:LINEAR:_l'))",
            PAR_NOT_ALLOWED_FUNC,
        )
        tdSql.error(
            "select ts, current_l from table(time_align(table v_d1001, "
            "'current:LINEAR(10m):_l'))",
            PAR_NOT_ALLOWED_FUNC,
        )
        # Positive control: PREV/NEXT on the same view remain supported.
        self._expect(
            "select ts, v_p, v_n from table(time_align(table vw_lin_src, TRUE, "
            "'ts:PREV:_raw_ts;v:PREV:_p;v:NEXT:_n')) order by ts",
            [
                [ts(0), 0, 0],
                [ts(1000), 0, 30],
                [ts(2000), 30, 30],
            ],
        )

        # Scalar use and DDL/DML positions stay rejected with LINEAR.
        tdSql.error("select time_align(1)", 0x80000374)
        tdSql.execute("drop vtable if exists vt_pos_lin")
        tdSql.execute("create vtable vt_pos_lin(ts timestamp, v int from t_plain.v)")
        tdSql.error(
            "alter vtable vt_pos_lin add column extra int from "
            "table(time_align(table t_plain, 'v:LINEAR:_l'))",
            PAR_SYNTAX_ERROR,
        )
        tdSql.error(
            "delete from table(time_align(table t_plain, 'v:LINEAR:_l'))",
            PAR_SYNTAX_ERROR,
        )
        tdSql.error(
            "select * from table(time_align(table ta_align_linear_no_such, "
            "'v:LINEAR:_l'))",
            0x80002603,
        )

        # Existing unsupported statement positions still reject LINEAR.
        tdSql.error(
            "insert into t_plain select * from table(time_align(table t_plain, "
            "'v:LINEAR:_l'))",
            PAR_INVALID_OPTR_USAGE,
        )
        tdSql.error(
            "create topic ta_lin_topic_fs as select ts, v_l from "
            "table(time_align(table t_plain, 'v:LINEAR:_l'))",
            VTABLE_TOPIC_REJECT,
        )
        tdSql.error(
            "create vtable v_lin_bad(ts timestamp, v int from "
            "table(time_align(table t_plain, 'v:LINEAR:_l')))",
            PAR_SYNTAX_ERROR,
        )
        tdSql.error(
            "select * from table(time_align(table information_schema.ins_tables, "
            "'*:LINEAR:_l'))",
            PAR_INVALID_TABLE_TYPE,
        )

        # Stream TIME_ALIGN supports PREV only.
        tdSql.execute("drop vtable if exists vt_stream_lin")
        tdSql.execute("create vtable vt_stream_lin(ts timestamp, v int from t_plain.v)")
        tdSql.error(
            "create stream ta_lin_stream_fs count_window(1) from "
            "table(time_align(table vt_stream_lin, false, 'v:LINEAR:_l')) into "
            "ta_lin_stream_fs_out as select _twstart as ws, count(*) as n from t_plain",
            STREAM_INVALID_TRIGGER,
        )

    def test_permission(self):
        """FS 6: SELECT privilege is enforced for LINEAR queries.

        A user with only USE is denied the table function; GRANT SELECT on the
        input table allows the LINEAR query; REVOKE denies it again.

        Catalog:
            - VirtualTable

        Since: v3.5.0.0

        Labels: virtual, time_align, linear, negative, auth, ci
        """
        user = "ta_align_linear_perm"
        password = "test12@#*"
        tdSql.execute("drop table if exists t_perm_lin")
        tdSql.execute("create table t_perm_lin(ts timestamp, v int)")
        tdSql.execute(
            f"insert into t_perm_lin values ({ts(0)}, 1) ({ts(1000)}, NULL) ({ts(2000)}, 3)"
        )
        tdSql.execute(f"drop user if exists {user}")
        tdSql.execute(f"create user {user} pass '{password}'")
        tdSql.execute(f"grant use on database {DB} to {user}")
        tdSql.execute("reset query cache")

        kwargs = {"user": user, "password": password}
        if getattr(self, "host", None):
            kwargs["host"] = self.host
        if getattr(self, "port", None):
            kwargs["port"] = self.port
        conn = taos.connect(**kwargs)
        try:
            limited = TDSql()
            limited.init(conn.cursor())
            limited.execute(f"use {DB}")
            limited.error(
                "select ts, v_l from table(time_align(table t_perm_lin, "
                "'v:LINEAR:_l')) limit 1",
                PAR_PERMISSION_DENIED,
            )
            tdSql.execute(f"grant select on table {DB}.t_perm_lin to {user}")
            tdSql.execute("reset query cache")
            limited.query(
                "select ts, v_l from table(time_align(table t_perm_lin, "
                "'v:LINEAR:_l')) order by ts"
            )
            limited.checkRows(3)
            assert limited.queryCols == 2
            for r, row in enumerate([[ts(0), 1], [ts(1000), 2], [ts(2000), 3]]):
                for c, value in enumerate(row):
                    limited.checkData(r, c, value)
            tdSql.execute(f"revoke select on table {DB}.t_perm_lin from {user}")
            tdSql.execute("reset query cache")
            limited.error(
                "select ts, v_l from table(time_align(table t_perm_lin, "
                "'v:LINEAR:_l')) limit 1",
                PAR_PERMISSION_DENIED,
            )
        finally:
            conn.close()
            tdSql.execute(f"drop user if exists {user}")

    def test_large_pending_rows(self):
        """LINEAR pending rows have no fixed upper limit.

        A series with more than one million trailing NULL rows is buffered
        until the input ends and is still returned successfully.  The same
        behavior applies to multiple LINEAR rules and to the virtual
        super-table align hold path.

        Catalog:
            - VirtualTable

        Since: v3.5.0.0

        Labels: virtual, time_align, linear, memory, ci
        """
        table = "t_lin_biggap"
        tdSql.execute(f"drop table if exists {table}")
        tdSql.execute(f"create table {table}(ts timestamp, v int)")
        tdSql.execute(f"insert into {table} values ({ts(0)}, 1)")
        rows = 1000 * 1000 + 100
        batch = []
        for i in range(1, rows):
            batch.append(f"({ts(i * 1000)}, NULL)")
            if len(batch) == 10000:
                tdSql.execute(f"insert into {table} values " + " ".join(batch))
                batch = []
        if batch:
            tdSql.execute(f"insert into {table} values " + " ".join(batch))
        tdSql.query(f"select count(*) from {table}")
        tdSql.checkRows(1)
        assert tdSql.queryCols == 1
        tdSql.checkData(0, 0, rows)
        try:
            tdSql.query(
                f"select count(*), count(v_l) from table(time_align(table {table}, 'v:LINEAR:_l'))"
            )
            tdSql.checkRows(1)
            assert tdSql.queryCols == 2
            tdSql.checkData(0, 0, rows)
            tdSql.checkData(0, 1, 1)
            # Multiple LINEAR rules on the same source are not capped either.
            tdSql.query(
                f"select count(*), count(v_l1), count(v_l2) from table(time_align(table {table}, "
                "'v:LINEAR:_l1;v:LINEAR(10s):_l2'))"
            )
            tdSql.checkRows(1)
            assert tdSql.queryCols == 3
            tdSql.checkData(0, 0, rows)
            tdSql.checkData(0, 1, 1)
            tdSql.checkData(0, 2, 1)
            # Virtual super table scans use their own align hold path.
            tdSql.execute(
                "drop stable if exists vs_biggap_lin"
            )
            tdSql.execute(
                "create stable vs_biggap_lin(ts timestamp, v int) "
                "tags(site int) virtual 1"
            )
            tdSql.execute(
                f"create vtable vc_biggap_lin(v from {table}.v) "
                "using vs_biggap_lin tags(1)"
            )
            tdSql.query(
                "select count(*), count(v_l) from table(time_align(table vs_biggap_lin, "
                "'v:LINEAR:_l'))"
            )
            tdSql.checkRows(1)
            assert tdSql.queryCols == 2
            tdSql.checkData(0, 0, rows)
            tdSql.checkData(0, 1, 1)
        finally:
            tdSql.execute("drop vtable if exists vc_biggap_lin")
            tdSql.execute("drop stable if exists vs_biggap_lin")
            tdSql.execute(f"drop table if exists {table}")

    def test_vtable_permission(self):
        """FS 6: SELECT privilege is enforced for a virtual table LINEAR query.

        A user with only USE is denied the table function; GRANT SELECT on the
        virtual table allows the LINEAR query; REVOKE denies it again.

        Catalog:
            - VirtualTable

        Since: v3.5.0.0

        Labels: virtual, time_align, linear, negative, auth, vtable, ci
        """
        user = "ta_align_linear_vperm"
        password = "test12@#*"
        tdSql.execute("drop table if exists t_vperm_src")
        tdSql.execute("create table t_vperm_src(ts timestamp, v int)")
        tdSql.execute(
            f"insert into t_vperm_src values ({ts(0)}, 1) ({ts(1000)}, NULL) ({ts(2000)}, 3)"
        )
        tdSql.execute("drop vtable if exists vt_vperm_lin")
        tdSql.execute("create vtable vt_vperm_lin(ts timestamp, v int from t_vperm_src.v)")
        tdSql.execute(f"drop user if exists {user}")
        tdSql.execute(f"create user {user} pass '{password}'")
        tdSql.execute(f"grant use on database {DB} to {user}")
        tdSql.execute("reset query cache")

        kwargs = {"user": user, "password": password}
        if getattr(self, "host", None):
            kwargs["host"] = self.host
        if getattr(self, "port", None):
            kwargs["port"] = self.port
        conn = taos.connect(**kwargs)
        try:
            limited = TDSql()
            limited.init(conn.cursor())
            limited.execute(f"use {DB}")
            limited.error(
                "select ts, v_l from table(time_align(table vt_vperm_lin, "
                "'v:LINEAR:_l')) limit 1",
                PAR_PERMISSION_DENIED,
            )
            tdSql.execute(f"grant select on table {DB}.vt_vperm_lin to {user}")
            tdSql.execute("reset query cache")
            limited.query(
                "select ts, v_l from table(time_align(table vt_vperm_lin, "
                "'v:LINEAR:_l')) order by ts"
            )
            limited.checkRows(3)
            assert limited.queryCols == 2
            for r, row in enumerate([[ts(0), 1], [ts(1000), 2], [ts(2000), 3]]):
                for c, value in enumerate(row):
                    limited.checkData(r, c, value)
            tdSql.execute(f"revoke select on table {DB}.vt_vperm_lin from {user}")
            tdSql.execute("reset query cache")
            limited.error(
                "select ts, v_l from table(time_align(table vt_vperm_lin, "
                "'v:LINEAR:_l')) limit 1",
                PAR_PERMISSION_DENIED,
            )
        finally:
            conn.close()
            tdSql.execute(f"drop user if exists {user}")

    def test_desc_partition_matrix(self):
        """FS 4.1: DESC delivery and PARTITION BY across scan hosts.

        LINEAR values are independent of scan/output direction on plain
        tables, merge scans, multi-source virtual tables and virtual super
        tables; DESCRIPTION pushdown keeps the merged scans sort-free, while
        PARTITION BY tag/tbname keeps a Sort above per-child state.

        Catalog:
            - VirtualTable

        Since: v3.5.0.0

        Labels: virtual, time_align, linear, desc, partition, ci
        """
        def plan_of(sql):
            tdSql.query("explain " + sql)
            assert tdSql.queryRows > 0 and tdSql.queryCols > 0
            plan = "\n".join(str(row[0]) for row in tdSql.queryResult)
            assert plan.strip(), f"empty plan for {sql}"
            return plan

        tdSql.execute("drop table if exists t_desc_lin")
        tdSql.execute("create table t_desc_lin(ts timestamp, v int)")
        tdSql.execute(
            f"insert into t_desc_lin values ({ts(0)}, 0) ({ts(1000)}, NULL) "
            f"({ts(2000)}, NULL) ({ts(3000)}, NULL) ({ts(4000)}, 40)"
        )
        self._expect(
            "select ts, v_l from table(time_align(table t_desc_lin, 'v:LINEAR:_l')) "
            "order by ts desc",
            [[ts(4000), 40], [ts(3000), 30], [ts(2000), 20],
             [ts(1000), 10], [ts(0), 0]],
        )
        assert "Sort" not in plan_of(
            "select ts, v_l from table(time_align(table t_desc_lin, 'v:LINEAR:_l')) "
            "order by ts desc"
        )
        # Closed duration bound in DESC delivery.
        self._expect(
            "select ts, v_l from table(time_align(table t_desc_lin, 'v:LINEAR(2s):_l')) "
            "order by ts desc",
            [[ts(4000), 40], [ts(3000), None], [ts(2000), 20],
             [ts(1000), None], [ts(0), 0]],
        )

        # Ordinary super table merge scan: values and partition-by sorts.
        tdSql.execute("drop stable if exists st_desc_lin")
        tdSql.execute("create stable st_desc_lin(ts timestamp, v int) tags(site int)")
        tdSql.execute("create table sd1 using st_desc_lin tags(1)")
        tdSql.execute("create table sd2 using st_desc_lin tags(2)")
        tdSql.execute(f"insert into sd1 values ({ts(0)}, 10) ({ts(1000)}, NULL) ({ts(2000)}, 30)")
        tdSql.execute(f"insert into sd2 values ({ts(0)}, NULL) ({ts(1000)}, 10) ({ts(2000)}, 20)")
        expected_map = {
            (1, ts(0)): 10, (1, ts(1000)): 20, (1, ts(2000)): 30,
            (2, ts(0)): None, (2, ts(1000)): 10, (2, ts(2000)): 20,
        }
        tdSql.query(
            "select site, ts, v_l from table(time_align(table st_desc_lin, 'v:LINEAR:_l')) "
            "order by ts desc"
        )
        tdSql.checkRows(6)
        assert tdSql.queryCols == 3
        got = {(row[0], ts_ms(row[1])): row[2] for row in tdSql.queryResult}
        assert got == expected_map, got
        assert "Sort" not in plan_of(
            "select ts, v_l from table(time_align(table st_desc_lin, "
            "'v:LINEAR:_l')) order by ts desc"
        )
        self._expect(
            "select site, ts, v_l from table(time_align(table st_desc_lin, 'v:LINEAR:_l')) "
            "partition by site order by site, ts desc",
            [[1, ts(2000), 30], [1, ts(1000), 20], [1, ts(0), 10],
             [2, ts(2000), 20], [2, ts(1000), 10], [2, ts(0), None]],
        )
        assert "Sort" in plan_of(
            "select site, ts, v_l from table(time_align(table st_desc_lin, "
            "'v:LINEAR:_l')) partition by site order by site, ts desc"
        )
        self._expect(
            "select tbname, ts, v_l from table(time_align(table st_desc_lin, "
            "'v:LINEAR:_l')) partition by tbname order by tbname, ts desc",
            [["sd1", ts(2000), 30], ["sd1", ts(1000), 20], ["sd1", ts(0), 10],
             ["sd2", ts(2000), 20], ["sd2", ts(1000), 10], ["sd2", ts(0), None]],
        )
        assert "Sort" in plan_of(
            "select tbname, ts, v_l from table(time_align(table st_desc_lin, "
            "'v:LINEAR:_l')) partition by tbname order by tbname, ts desc"
        )
        self._expect(
            "select ts, v_l from table(time_align(table st_desc_lin, 'v:LINEAR:_l')) "
            "where site = 1 order by ts desc",
            [[ts(2000), 30], [ts(1000), 20], [ts(0), 10]],
        )

        # Multi-source virtual table: DESC is pushed into the VirtualScan.
        tdSql.execute("drop table if exists dm1_lin")
        tdSql.execute("drop table if exists dm2_lin")
        tdSql.execute("create table dm1_lin(ts timestamp, v int)")
        tdSql.execute("create table dm2_lin(ts timestamp, w int)")
        tdSql.execute(f"insert into dm1_lin values ({ts(0)}, 10) ({ts(4000)}, 50)")
        tdSql.execute(f"insert into dm2_lin values ({ts(1000)}, 100) ({ts(3000)}, 300)")
        tdSql.execute("drop vtable if exists dmix_desc_lin")
        tdSql.execute(
            "create vtable dmix_desc_lin(ts timestamp, v int from dm1_lin.v, "
            "w int from dm2_lin.w)"
        )
        self._expect(
            "select ts, v_l, w_l from table(time_align(table dmix_desc_lin, "
            "'v:LINEAR:_l;w:LINEAR:_l')) order by ts desc",
            [[ts(4000), 50, None], [ts(3000), 40, 300],
             [ts(1000), 20, 100], [ts(0), 10, None]],
        )
        assert "Sort" not in plan_of(
            "select ts, v_l from table(time_align(table dmix_desc_lin, "
            "'v:LINEAR:_l')) order by ts desc"
        )
        self._expect(
            "select ts, v_l, w_l from table(time_align(table dmix_desc_lin, "
            "'v:LINEAR:_l;w:LINEAR:_l')) order by ts desc limit 3",
            [[ts(4000), 50, None], [ts(3000), 40, 300], [ts(1000), 20, 100]],
        )

        # Virtual super table: per-child state and the retained outer sort.
        tdSql.execute("drop table if exists svd1_lin")
        tdSql.execute("drop table if exists svd2_lin")
        tdSql.execute("create table svd1_lin(ts timestamp, v int)")
        tdSql.execute("create table svd2_lin(ts timestamp, v int)")
        tdSql.execute(f"insert into svd1_lin values ({ts(0)}, 1) ({ts(1000)}, NULL) ({ts(2000)}, 3)")
        tdSql.execute(f"insert into svd2_lin values ({ts(0)}, NULL) ({ts(1000)}, NULL) ({ts(2000)}, 20)")
        tdSql.execute("drop stable if exists vs_desc_lin")
        tdSql.execute("create stable vs_desc_lin(ts timestamp, v int) tags(site int) virtual 1")
        tdSql.execute("drop vtable if exists vdc1_lin")
        tdSql.execute("drop vtable if exists vdc2_lin")
        tdSql.execute("create vtable vdc1_lin(v from svd1_lin.v) using vs_desc_lin tags(1)")
        tdSql.execute("create vtable vdc2_lin(v from svd2_lin.v) using vs_desc_lin tags(2)")
        expected_vsm = {
            (1, ts(0)): 1, (1, ts(1000)): 2, (1, ts(2000)): 3,
            (2, ts(0)): None, (2, ts(1000)): None, (2, ts(2000)): 20,
        }
        tdSql.query(
            "select site, ts, v_l from table(time_align(table vs_desc_lin, 'v:LINEAR:_l')) "
            "order by ts desc"
        )
        tdSql.checkRows(6)
        assert tdSql.queryCols == 3
        got = {(row[0], ts_ms(row[1])): row[2] for row in tdSql.queryResult}
        assert got == expected_vsm, got
        assert "Sort" in plan_of(
            "select site, ts, v_l from table(time_align(table vs_desc_lin, "
            "'v:LINEAR:_l')) order by ts desc"
        )
        self._expect(
            "select site, ts, v_l from table(time_align(table vs_desc_lin, 'v:LINEAR:_l')) "
            "partition by site order by site, ts desc",
            [[1, ts(2000), 3], [1, ts(1000), 2], [1, ts(0), 1],
             [2, ts(2000), 20], [2, ts(1000), None], [2, ts(0), None]],
        )
        assert "Sort" in plan_of(
            "select site, ts, v_l from table(time_align(table vs_desc_lin, "
            "'v:LINEAR:_l')) partition by site order by site, ts desc"
        )

    def test_cross_precision_virtual_tables(self):
        """FS 4.3.3 / L-08: cross-precision virtual tables and boundary buckets.

        Reject references to finer sources. For coarser sources, verify
        LINEAR interpolation and compare the filtered boundary bucket with
        the full query.

        Catalog:
            - VirtualTable

        Since: v3.5.0.0

        Labels: virtual, time_align, linear, precision, vtable, ci
        """
        units = {"ms": 1, "us": 1000, "ns": 1000000}
        try:
            for unit, factor in units.items():
                name = f"ta_align_linear_xp_{unit}"
                tdSql.execute(f"drop database if exists {name}")
                tdSql.execute(f"create database {name} precision '{unit}'")
                tdSql.execute(f"create table {name}.src(ts timestamp, v double, h int)")
                ticks = [
                    ts(0) * factor,
                    ts(2000) * factor + factor // 2,
                    ts(2003) * factor,
                    ts(4000) * factor,
                ]
                rows = " ".join(
                    f"({tick}, {val}, 1)"
                    for tick, val in zip(ticks, (0.0, "NULL", 2.0, 4.0))
                )
                tdSql.execute(f"insert into {name}.src values " + rows)
            for dst, factor in units.items():
                tdSql.execute(f"use ta_align_linear_xp_{dst}")
                for src in units:
                    if src == dst:
                        continue
                    ref = f"ta_align_linear_xp_{src}.src"
                    normal = (
                        f"create vtable vn_{src}(ts timestamp, "
                        f"v double from {ref}.v)"
                    )
                    tdSql.execute(
                        f"create stable vs_{src}(ts timestamp, v double) "
                        "tags(site int) virtual 1"
                    )
                    child = (
                        f"create vtable vc_{src}(v from {ref}.v) "
                        f"using vs_{src} tags(1)"
                    )
                    if units[src] > factor:
                        tdSql.error(normal, PAR_INVALID_REF_COLUMN_TYPE)
                        tdSql.error(child, PAR_INVALID_REF_COLUMN_TYPE)
                        continue
                    tdSql.execute(normal)
                    tdSql.execute(child)
                    bound = ts(2000) * factor + factor // 2
                    for table in (f"vn_{src}", f"vs_{src}"):
                        sql = (
                            f"select cast(ts as bigint), v_l from table(time_align(table {table}, "
                            f"'v:LINEAR(10s):_l'))"
                        )
                        tdSql.query(sql + " order by ts")
                        assert tdSql.queryCols == 2
                        full = [list(row) for row in tdSql.queryResult]
                        assert len(full) == 4, (dst, src, table, full)
                        exp_mid = 2.0 * (2000.0 + (0.0 if src == "ms" else 0.5)) / 2003.0
                        expected_values = [0.0, exp_mid, 2.0, 4.0]
                        for row_index, exp_val in enumerate(expected_values):
                            got_val = full[row_index][1]
                            assert got_val is not None and abs(float(got_val) - exp_val) <= 1e-2, (
                                f"{dst}/{src}/{table}: row {row_index} value "
                                f"{got_val!r} != {exp_val!r}"
                            )
                        # Exact millisecond-multiple timestamps in dst ticks.
                        assert full[0][0] == ts(0) * factor
                        assert full[2][0] == ts(2003) * factor
                        assert full[3][0] == ts(4000) * factor
                        middle = ts(2000) * factor if src == "ms" else bound
                        assert full[1][0] == middle
                        assert full[0][0] < full[1][0] < full[2][0] < full[3][0]
                        expected = [row for row in full if row[0] <= bound]
                        tdSql.query(sql + f" where ts <= {bound} order by ts")
                        assert tdSql.queryCols == 2
                        got = [list(row) for row in tdSql.queryResult]
                        assert got == expected, (dst, src, table, got, expected)
        finally:
            tdSql.execute(f"use {DB}")
            for unit in units:
                tdSql.execute(f"drop database if exists ta_align_linear_xp_{unit}")

    def test_persisted_sparse_and_multiblock_linear(self):
        """FS 5 / L-08: persisted sparse blocks and multi-block virtual reads.

        A 6000-row table with endpoints at the first and last rows is flushed
        with small storage blocks; single-row and narrow-range queries seed
        both endpoints from the persisted blocks for both the physical table
        and a virtual super table.

        Catalog:
            - VirtualTable

        Since: v3.5.0.0

        Labels: virtual, time_align, linear, block, vtable, ci
        """
        name = "ta_align_linear_sparse"
        tdSql.execute(f"drop database if exists {name}")
        tdSql.execute(f"create database {name} vgroups 1 maxrows 256 stt_trigger 1")
        try:
            tdSql.execute(f"use {name}")
            tdSql.execute("create table src(ts timestamp, v double, heartbeat int)")
            size = 6000
            for start in range(0, size, 500):
                end = min(start + 500, size)
                rows = " ".join(
                    f"({ts(i * 1000)}, "
                    f"{0.0 if i == 0 else (float(size - 1) if i == size - 1 else 'NULL')}, 1)"
                    for i in range(start, end)
                )
                tdSql.execute("insert into src values " + rows)
            tdSql.execute(f"flush database {name}")
            tdSql.execute(
                "create stable vs(ts timestamp, v double, h int) tags(site int) virtual 1"
            )
            tdSql.execute("create vtable vc(v from src.v, h from src.heartbeat) using vs tags(1)")
            for table in ("src", "vs"):
                scan = f"table(time_align(table {table}, 'v:LINEAR:_l'))"
                self._expect_loose(
                    f"select cast(ts as bigint), v_l from {scan} where ts = {ts(3000 * 1000)}",
                    [[ts(3000 * 1000), 3000.0]],
                )
                self._expect_loose(
                    f"select cast(ts as bigint), v_l from {scan} "
                    f"where ts >= {ts(255 * 1000)} and ts <= {ts(256 * 1000)} order by ts",
                    [[ts(255 * 1000), 255.0], [ts(256 * 1000), 256.0]],
                )
                tdSql.query(
                    f"select cast(ts as bigint), v_l from {scan} "
                    f"where ts >= {ts(4000 * 1000)} and ts <= {ts(4100 * 1000)} order by ts"
                )
                tdSql.checkRows(101)
                assert tdSql.queryCols == 2
                for offset, row in enumerate(tdSql.queryResult):
                    expected = 4000.0 + offset
                    assert row[0] == ts((4000 + offset) * 1000)
                    assert row[1] is not None and abs(float(row[1]) - expected) <= 1e-4, (
                        f"{table} row {offset}: {row!r} != {expected}"
                    )
        finally:
            tdSql.execute(f"use {DB}")
            tdSql.execute(f"drop database if exists {name}")

    def test_wide_sparse_columns_and_split_scan(self):
        """FS 5 / L-08: sparse wide tables, duplicate refs and split scans.

        96-column virtual normal/child/stable tables and a physical table with
        three sparse referenced columns; same-source duplicate references,
        per-column duration, filtered/desc/offset scans and the split_scan()
        hint all match the unfiltered LINEAR results.

        Catalog:
            - VirtualTable

        Since: v3.5.0.0

        Labels: virtual, time_align, linear, wide, vtable, ci
        """
        import sys
        from pathlib import Path
        sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
        from vtable_util import build_vstable_sql, build_vtable_child_sql, build_vtable_normal_sql

        columns = [(f"c{i}", "int") for i in range(96)]
        tdSql.execute("drop table if exists origin_a_lin")
        tdSql.execute("drop table if exists origin_b_lin")
        tdSql.execute("create table origin_a_lin(ts timestamp, v int, heartbeat int)")
        tdSql.execute("create table origin_b_lin(ts timestamp, v int)")
        tdSql.execute(f"insert into origin_a_lin values ({ts(0)}, 0, 1) ({ts(9000)}, 90, 1)")
        tdSql.execute(f"insert into origin_b_lin values ({ts(4000)}, 7) ({ts(6000)}, 9)")
        refs = {"c71": "origin_a_lin.v", "c81": "origin_a_lin.v", "c91": "origin_b_lin.v"}
        tdSql.execute(build_vstable_sql(columns, "wide_lin_vs"))
        tdSql.execute(
            build_vtable_child_sql(
                "wide_lin_vc", refs, "1,true,1,1,'a','b'", columns, "wide_lin_vs"
            )
        )
        tdSql.execute(build_vtable_normal_sql("wide_lin_vn", refs, columns))
        tdSql.execute(
            "create table wide_lin_ph(ts timestamp, "
            + ", ".join(f"{c} {t}" for c, t in columns)
            + ")"
        )
        tdSql.execute(
            f"insert into wide_lin_ph(ts,c71,c81,c91) values "
            f"({ts(0)}, 0, 0, NULL) ({ts(4000)}, NULL, NULL, 7) "
            f"({ts(6000)}, NULL, NULL, 9) ({ts(9000)}, 90, 90, NULL)"
        )
        expected_basic = [
            [ts(0), 0, 0, None],
            [ts(4000), 40, 40, 7],
            [ts(6000), 60, 60, 9],
            [ts(9000), 90, 90, None],
        ]
        expected_rule2 = [
            [ts(0), 0, 0, None],
            [ts(4000), None, 40, 7],
            [ts(6000), None, 60, 9],
            [ts(9000), 90, 90, 9],
        ]
        rule1 = "c71:LINEAR:_l;c81:LINEAR:_l;c91:LINEAR:_l"
        rule2 = "c71:LINEAR(2s):_l2;c81:LINEAR:_l;c91:PREV:_p"
        rule3 = "c71:LINEAR:_l;c71:LINEAR(2s):_l2;c81:LINEAR:_l"
        for table in ("wide_lin_vs", "wide_lin_vc", "wide_lin_vn", "wide_lin_ph"):
            sql1 = (
                f"select cast(ts as bigint), c71_l, c81_l, c91_l from "
                f"table(time_align(table {table}, '{rule1}'))"
            )
            tdSql.query(sql1 + " order by ts")
            assert tdSql.queryCols == 4
            full = [list(row) for row in tdSql.queryResult]
            assert full == expected_basic, (table, full)
            sql2 = (
                f"select cast(ts as bigint), c71_l2, c81_l, c91_p from "
                f"table(time_align(table {table}, '{rule2}'))"
            )
            tdSql.query(sql2 + " order by ts")
            assert tdSql.queryCols == 4
            full2 = [list(row) for row in tdSql.queryResult]
            assert full2 == expected_rule2, (table, full2)
            for full_rows in (full, full2):
                for lo, hi in ((4000, 6000), (4001, 8999), (9000, 4000)):
                    expected = [
                        row for row in full_rows if ts(lo) <= row[0] <= ts(hi)
                    ]
                    cols = "c71_l, c81_l, c91_l" if full_rows is full else "c71_l2, c81_l, c91_p"
                    rule = rule1 if full_rows is full else rule2
                    sql = (
                        f"select cast(ts as bigint), {cols} from "
                        f"table(time_align(table {table}, '{rule}'))"
                    )
                    tdSql.query(
                        sql
                        + f" where ts >= {ts(lo)} and ts <= {ts(hi)} order by ts"
                    )
                    assert tdSql.queryCols == 4
                    got = [
                        [ts_ms(row[0])] + list(row[1:]) for row in tdSql.queryResult
                    ]
                    assert got == expected, (table, lo, hi, got, expected)
                    tdSql.query(
                        sql
                        + f" where ts >= {ts(lo)} and ts <= {ts(hi)} "
                        "order by ts desc limit 1 offset 1"
                    )
                    assert tdSql.queryCols == 4
                    got = [
                        [ts_ms(row[0])] + list(row[1:]) for row in tdSql.queryResult
                    ]
                    assert got == expected[::-1][1:2], (table, lo, hi, got)
            # Same-source duplicate references with different ranges.
            sql3 = (
                f"select cast(ts as bigint), c71_l, c71_l2, c81_l from "
                f"table(time_align(table {table}, '{rule3}')) order by ts"
            )
            tdSql.query(sql3)
            assert tdSql.queryCols == 4
            # Virtual tables only materialize timestamps from the scanned
            # origins: c91 (origin_b) is not selected, so only origin_a's
            # timestamps exist.  The physical table carries all four rows.
            if table == "wide_lin_ph":
                expected_sql3 = [
                    [ts(0), 0, 0, 0],
                    [ts(4000), 40, None, 40],
                    [ts(6000), 60, None, 60],
                    [ts(9000), 90, 90, 90],
                ]
            else:
                expected_sql3 = [
                    [ts(0), 0, 0, 0],
                    [ts(9000), 90, 90, 90],
                ]
            assert [list(row) for row in tdSql.queryResult] == expected_sql3, (
                table,
                tdSql.queryResult,
            )

        # LINEAR must inherit the virtual-table column pruning: a rule that
        # explicitly names one column only scans that column's source and the
        # timestamp.  In particular the 96-column virtual tables keep a compact
        # 2-column source prefix (ts + c71 source) plus one align output, and
        # the unreferenced origin_b_lin source is never scanned.  Explicitly
        # listed rules define the virtual-table rowset, while '*' and
        # output_raw=TRUE intentionally keep the full layout.
        for table in ("wide_lin_vs", "wide_lin_vc", "wide_lin_vn"):
            subset_sql = (
                "select cast(ts as bigint), c71_l from "
                f"table(time_align(table {table}, 'c71:LINEAR:_l')) order by ts"
            )
            tdSql.query(subset_sql)
            assert tdSql.queryCols == 2, (table, tdSql.queryCols)
            assert [list(row) for row in tdSql.queryResult] == [
                [ts(0), 0],
                [ts(9000), 90],
            ], (table, tdSql.queryResult)
            tdSql.query("explain verbose true " + subset_sql)
            assert tdSql.queryRows > 0 and tdSql.queryCols > 0
            plan = "\n".join(str(row[0]) for row in tdSql.queryResult)
            assert f"Virtual Table Scan on {table} (columns=2 width=16)" in plan, (
                table,
                plan,
            )
            assert "Output: columns=3 width=16" in plan, (table, plan)
            assert "columns=97" not in plan and "columns=193" not in plan, (
                table,
                plan,
            )
            if table == "wide_lin_vs":
                assert (
                    "Dynamic Query Control for Virtual Stable Scan (columns=2 "
                    in plan
                ), plan
                assert "Table Scan on wide_lin_vs (columns=2 width=12" in plan, plan
            else:
                assert "Table Scan on origin_a_lin (columns=2 width=12" in plan, plan
                assert "origin_b_lin" not in plan, plan
        # The physical table still carries all four rows; only c71 is aligned.
        self._expect_loose(
            "select ts, c71_l from table(time_align(table wide_lin_ph, "
            "'c71:LINEAR:_l')) order by ts",
            [[ts(0), 0], [ts(4000), 40], [ts(6000), 60], [ts(9000), 90]],
        )
        # Two explicitly listed rules keep exactly their two source columns
        # (ts + c71 + c81), not the remaining 94 columns.
        tdSql.query(
            "explain verbose true select ts, c71_l from table(time_align(table "
            "wide_lin_vn, 'c71:LINEAR:_l;c81:LINEAR:_l'))"
        )
        plan = "\n".join(str(row[0]) for row in tdSql.queryResult)
        assert "Virtual Table Scan on wide_lin_vn (columns=3 width=24)" in plan, plan
        assert "columns=97" not in plan and "columns=193" not in plan, plan

        for table in ("wide_lin_vs", "wide_lin_vn"):
            split = (
                f"select /*+ split_scan() */ c71_l, c81_l, c91_l from "
                f"table(time_align(table {table}, '{rule1}'))"
            )
            tdSql.query(
                split + f" where ts >= {ts(9000)} and ts <= {ts(4000)}"
            )
            tdSql.checkRows(0)
            assert tdSql.queryCols == 3
            self._expect(
                split + f" where ts >= {ts(4000)} and ts <= {ts(6000)} order by ts",
                [[40, 40, 7], [60, 60, 9]],
            )

    def test_multivgroup_super_table_linear(self):
        """FS 4.3.8 / L-05: multi-vgroup super table LINEAR state isolation.

        Four children across at least two vgroups each hold 4200 rows with
        a value at row 0 and row 4198; the NULL gap spans scan blocks and
        arrives interleaved from different vgroups.  LINEAR fills each child
        independently, including DESC delivery, without state leaks.

        Catalog:
            - VirtualTable

        Since: v3.5.0.0

        Labels: virtual, time_align, linear, stable, scan, vgroup, ci
        """
        db = "ta_align_linear_vg"
        tdSql.execute(f"drop database if exists {db}")
        tdSql.execute(f"create database {db} vgroups 4")
        tdSql.execute(f"use {db}")
        try:
            children = 4
            rows = 4200
            tdSql.execute("create stable st_scan_lin(ts timestamp, v int) tags(site int)")
            for i in range(children):
                tdSql.execute(f"create table sc{i} using st_scan_lin tags({i})")
            for i in range(children):
                cells = []
                for k in range(rows):
                    if k == 0:
                        value = i + 1
                    elif k == rows - 2:
                        value = i + 101
                    else:
                        value = "NULL"
                    cells.append(f"({ts(k * 1000)}, {value})")
                    if len(cells) == 500:
                        tdSql.execute(f"insert into sc{i} values " + " ".join(cells))
                        cells = []
                if cells:
                    tdSql.execute(f"insert into sc{i} values " + " ".join(cells))
            tdSql.query(
                f"select distinct vgroup_id from information_schema.ins_tables "
                f"where db_name = '{db}' and table_name like 'sc%'"
            )
            assert tdSql.queryCols == 1
            assert len(tdSql.queryResult) >= 2, tdSql.queryResult
            assert all(isinstance(row[0], int) for row in tdSql.queryResult), tdSql.queryResult
            tdSql.query(
                "select site, count(*), count(v_l), min(v_l), max(v_l), "
                "first(v_l), last(v_l) from "
                "table(time_align(table st_scan_lin, 'v:LINEAR:_l')) "
                "partition by site order by site"
            )
            tdSql.checkRows(children)
            assert tdSql.queryCols == 7
            for i in range(children):
                tdSql.checkData(i, 0, i)
                tdSql.checkData(i, 1, rows)
                tdSql.checkData(i, 2, rows - 1)
                tdSql.checkData(i, 3, i + 1)
                tdSql.checkData(i, 4, i + 101)
                tdSql.checkData(i, 5, i + 1)
                tdSql.checkData(i, 6, i + 101)
            mid = (rows - 2) // 2
            probes = (0, mid, rows - 2, rows - 1)
            probe_sql = (
                "select site, ts, v_l from table(time_align(table st_scan_lin, "
                "'v:LINEAR:_l')) "
                f"where ts in ({', '.join(str(ts(k * 1000)) for k in probes)}) "
            )
            tdSql.query(probe_sql + "order by site, ts")
            tdSql.checkRows(children * len(probes))
            assert tdSql.queryCols == 3
            row_idx = 0
            for i in range(children):
                expected = [
                    (i, ts(0), i + 1),
                    (i, ts(mid * 1000), i + 1 + 50),
                    (i, ts((rows - 2) * 1000), i + 101),
                    (i, ts((rows - 1) * 1000), None),
                ]
                for exp in expected:
                    for col, value in enumerate(exp):
                        tdSql.checkData(row_idx, col, value)
                    row_idx += 1
            tdSql.query(
                "explain select site, ts, v_l from table(time_align(table st_scan_lin, "
                "'v:LINEAR:_l')) order by ts desc"
            )
            assert tdSql.queryRows > 0 and tdSql.queryCols > 0
            plan = "\n".join(str(row[0]) for row in tdSql.queryResult)
            assert plan.strip()
            assert "Sort" not in plan, plan
            tdSql.query(probe_sql + "order by site, ts desc")
            tdSql.checkRows(children * len(probes))
            assert tdSql.queryCols == 3
            row_idx = 0
            for i in range(children):
                expected = [
                    (i, ts((rows - 1) * 1000), None),
                    (i, ts((rows - 2) * 1000), i + 101),
                    (i, ts(mid * 1000), i + 51),
                    (i, ts(0), i + 1),
                ]
                for exp in expected:
                    for col, value in enumerate(exp):
                        tdSql.checkData(row_idx, col, value)
                    row_idx += 1
            # Duration bounds with multi-vgroup delivery: both endpoints at
            # rows 0 and rows-2; LINEAR(3000s) accepts k in [1198, 3000] and
            # keeps the two non-NULL endpoints, in both scan directions.
            dur_rows = (1197, 1198, mid, 3000, 3001)
            dur_probe_sql = (
                "select site, cast(ts as bigint), v_l from "
                "table(time_align(table st_scan_lin, 'v:LINEAR(3000s):_l')) "
                f"where ts in ({', '.join(str(ts(k * 1000)) for k in dur_rows)}) "
            )
            tdSql.query(
                "select site, count(v_l) from table(time_align(table st_scan_lin, "
                "'v:LINEAR(3000s):_l')) partition by site order by site"
            )
            tdSql.checkRows(children)
            assert tdSql.queryCols == 2
            expected_count = 2 + (3000 - 1198 + 1)
            for i in range(children):
                tdSql.checkData(i, 0, i)
                tdSql.checkData(i, 1, expected_count)
            for order in ("asc", "desc"):
                tdSql.query(dur_probe_sql + f"order by site, ts {order}")
                tdSql.checkRows(children * len(dur_rows))
                assert tdSql.queryCols == 3
                got = {(row[0], row[1]): row[2] for row in tdSql.queryResult}
                for i in range(children):
                    for k in dur_rows:
                        key = (i, ts(k * 1000))
                        assert key in got, (order, key)
                        value = got[key]
                        if k in (1197, 3001):
                            assert value is None, (order, key, value)
                        else:
                            exp = int(i + 1 + 100.0 * k / (rows - 2))
                            assert value == exp, (order, key, value, exp)
        finally:
            tdSql.execute(f"use {DB}")
            tdSql.execute(f"drop database if exists {db}")

    def test_dst_calendar_duration_linear(self):
        """FS 4.3.3: calendar duration across a DST gap in both scan orders.

        Under America/New_York, 2024-02-10 02:30 EST + 1 month lands on
        2024-03-10 03:30 EDT (the skipped 02:30 turns into the DST gap end).
        LINEAR(1n) rejects the prefix row whose successor-side base is not
        past the endpoint, while LINEAR(2n) interpolates every middle row;
        both scan directions return the same values.

        Catalog:
            - VirtualTable

        Since: v3.5.0.0

        Labels: virtual, time_align, linear, time_range, calendar, desc, ci
        """
        stamps = [
            1707550200000,
            1707552000000,
            1710055200000,
            1710055800000,
            1710055800001,
        ]
        tdSql.execute("drop table if exists t_dst_lin")
        tdSql.execute("create table t_dst_lin(ts timestamp, v double)")
        cells = []
        for i, stamp in enumerate(stamps):
            value = 0.0 if i == 0 else (100.0 if i == 4 else None)
            cells.append(f"({stamp}, {'NULL' if value is None else value})")
        tdSql.execute("insert into t_dst_lin values " + " ".join(cells))

        def interp(t):
            return 100.0 * (t - stamps[0]) / (stamps[4] - stamps[0])

        expected_2n = [[stamp, interp(stamp)] for stamp in stamps]
        expected_1n = [
            [stamps[0], 0.0],
            [stamps[1], None],
            [stamps[2], interp(stamps[2])],
            [stamps[3], interp(stamps[3])],
            [stamps[4], 100.0],
        ]
        tdSql.query("select timezone()")
        tdSql.checkRows(1)
        assert tdSql.queryCols == 1
        original_zone = tdSql.queryResult[0][0].split()[0]
        try:
            tdSql.execute("set timezone 'America/New_York'")
            self._expect_loose(
                "select cast(ts as bigint), v_l from table(time_align(table t_dst_lin, "
                "'v:LINEAR(2n):_l')) order by ts",
                expected_2n,
                tol=1e-4,
            )
            self._expect_loose(
                "select cast(ts as bigint), v_l from table(time_align(table t_dst_lin, "
                "'v:LINEAR(2n):_l')) order by ts desc",
                expected_2n[::-1],
                tol=1e-4,
            )
            self._expect_loose(
                "select cast(ts as bigint), v_l from table(time_align(table t_dst_lin, "
                "'v:LINEAR(1n):_l')) order by ts",
                expected_1n,
                tol=1e-4,
            )
            self._expect_loose(
                "select cast(ts as bigint), v_l from table(time_align(table t_dst_lin, "
                "'v:LINEAR(1n):_l')) order by ts desc",
                expected_1n[::-1],
                tol=1e-4,
            )
            tdSql.query(
                "explain select ts, v_l from table(time_align(table t_dst_lin, "
                "'v:LINEAR(1n):_l')) order by ts desc"
            )
            assert tdSql.queryRows > 0 and tdSql.queryCols > 0
            plan = "\n".join(str(row[0]) for row in tdSql.queryResult)
            assert plan.strip()
            assert "Sort" not in plan, plan
            # Single-point/narrow-range scans under the session timezone use
            # the same calendar bounds when seeding the boundary rows.
            for definition, row_index, expected in (
                ("1n", 1, None),
                ("2n", 1, interp(stamps[1])),
                ("1n", 2, interp(stamps[2])),
                ("1n", 3, interp(stamps[3])),
            ):
                self._expect_loose(
                    "select cast(ts as bigint), v_l from table(time_align(table "
                    f"t_dst_lin, 'v:LINEAR({definition}):_l')) "
                    f"where ts = {stamps[row_index]}",
                    [[stamps[row_index], expected]],
                    tol=1e-4,
                )
            self._expect_loose(
                "select cast(ts as bigint), v_l from table(time_align(table t_dst_lin, "
                "'v:LINEAR(1n):_l')) "
                f"where ts >= {stamps[1]} and ts <= {stamps[3]} order by ts desc",
                [expected_1n[3], expected_1n[2], expected_1n[1]],
                tol=1e-4,
            )
        finally:
            tdSql.execute(f"set timezone '{original_zone}'")

    def test_cache_scan_and_plan_hosts(self):
        """FS 8 / L-09: cache scans still run the LINEAR align stage.

        A last_row query on a table with the last/value cache enabled must
        not use a Last Row Scan that bypasses LINEAR, and selecting a tag from
        a super-table LINEAR query must not collapse to a Tag Scan.

        Catalog:
            - VirtualTable

        Since: v3.5.0.0

        Labels: virtual, time_align, linear, plan, cache, ci
        """
        cache_db = "ta_align_linear_cache"
        tdSql.execute(f"drop database if exists {cache_db}")
        tdSql.execute(f"create database {cache_db} cachemodel 'both'")
        try:
            tdSql.execute(f"use {cache_db}")
            tdSql.execute("create table ct(ts timestamp, v int)")
            tdSql.execute(
                f"insert into ct values ({ts(0)}, 5) ({ts(1000)}, NULL) ({ts(2000)}, 9)"
            )
            sql = (
                "select last(v_l), last_row(v_l), first(v_l) from "
                "table(time_align(table ct, 'v:LINEAR:_l'))"
            )
            tdSql.query("explain " + sql)
            assert tdSql.queryRows > 0 and tdSql.queryCols > 0
            plan = "\n".join(str(row[0]) for row in tdSql.queryResult)
            assert plan.strip()
            assert "Last Row Scan" not in plan, plan
            assert "Table Scan" in plan, plan
            self._expect(sql, [[9, 9, 5]])
            tdSql.execute("drop stable if exists st_cache_lin")
            tdSql.execute("create stable st_cache_lin(ts timestamp, v int) tags(site int)")
            tdSql.execute("create table sc1 using st_cache_lin tags(1)")
            tdSql.execute(
                f"insert into sc1 values ({ts(0)}, 1) ({ts(1000)}, NULL) ({ts(2000)}, 3)"
            )
            tdSql.query(
                "explain select site from table(time_align(table st_cache_lin, "
                "'v:LINEAR:_l'))"
            )
            assert tdSql.queryRows > 0 and tdSql.queryCols > 0
            plan = "\n".join(str(row[0]) for row in tdSql.queryResult)
            assert plan.strip()
            assert "Tag Scan" not in plan, plan
            assert "Table Scan" in plan, plan
            self._expect(
                "select site, ts, v_l from table(time_align(table st_cache_lin, "
                "'v:LINEAR:_l')) order by ts",
                [[1, ts(0), 1], [1, ts(1000), 2], [1, ts(2000), 3]],
            )
        finally:
            tdSql.execute(f"use {DB}")
            tdSql.execute(f"drop database if exists {cache_db}")

    def test_wide_varchar_source_linear(self):
        """FS 4.3.10: wide VARCHAR values pass through LINEAR unchanged.

        A non-numeric column is not interpolated; a NULL row stays NULL.  A
        flat virtual table widens the aligned column to the source width, while
        a virtual super table keeps its declared varchar width and reports the
        wide value with the usual width error.

        Catalog:
            - VirtualTable

        Since: v3.5.0.0

        Labels: virtual, time_align, linear, width, negative, ci
        """
        wide = "b" * 1200
        tdSql.execute("drop table if exists t_vchar_lin")
        tdSql.execute("create table t_vchar_lin(ts timestamp, v varchar(2048))")
        tdSql.execute(
            f"insert into t_vchar_lin values ({ts(0)}, 'aa') ({ts(1000)}, NULL) "
            f"({ts(2000)}, 'cc')"
        )
        tdSql.execute("drop vtable if exists vt_vchar_lin")
        tdSql.execute("create vtable vt_vchar_lin(ts timestamp, v varchar(4) from t_vchar_lin.v)")
        self._expect(
            "select ts, v_l from table(time_align(table vt_vchar_lin, 'v:LINEAR:_l')) "
            "order by ts",
            [[ts(0), "aa"], [ts(1000), None], [ts(2000), "cc"]],
        )
        tdSql.execute("drop table if exists t_vchar_w_lin")
        tdSql.execute("create table t_vchar_w_lin(ts timestamp, v varchar(2048))")
        tdSql.execute(
            f"insert into t_vchar_w_lin values ({ts(0)}, 'aa') ({ts(1000)}, '{wide}')"
        )
        tdSql.execute("drop vtable if exists vt_vchar_w_lin")
        tdSql.execute(
            "create vtable vt_vchar_w_lin(ts timestamp, v varchar(4) from t_vchar_w_lin.v)"
        )
        tdSql.query(
            "select v_l from table(time_align(table vt_vchar_w_lin, 'v:LINEAR:_l')) order by ts"
        )
        tdSql.checkRows(2)
        assert tdSql.queryCols == 1
        tdSql.checkData(0, 0, "aa")
        tdSql.checkData(1, 0, wide)
        tdSql.execute("drop stable if exists vst_vchar_w_lin")
        tdSql.execute(
            "create stable vst_vchar_w_lin(ts timestamp, v varchar(4)) "
            "tags(loc varchar(8)) virtual 1"
        )
        tdSql.execute("drop vtable if exists vc_vchar_w_lin")
        tdSql.execute(
            "create vtable vc_vchar_w_lin(v from t_vchar_w_lin.v) "
            "using vst_vchar_w_lin tags('l1')"
        )
        tdSql.error(
            "select v_l from table(time_align(table vst_vchar_w_lin, 'v:LINEAR:_l'))",
            0x8000070B,
        )

    def test_window_session_and_state_linear(self):
        """FS 4.1: SESSION and STATE_WINDOW consume LINEAR outputs.

        Session and state windows are computed over the aligned column values
        and emit the same grouped counts and sums as ordinary input rows.

        Catalog:
            - VirtualTable

        Since: v3.5.0.0

        Labels: virtual, time_align, linear, window, ci
        """
        tdSql.execute("drop table if exists t_ses_lin")
        tdSql.execute("create table t_ses_lin(ts timestamp, v int)")
        tdSql.execute(
            f"insert into t_ses_lin values ({ts(0)}, 0) ({ts(1000)}, NULL) "
            f"({ts(3000)}, NULL) ({ts(4000)}, 40)"
        )
        tdSql.query(
            "select _wstart, count(*), sum(v_l) from table(time_align(table t_ses_lin, "
            "'v:LINEAR:_l')) session(ts, 1500a) order by _wstart"
        )
        expected_ses = [[ts(0), 2, 10], [ts(3000), 2, 70]]
        tdSql.checkRows(len(expected_ses))
        assert tdSql.queryCols == 3
        for r, row in enumerate(expected_ses):
            for c, value in enumerate(row):
                tdSql.checkData(r, c, value)

        tdSql.execute("drop table if exists t_state_lin")
        tdSql.execute("create table t_state_lin(ts timestamp, v int, g int)")
        tdSql.execute(
            f"insert into t_state_lin values ({ts(0)}, 0, 1) ({ts(1000)}, NULL, 1) "
            f"({ts(2000)}, NULL, 1) ({ts(3000)}, NULL, 2) ({ts(4000)}, 40, 2)"
        )
        tdSql.query(
            "select _wstart, count(*), sum(v_l) from table(time_align(table t_state_lin, "
            "TRUE, 'v:LINEAR:_l;g:PREV:_raw_g')) state_window(g) order by _wstart"
        )
        expected_state = [[ts(0), 3, 30], [ts(3000), 2, 70]]
        tdSql.checkRows(len(expected_state))
        assert tdSql.queryCols == 3
        for r, row in enumerate(expected_state):
            for c, value in enumerate(row):
                tdSql.checkData(r, c, value)

    def test_window_offset_sliding_event_fill_linear(self):
        """FS 4.1: offset INTERVAL, SLIDING, EVENT_WINDOW and FILL(PREV).

        Window operators consume the LINEAR output row set like any other
        aligned column; overlapping/offset windows, event boundaries and
        FILL(PREV) over empty windows use the aligned values.

        Catalog:
            - VirtualTable

        Since: v3.5.0.0

        Labels: virtual, time_align, linear, window, ci
        """
        tdSql.execute("drop table if exists t_wq_lin")
        tdSql.execute("create table t_wq_lin(ts timestamp, v int)")
        tdSql.execute(
            f"insert into t_wq_lin values ({ts(0)}, 0) ({ts(1000)}, NULL) "
            f"({ts(2000)}, NULL) ({ts(3000)}, NULL) ({ts(4000)}, 40)"
        )
        # Offset grid INTERVAL(2s, 1s).
        tdSql.query(
            "select _wstart, count(*), sum(v_l) from table(time_align(table t_wq_lin, "
            "'v:LINEAR:_l')) interval(2s, 1s) order by _wstart"
        )
        expected_offset = [[ts(-1000), 1, 0], [ts(1000), 2, 30], [ts(3000), 2, 70]]
        tdSql.checkRows(len(expected_offset))
        assert tdSql.queryCols == 3
        for r, row in enumerate(expected_offset):
            for c, value in enumerate(row):
                tdSql.checkData(r, c, value)
        # Overlapping INTERVAL(2s) SLIDING(1s).
        tdSql.query(
            "select _wstart, count(*), sum(v_l) from table(time_align(table t_wq_lin, "
            "'v:LINEAR:_l')) interval(2s) sliding(1s) order by _wstart"
        )
        expected_slide = [
            [ts(-1000), 1, 0], [ts(0), 2, 10], [ts(1000), 2, 30],
            [ts(2000), 2, 50], [ts(3000), 2, 70], [ts(4000), 1, 40],
        ]
        tdSql.checkRows(len(expected_slide))
        assert tdSql.queryCols == 3
        for r, row in enumerate(expected_slide):
            for c, value in enumerate(row):
                tdSql.checkData(r, c, value)
        # EVENT_WINDOW over aligned values: start v_l >= 20, end v_l > 30.
        tdSql.query(
            "select _wstart, _wend, count(*), sum(v_l) from table(time_align("
            "table t_wq_lin, 'v:LINEAR:_l')) "
            "event_window start with v_l >= 20 end with v_l > 30 order by _wstart"
        )
        expected_event = [[ts(2000), ts(4000), 3, 90]]
        tdSql.checkRows(len(expected_event))
        assert tdSql.queryCols == 4
        for r, row in enumerate(expected_event):
            for c, value in enumerate(row):
                tdSql.checkData(r, c, value)

        # FILL(PREV) repeats the previous window over a timestamp gap.
        tdSql.execute("drop table if exists t_fill_lin")
        tdSql.execute("create table t_fill_lin(ts timestamp, v int)")
        tdSql.execute(
            f"insert into t_fill_lin values ({ts(0)}, 0) ({ts(1000)}, NULL) "
            f"({ts(4000)}, 40)"
        )
        tdSql.query(
            "select _wstart, count(*), sum(v_l), avg(v_l) from table(time_align("
            "table t_fill_lin, 'v:LINEAR:_l')) "
            f"where ts >= {ts(0)} and ts <= {ts(4000)} interval(2s) fill(prev) "
            "order by _wstart"
        )
        expected_fill = [
            [ts(0), 2, 10, 5.0],
            [ts(2000), 2, 10, 5.0],
            [ts(4000), 1, 40, 40.0],
        ]
        tdSql.checkRows(len(expected_fill))
        assert tdSql.queryCols == 4
        for r, row in enumerate(expected_fill):
            for c, value in enumerate(row):
                tdSql.checkData(r, c, value)

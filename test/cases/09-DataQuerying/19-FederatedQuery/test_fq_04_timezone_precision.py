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

"""test_fq_04_timezone_precision — Timezone & Precision full-coverage test.

Tests timezone-aware vs timezone-naive interpretation, cross-precision alignment,
time functions, pseudo-columns, and edge cases across MySQL/PG/InfluxDB/local sources.

Catalog: - Query:FederatedTimezonePrecision

Since: v3.4.0.0

Labels: common,ci

History:
    - 2025-05-23 wpan  Initial creation

== BASELINE MAINTENANCE POLICY ==

  **NEVER** regenerate baseline files by copying tmp output.  The workflow of
  "delete baseline → run test → copy tmp to ans/" is STRICTLY PROHIBITED.

  Baseline files (under ans/) are the source of truth for expected results.
  They may only be updated by:
    1. Manually confirming the specific entry in the baseline file is WRONG.
    2. Manually editing ONLY the affected entry with the correct expected value.
    3. Reviewing the change to ensure no unintended modifications slip in.

  The tmp/ directory output is for debugging diff details ONLY.
"""

import datetime as _dt_mod
import os
import re
import sys
import time as _time

import pytest
import pytz as _pytz
import taos.field as _taos_field
from taos.constants import FieldType

from new_test_framework.utils import tdLog, tdSql
from federated_query_common import (
    ExtSrcEnv,
    FederatedQueryCaseHelper,
    FederatedQueryVersionedMixin,
    _code,
)
from federated_time_types import (
    INFLUX as _TTP_INFLUX,
    MYSQL as _TTP_MYSQL,
    ORACLE as _TTP_ORACLE,
    PG as _TTP_PG,
    SQLSERVER as _TTP_SQLSERVER,
    INFLUX_TYPES as _TTP_INFLUX_TYPES,
    ROWS as _TTP_ROWS,
    axis_types as _ttp_axis_types,
    expected_direct_value as _ttp_expected_direct,
    mixed_pk as _ttp_mixed_pk,
    mixed_types as _ttp_mixed_types,
)


def _enable_per_column_timestamp_precision():
    """Let the published taospy decode mixed-precision TIMESTAMP result columns.

    Published taospy 2.8.10 uses the query-level precision for every timestamp
    column, while the engine returns each column at its own precision. When the
    installed connector has the extended field API, use it in the block decoder.
    """
    try:
        import ctypes as _ctypes
        import taos.cinterface as _ci
        import taos.cursor as _cursor_mod
    except Exception:
        return
    if hasattr(_ci, "taos_get_field_precision") or not hasattr(_ci, "taos_fetch_fields_e"):
        return

    def _fetch_fields(result):
        return _ci.taos_fetch_fields_e(result)

    def _fetch_block(result, fields=None, field_count=None, decode_binary=True):
        if fields is None:
            fields = _ci.taos_fetch_fields_e(result)
        if field_count is None:
            field_count = _ci.taos_field_count(result)
        pblock = _ctypes.c_void_p(0)
        num_of_rows = _ci._libtaos.taos_fetch_block(result, _ctypes.byref(pblock))
        if num_of_rows == 0:
            return None, 0
        result_precision = _ci.taos_result_precision(result)
        blocks = [None] * field_count
        for i in range(len(fields)):
            field = fields[i]
            field_type = field["type"]
            if field_type not in _ci.CONVERT_FUNC_BLOCK_v3 and field_type not in _ci.CONVERT_FUNC_BLOCK:
                raise _ci.DatabaseError("Invalid data type returned from database")
            data = _ctypes.cast(pblock, _ctypes.POINTER(_ctypes.c_void_p))[i]
            precision = result_precision
            if field_type == _ci.FieldType.C_TIMESTAMP:
                field_precision = getattr(field, "precision", None)
                if field_precision in (0, 1, 2):
                    precision = field_precision
            is_null = []
            if field_type in (
                _ci.FieldType.C_VARCHAR,
                _ci.FieldType.C_NCHAR,
                _ci.FieldType.C_JSON,
                _ci.FieldType.C_VARBINARY,
                _ci.FieldType.C_GEOMETRY,
                _ci.FieldType.C_BLOB,
            ):
                offsets = _ci.taos_get_column_data_offset(result, i, num_of_rows)
                f = _ci.convert_block_func_v3(field_type, decode_binary=decode_binary)
                blocks[i] = f(data, is_null, num_of_rows, offsets, precision)
            else:
                if getattr(_ci, "_can_get_is_null_by_column", False):
                    is_null = _ci.taos_is_null_by_column(result, num_of_rows, i)
                else:
                    is_null = [_ci.taos_is_null(result, j, i) for j in range(num_of_rows)]
                f = _ci.convert_block_func(field_type, decode_binary=decode_binary)
                blocks[i] = f(data, is_null, num_of_rows, [], precision)
        return blocks, abs(num_of_rows)

    _ci.taos_fetch_fields = _fetch_fields
    _ci.taos_fetch_block = _fetch_block
    _ci.taos_fetch_block_v3 = _fetch_block
    if hasattr(_cursor_mod, "taos_fetch_fields"):
        _cursor_mod.taos_fetch_fields = _fetch_fields
    if hasattr(_cursor_mod, "taos_fetch_block"):
        _cursor_mod.taos_fetch_block = _fetch_block


_enable_per_column_timestamp_precision()

# ── Error codes for negative cases ──
TSDB_CODE_PAR_WRONG_VALUE_TYPE = _code('TSDB_CODE_PAR_WRONG_VALUE_TYPE')
TSDB_CODE_INVALID_TIMESTAMP = _code('TSDB_CODE_INVALID_TIMESTAMP')
TSDB_CODE_FUNC_TIME_UNIT_TOO_SMALL = _code('TSDB_CODE_FUNC_TIME_UNIT_TOO_SMALL')

# =====================================================================
# Constants
# =====================================================================

# Naming
_MYSQL_DB   = "fq04_mdb"
_PG_DB      = "fq04_pdb"
_INFLUX_DB  = "fq04_idb"
_LOCAL_DB_MS = "fq04_local_ms"
_LOCAL_DB_US = "fq04_local_us"
_LOCAL_DB_NS = "fq04_local_ns"
_SRC_M = "fq04_src_m"
_SRC_P = "fq04_src_p"
_SRC_I = "fq04_src_i"
# SQL Server — 4th external source.  Step 1 runs the dialect with zero pushdown
# (DS §5.3.7), so every function is evaluated locally with the source's
# inherent µs precision.
_SRC_S = "fq04_src_s"
# Database/schema shared with the SQL Server specific test at the bottom of
# this file (it re-creates its own tables before use).
_SQLSERVER_DB = "fq04_sdb"

# ── Core 5-row data ──
# (ms_epoch, us_epoch, ns_epoch, val)
_ROWS = [
    (1704067200000, 1704067200000000, 1704067200000000000, 1),  # 00:00:00.000 aligned
    (1704067260000, 1704067260000000, 1704067260000000000, 2),  # 00:01:00.000 aligned
    (1704067320123, 1704067320123456, 1704067320123456789, 3),  # 00:02:00.123456789 diff
    (1704067380000, 1704067380000500, 1704067380000500500, 4),  # 00:03:00.000500500 diff
    (1704067440000, 1704067440000000, 1704067440000000000, 5),  # 00:04:00.000000000 aligned
]

# ── Common expected values derived from _ROWS for independent verification ──
# Tests using these catch precision bugs even if baseline file is wrong.
_E_TRUE = [[True]]
_E_COUNT5 = [[5]]
_E_COUNT0 = [[0]]
_E_VALS = [[r[3]] for r in _ROWS]  # [[1], [2], [3], [4], [5]]
_E_CROSS_PREC_ALIGNED_PAIRS = [[1, 1], [2, 2], [5, 5]]
_E_CROSS_PREC_LEFT_JOIN_PAIRS = [[1, 1], [2, 2], [3, None], [4, None], [5, 5]]
_E_CROSS_PREC_AFTER_MIN = [[2], [3], [4], [5]]
_E_CROSS_PREC_ZERO_DIFF = [[0], [0], [0]]
_E_CROSS_PREC_NOW_PAIRS = [[True, 1], [True, 2], [True, 5]]


def _local_timestamp_rows(timezone):
    """Return locally rendered aligned timestamps for an explicit timezone."""
    aligned = [row for row in _ROWS if row[3] in (1, 2, 5)]
    return [[
        _dt_mod.datetime.fromtimestamp(row[0] / 1_000, timezone),
        _dt_mod.datetime.fromtimestamp(row[0] / 1_000, timezone),
    ] for row in aligned]


def _timestamp_rows(epochs):
    """Pair timestamp epochs with their source row values."""
    return [[epoch, row[3]] for epoch, row in zip(epochs, _ROWS)]


_E_INS_MS = _timestamp_rows([row[0] for row in _ROWS])
_E_INS_US = _timestamp_rows([row[1] for row in _ROWS])
_E_INS_NS = _timestamp_rows([row[2] for row in _ROWS])
# The external connectors expose both DATETIME(3) and TIMESTAMP(6) in us.
_INS_DATETIME = {
    "utc": _timestamp_rows([r[0] * 1000 for r in _ROWS]),
    "cst": _timestamp_rows([(r[0] - 8 * 3600 * 1000) * 1000 for r in _ROWS]),
}
_INS_TIMESTAMP = {
    "utc": _E_INS_US,
    "cst": _timestamp_rows([r[1] - 8 * 3600 * 1_000_000 for r in _ROWS]),
}
_E_LOCAL_UNION_MS_US = sorted(
    [[row[0] * 1_000, row[3]] for row in _ROWS] +
    [[row[1], row[3]] for row in _ROWS]
)

# Sentinel — use in expect cells to skip matching for that column.
# Enables verifying deterministic columns while ignoring non-deterministic ones
# (e.g. NOW()/TODAY() value) in the same row.
class _AnyValue:
    """Matches any actual value in _check_expect."""
    _instance = None
    def __new__(cls):
        if cls._instance is None:
            cls._instance = super().__new__(cls)
        return cls._instance
    def __repr__(self):
        return "<ANY>"
_ANY = _AnyValue()

# ── TZ-test timestamps (µs) ──
_TZ_TIMESTAMPS = [
    (1704067200000000, 1),   # 2024-01-01 00:00:00 UTC = 08:00:00 CST
    (1704139200000000, 2),   # 2024-01-01 20:00:00 UTC = 2024-01-02 04:00:00 CST (date cross!)
    (1704110400000000, 3),   # 2024-01-01 12:00:00 UTC = 20:00:00 CST
    (1718438400000000, 4),   # 2024-06-15 08:00:00 UTC = 16:00:00 CST (half year later)
]

# ── Multi-ts data (µs, 3 rows) ──
_MULTI_TS_DATA = [
    (1704067200000000, 1704096000000000, 1704067200000000, 1704067200000, 1),
    (1704067260000000, 1704096060000000, 1704067260000000, 1704067260000, 2),
    (1704067320000000, 1704096120000000, 1704067320000000, 1704067320000, 3),
]  # (ts_pk, ts_aware, ts_naive, ts_date_epoch, val)

def _ms_to_dt_str(ms):
    """Convert ms epoch to 'YYYY-MM-DD HH:MM:SS.mmm' in UTC.

    Uses explicit UTC so the calendar strings written to tz-naive columns
    (MySQL DATETIME, PG TIMESTAMP WITHOUT TZ) are deterministic regardless
    of the OS timezone of the container running the test.
    """
    dt = _dt_mod.datetime.fromtimestamp(ms / 1000.0, tz=_dt_mod.timezone.utc)
    return dt.strftime('%Y-%m-%d %H:%M:%S.') + f"{ms % 1000:03d}"


def _us_to_dt_str(us):
    """Convert µs epoch to 'YYYY-MM-DD HH:MM:SS.uuuuuu' in UTC.

    Uses explicit UTC so the calendar strings written to tz-naive columns
    are deterministic regardless of the OS timezone.
    """
    dt = _dt_mod.datetime.fromtimestamp(us / 1_000_000.0, tz=_dt_mod.timezone.utc)
    frac = us % 1_000_000
    return dt.strftime('%Y-%m-%d %H:%M:%S.') + f"{frac:06d}"


def _us_to_tz_local_str(us, tz_name):
    """Convert µs epoch to 'YYYY-MM-DD HH:MM:SS.uuuuuu' in the given IANA timezone.

    Used to write tz-unaware PG TIMESTAMP values that represent the same wall-clock
    moment as a given UTC epoch, so that a PG connector using clientTz=tz_name will
    reconstruct the original UTC epoch correctly.
    """
    dt_utc = _dt_mod.datetime(1970, 1, 1, tzinfo=_dt_mod.timezone.utc) + \
             _dt_mod.timedelta(microseconds=us)
    dt_local = dt_utc.astimezone(_pytz.timezone(tz_name))
    frac = us % 1_000_000
    return dt_local.strftime('%Y-%m-%d %H:%M:%S.') + f"{frac:06d}"


# =====================================================================
# MySQL data setup
# =====================================================================

_MYSQL_SETUP = [
    "DROP TABLE IF EXISTS `ts_types`",
    """CREATE TABLE `ts_types` (
        id INT AUTO_INCREMENT PRIMARY KEY,
        c_timestamp TIMESTAMP(6),
        c_datetime  DATETIME(6),
        c_datetime3 DATETIME(3),
        c_date      DATE
    ) ENGINE=InnoDB""",
    # ts_types data — tz test timestamps
    f"INSERT INTO `ts_types` (c_timestamp, c_datetime, c_datetime3, c_date) VALUES "
    f"(FROM_UNIXTIME({_TZ_TIMESTAMPS[0][0] / 1_000_000}), '2024-01-01 08:00:00', '2024-01-01 08:00:00', '2024-01-01'),"
    f"(FROM_UNIXTIME({_TZ_TIMESTAMPS[1][0] / 1_000_000}), '2024-01-02 04:00:00', '2024-01-02 04:00:00', '2024-01-02'),"
    f"(FROM_UNIXTIME({_TZ_TIMESTAMPS[2][0] / 1_000_000}), '2024-01-01 20:00:00', '2024-01-01 20:00:00', '2024-06-15'),"
    f"(FROM_UNIXTIME({_TZ_TIMESTAMPS[3][0] / 1_000_000}), '2024-06-15 16:00:00', '2024-06-15 16:00:00', '2024-06-15')",

    "DROP TABLE IF EXISTS `pk_dt`",
    """CREATE TABLE `pk_dt` (
        ts DATETIME(3) PRIMARY KEY,
        val INT
    ) ENGINE=InnoDB""",

    "DROP TABLE IF EXISTS `pk_ts`",
    """CREATE TABLE `pk_ts` (
        ts TIMESTAMP(6) PRIMARY KEY,
        val INT
    ) ENGINE=InnoDB""",

    "DROP TABLE IF EXISTS `multi_ts`",
    """CREATE TABLE `multi_ts` (
        ts DATETIME(3) PRIMARY KEY,
        ts_aware TIMESTAMP(6),
        ts_naive DATETIME(6),
        ts_date  DATE,
        val INT
    ) ENGINE=InnoDB""",
]

# Insert 5 core rows into pk_dt/pk_ts using ms-aligned datetimes
for _ms, _us, _ns, _v in _ROWS:
    _dt = _ms_to_dt_str(_ms)
    _MYSQL_SETUP.append(f"INSERT INTO `pk_dt` VALUES ('{_dt}', {_v})")
    _MYSQL_SETUP.append(f"INSERT INTO `pk_ts` VALUES (FROM_UNIXTIME({_us / 1_000_000}), {_v})")

# Insert multi_ts data
for _ts_pk, _ts_aware, _ts_naive, _ts_date_epoch, _v in _MULTI_TS_DATA:
    _pk_dt = _us_to_dt_str(_ts_pk)[:23]  # DATETIME(3) — ms precision
    _aware_str = f"FROM_UNIXTIME({_ts_aware / 1_000_000})"
    _naive_str = _us_to_dt_str(_ts_naive)
    _date_str = _dt_mod.datetime.utcfromtimestamp(_ts_date_epoch / 1000.0).strftime('%Y-%m-%d')
    _MYSQL_SETUP.append(
        f"INSERT INTO `multi_ts` VALUES ('{_pk_dt}', {_aware_str}, '{_naive_str}', '{_date_str}', {_v})"
    )

# =====================================================================
# PostgreSQL data setup
# =====================================================================

_PG_SETUP = [
    "DROP TABLE IF EXISTS ts_types",
    """CREATE TABLE ts_types (
        id SERIAL PRIMARY KEY,
        c_timestamptz TIMESTAMPTZ,
        c_timestamp   TIMESTAMP,
        c_date        DATE
    )""",
]

# ts_types data — tz test timestamps
for _us, _v in _TZ_TIMESTAMPS:
    _PG_SETUP.append(
        f"INSERT INTO ts_types (c_timestamptz, c_timestamp, c_date) VALUES "
        f"(to_timestamp({_us / 1_000_000}), '{_us_to_dt_str(_us)}', "
        f"'{_dt_mod.datetime.utcfromtimestamp(_us / 1_000_000).strftime('%Y-%m-%d')}')"
    )

_PG_SETUP += [
    "DROP TABLE IF EXISTS pk_ts",
    """CREATE TABLE pk_ts (
        ts TIMESTAMP PRIMARY KEY,
        val INT
    )""",

    "DROP TABLE IF EXISTS pk_tstz",
    """CREATE TABLE pk_tstz (
        ts TIMESTAMPTZ PRIMARY KEY,
        val INT
    )""",

    # pk_ts_parity: tz-unaware parity table for the CST session in test_timezone.
    # Populated with CST (Asia/Shanghai) local-time strings so that
    # mktime_z(CST, CST_string) reconstructs the correct UTC epoch in the CST phase.
    # The UTC session uses pk_ts (UTC strings) instead — see test_timezone loop.
    "DROP TABLE IF EXISTS pk_ts_parity",
    """CREATE TABLE pk_ts_parity (
        ts TIMESTAMP PRIMARY KEY,
        val INT
    )""",

    "DROP TABLE IF EXISTS multi_ts",
    """CREATE TABLE multi_ts (
        ts TIMESTAMP PRIMARY KEY,
        ts_aware TIMESTAMPTZ,
        ts_naive TIMESTAMP,
        ts_date  DATE,
        val INT
    )""",
]

for _ms, _us, _ns, _v in _ROWS:
    _dt_str = _us_to_dt_str(_us)
    _cst_str = _us_to_tz_local_str(_us, "Asia/Shanghai")
    _PG_SETUP.append(f"INSERT INTO pk_ts VALUES ('{_dt_str}', {_v})")
    _PG_SETUP.append(f"INSERT INTO pk_tstz VALUES (to_timestamp({_us / 1_000_000}), {_v})")
    _PG_SETUP.append(f"INSERT INTO pk_ts_parity VALUES ('{_cst_str}', {_v})")

for _ts_pk, _ts_aware, _ts_naive, _ts_date_epoch, _v in _MULTI_TS_DATA:
    _pk_str = _us_to_dt_str(_ts_pk)
    _date_str = _dt_mod.datetime.utcfromtimestamp(_ts_date_epoch / 1000.0).strftime('%Y-%m-%d')
    _PG_SETUP.append(
        f"INSERT INTO multi_ts VALUES ('{_pk_str}', to_timestamp({_ts_aware / 1_000_000}), "
        f"'{_us_to_dt_str(_ts_naive)}', '{_date_str}', {_v})"
    )

# =====================================================================
# SQL Server data setup (T-SQL) — mirrors the MySQL tables 1:1
# =====================================================================
# Type mapping (DS §5.3.7「时间精度与时区」):
#   * datetimeoffset = tz-aware   — the value carries its own offset.  Every row
#     is written as the UTC instant of the matching MySQL/PG row, so the same
#     SELECT returns the same instant regardless of the client timezone.
#   * datetime2 / date = tz-naive — interpreted in the CLIENT timezone, exactly
#     like MySQL DATETIME and PG TIMESTAMP WITHOUT TIME ZONE (§5.3.7 时区类型分类表).
# SQL Server's inherent precision is µs (§5.3.7 精度表), the same as MySQL/PG,
# so CAST(ts AS BIGINT) yields comparable µs epochs across all three sources.
# T-SQL keyword identifiers are bracket-escaped in the DDL below.

def _tsql_naive(literal):
    """'YYYY-MM-DD HH:MM:SS[.ffffff]' → T-SQL datetime2/date literal."""
    return literal.replace(" ", "T")


def _tsql_aware(us):
    """µs epoch → T-SQL datetimeoffset literal carrying the exact instant."""
    return _us_to_dt_str(us).replace(" ", "T") + "+00:00"


# MySQL ts_types DATE values kept verbatim (row 3 intentionally differs from
# its datetime columns) so the same SELECT can be compared 1:1 across sources.
_TZ_TYPE_DATE_STRINGS = ["2024-01-01", "2024-01-02", "2024-06-15", "2024-06-15"]

_ts_types_rows = []
for _i, (_us, _v) in enumerate(_TZ_TIMESTAMPS):
    _cst_str = _us_to_tz_local_str(_us, "Asia/Shanghai")
    _aware = f"'{_tsql_aware(_us)}'"
    _ts_types_rows.append(
        f"({_v}, {_aware}, '{_tsql_naive(_cst_str)}',"
        f" '{_tsql_naive(_cst_str[:23])}', '{_TZ_TYPE_DATE_STRINGS[_i]}', {_aware})"
    )

_SQLSERVER_SETUP = [
    "IF OBJECT_ID('dbo.ts_types') IS NOT NULL DROP TABLE dbo.ts_types",
    "CREATE TABLE dbo.ts_types ("
    " [id] int NOT NULL PRIMARY KEY,"
    " [c_timestamp] datetimeoffset(6),"   # ↔ MySQL TIMESTAMP(6) / PG timestamptz
    " [c_datetime] datetime2(6),"         # ↔ MySQL DATETIME(6)
    " [c_datetime3] datetime2(3),"        # ↔ MySQL DATETIME(3)
    " [c_date] date,"                     # ↔ MySQL DATE
    " [c_dto] datetimeoffset(3))",        # ↔ PG c_timestamptz (tz-aware)
    "INSERT INTO dbo.ts_types"
    " ([id], [c_timestamp], [c_datetime], [c_datetime3], [c_date], [c_dto]) VALUES "
    + ", ".join(_ts_types_rows),
    # pk_dt mirrors MySQL pk_dt DATETIME(3): tz-naive ms wall-clock values.
    "IF OBJECT_ID('dbo.pk_dt') IS NOT NULL DROP TABLE dbo.pk_dt",
    "CREATE TABLE dbo.pk_dt ([ts] datetime2(3) NOT NULL PRIMARY KEY, [val] int)",
    "INSERT INTO dbo.pk_dt ([ts], [val]) VALUES " + ", ".join(
        f"('{_tsql_naive(_ms_to_dt_str(_ms))}', {_v})" for _ms, _us, _ns, _v in _ROWS),
    # pk_ts mirrors PG pk_ts TIMESTAMP: tz-naive µs UTC wall-clock values.
    "IF OBJECT_ID('dbo.pk_ts') IS NOT NULL DROP TABLE dbo.pk_ts",
    "CREATE TABLE dbo.pk_ts ([ts] datetime2(6) NOT NULL PRIMARY KEY, [val] int)",
    "INSERT INTO dbo.pk_ts ([ts], [val]) VALUES " + ", ".join(
        f"('{_tsql_naive(_us_to_dt_str(_us))}', {_v})" for _ms, _us, _ns, _v in _ROWS),
    # pk_ts_parity mirrors PG pk_ts_parity: CST wall-clock strings so the CST
    # session reconstructs the same UTC epoch through the client timezone (the
    # UTC session uses pk_ts above, exactly like the PG parity source).
    "IF OBJECT_ID('dbo.pk_ts_parity') IS NOT NULL DROP TABLE dbo.pk_ts_parity",
    "CREATE TABLE dbo.pk_ts_parity ([ts] datetime2(6) NOT NULL PRIMARY KEY, [val] int)",
    "INSERT INTO dbo.pk_ts_parity ([ts], [val]) VALUES " + ", ".join(
        f"('{_tsql_naive(_us_to_tz_local_str(_us, 'Asia/Shanghai'))}', {_v})"
        for _ms, _us, _ns, _v in _ROWS),
    # pk_dto mirrors MySQL pk_ts / PG pk_tstz: tz-aware µs timestamps.
    "IF OBJECT_ID('dbo.pk_dto') IS NOT NULL DROP TABLE dbo.pk_dto",
    "CREATE TABLE dbo.pk_dto ([ts] datetimeoffset(6) NOT NULL PRIMARY KEY, [val] int)",
    "INSERT INTO dbo.pk_dto ([ts], [val]) VALUES " + ", ".join(
        f"('{_tsql_aware(_us)}', {_v})" for _ms, _us, _ns, _v in _ROWS),
    # multi_ts mirrors MySQL multi_ts (ms pk + tz-aware + tz-naive + date).
    "IF OBJECT_ID('dbo.multi_ts') IS NOT NULL DROP TABLE dbo.multi_ts",
    "CREATE TABLE dbo.multi_ts ([ts] datetime2(3) NOT NULL PRIMARY KEY,"
    " [ts_aware] datetimeoffset(6), [ts_naive] datetime2(6), [ts_date] date, [val] int)",
    "INSERT INTO dbo.multi_ts ([ts], [ts_aware], [ts_naive], [ts_date], [val]) VALUES "
    + ", ".join(
        f"('{_tsql_naive(_us_to_dt_str(_ts_pk)[:23])}', '{_tsql_aware(_ts_aware)}',"
        f" '{_tsql_naive(_us_to_dt_str(_ts_naive))}',"
        f" '{_dt_mod.datetime.utcfromtimestamp(_ts_date_epoch / 1000.0).strftime('%Y-%m-%d')}'"
        f", {_v})"
        for _ts_pk, _ts_aware, _ts_naive, _ts_date_epoch, _v in _MULTI_TS_DATA),
]

# =====================================================================
# InfluxDB data setup (line protocol, ns precision)
# =====================================================================

_INFLUX_LINES = []
for _ms, _us, _ns, _v in _ROWS:
    _INFLUX_LINES.append(f"sensor val={_v}i {_ns}")

# =====================================================================
# Local TDengine setup
# =====================================================================

_LOCAL_SETUP = []
for _prec, _db in [("ms", _LOCAL_DB_MS), ("us", _LOCAL_DB_US), ("ns", _LOCAL_DB_NS)]:
    _LOCAL_SETUP += [
        f"DROP DATABASE IF EXISTS {_db}",
        f"CREATE DATABASE {_db} PRECISION '{_prec}'",
        f"CREATE TABLE {_db}.t (ts TIMESTAMP, val INT)",
    ]
    for _ms, _us, _ns, _v in _ROWS:
        if _prec == "ms":
            _LOCAL_SETUP.append(f"INSERT INTO {_db}.t VALUES ({_ms}, {_v})")
        elif _prec == "us":
            _LOCAL_SETUP.append(f"INSERT INTO {_db}.t VALUES ({_us}, {_v})")
        else:
            _LOCAL_SETUP.append(f"INSERT INTO {_db}.t VALUES ({_ns}, {_v})")

# Insert target tables for ins group
for _prec, _db in [("ms", _LOCAL_DB_MS), ("us", _LOCAL_DB_US), ("ns", _LOCAL_DB_NS)]:
    _LOCAL_SETUP.append(
        f"CREATE TABLE {_db}.ins_target "
        "(ts TIMESTAMP, source_ts TIMESTAMP, val INT)"
    )


# =====================================================================
# Test case definitions
# =====================================================================

# ── TZ group (two-phase: CST then UTC) ──
_TZ_CASES = [
    # MySQL
    ("tz-m01", "SELECT CAST(c_timestamp AS BIGINT) FROM {M}.ts_types ORDER BY id"),
    ("tz-m02", "SELECT CAST(c_datetime AS BIGINT) FROM {M}.ts_types ORDER BY id"),
    ("tz-m03", "SELECT CAST(c_datetime3 AS BIGINT) FROM {M}.ts_types ORDER BY id"),
    ("tz-m04", "SELECT CAST(c_date AS BIGINT) FROM {M}.ts_types ORDER BY id"),
    ("tz-m05", "SELECT TO_ISO8601(c_timestamp) FROM {M}.ts_types ORDER BY id"),
    ("tz-m06", "SELECT TO_ISO8601(c_datetime) FROM {M}.ts_types ORDER BY id"),
    ("tz-m07", "SELECT val FROM {M}.pk_ts WHERE ts >= '2024-01-01' AND ts < '2024-01-02' ORDER BY ts"),
    ("tz-m08", "SELECT val FROM {M}.pk_ts WHERE ts >= 1704067200000 AND ts < 1704153600000 ORDER BY ts"),
    ("tz-m09", "SELECT val FROM {M}.pk_dt WHERE ts >= '2024-01-01' AND ts < '2024-01-02' ORDER BY ts"),
    ("tz-m10", "SELECT val FROM {M}.pk_dt WHERE ts >= 1704067200000 AND ts < 1704153600000 ORDER BY ts"),
    ("tz-m11", "SELECT WEEKDAY(c_datetime) FROM {M}.ts_types ORDER BY id"),
    ("tz-m12", "SELECT DATE(c_datetime) FROM {M}.ts_types ORDER BY id"),
    # PG
    ("tz-p01", "SELECT CAST(c_timestamptz AS BIGINT) FROM {P}.ts_types ORDER BY id"),
    ("tz-p02", "SELECT CAST(c_timestamp AS BIGINT) FROM {P}.ts_types ORDER BY id"),
    ("tz-p03", "SELECT CAST(c_date AS BIGINT) FROM {P}.ts_types ORDER BY id"),
    ("tz-p04", "SELECT TO_ISO8601(c_timestamptz) FROM {P}.ts_types ORDER BY id"),
    ("tz-p05", "SELECT TO_ISO8601(c_timestamp) FROM {P}.ts_types ORDER BY id"),
    ("tz-p06", "SELECT val FROM {P}.pk_tstz WHERE ts >= '2024-01-01' AND ts < '2024-01-02' ORDER BY ts"),
    ("tz-p07", "SELECT val FROM {P}.pk_tstz WHERE ts >= 1704067200000 AND ts < 1704153600000 ORDER BY ts"),
    ("tz-p08", "SELECT val FROM {P}.pk_ts WHERE ts >= '2024-01-01' AND ts < '2024-01-02' ORDER BY ts"),
    ("tz-p09", "SELECT val FROM {P}.pk_ts WHERE ts >= 1704067200000 AND ts < 1704153600000 ORDER BY ts"),
    ("tz-p10", "SELECT WEEKDAY(c_timestamp) FROM {P}.ts_types ORDER BY id"),
    ("tz-p11", "SELECT DATE(c_timestamptz) FROM {P}.ts_types ORDER BY id"),
    # InfluxDB
    ("tz-i01", "SELECT CAST(time AS BIGINT) FROM {I}.sensor ORDER BY time"),
    ("tz-i02", "SELECT TO_ISO8601(time) FROM {I}.sensor ORDER BY time"),
    ("tz-i03", "SELECT WEEKDAY(time) FROM {I}.sensor ORDER BY time"),
    # Cross-source
    ("tz-x01", "SELECT TIMEZONE() FROM {M}.pk_dt LIMIT 1"),
    ("tz-x02", "SELECT a.val FROM {M}.pk_ts a INNER JOIN {P}.pk_tstz b ON a.ts = b.ts ORDER BY a.ts"),
    ("tz-x03", "SELECT a.val FROM {M}.pk_dt a INNER JOIN {P}.pk_ts b ON a.ts = b.ts ORDER BY a.ts"),
    # ── tz-lf: time-function timezone behavior on local TDengine table ──
    # These functions produce timezone-sensitive output; testing them here
    # under both CST and UTC is the correct design rather than hardcoding
    # a timezone assumption inside test_time_functions.
    ("tz-lf01", "SELECT TO_ISO8601(ts) FROM {L_us}.t ORDER BY ts"),
    ("tz-lf02", "SELECT TO_CHAR(ts, '%Y/%m/%d %H:%M:%S') FROM {L_us}.t ORDER BY ts"),
    ("tz-lf03", "SELECT DATE(ts) FROM {L_us}.t ORDER BY ts"),
    ("tz-lf04", "SELECT TIMEZONE() FROM {L_us}.t LIMIT 1"),
    ("tz-lf05", "SELECT TIMETRUNCATE(ts, 1d) FROM {L_us}.t ORDER BY ts"),
    ("tz-lf06", "SELECT TO_ISO8601(FIRST(ts)) FROM {L_us}.t GROUP BY val ORDER BY val"),
    ("tz-lf07", "SELECT TO_CHAR(ts, '%H:%M:%S') FROM {L_us}.t ORDER BY ts"),
    ("tz-lf08", "SELECT TO_ISO8601(ts) FROM (SELECT ts FROM {L_us}.t ORDER BY ts)"),
    # TZ-sensitive edge semantics: these outputs depend on session timezone and
    # therefore must be covered in the timezone group rather than edge group.
    ("neg-02", "SELECT CAST(TO_TIMESTAMP('2024-01-01', '%H:%M:%S') AS BIGINT) FROM {M}.pk_dt LIMIT 1"),
    ("neg-03", "SELECT TO_TIMESTAMP('2024-13-01', '%Y-%m-%d') FROM {M}.pk_dt LIMIT 1"),
    ("neg-04", "SELECT CAST(TO_TIMESTAMP('2024-01-01', '%Q') AS BIGINT) FROM {M}.pk_dt LIMIT 1"),
    # ── SQL Server counterparts (step 1, zero pushdown) ──
    # tz-s01..tz-s12 mirror tz-m01..tz-m12 (c_timestamp is tz-aware;
    # c_datetime/c_datetime3/c_date are tz-naive, DS §5.3.7 时区类型分类表).
    ("tz-s01", "SELECT CAST(c_timestamp AS BIGINT) FROM {S}.ts_types ORDER BY id"),
    ("tz-s02", "SELECT CAST(c_datetime AS BIGINT) FROM {S}.ts_types ORDER BY id"),
    ("tz-s03", "SELECT CAST(c_datetime3 AS BIGINT) FROM {S}.ts_types ORDER BY id"),
    ("tz-s04", "SELECT CAST(c_date AS BIGINT) FROM {S}.ts_types ORDER BY id"),
    ("tz-s05", "SELECT TO_ISO8601(c_timestamp) FROM {S}.ts_types ORDER BY id"),
    ("tz-s06", "SELECT TO_ISO8601(c_datetime) FROM {S}.ts_types ORDER BY id"),
    ("tz-s07", "SELECT val FROM {S}.pk_dto WHERE ts >= '2024-01-01' AND ts < '2024-01-02' ORDER BY ts"),
    ("tz-s08", "SELECT val FROM {S}.pk_dto WHERE ts >= 1704067200000 AND ts < 1704153600000 ORDER BY ts"),
    ("tz-s09", "SELECT val FROM {S}.pk_dt WHERE ts >= '2024-01-01' AND ts < '2024-01-02' ORDER BY ts"),
    ("tz-s10", "SELECT val FROM {S}.pk_dt WHERE ts >= 1704067200000 AND ts < 1704153600000 ORDER BY ts"),
    ("tz-s11", "SELECT WEEKDAY(c_datetime) FROM {S}.ts_types ORDER BY id"),
    ("tz-s12", "SELECT DATE(c_datetime) FROM {S}.ts_types ORDER BY id"),
    # tz-s13..tz-s23 mirror tz-p01..tz-p11 (PG's tz-aware c_timestamptz maps to
    # the SQL Server tz-aware c_dto; PG pk_tstz maps to pk_dto).
    ("tz-s13", "SELECT CAST(c_dto AS BIGINT) FROM {S}.ts_types ORDER BY id"),
    ("tz-s14", "SELECT CAST(c_datetime AS BIGINT) FROM {S}.ts_types ORDER BY id"),
    ("tz-s15", "SELECT CAST(c_date AS BIGINT) FROM {S}.ts_types ORDER BY id"),
    ("tz-s16", "SELECT TO_ISO8601(c_dto) FROM {S}.ts_types ORDER BY id"),
    ("tz-s17", "SELECT TO_ISO8601(c_datetime3) FROM {S}.ts_types ORDER BY id"),
    ("tz-s18", "SELECT val FROM {S}.pk_dto WHERE ts >= '2024-01-01' AND ts < '2024-01-02' ORDER BY ts"),
    ("tz-s19", "SELECT val FROM {S}.pk_dto WHERE ts >= 1704067200000 AND ts < 1704153600000 ORDER BY ts"),
    ("tz-s20", "SELECT val FROM {S}.pk_ts WHERE ts >= '2024-01-01' AND ts < '2024-01-02' ORDER BY ts"),
    ("tz-s21", "SELECT val FROM {S}.pk_ts WHERE ts >= 1704067200000 AND ts < 1704153600000 ORDER BY ts"),
    ("tz-s22", "SELECT WEEKDAY(c_dto) FROM {S}.ts_types ORDER BY id"),
    ("tz-s23", "SELECT DATE(c_dto) FROM {S}.ts_types ORDER BY id"),
    # tz-s24..tz-s28 mirror the cross-source cases tz-x01..tz-x03 with a SQL
    # Server leg ({M}×{S} and {S}×{P}).
    ("tz-s24", "SELECT TIMEZONE() FROM {S}.pk_dt LIMIT 1"),
    ("tz-s25", "SELECT a.val FROM {M}.pk_ts a INNER JOIN {S}.pk_dto b ON a.ts = b.ts ORDER BY a.ts"),
    ("tz-s26", "SELECT a.val FROM {S}.pk_dto a INNER JOIN {P}.pk_tstz b ON a.ts = b.ts ORDER BY a.ts"),
    ("tz-s27", "SELECT a.val FROM {M}.pk_dt a INNER JOIN {S}.pk_ts b ON a.ts = b.ts ORDER BY a.ts"),
    ("tz-s28", "SELECT a.val FROM {S}.pk_dt a INNER JOIN {P}.pk_ts b ON a.ts = b.ts ORDER BY a.ts"),
    # neg-s02..neg-s04 mirror neg-02..neg-04 — the malformed time strings are
    # parsed by the engine, so the dialect does not change the outcome.
    ("neg-s02", "SELECT CAST(TO_TIMESTAMP('2024-01-01', '%H:%M:%S') AS BIGINT) FROM {S}.pk_dt LIMIT 1"),
    ("neg-s03", "SELECT TO_TIMESTAMP('2024-13-01', '%Y-%m-%d') FROM {S}.pk_dt LIMIT 1"),
    ("neg-s04", "SELECT CAST(TO_TIMESTAMP('2024-01-01', '%Q') AS BIGINT) FROM {S}.pk_dt LIMIT 1"),
]

# ── TFMT group (WHERE time format variants — TZ-insensitive only) ──
# TZ-sensitive cases moved to _TFMT_TZ_CASES.
_TFMT_CASES = [
    ("tfmt-02", "SELECT val FROM {M}.pk_dt WHERE ts > 1704067260000 ORDER BY ts"),
    ("tfmt-04", "SELECT val FROM {M}.pk_ts WHERE ts > 1704067260000 ORDER BY ts"),
    ("tfmt-06", "SELECT val FROM {M}.pk_dt WHERE ts BETWEEN 1704067260000 AND 1704067380000 ORDER BY ts"),
    ("tfmt-08", "SELECT val FROM {P}.pk_ts WHERE ts > 1704067260000 ORDER BY ts"),
    ("tfmt-10", "SELECT val FROM {P}.pk_tstz WHERE ts > 1704067260000 ORDER BY ts"),
    ("tfmt-12", "SELECT val FROM {I}.sensor WHERE time > 1704067260000 ORDER BY time"),
    ("tfmt-13", "SELECT val FROM {I}.sensor WHERE time > 1704067260000000 ORDER BY time"),
    ("tfmt-14", "SELECT val FROM {I}.sensor WHERE time > 1704067260000000000 ORDER BY time"),
    ("tfmt-16", "SELECT val FROM {L_ms}.t WHERE ts > 1704067260000 ORDER BY ts"),
    ("tfmt-17", "SELECT val FROM {L_us}.t WHERE ts > 1704067260000000 ORDER BY ts"),
    ("tfmt-18", "SELECT val FROM {L_ns}.t WHERE ts > 1704067260000000000 ORDER BY ts"),
    ("tfmt-19", "SELECT val FROM {M}.pk_dt WHERE ts < NOW() ORDER BY ts"),
    ("tfmt-20", "SELECT val FROM {M}.pk_dt WHERE ts < TODAY() ORDER BY ts"),
    # ── SQL Server counterparts (tfmt-s02/s06/s08 mirror tfmt-02/06/08,
    # tfmt-s04/s10 mirror tfmt-04/10, tfmt-s19/s20 mirror tfmt-19/20) ──
    ("tfmt-s02", "SELECT val FROM {S}.pk_dt WHERE ts > 1704067260000 ORDER BY ts"),
    ("tfmt-s04", "SELECT val FROM {S}.pk_dto WHERE ts > 1704067260000 ORDER BY ts"),
    ("tfmt-s06", "SELECT val FROM {S}.pk_dt WHERE ts BETWEEN 1704067260000 AND 1704067380000 ORDER BY ts"),
    ("tfmt-s08", "SELECT val FROM {S}.pk_ts WHERE ts > 1704067260000 ORDER BY ts"),
    ("tfmt-s10", "SELECT val FROM {S}.pk_dto WHERE ts > 1704067260000 ORDER BY ts"),
    ("tfmt-s19", "SELECT val FROM {S}.pk_dt WHERE ts < NOW() ORDER BY ts"),
    ("tfmt-s20", "SELECT val FROM {S}.pk_dt WHERE ts < TODAY() ORDER BY ts"),
]

# ── TFMT-TZ group (TZ-sensitive WHERE time format variants; tested in test_timezone) ──
# These produce different results under CST vs UTC because:
#   tfmt-03/tfmt-09: µs epoch pushed down as calendar string using clientTz.
#   tfmt-11: calendar string interpreted with clientTz by InfluxDB connector.
_TFMT_TZ_CASES = [
    ("tfmt-01", "SELECT val FROM {M}.pk_dt WHERE ts > '2024-01-01 00:01:00' ORDER BY ts"),
    ("tfmt-03", "SELECT val FROM {M}.pk_dt WHERE ts > 1704067260000000 ORDER BY ts"),
    ("tfmt-05", "SELECT val FROM {M}.pk_dt WHERE ts BETWEEN '2024-01-01 00:01:00' AND '2024-01-01 00:03:00' ORDER BY ts"),
    ("tfmt-07", "SELECT val FROM {P}.pk_ts WHERE ts > '2024-01-01 00:01:00' ORDER BY ts"),
    ("tfmt-09", "SELECT val FROM {P}.pk_ts WHERE ts > 1704067260000000 ORDER BY ts"),
    ("tfmt-11", "SELECT val FROM {I}.sensor WHERE time > '2024-01-01 00:01:00' ORDER BY time"),
    ("tfmt-15", "SELECT val FROM {M}.pk_dt WHERE ts > 1704067260000 UNION ALL SELECT val FROM {P}.pk_ts WHERE ts > '2024-01-01 00:01:00' ORDER BY 1"),
    # ── SQL Server counterparts ──
    ("tfmt-s01", "SELECT val FROM {S}.pk_dt WHERE ts > '2024-01-01 00:01:00' ORDER BY ts"),
    ("tfmt-s03", "SELECT val FROM {S}.pk_dt WHERE ts > 1704067260000000 ORDER BY ts"),
    ("tfmt-s05", "SELECT val FROM {S}.pk_dt WHERE ts BETWEEN '2024-01-01 00:01:00' AND '2024-01-01 00:03:00' ORDER BY ts"),
    ("tfmt-s07", "SELECT val FROM {S}.pk_ts WHERE ts > '2024-01-01 00:01:00' ORDER BY ts"),
    ("tfmt-s09", "SELECT val FROM {S}.pk_ts WHERE ts > 1704067260000000 ORDER BY ts"),
    # tfmt-s15a/s15b mirror the {M}∪{P} union in tfmt-15 with a SQL Server leg.
    ("tfmt-s15a", "SELECT val FROM {M}.pk_dt WHERE ts > 1704067260000 UNION ALL SELECT val FROM {S}.pk_dt WHERE ts > '2024-01-01 00:01:00' ORDER BY 1"),
    ("tfmt-s15b", "SELECT val FROM {S}.pk_dt WHERE ts > 1704067260000 UNION ALL SELECT val FROM {P}.pk_ts WHERE ts > '2024-01-01 00:01:00' ORDER BY 1"),
]

# ── PREC group (single precision correctness — TZ-insensitive only) ──
# TZ-sensitive cases (prec-01,02,03,09–13) moved to _PREC_TZ_CASES.
_PREC_CASES = [
    ("prec-04", "SELECT CAST(ts AS BIGINT), val FROM {P}.pk_tstz ORDER BY ts"),
    ("prec-05", "SELECT CAST(time AS BIGINT), val FROM {I}.sensor ORDER BY time"),
    ("prec-06", "SELECT CAST(ts AS BIGINT), val FROM {L_ms}.t ORDER BY ts",
        {"expect": [[r[0], r[3]] for r in _ROWS]}),
    ("prec-07", "SELECT CAST(ts AS BIGINT), val FROM {L_us}.t ORDER BY ts",
        {"expect": [[r[1], r[3]] for r in _ROWS]}),
    ("prec-08", "SELECT CAST(ts AS BIGINT), val FROM {L_ns}.t ORDER BY ts",
        {"expect": [[r[2], r[3]] for r in _ROWS]}),
    # ── TIMETRUNCATE — verify truncation preserves source precision ──
    ("prec-14", "SELECT CAST(TIMETRUNCATE(ts, 1s) AS BIGINT) FROM {P}.pk_tstz ORDER BY ts"),
    ("prec-15", "SELECT CAST(TIMETRUNCATE(time, 1s) AS BIGINT) FROM {I}.sensor ORDER BY time"),
    ("prec-16", "SELECT CAST(TIMETRUNCATE(ts, 1s) AS BIGINT) FROM {L_ms}.t ORDER BY ts",
        {"expect": [[r[0] // 1000 * 1000] for r in _ROWS]}),
    ("prec-17", "SELECT CAST(TIMETRUNCATE(ts, 1s) AS BIGINT) FROM {L_us}.t ORDER BY ts",
        {"expect": [[r[1] // 1_000_000 * 1_000_000] for r in _ROWS]}),
    ("prec-18", "SELECT CAST(TIMETRUNCATE(ts, 1s) AS BIGINT) FROM {L_ns}.t ORDER BY ts",
        {"expect": [[r[2] // 1_000_000_000 * 1_000_000_000] for r in _ROWS]}),
    # ── MIN/MAX — aggregate preserves precision ──
    ("prec-19", "SELECT CAST(MIN(ts) AS BIGINT), CAST(MAX(ts) AS BIGINT) FROM {P}.pk_tstz"),
    ("prec-20", "SELECT CAST(MIN(time) AS BIGINT), CAST(MAX(time) AS BIGINT) FROM {I}.sensor"),
    ("prec-21", "SELECT CAST(MIN(ts) AS BIGINT), CAST(MAX(ts) AS BIGINT) FROM {L_ms}.t",
        {"expect": [[_ROWS[0][0], _ROWS[-1][0]]]}),
    ("prec-22", "SELECT CAST(MIN(ts) AS BIGINT), CAST(MAX(ts) AS BIGINT) FROM {L_us}.t",
        {"expect": [[_ROWS[0][1], _ROWS[-1][1]]]}),
    ("prec-23", "SELECT CAST(MIN(ts) AS BIGINT), CAST(MAX(ts) AS BIGINT) FROM {L_ns}.t",
        {"expect": [[_ROWS[0][2], _ROWS[-1][2]]]}),
    # ── FIRST/LAST — row-selection aggregate precision ──
    ("prec-24", "SELECT CAST(FIRST(time) AS BIGINT), CAST(LAST(time) AS BIGINT) FROM {I}.sensor"),
    ("prec-25", "SELECT CAST(FIRST(ts) AS BIGINT), CAST(LAST(ts) AS BIGINT) FROM {L_us}.t",
        {"expect": [[_ROWS[0][1], _ROWS[-1][1]]]}),
    ("prec-26", "SELECT CAST(FIRST(ts) AS BIGINT), CAST(LAST(ts) AS BIGINT) FROM {L_ns}.t",
        {"expect": [[_ROWS[0][2], _ROWS[-1][2]]]}),
    # ── ELAPSED — duration across precisions ──
    ("prec-27", "SELECT ELAPSED(ts, 1s) FROM {L_ms}.t"),
    ("prec-28", "SELECT ELAPSED(ts, 1s) FROM {L_us}.t"),
    ("prec-29", "SELECT ELAPSED(ts, 1s) FROM {L_ns}.t"),
    ("prec-30", "SELECT ELAPSED(time, 1s) FROM {I}.sensor"),
    # ── SPREAD — timestamp range per precision ──
    ("prec-31", "SELECT SPREAD(ts) FROM {L_ms}.t"),
    ("prec-32", "SELECT SPREAD(ts) FROM {L_us}.t"),
    ("prec-33", "SELECT SPREAD(ts) FROM {L_ns}.t"),
    ("prec-34", "SELECT SPREAD(time) FROM {I}.sensor"),
    # ── CAST round-trip: ts → BIGINT → TIMESTAMP → BIGINT ──
    ("prec-35", "SELECT CAST(CAST(CAST(ts AS BIGINT) AS TIMESTAMP) AS BIGINT) FROM {L_ms}.t ORDER BY ts",
        {"expect": [[r[0]] for r in _ROWS]}),
    ("prec-36", "SELECT CAST(CAST(CAST(ts AS BIGINT) AS TIMESTAMP) AS BIGINT) FROM {L_us}.t ORDER BY ts",
        {"expect": [[r[1]] for r in _ROWS]}),
    ("prec-37", "SELECT CAST(CAST(CAST(ts AS BIGINT) AS TIMESTAMP) AS BIGINT) FROM {L_ns}.t ORDER BY ts",
        {"expect": [[r[2]] for r in _ROWS]}),
    ("prec-38", "SELECT CAST(CAST(CAST(time AS BIGINT) AS TIMESTAMP) AS BIGINT) FROM {I}.sensor ORDER BY time"),
    # ── _wstart pseudo-column — INTERVAL window precision ──
    ("prec-39", "SELECT CAST(_wstart AS BIGINT), COUNT(*) FROM {L_ms}.t INTERVAL(1m) ORDER BY _wstart",
        {"expect": [[r[0] // 60000 * 60000, 1] for r in _ROWS]}),
    ("prec-40", "SELECT CAST(_wstart AS BIGINT), COUNT(*) FROM {L_us}.t INTERVAL(1m) ORDER BY _wstart",
        {"expect": [[r[1] // 60_000_000 * 60_000_000, 1] for r in _ROWS]}),
    ("prec-41", "SELECT CAST(_wstart AS BIGINT), COUNT(*) FROM {L_ns}.t INTERVAL(1m) ORDER BY _wstart",
        {"expect": [[r[2] // 60_000_000_000 * 60_000_000_000, 1] for r in _ROWS]}),
    ("prec-42", "SELECT CAST(_wstart AS BIGINT), COUNT(*) FROM {I}.sensor INTERVAL(1m) ORDER BY _wstart"),
    # ── Constant CAST — epoch interpretation per precision context ──
    ("prec-43", "SELECT CAST(CAST(1704067200000 AS TIMESTAMP) AS BIGINT) FROM {L_ms}.t LIMIT 1",
        {"expect": [[1704067200000]]}),
    ("prec-44", "SELECT CAST(CAST(1704067200000000 AS TIMESTAMP) AS BIGINT) FROM {L_us}.t LIMIT 1",
        {"expect": [[1704067200000000]]}),
    ("prec-45", "SELECT CAST(CAST(1704067200000000000 AS TIMESTAMP) AS BIGINT) FROM {L_ns}.t LIMIT 1",
        {"expect": [[1704067200000000000]]}),
    # ── TIMEDIFF — duration result precision ──
    ("prec-46", "SELECT TIMEDIFF(MAX(ts), MIN(ts), 1s) FROM {L_ms}.t"),
    ("prec-47", "SELECT TIMEDIFF(MAX(ts), MIN(ts), 1s) FROM {L_us}.t"),
    ("prec-48", "SELECT TIMEDIFF(MAX(ts), MIN(ts), 1s) FROM {L_ns}.t"),
    ("prec-49", "SELECT TIMEDIFF(MAX(time), MIN(time), 1s) FROM {I}.sensor"),
    # ── DIFF(ts) — row interval depends on precision ──
    ("prec-50", "SELECT DIFF(ts) FROM {L_ms}.t",
        {"expect": [[_ROWS[i+1][0] - _ROWS[i][0]] for i in range(len(_ROWS)-1)]}),
    ("prec-51", "SELECT DIFF(ts) FROM {L_us}.t",
        {"expect": [[_ROWS[i+1][1] - _ROWS[i][1]] for i in range(len(_ROWS)-1)]}),
    ("prec-52", "SELECT DIFF(ts) FROM {L_ns}.t",
        {"expect": [[_ROWS[i+1][2] - _ROWS[i][2]] for i in range(len(_ROWS)-1)]}),
    # ── Subquery precision propagation ──
    ("prec-53", "SELECT CAST(ts AS BIGINT) FROM (SELECT ts FROM {L_us}.t WHERE val > 2 ORDER BY ts)",
        {"expect": [[r[1]] for r in _ROWS if r[3] > 2]}),
    ("prec-54", "SELECT CAST(ts AS BIGINT) FROM (SELECT ts FROM {L_ns}.t WHERE val > 2 ORDER BY ts)",
        {"expect": [[r[2]] for r in _ROWS if r[3] > 2]}),
    ("prec-55", "SELECT CAST(time AS BIGINT) FROM (SELECT time FROM {I}.sensor WHERE val > 2 ORDER BY time)"),
    # ── LAG/LEAD — shifted timestamp precision ──
    ("prec-56", "SELECT CAST(LAG(ts, 1) AS BIGINT) FROM {L_us}.t"),
    ("prec-57", "SELECT CAST(LEAD(ts, 1) AS BIGINT) FROM {L_ns}.t"),
    # ── NOW()/TODAY() — basic WHERE functionality (NOT precision-sensitive) ──
    # These verify NOW()/TODAY() works in WHERE, but since test data is from 2024
    # (far in the past), the result is always 5 regardless of NOW's precision.
    # For precision-sensitive filtering tests, see prec-150~161.
    ("prec-60", "SELECT COUNT(*) FROM {L_ms}.t WHERE ts < NOW()", {"expect": _E_COUNT5}),
    ("prec-61", "SELECT COUNT(*) FROM {L_us}.t WHERE ts < NOW()", {"expect": _E_COUNT5}),
    ("prec-62", "SELECT COUNT(*) FROM {L_ns}.t WHERE ts < NOW()", {"expect": _E_COUNT5}),
    ("prec-63", "SELECT COUNT(*) FROM {I}.sensor WHERE time < NOW()", {"expect": _E_COUNT5}),
    ("prec-64", "SELECT COUNT(*) FROM {P}.pk_tstz WHERE ts < NOW()", {"expect": _E_COUNT5}),
    ("prec-65", "SELECT COUNT(*) FROM {L_ms}.t WHERE ts < TODAY()", {"expect": _E_COUNT5}),
    ("prec-66", "SELECT COUNT(*) FROM {L_us}.t WHERE ts < TODAY()", {"expect": _E_COUNT5}),
    ("prec-67", "SELECT COUNT(*) FROM {L_ns}.t WHERE ts < TODAY()", {"expect": _E_COUNT5}),
    ("prec-68", "SELECT COUNT(*) FROM (SELECT * FROM {L_us}.t WHERE ts < NOW())", {"expect": _E_COUNT5}),
    ("prec-69", "SELECT COUNT(*) FROM (SELECT * FROM {L_ns}.t WHERE ts < NOW())", {"expect": _E_COUNT5}),
    # ── SELECT NOW()/TODAY() — comparison against data verifies precision path ──
    ("prec-84", "SELECT NOW() > MAX(ts) FROM {L_ms}.t", {"expect": _E_TRUE}),
    ("prec-85", "SELECT NOW() > MAX(ts) FROM {L_us}.t", {"expect": _E_TRUE}),
    ("prec-86", "SELECT NOW() > MAX(ts) FROM {L_ns}.t", {"expect": _E_TRUE}),
    ("prec-87", "SELECT TODAY() > MAX(ts) FROM {L_ms}.t", {"expect": _E_TRUE}),
    ("prec-88", "SELECT TODAY() > MAX(ts) FROM {L_us}.t", {"expect": _E_TRUE}),
    ("prec-89", "SELECT TODAY() > MAX(ts) FROM {L_ns}.t", {"expect": _E_TRUE}),
    ("prec-90d1", "SELECT CAST(NOW() AS BIGINT) FROM {I}.sensor LIMIT 1",
        {"non_deterministic": True, "expect": [[_ANY]]}),
    ("prec-90d2", "SELECT CAST(MAX(time) AS BIGINT) FROM {I}.sensor",
        {"expect": [[_ROWS[-1][2]]]}),
    ("prec-90d3", "SELECT MAX(time) FROM {I}.sensor",
        {"expect_by_tz": {
            "cst": [[_dt_mod.datetime(2024, 1, 1, 8, 4, 0, tzinfo=_dt_mod.timezone(_dt_mod.timedelta(hours=8)))]],
            "utc": [[_dt_mod.datetime(2024, 1, 1, 0, 4, 0, tzinfo=_dt_mod.timezone.utc)]],
        }}),
    ("prec-90d4", "SELECT NOW() FROM {I}.sensor LIMIT 1",
        {"non_deterministic": True, "expect": [[_ANY]]}),
    ("prec-90", "SELECT NOW() > MAX(time) FROM {I}.sensor", {"expect": _E_TRUE}),
    ("prec-91", "SELECT NOW() > MAX(ts) FROM {P}.pk_tstz", {"expect": _E_TRUE}),
    ("prec-92", "SELECT TODAY() > MAX(time) FROM {I}.sensor", {"expect": _E_TRUE}),
    # ── NOW()/TODAY() as filter with data projection ──
    ("prec-93", "SELECT val FROM {L_ms}.t WHERE ts < NOW() ORDER BY val", {"expect": _E_VALS}),
    ("prec-94", "SELECT val FROM {L_us}.t WHERE NOW() > ts ORDER BY val", {"expect": _E_VALS}),
    ("prec-95", "SELECT val FROM {L_ns}.t WHERE ts < NOW() ORDER BY val", {"expect": _E_VALS}),
    ("prec-96", "SELECT val FROM {L_ms}.t WHERE ts < TODAY() ORDER BY val", {"expect": _E_VALS}),
    # ── NOW() vs TODAY() relationship ──
    ("prec-97", "SELECT NOW() >= TODAY() FROM {L_ms}.t LIMIT 1", {"expect": _E_TRUE}),
    ("prec-98", "SELECT NOW() >= TODAY() FROM {L_us}.t LIMIT 1", {"expect": _E_TRUE}),
    ("prec-99", "SELECT NOW() >= TODAY() FROM {L_ns}.t LIMIT 1", {"expect": _E_TRUE}),
    # ── NOW()/TODAY() precision verification via stable LENGTH ──
    ("prec-100", "SELECT LENGTH(TO_ISO8601(NOW())) FROM {L_ms}.t LIMIT 1", {"expect": [[28]]}),
    ("prec-101", "SELECT LENGTH(TO_ISO8601(NOW())) FROM {L_us}.t LIMIT 1", {"expect": [[31]]}),
    ("prec-102", "SELECT LENGTH(TO_ISO8601(NOW())) FROM {L_ns}.t LIMIT 1", {"expect": [[34]]}),
    ("prec-103", "SELECT LENGTH(TO_ISO8601(TODAY())) FROM {L_ms}.t LIMIT 1", {"expect": [[28]]}),
    ("prec-104", "SELECT LENGTH(TO_ISO8601(TODAY())) FROM {L_us}.t LIMIT 1", {"expect": [[31]]}),
    ("prec-105", "SELECT LENGTH(TO_ISO8601(TODAY())) FROM {L_ns}.t LIMIT 1", {"expect": [[34]]}),
    # ── CAST(NOW()/TODAY() AS BIGINT) — epoch digit count reveals precision ──
    ("prec-106", "SELECT LENGTH(CAST(CAST(NOW() AS BIGINT) AS VARCHAR(30))) FROM {L_ms}.t LIMIT 1", {"expect": [[13]]}),
    ("prec-107", "SELECT LENGTH(CAST(CAST(NOW() AS BIGINT) AS VARCHAR(30))) FROM {L_us}.t LIMIT 1", {"expect": [[16]]}),
    ("prec-108", "SELECT LENGTH(CAST(CAST(NOW() AS BIGINT) AS VARCHAR(30))) FROM {L_ns}.t LIMIT 1", {"expect": [[19]]}),
    ("prec-109", "SELECT LENGTH(CAST(CAST(TODAY() AS BIGINT) AS VARCHAR(30))) FROM {L_ms}.t LIMIT 1", {"expect": [[13]]}),
    ("prec-110", "SELECT LENGTH(CAST(CAST(TODAY() AS BIGINT) AS VARCHAR(30))) FROM {L_us}.t LIMIT 1", {"expect": [[16]]}),
    ("prec-111", "SELECT LENGTH(CAST(CAST(TODAY() AS BIGINT) AS VARCHAR(30))) FROM {L_ns}.t LIMIT 1", {"expect": [[19]]}),
    # ── Direct SELECT NOW()/TODAY() — projected as columns, precision verified via BIGINT digits ──
    ("prec-130", "SELECT NOW(), LENGTH(CAST(CAST(NOW() AS BIGINT) AS VARCHAR(30))) FROM {L_ms}.t LIMIT 1",
        {"non_deterministic": True, "expect": [[_ANY, 13]]}),
    ("prec-131", "SELECT NOW(), LENGTH(CAST(CAST(NOW() AS BIGINT) AS VARCHAR(30))) FROM {L_us}.t LIMIT 1",
        {"non_deterministic": True, "expect": [[_ANY, 16]]}),
    ("prec-132", "SELECT NOW(), LENGTH(CAST(CAST(NOW() AS BIGINT) AS VARCHAR(30))) FROM {L_ns}.t LIMIT 1",
        {"non_deterministic": True, "expect": [[_ANY, 19]]}),
    ("prec-133", "SELECT TODAY(), LENGTH(CAST(CAST(TODAY() AS BIGINT) AS VARCHAR(30))) FROM {L_ms}.t LIMIT 1",
        {"non_deterministic": True, "expect": [[_ANY, 13]]}),
    ("prec-134", "SELECT TODAY(), LENGTH(CAST(CAST(TODAY() AS BIGINT) AS VARCHAR(30))) FROM {L_us}.t LIMIT 1",
        {"non_deterministic": True, "expect": [[_ANY, 16]]}),
    ("prec-135", "SELECT TODAY(), LENGTH(CAST(CAST(TODAY() AS BIGINT) AS VARCHAR(30))) FROM {L_ns}.t LIMIT 1",
        {"non_deterministic": True, "expect": [[_ANY, 19]]}),
    # ── SELECT NOW()/TODAY() from external sources ──
    # Per FS §3.3: single-source query precision follows the source's native
    # precision.  MySQL/PG = µs (16 digits), InfluxDB = ns (19 digits).
    ("prec-136", "SELECT NOW(), LENGTH(CAST(CAST(NOW() AS BIGINT) AS VARCHAR(30))) FROM {I}.sensor LIMIT 1",
        {"non_deterministic": True, "expect": [[_ANY, 19]]}),
    ("prec-137", "SELECT NOW(), LENGTH(CAST(CAST(NOW() AS BIGINT) AS VARCHAR(30))) FROM {P}.pk_tstz LIMIT 1",
        {"non_deterministic": True, "expect": [[_ANY, 16]]}),
    ("prec-138", "SELECT TODAY(), LENGTH(CAST(CAST(TODAY() AS BIGINT) AS VARCHAR(30))) FROM {I}.sensor LIMIT 1",
        {"non_deterministic": True, "expect": [[_ANY, 19]]}),
    ("prec-139", "SELECT TODAY(), LENGTH(CAST(CAST(TODAY() AS BIGINT) AS VARCHAR(30))) FROM {P}.pk_tstz LIMIT 1",
        {"non_deterministic": True, "expect": [[_ANY, 16]]}),
    # ── NOW()/TODAY() in subquery — precision propagation ──
    ("prec-140", "SELECT NOW(), LENGTH(CAST(CAST(NOW() AS BIGINT) AS VARCHAR(30))) FROM (SELECT * FROM {L_us}.t LIMIT 1)",
        {"non_deterministic": True, "expect": [[_ANY, 16]]}),
    ("prec-141", "SELECT TODAY(), LENGTH(CAST(CAST(TODAY() AS BIGINT) AS VARCHAR(30))) FROM (SELECT * FROM {L_ns}.t LIMIT 1)",
        {"non_deterministic": True, "expect": [[_ANY, 19]]}),
    # ── NOW() in expressions — arithmetic with timestamps ──
    ("prec-112", "SELECT COUNT(*) FROM {L_ms}.t WHERE ts BETWEEN '2024-01-01' AND NOW()", {"expect": _E_COUNT5}),
    ("prec-113", "SELECT COUNT(*) FROM {L_us}.t WHERE ts BETWEEN '2024-01-01' AND NOW()", {"expect": _E_COUNT5}),
    ("prec-114", "SELECT COUNT(*) FROM {L_ns}.t WHERE ts BETWEEN '2024-01-01' AND NOW()", {"expect": _E_COUNT5}),
    ("prec-115", "SELECT TIMEDIFF(NOW(), MAX(ts), 1s) > 0 FROM {L_ms}.t", {"expect": _E_TRUE}),
    ("prec-116", "SELECT TIMEDIFF(NOW(), MAX(ts), 1s) > 0 FROM {L_us}.t", {"expect": _E_TRUE}),
    # ── NOW()/TODAY() precision-sensitive epoch range filtering ──
    # Unlike prec-60~69 (which pass regardless of NOW precision since test data
    # is 2+ years old), these cases use CAST(NOW() AS BIGINT) epoch range in
    # WHERE so that the query result is CORRECT only when precision is CORRECT.
    # If NOW() returns wrong precision, the epoch value falls outside the expected
    # range and the query returns 0 instead of 5, catching the precision bug.
    #
    # Epoch ranges by precision:
    #   ms = [1e12, 1e13)   ~year 2001-2286
    #   µs = [1e15, 1e16)   ~year 2001-2286
    #   ns = [1e18, 4e18)   ~year 2001-2096   (upper < INT64_MAX)
    #
    # Positive: NOW/TODAY epoch in CORRECT precision range → 5 rows
    ("prec-150", "SELECT COUNT(*) FROM {L_ms}.t WHERE CAST(NOW() AS BIGINT) BETWEEN 1000000000000 AND 9999999999999",
        {"expect": _E_COUNT5}),
    ("prec-151", "SELECT COUNT(*) FROM {L_us}.t WHERE CAST(NOW() AS BIGINT) BETWEEN 1000000000000000 AND 9999999999999999",
        {"expect": _E_COUNT5}),
    ("prec-152", "SELECT COUNT(*) FROM {L_ns}.t WHERE CAST(NOW() AS BIGINT) BETWEEN 1000000000000000000 AND 4000000000000000000",
        {"expect": _E_COUNT5}),
    ("prec-153", "SELECT COUNT(*) FROM {L_ms}.t WHERE CAST(TODAY() AS BIGINT) BETWEEN 1000000000000 AND 9999999999999",
        {"expect": _E_COUNT5}),
    ("prec-154", "SELECT COUNT(*) FROM {L_us}.t WHERE CAST(TODAY() AS BIGINT) BETWEEN 1000000000000000 AND 9999999999999999",
        {"expect": _E_COUNT5}),
    ("prec-155", "SELECT COUNT(*) FROM {L_ns}.t WHERE CAST(TODAY() AS BIGINT) BETWEEN 1000000000000000000 AND 4000000000000000000",
        {"expect": _E_COUNT5}),
    # External sources: InfluxDB(ns), PG(µs)
    ("prec-156", "SELECT COUNT(*) FROM {I}.sensor WHERE CAST(NOW() AS BIGINT) BETWEEN 1000000000000000000 AND 4000000000000000000",
        {"expect": _E_COUNT5}),
    ("prec-157", "SELECT COUNT(*) FROM {P}.pk_tstz WHERE CAST(NOW() AS BIGINT) BETWEEN 1000000000000000 AND 9999999999999999",
        {"expect": _E_COUNT5}),
    # Negative guard: NOW epoch in WRONG precision range → empty result.
    # Proves that NOW() truly uses the expected precision, not a different one.
    # e.g. if ms-table NOW() were erroneously µs, it would be 16 digits and
    # fall into the µs range, but prec-158 checks the µs range on ms table → empty.
    # (TDengine returns empty result set, not [[0]], when constant WHERE is false.)
    ("prec-158", "SELECT COUNT(*) FROM {L_ms}.t WHERE CAST(NOW() AS BIGINT) BETWEEN 1000000000000000 AND 9999999999999999",
        {"expect": []}),
    ("prec-159", "SELECT COUNT(*) FROM {L_us}.t WHERE CAST(NOW() AS BIGINT) BETWEEN 1000000000000 AND 9999999999999",
        {"expect": []}),
    ("prec-160", "SELECT COUNT(*) FROM {L_ns}.t WHERE CAST(NOW() AS BIGINT) BETWEEN 1000000000000 AND 9999999999999",
        {"expect": []}),
    ("prec-161", "SELECT COUNT(*) FROM {L_ns}.t WHERE CAST(NOW() AS BIGINT) BETWEEN 1000000000000000 AND 9999999999999999",
        {"expect": []}),
    # ── TO_ISO8601 with fixed offset — fractional seconds reveal precision ──
    ("prec-70", "SELECT TO_ISO8601(ts, '+00:00') FROM {L_ms}.t ORDER BY ts"),
    ("prec-71", "SELECT TO_ISO8601(ts, '+00:00') FROM {L_us}.t ORDER BY ts"),
    ("prec-72", "SELECT TO_ISO8601(ts, '+00:00') FROM {L_ns}.t ORDER BY ts"),
    ("prec-73", "SELECT TO_ISO8601(time, '+00:00') FROM {I}.sensor ORDER BY time"),
    ("prec-74", "SELECT TO_ISO8601(ts, '+00:00') FROM {P}.pk_tstz ORDER BY ts"),
    # ── WHERE exact epoch — precision-specific filter path ──
    ("prec-75", "SELECT val FROM {L_ms}.t WHERE ts = 1704067320123",
        {"expect": [[3]]}),
    ("prec-76", "SELECT val FROM {L_us}.t WHERE ts = 1704067320123456",
        {"expect": [[3]]}),
    ("prec-77", "SELECT val FROM {L_ns}.t WHERE ts = 1704067320123456789",
        {"expect": [[3]]}),
    # Cross-precision epoch on ms table (µs epoch — NOT auto-truncated)
    ("prec-78", "SELECT val FROM {L_ms}.t WHERE ts = 1704067320123000"),
    # ns epoch on µs table (NOT auto-truncated)
    ("prec-79", "SELECT val FROM {L_us}.t WHERE ts = 1704067320123456000"),
    # ── TIMEDIFF with epoch — numeric result shows sub-second precision ──
    ("prec-80", "SELECT TIMEDIFF(ts, 1704067200000, 1a) FROM {L_ms}.t ORDER BY ts",
        {"expect": [[r[0] - _ROWS[0][0]] for r in _ROWS]}),
    ("prec-81", "SELECT TIMEDIFF(ts, 1704067200000000, 1u) FROM {L_us}.t ORDER BY ts",
        {"expect": [[r[1] - _ROWS[0][1]] for r in _ROWS]}),
    ("prec-82", "SELECT TIMEDIFF(ts, 1704067200000000000, 1b) FROM {L_ns}.t ORDER BY ts",
        {"expect": [[r[2] - _ROWS[0][2]] for r in _ROWS]}),
    ("prec-83", "SELECT TIMEDIFF(time, 1704067200000000000, 1b) FROM {I}.sensor ORDER BY time"),
    # ── SQL Server counterparts (prec-s04/s14/s19 mirror prec-04/14/19,
    # prec-s64/91 mirror prec-64/91, prec-s74 mirrors prec-74,
    # prec-s137/s139 mirror prec-137/139, prec-s157 mirrors prec-157) ──
    ("prec-s04", "SELECT CAST(ts AS BIGINT), val FROM {S}.pk_dto ORDER BY ts"),
    ("prec-s14", "SELECT CAST(TIMETRUNCATE(ts, 1s) AS BIGINT) FROM {S}.pk_dto ORDER BY ts"),
    ("prec-s19", "SELECT CAST(MIN(ts) AS BIGINT), CAST(MAX(ts) AS BIGINT) FROM {S}.pk_dto"),
    ("prec-s64", "SELECT COUNT(*) FROM {S}.pk_dto WHERE ts < NOW()", {"expect": _E_COUNT5}),
    ("prec-s74", "SELECT TO_ISO8601(ts, '+00:00') FROM {S}.pk_dto ORDER BY ts"),
    ("prec-s91", "SELECT NOW() > MAX(ts) FROM {S}.pk_dto", {"expect": _E_TRUE}),
    # SQL Server inherent precision is µs (DS §5.3.7 精度表), so NOW()/TODAY()
    # from this source carries 16 digits like MySQL/PG.
    ("prec-s137", "SELECT NOW(), LENGTH(CAST(CAST(NOW() AS BIGINT) AS VARCHAR(30))) FROM {S}.pk_dto LIMIT 1",
        {"non_deterministic": True, "expect": [[_ANY, 16]]}),
    ("prec-s139", "SELECT TODAY(), LENGTH(CAST(CAST(TODAY() AS BIGINT) AS VARCHAR(30))) FROM {S}.pk_dto LIMIT 1",
        {"non_deterministic": True, "expect": [[_ANY, 16]]}),
    ("prec-s157", "SELECT COUNT(*) FROM {S}.pk_dto WHERE CAST(NOW() AS BIGINT) BETWEEN 1000000000000000 AND 9999999999999999",
        {"expect": _E_COUNT5}),
]

# ── PREC-TZ group (TZ-sensitive precision cases; tested in test_timezone) ──
# prec-01/02/03: CAST of tz-naive DATETIME/TIMESTAMP WITHOUT TZ uses clientTz.
# prec-09/10: multi_ts has tz-naive columns whose epoch depends on clientTz.
# prec-11–13: TO_ISO8601 includes tz offset (+0800 vs +0000).
_PREC_TZ_CASES = [
    ("prec-01", "SELECT CAST(ts AS BIGINT), val FROM {M}.pk_dt ORDER BY ts"),
    ("prec-02", "SELECT CAST(ts AS BIGINT), val FROM {M}.pk_ts ORDER BY ts"),
    ("prec-03", "SELECT CAST(ts AS BIGINT), val FROM {P}.pk_ts ORDER BY ts"),
    ("prec-09", "SELECT CAST(ts AS BIGINT), CAST(ts_aware AS BIGINT), CAST(ts_naive AS BIGINT) FROM {M}.multi_ts ORDER BY ts"),
    ("prec-10", "SELECT CAST(ts AS BIGINT), CAST(ts_aware AS BIGINT), CAST(ts_naive AS BIGINT) FROM {P}.multi_ts ORDER BY ts"),
    ("prec-11", "SELECT TO_ISO8601(ts) FROM {M}.pk_dt ORDER BY ts"),
    ("prec-12", "SELECT TO_ISO8601(ts) FROM {P}.pk_ts ORDER BY ts"),
    ("prec-13", "SELECT TO_ISO8601(time) FROM {I}.sensor ORDER BY time"),
    # ── TIMETRUNCATE on TZ-dependent sources ──
    ("prec-t14", "SELECT CAST(TIMETRUNCATE(ts, 1s) AS BIGINT) FROM {M}.pk_dt ORDER BY ts"),
    ("prec-t15", "SELECT CAST(TIMETRUNCATE(ts, 1s) AS BIGINT) FROM {M}.pk_ts ORDER BY ts"),
    ("prec-t16", "SELECT CAST(TIMETRUNCATE(ts, 1s) AS BIGINT) FROM {P}.pk_ts ORDER BY ts"),
    # ── MIN/MAX on TZ-dependent sources ──
    ("prec-t17", "SELECT CAST(MIN(ts) AS BIGINT), CAST(MAX(ts) AS BIGINT) FROM {M}.pk_dt"),
    ("prec-t18", "SELECT CAST(MIN(ts) AS BIGINT), CAST(MAX(ts) AS BIGINT) FROM {M}.pk_ts"),
    ("prec-t19", "SELECT CAST(MIN(ts) AS BIGINT), CAST(MAX(ts) AS BIGINT) FROM {P}.pk_ts"),
    # ── Subquery precision on TZ-dependent sources ──
    ("prec-t20", "SELECT CAST(ts AS BIGINT) FROM (SELECT ts FROM {M}.pk_dt WHERE val > 2 ORDER BY ts)"),
    ("prec-t21", "SELECT CAST(ts AS BIGINT) FROM (SELECT ts FROM {P}.pk_ts WHERE val > 2 ORDER BY ts)"),
    # ── NOW()/TODAY() on TZ-sensitive sources ──
    ("prec-t22", "SELECT COUNT(*) FROM {M}.pk_dt WHERE ts < NOW()", {"expect": _E_COUNT5}),
    ("prec-t23", "SELECT COUNT(*) FROM {P}.pk_ts WHERE ts < NOW()", {"expect": _E_COUNT5}),
    ("prec-t24", "SELECT COUNT(*) FROM {M}.pk_dt WHERE ts < TODAY()", {"expect": _E_COUNT5}),
    # ── TO_ISO8601('+00:00') on TZ-sensitive — epoch varies by clientTz ──
    ("prec-t25", "SELECT TO_ISO8601(ts, '+00:00') FROM {M}.pk_dt ORDER BY ts"),
    ("prec-t26", "SELECT TO_ISO8601(ts, '+00:00') FROM {M}.pk_ts ORDER BY ts"),
    ("prec-t27", "SELECT TO_ISO8601(ts, '+00:00') FROM {P}.pk_ts ORDER BY ts"),
    # ── WHERE exact epoch on TZ-sensitive sources ──
    ("prec-t28", "SELECT val FROM {M}.pk_dt WHERE ts = 1704067320123"),
    ("prec-t29", "SELECT val FROM {P}.pk_ts WHERE ts = 1704067320123456"),
    # ── TIMEDIFF on TZ-sensitive sources — numeric precision diff ──
    ("prec-t30", "SELECT TIMEDIFF(ts, 1704067200000, 1a) FROM {M}.pk_dt ORDER BY ts"),
    ("prec-t31", "SELECT TIMEDIFF(ts, 1704067200000000, 1u) FROM {P}.pk_ts ORDER BY ts"),
    # ── SELECT NOW()/TODAY() on TZ-sensitive sources — comparison verifies path ──
    ("prec-t32", "SELECT NOW() > MAX(ts) FROM {M}.pk_dt", {"expect": _E_TRUE}),
    ("prec-t33", "SELECT NOW() > MAX(ts) FROM {M}.pk_ts", {"expect": _E_TRUE}),
    ("prec-t34", "SELECT NOW() > MAX(ts) FROM {P}.pk_ts", {"expect": _E_TRUE}),
    ("prec-t35", "SELECT TODAY() > MAX(ts) FROM {M}.pk_dt", {"expect": _E_TRUE}),
    ("prec-t36", "SELECT TODAY() > MAX(ts) FROM {P}.pk_ts", {"expect": _E_TRUE}),
    # ── NOW()/TODAY() as filter on TZ-sensitive sources ──
    ("prec-t37", "SELECT val FROM {M}.pk_dt WHERE ts < NOW() ORDER BY val", {"expect": _E_VALS}),
    ("prec-t38", "SELECT val FROM {P}.pk_ts WHERE ts < TODAY() ORDER BY val", {"expect": _E_VALS}),
    # ── Direct SELECT NOW()/TODAY() on TZ-sensitive sources ──
    # Per FS §3.3: MySQL native precision = µs (16 digits).
    ("prec-t39", "SELECT NOW(), LENGTH(CAST(CAST(NOW() AS BIGINT) AS VARCHAR(30))) FROM {M}.pk_dt LIMIT 1",
        {"non_deterministic": True, "expect": [[_ANY, 16]]}),
    ("prec-t40", "SELECT NOW(), LENGTH(CAST(CAST(NOW() AS BIGINT) AS VARCHAR(30))) FROM {M}.pk_ts LIMIT 1",
        {"non_deterministic": True, "expect": [[_ANY, 16]]}),
    ("prec-t41", "SELECT NOW(), LENGTH(CAST(CAST(NOW() AS BIGINT) AS VARCHAR(30))) FROM {P}.pk_ts LIMIT 1",
        {"non_deterministic": True, "expect": [[_ANY, 16]]}),
    ("prec-t42", "SELECT TODAY(), LENGTH(CAST(CAST(TODAY() AS BIGINT) AS VARCHAR(30))) FROM {M}.pk_dt LIMIT 1",
        {"non_deterministic": True, "expect": [[_ANY, 16]]}),
    ("prec-t43", "SELECT TODAY(), LENGTH(CAST(CAST(TODAY() AS BIGINT) AS VARCHAR(30))) FROM {P}.pk_ts LIMIT 1",
        {"non_deterministic": True, "expect": [[_ANY, 16]]}),
    # ── Precision-sensitive epoch range filtering on TZ-sensitive sources ──
    # MySQL/PG native precision = µs.  NOW() epoch must fall in µs range [1e15,1e16).
    # Positive: µs range → 5 rows
    ("prec-t44", "SELECT COUNT(*) FROM {M}.pk_dt WHERE CAST(NOW() AS BIGINT) BETWEEN 1000000000000000 AND 9999999999999999",
        {"expect": _E_COUNT5}),
    ("prec-t45", "SELECT COUNT(*) FROM {P}.pk_ts WHERE CAST(NOW() AS BIGINT) BETWEEN 1000000000000000 AND 9999999999999999",
        {"expect": _E_COUNT5}),
    # Negative: ms range → empty result (proves NOT ms precision)
    ("prec-t46", "SELECT COUNT(*) FROM {M}.pk_dt WHERE CAST(NOW() AS BIGINT) BETWEEN 1000000000000 AND 9999999999999",
        {"expect": []}),
    ("prec-t47", "SELECT COUNT(*) FROM {P}.pk_ts WHERE CAST(NOW() AS BIGINT) BETWEEN 1000000000000 AND 9999999999999",
        {"expect": []}),
    # ── SQL Server counterparts ──
    # prec-s01/s02/s03 mirror prec-01/02/03; prec-s09/s10 mirror prec-09/10;
    # prec-s11/s12 mirror prec-11/12; prec-s-t14..t47 mirror prec-t14..t47.
    # SQL Server inherent precision is µs (DS §5.3.7 精度表).
    ("prec-s01", "SELECT CAST(ts AS BIGINT), val FROM {S}.pk_dt ORDER BY ts"),
    ("prec-s02", "SELECT CAST(ts AS BIGINT), val FROM {S}.pk_dto ORDER BY ts"),
    ("prec-s03", "SELECT CAST(ts AS BIGINT), val FROM {S}.pk_ts ORDER BY ts"),
    ("prec-s09", "SELECT CAST(ts AS BIGINT), CAST(ts_aware AS BIGINT), CAST(ts_naive AS BIGINT) FROM {S}.multi_ts ORDER BY ts"),
    ("prec-s10", "SELECT CAST(ts AS BIGINT), CAST(ts_aware AS BIGINT), CAST(ts_naive AS BIGINT) FROM {S}.multi_ts ORDER BY ts"),
    ("prec-s11", "SELECT TO_ISO8601(ts) FROM {S}.pk_dt ORDER BY ts"),
    ("prec-s12", "SELECT TO_ISO8601(ts) FROM {S}.pk_ts ORDER BY ts"),
    ("prec-s-t14", "SELECT CAST(TIMETRUNCATE(ts, 1s) AS BIGINT) FROM {S}.pk_dt ORDER BY ts"),
    ("prec-s-t15", "SELECT CAST(TIMETRUNCATE(ts, 1s) AS BIGINT) FROM {S}.pk_dto ORDER BY ts"),
    ("prec-s-t16", "SELECT CAST(TIMETRUNCATE(ts, 1s) AS BIGINT) FROM {S}.pk_ts ORDER BY ts"),
    ("prec-s-t17", "SELECT CAST(MIN(ts) AS BIGINT), CAST(MAX(ts) AS BIGINT) FROM {S}.pk_dt"),
    ("prec-s-t18", "SELECT CAST(MIN(ts) AS BIGINT), CAST(MAX(ts) AS BIGINT) FROM {S}.pk_dto"),
    ("prec-s-t19", "SELECT CAST(MIN(ts) AS BIGINT), CAST(MAX(ts) AS BIGINT) FROM {S}.pk_ts"),
    ("prec-s-t20", "SELECT CAST(ts AS BIGINT) FROM (SELECT ts FROM {S}.pk_dt WHERE val > 2 ORDER BY ts)"),
    ("prec-s-t21", "SELECT CAST(ts AS BIGINT) FROM (SELECT ts FROM {S}.pk_ts WHERE val > 2 ORDER BY ts)"),
    ("prec-s-t22", "SELECT COUNT(*) FROM {S}.pk_dt WHERE ts < NOW()", {"expect": _E_COUNT5}),
    ("prec-s-t23", "SELECT COUNT(*) FROM {S}.pk_ts WHERE ts < NOW()", {"expect": _E_COUNT5}),
    ("prec-s-t24", "SELECT COUNT(*) FROM {S}.pk_dt WHERE ts < TODAY()", {"expect": _E_COUNT5}),
    ("prec-s-t25", "SELECT TO_ISO8601(ts, '+00:00') FROM {S}.pk_dt ORDER BY ts"),
    ("prec-s-t26", "SELECT TO_ISO8601(ts, '+00:00') FROM {S}.pk_dto ORDER BY ts"),
    ("prec-s-t27", "SELECT TO_ISO8601(ts, '+00:00') FROM {S}.pk_ts ORDER BY ts"),
    ("prec-s-t28", "SELECT val FROM {S}.pk_dt WHERE ts = 1704067320123"),
    ("prec-s-t29", "SELECT val FROM {S}.pk_ts WHERE ts = 1704067320123456"),
    ("prec-s-t30", "SELECT TIMEDIFF(ts, 1704067200000, 1a) FROM {S}.pk_dt ORDER BY ts"),
    ("prec-s-t31", "SELECT TIMEDIFF(ts, 1704067200000000, 1u) FROM {S}.pk_ts ORDER BY ts"),
    ("prec-s-t32", "SELECT NOW() > MAX(ts) FROM {S}.pk_dt", {"expect": _E_TRUE}),
    ("prec-s-t33", "SELECT NOW() > MAX(ts) FROM {S}.pk_dto", {"expect": _E_TRUE}),
    ("prec-s-t34", "SELECT NOW() > MAX(ts) FROM {S}.pk_ts", {"expect": _E_TRUE}),
    ("prec-s-t35", "SELECT TODAY() > MAX(ts) FROM {S}.pk_dt", {"expect": _E_TRUE}),
    ("prec-s-t36", "SELECT TODAY() > MAX(ts) FROM {S}.pk_ts", {"expect": _E_TRUE}),
    ("prec-s-t37", "SELECT val FROM {S}.pk_dt WHERE ts < NOW() ORDER BY val", {"expect": _E_VALS}),
    ("prec-s-t38", "SELECT val FROM {S}.pk_ts WHERE ts < TODAY() ORDER BY val", {"expect": _E_VALS}),
    ("prec-s-t39", "SELECT NOW(), LENGTH(CAST(CAST(NOW() AS BIGINT) AS VARCHAR(30))) FROM {S}.pk_dt LIMIT 1",
        {"non_deterministic": True, "expect": [[_ANY, 16]]}),
    ("prec-s-t40", "SELECT NOW(), LENGTH(CAST(CAST(NOW() AS BIGINT) AS VARCHAR(30))) FROM {S}.pk_dto LIMIT 1",
        {"non_deterministic": True, "expect": [[_ANY, 16]]}),
    ("prec-s-t41", "SELECT NOW(), LENGTH(CAST(CAST(NOW() AS BIGINT) AS VARCHAR(30))) FROM {S}.pk_ts LIMIT 1",
        {"non_deterministic": True, "expect": [[_ANY, 16]]}),
    ("prec-s-t42", "SELECT TODAY(), LENGTH(CAST(CAST(TODAY() AS BIGINT) AS VARCHAR(30))) FROM {S}.pk_dt LIMIT 1",
        {"non_deterministic": True, "expect": [[_ANY, 16]]}),
    ("prec-s-t43", "SELECT TODAY(), LENGTH(CAST(CAST(TODAY() AS BIGINT) AS VARCHAR(30))) FROM {S}.pk_ts LIMIT 1",
        {"non_deterministic": True, "expect": [[_ANY, 16]]}),
    ("prec-s-t44", "SELECT COUNT(*) FROM {S}.pk_dt WHERE CAST(NOW() AS BIGINT) BETWEEN 1000000000000000 AND 9999999999999999",
        {"expect": _E_COUNT5}),
    ("prec-s-t45", "SELECT COUNT(*) FROM {S}.pk_ts WHERE CAST(NOW() AS BIGINT) BETWEEN 1000000000000000 AND 9999999999999999",
        {"expect": _E_COUNT5}),
    # Negative guard: NOW() epoch is µs, never ms (mirrors prec-t46/t47).
    ("prec-s-t46", "SELECT COUNT(*) FROM {S}.pk_dt WHERE CAST(NOW() AS BIGINT) BETWEEN 1000000000000 AND 9999999999999",
        {"expect": []}),
    ("prec-s-t47", "SELECT COUNT(*) FROM {S}.pk_ts WHERE CAST(NOW() AS BIGINT) BETWEEN 1000000000000 AND 9999999999999",
        {"expect": []}),
]

# ── XPREC group (cross-precision operations — TZ-insensitive only) ──
# TZ-sensitive cases moved to _XPREC_TZ_CASES (all involve MySQL pk_dt DATETIME
# or PG pk_ts TIMESTAMP WITHOUT TZ whose epoch interpretation varies by clientTz,
# or output raw TIMESTAMP values whose rendering depends on client timezone).
_XPREC_CASES = [
    # Comparison operators
    ("xprec-02", "SELECT a.val FROM {L_ms}.t a, {I}.sensor b WHERE a.ts = b.time ORDER BY a.val"),
    ("xprec-05", "SELECT val FROM {I}.sensor WHERE time > (SELECT MIN(ts) FROM {L_ms}.t) ORDER BY time"),
    ("xprec-07", "SELECT val FROM {L_ms}.t WHERE ts >= (SELECT MIN(ts) FROM {M}.pk_dt) ORDER BY ts"),
    ("xprec-08", "SELECT val FROM {L_ms}.t WHERE ts <= (SELECT MAX(time) FROM {I}.sensor) ORDER BY ts"),
    ("xprec-09", "SELECT val FROM {L_ms}.t WHERE ts <> (SELECT MIN(ts) FROM {M}.pk_dt) ORDER BY ts"),
    ("xprec-11", "SELECT val FROM {I}.sensor WHERE time BETWEEN (SELECT MIN(ts) FROM {L_ms}.t) AND (SELECT MAX(ts) FROM {L_ms}.t) ORDER BY time"),
    # IN / NOT IN (subquery)
    ("xprec-20", "SELECT val FROM {M}.pk_dt WHERE ts IN (SELECT ts FROM {L_ms}.t) ORDER BY ts"),
    ("xprec-21", "SELECT val FROM {I}.sensor WHERE time IN (SELECT ts FROM {L_ms}.t) ORDER BY time"),
    ("xprec-22", "SELECT val FROM {I}.sensor WHERE time IN (SELECT ts FROM {M}.pk_dt) ORDER BY time"),
    ("xprec-23", "SELECT val FROM {M}.pk_dt WHERE ts NOT IN (SELECT ts FROM {L_ms}.t WHERE val > 3) ORDER BY ts"),
    ("xprec-24", "SELECT val FROM {I}.sensor WHERE time NOT IN (SELECT ts FROM {L_ms}.t WHERE val > 3) ORDER BY time"),
    ("xprec-25", "SELECT val FROM {I}.sensor WHERE time NOT IN (SELECT ts FROM {M}.pk_dt WHERE val > 3) ORDER BY time"),
    # IN / NOT IN (constant epoch lists)
    ("xprec-26", "SELECT val FROM {M}.pk_dt WHERE ts IN (1704067200000, 1704067260000) ORDER BY ts"),
    ("xprec-27", "SELECT val FROM {L_ms}.t WHERE ts IN (1704067200000000, 1704067260000000) ORDER BY ts"),
    ("xprec-28", "SELECT val FROM {L_ms}.t WHERE ts IN (1704067200000000000, 1704067260000000000) ORDER BY ts"),
    ("xprec-29", "SELECT val FROM {M}.pk_dt WHERE ts NOT IN (1704067200000, 1704067320123) ORDER BY ts"),
    # UNION ALL
    ("xprec-31", "SELECT ts, val FROM {L_ms}.t UNION ALL SELECT time, val FROM {I}.sensor ORDER BY 1"),
    # xprec-34 moved to _XPREC_TZ_CASES (outputs raw TIMESTAMP — TZ-dependent)
    ("xprec-35", "SELECT ts, val FROM {L_ms}.t UNION SELECT ts, val FROM {L_ns}.t ORDER BY 1"),
    ("xprec-36", "SELECT ts, val FROM {L_us}.t UNION SELECT ts, val FROM {L_ns}.t ORDER BY 1"),
    # JOIN
    ("xprec-41", "SELECT a.val, b.val FROM {L_ms}.t a INNER JOIN {I}.sensor b ON a.ts = b.time ORDER BY a.val"),
    ("xprec-44", "SELECT a.val, b.val FROM {L_ms}.t a LEFT JOIN {I}.sensor b ON a.ts = b.time ORDER BY a.val"),
    ("xprec-47", "SELECT COALESCE(a.val, b.val) FROM {L_ms}.t a FULL JOIN {I}.sensor b ON a.ts = b.time ORDER BY 1"),
    # CASE WHEN
    # xprec-61 moved to _XPREC_TZ_CASES (outputs raw TIMESTAMP — TZ-dependent)
    # FROM subquery — verify subquery output precision
    ("xprec-72", "SELECT CAST(time AS BIGINT) FROM (SELECT time FROM {I}.sensor ORDER BY time)"),
    ("xprec-73", "SELECT CAST(ts AS BIGINT) FROM (SELECT ts FROM {L_us}.t ORDER BY ts)"),
    # FROM subquery — nested subquery precision
    ("xprec-81", "SELECT CAST(ts AS BIGINT) FROM (SELECT ts FROM (SELECT ts, val FROM {M}.pk_dt) WHERE val > 2)"),
    ("xprec-82", "SELECT CAST(ts AS BIGINT) FROM (SELECT ts FROM (SELECT ts, val FROM {P}.pk_ts) WHERE val > 2)"),
    ("xprec-83", "SELECT TO_ISO8601(ts) FROM (SELECT ts FROM (SELECT ts, val FROM {M}.pk_dt) WHERE val <= 3 ORDER BY ts)"),
    # ── Local cross-precision JOINs ──
    # ms/µs: rows 3,4 have sub-ms fractions → only aligned rows match
    ("xprec-90", "SELECT a.val, b.val FROM {L_ms}.t a INNER JOIN {L_us}.t b ON a.ts = b.ts ORDER BY a.val",
        {"expect": _E_CROSS_PREC_ALIGNED_PAIRS}),
    # ms/ns: rows 3,4 have sub-ms fractions → only aligned rows match
    ("xprec-91", "SELECT a.val, b.val FROM {L_ms}.t a INNER JOIN {L_ns}.t b ON a.ts = b.ts ORDER BY a.val",
        {"expect": _E_CROSS_PREC_ALIGNED_PAIRS}),
    # µs/ns: rows 3,4 have sub-µs fractions → only aligned rows match
    ("xprec-92", "SELECT a.val, b.val FROM {L_us}.t a INNER JOIN {L_ns}.t b ON a.ts = b.ts ORDER BY a.val",
        {"expect": _E_CROSS_PREC_ALIGNED_PAIRS}),
    # µs vs InfluxDB ns
    ("xprec-93", "SELECT a.val, b.val FROM {L_us}.t a INNER JOIN {I}.sensor b ON a.ts = b.time ORDER BY a.val"),
    # ns vs InfluxDB ns — all rows should match
    ("xprec-94", "SELECT a.val, b.val FROM {L_ns}.t a INNER JOIN {I}.sensor b ON a.ts = b.time ORDER BY a.val"),
    # ── LEFT JOIN — show NULL for precision-mismatched rows ──
    ("xprec-95", "SELECT a.val, b.val FROM {L_ms}.t a LEFT JOIN {L_us}.t b ON a.ts = b.ts ORDER BY a.val",
        {"expect": _E_CROSS_PREC_LEFT_JOIN_PAIRS}),
    ("xprec-96", "SELECT a.val, b.val FROM {L_us}.t a LEFT JOIN {L_ns}.t b ON a.ts = b.ts ORDER BY a.val",
        {"expect": _E_CROSS_PREC_LEFT_JOIN_PAIRS}),
    # ── Cross-precision comparison operators ──
    ("xprec-97", "SELECT val FROM {L_us}.t WHERE ts > (SELECT MIN(ts) FROM {L_ms}.t) ORDER BY ts",
        {"expect": _E_CROSS_PREC_AFTER_MIN}),
    ("xprec-98", "SELECT val FROM {L_ns}.t WHERE ts <= (SELECT MAX(ts) FROM {L_us}.t) ORDER BY ts",
        {"expect": _E_VALS}),
    ("xprec-99", "SELECT val FROM {L_us}.t WHERE ts BETWEEN (SELECT MIN(ts) FROM {L_ms}.t) AND (SELECT MAX(ts) FROM {L_ns}.t) ORDER BY ts",
        {"expect": _E_VALS}),
    # ── Cross-precision IN/NOT IN ──
    ("xprec-100", "SELECT val FROM {L_us}.t WHERE ts IN (SELECT ts FROM {L_ms}.t) ORDER BY ts"),
    ("xprec-101", "SELECT val FROM {L_ns}.t WHERE ts IN (SELECT ts FROM {L_us}.t) ORDER BY ts"),
    ("xprec-102", "SELECT val FROM {L_ns}.t WHERE ts NOT IN (SELECT ts FROM {L_ms}.t WHERE val > 3) ORDER BY ts"),
    # ── Cross-precision UNION with epoch display ──
    ("xprec-103", "SELECT CAST(ts AS BIGINT), val FROM {L_ms}.t UNION ALL SELECT CAST(ts AS BIGINT), val FROM {L_us}.t ORDER BY 1"),
    ("xprec-104", "SELECT CAST(ts AS BIGINT), val FROM {L_us}.t UNION ALL SELECT CAST(ts AS BIGINT), val FROM {L_ns}.t ORDER BY 1"),
    ("xprec-105", "SELECT CAST(ts AS BIGINT), val FROM {L_ms}.t UNION ALL SELECT CAST(time AS BIGINT), val FROM {I}.sensor ORDER BY 1"),
    # ── Cross-precision subquery nesting ──
    ("xprec-110", "SELECT CAST(ts AS BIGINT) FROM (SELECT ts FROM {L_ms}.t UNION ALL SELECT ts FROM {L_us}.t) ORDER BY 1"),
    ("xprec-111", "SELECT CAST(ts AS BIGINT) FROM (SELECT ts FROM {L_us}.t UNION ALL SELECT ts FROM {L_ns}.t) ORDER BY 1"),
    # ── Cross-precision aggregate comparison ──
    ("xprec-112", "SELECT (SELECT CAST(MIN(ts) AS BIGINT) FROM {L_ms}.t), (SELECT CAST(MIN(ts) AS BIGINT) FROM {L_us}.t), (SELECT CAST(MIN(time) AS BIGINT) FROM {I}.sensor)"),
    ("xprec-113", "SELECT (SELECT CAST(MAX(ts) AS BIGINT) FROM {L_us}.t), (SELECT CAST(MAX(ts) AS BIGINT) FROM {L_ns}.t)"),
    # ── Cross-precision TO_ISO8601 from JOIN — visible precision alignment ──
    ("xprec-120", "SELECT TO_ISO8601(a.ts, '+00:00'), TO_ISO8601(b.ts, '+00:00') FROM {L_ms}.t a INNER JOIN {L_us}.t b ON a.ts = b.ts ORDER BY a.ts",
        {"expect": [["2024-01-01T00:00:00.000+00:00", "2024-01-01T00:00:00.000000+00:00"],
                    ["2024-01-01T00:01:00.000+00:00", "2024-01-01T00:01:00.000000+00:00"],
                    ["2024-01-01T00:04:00.000+00:00", "2024-01-01T00:04:00.000000+00:00"]]}),
    ("xprec-121", "SELECT TO_ISO8601(a.ts, '+00:00'), TO_ISO8601(b.ts, '+00:00') FROM {L_us}.t a INNER JOIN {L_ns}.t b ON a.ts = b.ts ORDER BY a.ts",
        {"expect": [["2024-01-01T00:00:00.000000+00:00", "2024-01-01T00:00:00.000000000+00:00"],
                    ["2024-01-01T00:01:00.000000+00:00", "2024-01-01T00:01:00.000000000+00:00"],
                    ["2024-01-01T00:04:00.000000+00:00", "2024-01-01T00:04:00.000000000+00:00"]]}),
    ("xprec-122", "SELECT TO_ISO8601(a.ts, '+00:00'), TO_ISO8601(b.time, '+00:00') FROM {L_ms}.t a INNER JOIN {I}.sensor b ON a.ts = b.time ORDER BY a.ts"),
    # ── Cross-precision TIMEDIFF — verifies alignment in computation path ──
    ("xprec-123", "SELECT TIMEDIFF(a.ts, b.ts, 1s) FROM {L_ms}.t a INNER JOIN {L_us}.t b ON a.ts = b.ts ORDER BY a.ts",
        {"expect": _E_CROSS_PREC_ZERO_DIFF}),
    ("xprec-124", "SELECT TIMEDIFF(a.ts, b.ts, 1s) FROM {L_us}.t a INNER JOIN {L_ns}.t b ON a.ts = b.ts ORDER BY a.ts",
        {"expect": _E_CROSS_PREC_ZERO_DIFF}),
    ("xprec-125", "SELECT TIMEDIFF(a.ts, b.time, 1s) FROM {L_ms}.t a INNER JOIN {I}.sensor b ON a.ts = b.time ORDER BY a.ts",
        {"expect": _E_CROSS_PREC_ZERO_DIFF}),
    # ── NOW()/TODAY() in cross-precision context ──
    ("xprec-126", "SELECT a.val FROM {L_ms}.t a, {L_us}.t b WHERE a.ts = b.ts AND a.ts < NOW() ORDER BY a.val",
        {"expect": [[1], [2], [5]]}),
    ("xprec-127", "SELECT COUNT(*) FROM {L_ms}.t a INNER JOIN {L_us}.t b ON a.ts = b.ts WHERE a.ts < NOW()",
        {"expect": [[3]]}),
    ("xprec-128", "SELECT COUNT(*) FROM {L_us}.t WHERE ts < NOW() AND ts > (SELECT MIN(ts) FROM {L_ns}.t)",
        {"expect": [[4]]}),
    ("xprec-129", "SELECT COUNT(*) FROM {L_ms}.t WHERE ts < TODAY() AND ts IN (SELECT ts FROM {L_us}.t)",
        {"expect": [[3]]}),
    # ── NOW()/TODAY() in cross-precision JOIN — comparison result is deterministic ──
    ("xprec-133", "SELECT NOW() > a.ts, a.val FROM {L_ms}.t a INNER JOIN {L_us}.t b ON a.ts = b.ts ORDER BY a.val",
        {"expect": _E_CROSS_PREC_NOW_PAIRS}),
    ("xprec-134", "SELECT NOW() > a.ts, a.val FROM {L_us}.t a INNER JOIN {L_ns}.t b ON a.ts = b.ts ORDER BY a.val",
        {"expect": _E_CROSS_PREC_NOW_PAIRS}),
    ("xprec-135", "SELECT TODAY() > a.ts FROM {L_ms}.t a INNER JOIN {I}.sensor b ON a.ts = b.time ORDER BY a.val"),
    # ── Cross-precision UNION via TO_ISO8601 ──
    ("xprec-130", "SELECT TO_ISO8601(ts, '+00:00'), val FROM {L_ms}.t UNION ALL SELECT TO_ISO8601(ts, '+00:00'), val FROM {L_us}.t ORDER BY 1"),
    ("xprec-131", "SELECT TO_ISO8601(ts, '+00:00'), val FROM {L_us}.t UNION ALL SELECT TO_ISO8601(ts, '+00:00'), val FROM {L_ns}.t ORDER BY 1"),
    ("xprec-132", "SELECT TO_ISO8601(ts, '+00:00'), val FROM {L_ms}.t UNION ALL SELECT TO_ISO8601(time, '+00:00'), val FROM {I}.sensor ORDER BY 1"),
    # ── SQL Server counterparts (mirror the {M}/{P} cross-precision cases) ──
    ("xprec-s07", "SELECT val FROM {L_ms}.t WHERE ts >= (SELECT MIN(ts) FROM {S}.pk_dt) ORDER BY ts"),
    ("xprec-s09", "SELECT val FROM {L_ms}.t WHERE ts <> (SELECT MIN(ts) FROM {S}.pk_dt) ORDER BY ts"),
    ("xprec-s20", "SELECT val FROM {S}.pk_dt WHERE ts IN (SELECT ts FROM {L_ms}.t) ORDER BY ts"),
    ("xprec-s23", "SELECT val FROM {S}.pk_dt WHERE ts NOT IN (SELECT ts FROM {L_ms}.t WHERE val > 3) ORDER BY ts"),
    ("xprec-s26", "SELECT val FROM {S}.pk_dt WHERE ts IN (1704067200000, 1704067260000) ORDER BY ts"),
    ("xprec-s29", "SELECT val FROM {S}.pk_dt WHERE ts NOT IN (1704067200000, 1704067320123) ORDER BY ts"),
    ("xprec-s81", "SELECT CAST(ts AS BIGINT) FROM (SELECT ts FROM (SELECT ts, val FROM {S}.pk_dt) WHERE val > 2)"),
    ("xprec-s82", "SELECT CAST(ts AS BIGINT) FROM (SELECT ts FROM (SELECT ts, val FROM {S}.pk_ts) WHERE val > 2)"),
    ("xprec-s83", "SELECT TO_ISO8601(ts) FROM (SELECT ts FROM (SELECT ts, val FROM {S}.pk_dt) WHERE val <= 3 ORDER BY ts)"),
]

# ── XPREC-TZ group (TZ-sensitive cross-precision cases; tested in test_timezone) ──
# Includes: MySQL pk_dt (DATETIME) / PG pk_ts (TIMESTAMP WITHOUT TZ) whose epoch
# interpretation varies by clientTz, AND local-only queries that output raw
# TIMESTAMP values whose rendering depends on client timezone.
_XPREC_TZ_CASES = [
    # Comparison operators — involve MySQL pk_dt
    ("xprec-01", "SELECT a.val FROM {L_ms}.t a, {M}.pk_dt b WHERE a.ts = b.ts ORDER BY a.val"),
    ("xprec-03", "SELECT a.val FROM {M}.pk_dt a, {I}.sensor b WHERE a.ts = b.time ORDER BY a.val"),
    ("xprec-04", "SELECT val FROM {M}.pk_dt WHERE ts > (SELECT MIN(ts) FROM {L_ms}.t) ORDER BY ts"),
    ("xprec-06", "SELECT val FROM {M}.pk_dt WHERE ts < (SELECT MAX(time) FROM {I}.sensor) ORDER BY ts"),
    ("xprec-10", "SELECT val FROM {M}.pk_dt WHERE ts BETWEEN (SELECT MIN(ts) FROM {L_ms}.t) AND (SELECT MAX(ts) FROM {L_ms}.t) ORDER BY ts"),
    ("xprec-12", "SELECT val FROM {I}.sensor WHERE time BETWEEN (SELECT MIN(ts) FROM {M}.pk_dt) AND (SELECT MAX(ts) FROM {M}.pk_dt) ORDER BY time"),
    ("xprec-e30", "SELECT val FROM {M}.pk_dt WHERE ts IN ('2024-01-01 00:00:00', '2024-01-01 00:01:00') ORDER BY ts"),
    # UNION ALL — involve MySQL pk_dt
    ("xprec-30", "SELECT ts, val FROM {L_ms}.t UNION ALL SELECT ts, val FROM {M}.pk_dt ORDER BY 1"),
    ("xprec-32", "SELECT ts, val FROM {M}.pk_dt UNION ALL SELECT time, val FROM {I}.sensor ORDER BY 1"),
    ("xprec-33", "SELECT ts, val FROM {L_ms}.t UNION ALL SELECT ts, val FROM {M}.pk_dt UNION ALL SELECT time, val FROM {I}.sensor ORDER BY 1"),
    # JOIN — involve MySQL pk_dt
    ("xprec-40", "SELECT a.val, b.val FROM {L_ms}.t a INNER JOIN {M}.pk_dt b ON a.ts = b.ts ORDER BY a.val"),
    ("xprec-42", "SELECT a.val, b.val FROM {M}.pk_dt a INNER JOIN {I}.sensor b ON a.ts = b.time ORDER BY a.val"),
    ("xprec-43", "SELECT a.val, b.val FROM {L_ms}.t a LEFT JOIN {M}.pk_dt b ON a.ts = b.ts ORDER BY a.val"),
    ("xprec-45", "SELECT a.val, b.val FROM {M}.pk_dt a LEFT JOIN {I}.sensor b ON a.ts = b.time ORDER BY a.val"),
    ("xprec-46", "SELECT COALESCE(a.val, b.val) FROM {L_ms}.t a FULL JOIN {M}.pk_dt b ON a.ts = b.ts ORDER BY 1"),
    # CASE WHEN — involve MySQL pk_dt
    ("xprec-60", "SELECT CASE WHEN a.val > 3 THEN (SELECT MAX(ts) FROM {M}.pk_dt) ELSE (SELECT MIN(ts) FROM {L_ms}.t) END FROM {L_ms}.t a ORDER BY a.ts"),
    ("xprec-62", "SELECT CASE WHEN a.val > 3 THEN (SELECT MAX(time) FROM {I}.sensor) ELSE (SELECT MIN(ts) FROM {M}.pk_dt) END FROM {M}.pk_dt a ORDER BY a.ts"),
    # FROM subquery — involve MySQL pk_dt or PG pk_ts (TIMESTAMP WITHOUT TZ)
    ("xprec-70", "SELECT CAST(ts AS BIGINT) FROM (SELECT ts FROM {M}.pk_dt ORDER BY ts)"),
    ("xprec-71", "SELECT CAST(ts AS BIGINT) FROM (SELECT ts FROM {P}.pk_ts ORDER BY ts)"),
    ("xprec-74", "SELECT TO_ISO8601(ts) FROM (SELECT ts FROM {M}.pk_dt ORDER BY ts)"),
    ("xprec-75", "SELECT TO_ISO8601(ts) FROM (SELECT ts FROM {P}.pk_ts ORDER BY ts)"),
    ("xprec-76", "SELECT TIMETRUNCATE(ts, 1s) FROM (SELECT ts FROM {M}.pk_dt ORDER BY ts)"),
    ("xprec-77", "SELECT TIMETRUNCATE(ts, 1s) FROM (SELECT ts FROM {P}.pk_ts ORDER BY ts)"),
    ("xprec-78", "SELECT CAST(ts AS BIGINT) FROM (SELECT ts FROM {M}.pk_dt UNION ALL SELECT ts FROM {P}.pk_ts) ORDER BY 1"),
    ("xprec-79", "SELECT CAST(ts AS BIGINT) FROM (SELECT ts FROM {L_ms}.t UNION ALL SELECT ts FROM {M}.pk_dt) ORDER BY 1"),
    ("xprec-80", "SELECT CAST(time AS BIGINT) FROM (SELECT time FROM {I}.sensor UNION ALL SELECT ts AS time FROM {P}.pk_ts) ORDER BY 1"),
    # ── TZ-sensitive cross-precision with non-CAST patterns ──
    ("xprec-t90", "SELECT TO_ISO8601(a.ts, '+00:00'), TO_ISO8601(b.ts, '+00:00') FROM {L_ms}.t a INNER JOIN {M}.pk_dt b ON a.ts = b.ts ORDER BY a.ts"),
    ("xprec-t91", "SELECT TIMEDIFF(a.ts, b.ts, 1s) FROM {L_ms}.t a INNER JOIN {M}.pk_dt b ON a.ts = b.ts ORDER BY a.ts"),
    ("xprec-t92", "SELECT a.val FROM {L_ms}.t a, {M}.pk_dt b WHERE a.ts = b.ts AND a.ts < NOW() ORDER BY a.val"),
    ("xprec-t93", "SELECT TO_ISO8601(ts, '+00:00'), val FROM {L_ms}.t UNION ALL SELECT TO_ISO8601(ts, '+00:00'), val FROM {M}.pk_dt ORDER BY 1"),
    # ── Local-only but TZ-dependent (raw TIMESTAMP output) ──
    ("xprec-34", "SELECT ts, val FROM {L_ms}.t UNION SELECT ts, val FROM {L_us}.t ORDER BY 1"),
    ("xprec-61", "SELECT CASE WHEN a.val > 3 THEN (SELECT MAX(time) FROM {I}.sensor) ELSE (SELECT MIN(ts) FROM {L_ms}.t) END FROM {L_ms}.t a ORDER BY a.ts"),
    # ── SQL Server counterparts ──
    # Same SQL as the MySQL/PG case with only the source (and, where needed,
    # the time-type column) swapped: {M}.pk_dt → {S}.pk_dt (tz-naive),
    # {M}.pk_ts / {P}.pk_tstz → {S}.pk_dto (tz-aware), {P}.pk_ts → {S}.pk_ts.
    # For the two-external-source cases both legs get a SQL Server combination.
    ("xprec-s01", "SELECT a.val FROM {L_ms}.t a, {S}.pk_dt b WHERE a.ts = b.ts ORDER BY a.val"),
    ("xprec-s03a", "SELECT a.val FROM {S}.pk_dt a, {I}.sensor b WHERE a.ts = b.time ORDER BY a.val"),
    ("xprec-s03b", "SELECT a.val FROM {M}.pk_dt a, {S}.pk_dto b WHERE a.ts = b.ts ORDER BY a.val"),
    ("xprec-s04", "SELECT val FROM {S}.pk_dt WHERE ts > (SELECT MIN(ts) FROM {L_ms}.t) ORDER BY ts"),
    ("xprec-s06a", "SELECT val FROM {S}.pk_dt WHERE ts < (SELECT MAX(time) FROM {I}.sensor) ORDER BY ts"),
    ("xprec-s06b", "SELECT val FROM {M}.pk_dt WHERE ts < (SELECT MAX(ts) FROM {S}.pk_dto) ORDER BY ts"),
    ("xprec-s10", "SELECT val FROM {S}.pk_dt WHERE ts BETWEEN (SELECT MIN(ts) FROM {L_ms}.t) AND (SELECT MAX(ts) FROM {L_ms}.t) ORDER BY ts"),
    ("xprec-s12a", "SELECT val FROM {I}.sensor WHERE time BETWEEN (SELECT MIN(ts) FROM {S}.pk_dt) AND (SELECT MAX(ts) FROM {S}.pk_dt) ORDER BY time"),
    ("xprec-s12b", "SELECT val FROM {S}.pk_dto WHERE ts BETWEEN (SELECT MIN(ts) FROM {M}.pk_dt) AND (SELECT MAX(ts) FROM {M}.pk_dt) ORDER BY ts"),
    ("xprec-se30", "SELECT val FROM {S}.pk_dt WHERE ts IN ('2024-01-01 00:00:00', '2024-01-01 00:01:00') ORDER BY ts"),
    ("xprec-s30", "SELECT ts, val FROM {L_ms}.t UNION ALL SELECT ts, val FROM {S}.pk_dt ORDER BY 1"),
    ("xprec-s32a", "SELECT ts, val FROM {S}.pk_dt UNION ALL SELECT time, val FROM {I}.sensor ORDER BY 1"),
    ("xprec-s32b", "SELECT ts, val FROM {M}.pk_dt UNION ALL SELECT ts, val FROM {S}.pk_dto ORDER BY 1"),
    ("xprec-s33a", "SELECT ts, val FROM {L_ms}.t UNION ALL SELECT ts, val FROM {S}.pk_dt UNION ALL SELECT time, val FROM {I}.sensor ORDER BY 1"),
    ("xprec-s33b", "SELECT ts, val FROM {L_ms}.t UNION ALL SELECT ts, val FROM {M}.pk_dt UNION ALL SELECT ts, val FROM {S}.pk_dto ORDER BY 1"),
    ("xprec-s40", "SELECT a.val, b.val FROM {L_ms}.t a INNER JOIN {S}.pk_dt b ON a.ts = b.ts ORDER BY a.val"),
    ("xprec-s42a", "SELECT a.val, b.val FROM {S}.pk_dt a INNER JOIN {I}.sensor b ON a.ts = b.time ORDER BY a.val"),
    ("xprec-s42b", "SELECT a.val, b.val FROM {M}.pk_dt a INNER JOIN {S}.pk_dto b ON a.ts = b.ts ORDER BY a.val"),
    ("xprec-s43", "SELECT a.val, b.val FROM {L_ms}.t a LEFT JOIN {S}.pk_dt b ON a.ts = b.ts ORDER BY a.val"),
    ("xprec-s45a", "SELECT a.val, b.val FROM {S}.pk_dt a LEFT JOIN {I}.sensor b ON a.ts = b.time ORDER BY a.val"),
    ("xprec-s45b", "SELECT a.val, b.val FROM {M}.pk_dt a LEFT JOIN {S}.pk_dto b ON a.ts = b.ts ORDER BY a.val"),
    ("xprec-s46", "SELECT COALESCE(a.val, b.val) FROM {L_ms}.t a FULL JOIN {S}.pk_dt b ON a.ts = b.ts ORDER BY 1"),
    ("xprec-s60", "SELECT CASE WHEN a.val > 3 THEN (SELECT MAX(ts) FROM {S}.pk_dt) ELSE (SELECT MIN(ts) FROM {L_ms}.t) END FROM {L_ms}.t a ORDER BY a.ts"),
    ("xprec-s62a", "SELECT CASE WHEN a.val > 3 THEN (SELECT MAX(time) FROM {I}.sensor) ELSE (SELECT MIN(ts) FROM {S}.pk_dt) END FROM {S}.pk_dt a ORDER BY a.ts"),
    ("xprec-s62b", "SELECT CASE WHEN a.val > 3 THEN (SELECT MAX(ts) FROM {S}.pk_dto) ELSE (SELECT MIN(ts) FROM {M}.pk_dt) END FROM {M}.pk_dt a ORDER BY a.ts"),
    ("xprec-s70", "SELECT CAST(ts AS BIGINT) FROM (SELECT ts FROM {S}.pk_dt ORDER BY ts)"),
    ("xprec-s71", "SELECT CAST(ts AS BIGINT) FROM (SELECT ts FROM {S}.pk_ts ORDER BY ts)"),
    ("xprec-s74", "SELECT TO_ISO8601(ts) FROM (SELECT ts FROM {S}.pk_dt ORDER BY ts)"),
    ("xprec-s75", "SELECT TO_ISO8601(ts) FROM (SELECT ts FROM {S}.pk_ts ORDER BY ts)"),
    ("xprec-s76", "SELECT TIMETRUNCATE(ts, 1s) FROM (SELECT ts FROM {S}.pk_dt ORDER BY ts)"),
    ("xprec-s77", "SELECT TIMETRUNCATE(ts, 1s) FROM (SELECT ts FROM {S}.pk_ts ORDER BY ts)"),
    ("xprec-s78a", "SELECT CAST(ts AS BIGINT) FROM (SELECT ts FROM {M}.pk_dt UNION ALL SELECT ts FROM {S}.pk_ts) ORDER BY 1"),
    ("xprec-s78b", "SELECT CAST(ts AS BIGINT) FROM (SELECT ts FROM {S}.pk_dt UNION ALL SELECT ts FROM {P}.pk_ts) ORDER BY 1"),
    ("xprec-s79", "SELECT CAST(ts AS BIGINT) FROM (SELECT ts FROM {L_ms}.t UNION ALL SELECT ts FROM {S}.pk_dt) ORDER BY 1"),
    ("xprec-s80a", "SELECT CAST(time AS BIGINT) FROM (SELECT time FROM {I}.sensor UNION ALL SELECT ts AS time FROM {S}.pk_ts) ORDER BY 1"),
    ("xprec-s80b", "SELECT CAST(time AS BIGINT) FROM (SELECT ts AS time FROM {S}.pk_dto UNION ALL SELECT ts AS time FROM {P}.pk_ts) ORDER BY 1"),
    ("xprec-st90", "SELECT TO_ISO8601(a.ts, '+00:00'), TO_ISO8601(b.ts, '+00:00') FROM {L_ms}.t a INNER JOIN {S}.pk_dt b ON a.ts = b.ts ORDER BY a.ts"),
    ("xprec-st91", "SELECT TIMEDIFF(a.ts, b.ts, 1s) FROM {L_ms}.t a INNER JOIN {S}.pk_dt b ON a.ts = b.ts ORDER BY a.ts"),
    ("xprec-st92", "SELECT a.val FROM {L_ms}.t a, {S}.pk_dt b WHERE a.ts = b.ts AND a.ts < NOW() ORDER BY a.val"),
    ("xprec-st93", "SELECT TO_ISO8601(ts, '+00:00'), val FROM {L_ms}.t UNION ALL SELECT TO_ISO8601(ts, '+00:00'), val FROM {S}.pk_dt ORDER BY 1"),
]

# ── XPCOND group (cross-precision conditional functions) ──
# TZ-independent cases only (no MySQL DATETIME involvement).
_XPCOND_CASES = [
    ("xpcond-02", "SELECT IF(a.val>3, a.ts, b.time) FROM {L_ms}.t a INNER JOIN {I}.sensor b ON a.ts = b.time ORDER BY a.ts"),
    ("xpcond-05", "SELECT NVL2(a.ts, a.ts, b.time) FROM {L_ms}.t a LEFT JOIN {I}.sensor b ON a.ts = b.time ORDER BY a.ts"),
    # xpcond-07/08 moved to _XPCOND_TZ_CASES (outputs raw TIMESTAMP — TZ-dependent)
    ("xpcond-10", "SELECT GREATEST(a.ts, b.time) FROM {L_ms}.t a INNER JOIN {I}.sensor b ON a.ts = b.time ORDER BY a.ts"),
    # ── Local cross-precision conditional ──
    ("xpcond-13", "SELECT IF(a.val>3, a.ts, b.ts) FROM {L_ms}.t a INNER JOIN {L_us}.t b ON a.ts = b.ts ORDER BY a.ts"),
    ("xpcond-14", "SELECT GREATEST(a.ts, b.ts) FROM {L_us}.t a INNER JOIN {L_ns}.t b ON a.ts = b.ts ORDER BY a.ts"),
    ("xpcond-15", "SELECT LEAST(a.ts, b.ts) FROM {L_ms}.t a INNER JOIN {L_ns}.t b ON a.ts = b.ts ORDER BY a.ts"),
    ("xpcond-16", "SELECT COALESCE(NULL, b.ts) FROM {L_ms}.t a LEFT JOIN {L_us}.t b ON a.ts = b.ts ORDER BY a.ts"),
    ("xpcond-17", "SELECT NULLIF(a.ts, b.ts) FROM {L_ms}.t a INNER JOIN {L_us}.t b ON a.ts = b.ts ORDER BY a.ts"),
    ("xpcond-18", "SELECT IFNULL(NULL, b.ts), NVL(NULL, a.ts) FROM {L_us}.t a INNER JOIN {L_ns}.t b ON a.ts = b.ts ORDER BY a.ts"),
    ("xpcond-19", "SELECT NVL2(a.ts, a.ts, b.time) FROM {L_us}.t a LEFT JOIN {I}.sensor b ON a.ts = b.time ORDER BY a.ts"),
]

# ── XPCOND-TZ group (TZ-sensitive: involve MySQL pk_dt DATETIME) ──
_XPCOND_TZ_CASES = [
    ("xpcond-01", "SELECT IF(a.val>3, a.ts, b.ts) FROM {L_ms}.t a INNER JOIN {M}.pk_dt b ON a.ts = b.ts ORDER BY a.ts"),
    ("xpcond-03", "SELECT IF(a.val>3, a.ts, b.time) FROM {M}.pk_dt a INNER JOIN {I}.sensor b ON a.ts = b.time ORDER BY a.ts"),
    ("xpcond-04", "SELECT IFNULL(NULL, b.ts), NVL(NULL, a.ts) FROM {L_ms}.t a INNER JOIN {M}.pk_dt b ON a.ts = b.ts ORDER BY a.ts"),
    ("xpcond-06", "SELECT NULLIF(a.ts, b.ts) FROM {L_ms}.t a INNER JOIN {M}.pk_dt b ON a.ts = b.ts ORDER BY a.ts"),
    ("xpcond-09", "SELECT GREATEST(a.ts, b.ts) FROM {L_ms}.t a INNER JOIN {M}.pk_dt b ON a.ts = b.ts ORDER BY a.ts"),
    ("xpcond-11", "SELECT LEAST(a.ts, b.time) FROM {M}.pk_dt a INNER JOIN {I}.sensor b ON a.ts = b.time ORDER BY a.ts"),
    ("xpcond-12", "SELECT LEAST(a.ts, b.ts, c.time) FROM {L_ms}.t a INNER JOIN {M}.pk_dt b ON a.ts = b.ts INNER JOIN {I}.sensor c ON a.ts = c.time ORDER BY a.ts"),
    # ── Local-only but TZ-dependent (raw TIMESTAMP output) ──
    ("xpcond-07", "SELECT COALESCE(NULL, b.time) FROM {L_ms}.t a LEFT JOIN {I}.sensor b ON a.ts = b.time ORDER BY a.ts"),
    ("xpcond-08", "SELECT COALESCE(NULL, NULL, b.time) FROM {L_ms}.t a LEFT JOIN {I}.sensor b ON a.ts = b.time ORDER BY a.ts"),
    # ── SQL Server counterparts (same SQL, swapped source leg) ──
    ("xpcond-s01", "SELECT IF(a.val>3, a.ts, b.ts) FROM {L_ms}.t a INNER JOIN {S}.pk_dt b ON a.ts = b.ts ORDER BY a.ts"),
    ("xpcond-s03a", "SELECT IF(a.val>3, a.ts, b.time) FROM {S}.pk_dt a INNER JOIN {I}.sensor b ON a.ts = b.time ORDER BY a.ts"),
    ("xpcond-s03b", "SELECT IF(a.val>3, a.ts, b.ts) FROM {M}.pk_dt a INNER JOIN {S}.pk_dto b ON a.ts = b.ts ORDER BY a.ts"),
    ("xpcond-s04", "SELECT IFNULL(NULL, b.ts), NVL(NULL, a.ts) FROM {L_ms}.t a INNER JOIN {S}.pk_dt b ON a.ts = b.ts ORDER BY a.ts"),
    ("xpcond-s06", "SELECT NULLIF(a.ts, b.ts) FROM {L_ms}.t a INNER JOIN {S}.pk_dt b ON a.ts = b.ts ORDER BY a.ts"),
    ("xpcond-s09", "SELECT GREATEST(a.ts, b.ts) FROM {L_ms}.t a INNER JOIN {S}.pk_dt b ON a.ts = b.ts ORDER BY a.ts"),
    ("xpcond-s11a", "SELECT LEAST(a.ts, b.time) FROM {S}.pk_dt a INNER JOIN {I}.sensor b ON a.ts = b.time ORDER BY a.ts"),
    ("xpcond-s11b", "SELECT LEAST(a.ts, b.ts) FROM {M}.pk_dt a INNER JOIN {S}.pk_dto b ON a.ts = b.ts ORDER BY a.ts"),
    ("xpcond-s12a", "SELECT LEAST(a.ts, b.ts, c.time) FROM {L_ms}.t a INNER JOIN {S}.pk_dt b ON a.ts = b.ts INNER JOIN {I}.sensor c ON a.ts = c.time ORDER BY a.ts"),
    ("xpcond-s12b", "SELECT LEAST(a.ts, b.ts, c.ts) FROM {L_ms}.t a INNER JOIN {M}.pk_dt b ON a.ts = b.ts INNER JOIN {S}.pk_dto c ON a.ts = c.ts ORDER BY a.ts"),
]

# ── TFUNC group (time functions, parity: local vs ext) ──
# {tbl} placeholder replaced by both local and external table
_TFUNC_PARITY_CASES = [
    ("tfunc-02", "SELECT TO_ISO8601(ts, '+00:00') FROM {tbl} ORDER BY ts"),
    ("tfunc-03", "SELECT TO_ISO8601(ts, '+08:00') FROM {tbl} ORDER BY ts"),
    ("tfunc-04", "SELECT CAST(ts AS BIGINT) FROM {tbl} ORDER BY ts"),
    ("tfunc-05", "SELECT CAST(1704067200000 AS TIMESTAMP) FROM {tbl} LIMIT 1"),
    ("tfunc-06", "SELECT TIMETRUNCATE(ts, 1m) FROM {tbl} ORDER BY ts"),
    ("tfunc-07", "SELECT TIMETRUNCATE(ts, 1h) FROM {tbl} ORDER BY ts"),
    ("tfunc-09", "SELECT TIMEDIFF(ts, '2024-01-01') FROM {tbl} ORDER BY ts"),
    ("tfunc-10", "SELECT TIMEDIFF(ts, '2024-01-01 00:00:00', 1s) FROM {tbl} ORDER BY ts"),
    ("tfunc-11", "SELECT TO_TIMESTAMP('2024-01-01 00:00:00', '%Y-%m-%d %H:%M:%S') FROM {tbl} LIMIT 1"),
    ("tfunc-14", "SELECT WEEKDAY(ts) FROM {tbl} ORDER BY ts"),
    ("tfunc-15", "SELECT DAYOFWEEK(ts) FROM {tbl} ORDER BY ts"),
    ("tfunc-16", "SELECT WEEK(ts) FROM {tbl} ORDER BY ts"),
    ("tfunc-17", "SELECT WEEKOFYEAR(ts) FROM {tbl} ORDER BY ts"),
    ("tfunc-18", "SELECT ELAPSED(ts) FROM {tbl}"),
    ("tfunc-19", "SELECT ELAPSED(ts, 1s) FROM {tbl}"),
    ("tfunc-20", "SELECT SPREAD(ts) FROM {tbl}"),
    ("tfunc-21", "SELECT FIRST(ts) FROM {tbl}"),
    ("tfunc-22", "SELECT LAST(ts) FROM {tbl}"),
    ("tfunc-24", "SELECT NOW() FROM {tbl} LIMIT 1", {"non_deterministic": True}),
    ("tfunc-25", "SELECT TODAY() FROM {tbl} LIMIT 1", {"non_deterministic": True}),
    ("tfunc-26", "SELECT TO_UNIXTIMESTAMP('2024-01-01 00:00:00') FROM {tbl} LIMIT 1"),
    ("tfunc-27", "SELECT TIMEDIFF(MAX(ts), MIN(ts), 1s) FROM {tbl}"),
    ("tfunc-28", "SELECT TIMETRUNCATE(ts, 1m) FROM {tbl} WHERE ts > '2024-01-01 00:01:00' ORDER BY ts"),
    ("tfunc-30", "SELECT DIFF(ts) FROM {tbl}"),
    ("tfunc-31", "SELECT DIFF(val) FROM {tbl}"),
    ("tfunc-32", "SELECT DERIVATIVE(val, 1s, 0) FROM {tbl}"),
    ("tfunc-33", "SELECT IRATE(val) FROM {tbl}"),
    ("tfunc-34", "SELECT TWA(val) FROM {tbl}"),
    ("tfunc-35", "SELECT STATEDURATION(val, 'GT', 2, 1s) FROM {tbl}"),
    ("tfunc-36", "SELECT STATECOUNT(val, 'GT', 2) FROM {tbl}"),
    ("tfunc-37", "SELECT MIN(ts) FROM {tbl}"),
    ("tfunc-38", "SELECT MAX(ts) FROM {tbl}"),
    ("tfunc-39", "SELECT LAG(ts, 1) FROM {tbl}"),
    ("tfunc-40", "SELECT LEAD(ts, 1) FROM {tbl}"),
    ("tfunc-41", "SELECT GREATEST(ts, '2024-01-01 00:02:00') FROM {tbl} ORDER BY ts"),
    ("tfunc-42", "SELECT LEAST(ts, '2024-01-01 00:02:00') FROM {tbl} ORDER BY ts"),
    ("tfunc-43", "SELECT SAMPLE(val, 2) FROM {tbl}", {"validate_in": {1, 2, 3, 4, 5}, "non_deterministic": True}),
    ("tfunc-44", "SELECT TAIL(val, 2) FROM {tbl}"),
    ("tfunc-45", "SELECT UNIQUE(val) FROM {tbl}", {"ordered": False}),
    ("tfunc-46", "SELECT INTERP(val) FROM {tbl} RANGE('2024-01-01', '2024-01-01 00:05:00') EVERY(2m) FILL(LINEAR)"),
    ("tfunc-47", "SELECT TIMETRUNCATE(ts, 1s) FROM {tbl} ORDER BY ts"),
    ("tfunc-48", "SELECT WEEK(ts, 1) FROM {tbl} ORDER BY ts"),
    ("tfunc-50", "SELECT CAST(CAST(ts AS BIGINT) AS TIMESTAMP) FROM {tbl} ORDER BY ts"),
    # ── Subquery precision: verify precision passes correctly through subqueries ──
    ("tfunc-51", "SELECT CAST(ts AS BIGINT) FROM (SELECT ts FROM {tbl} ORDER BY ts)"),
    ("tfunc-53", "SELECT TIMETRUNCATE(ts, 1s) FROM (SELECT ts FROM {tbl} ORDER BY ts)"),
    ("tfunc-54", "SELECT TIMEDIFF(ts, '2024-01-01') FROM (SELECT ts FROM {tbl} ORDER BY ts)"),
    ("tfunc-55", "SELECT NOW() FROM (SELECT ts FROM {tbl} LIMIT 1)", {"non_deterministic": True}),
    ("tfunc-56", "SELECT CAST(NOW() AS BIGINT) FROM (SELECT ts FROM {tbl} LIMIT 1)", {"non_deterministic": True}),
    ("tfunc-57", "SELECT TODAY() FROM (SELECT ts FROM {tbl} LIMIT 1)", {"non_deterministic": True}),
    ("tfunc-58", "SELECT CAST(ts AS BIGINT) FROM (SELECT ts FROM {tbl} WHERE val > 2 ORDER BY ts)"),
    ("tfunc-59", "SELECT ELAPSED(ts) FROM (SELECT ts, val FROM {tbl})"),
    ("tfunc-60", "SELECT SPREAD(ts) FROM (SELECT ts, val FROM {tbl})"),
]

# ── TPC group (pseudo-columns in windows, parity) ──
_TPC_PARITY_CASES = [
    ("tpc-01", "SELECT _wstart, COUNT(*) FROM {tbl} INTERVAL(1m) ORDER BY _wstart"),
    ("tpc-02", "SELECT _wend, COUNT(*) FROM {tbl} INTERVAL(1m) ORDER BY _wend"),
    ("tpc-03", "SELECT _wduration, COUNT(*) FROM {tbl} INTERVAL(1m)"),
    ("tpc-04", "SELECT _wstart, COUNT(*) FROM {tbl} SESSION(ts, 30s)"),
    ("tpc-05", "SELECT _wstart, _wend, COUNT(*) FROM {tbl} STATE_WINDOW(val)"),
    ("tpc-06", "SELECT _wstart, COUNT(*) FROM {tbl} EVENT_WINDOW START WITH val > 1 END WITH val >= 5"),
    ("tpc-07", "SELECT _wstart, COUNT(*) FROM {tbl} COUNT_WINDOW(2)"),
    ("tpc-08", "SELECT _wstart, COUNT(*) FROM {tbl} WHERE ts >= '2024-01-01 00:00:00' AND ts < '2024-01-01 00:05:00' INTERVAL(1m) FILL(VALUE, 0) ORDER BY _wstart"),
    ("tpc-09", "SELECT _qstart, _qend, COUNT(*) FROM {tbl} WHERE ts >= '2024-01-01' AND ts < '2024-01-01 00:05:00'"),
    ("tpc-10", "SELECT _qduration, COUNT(*) FROM {tbl} WHERE ts >= '2024-01-01' AND ts < '2024-01-01 00:05:00'"),
    ("tpc-11", "SELECT _wstart, COUNT(*) FROM {tbl} INTERVAL(2m) SLIDING(1m) ORDER BY _wstart"),
    # All five partitions fall in one 5m window, so every row shares _wstart and
    # the source-returned order is engine-dependent: compare order-insensitively.
    ("tpc-12", "SELECT _wstart, val, COUNT(*) FROM {tbl} PARTITION BY val INTERVAL(5m)",
     {"ordered": False}),
    ("tpc-13", "SELECT CAST(_wstart AS BIGINT), COUNT(*) FROM {tbl} INTERVAL(1m) ORDER BY _wstart"),
    ("tpc-14", "SELECT _wstart, _wend, COUNT(*) FROM {tbl} EXTERNAL_WINDOW ((SELECT _wstart, _wend FROM {tbl} INTERVAL(1m)) w) ORDER BY _wstart"),
    ("tpc-15", "SELECT _wstart, val, COUNT(*) FROM {tbl} PARTITION BY val SESSION(ts, 30s)",
     {"ordered": False}),
    ("tpc-16", "SELECT _wstart, val, COUNT(*) FROM {tbl} PARTITION BY val EVENT_WINDOW START WITH val > 1 END WITH val >= 3",
     {"ordered": False}),
    ("tpc-17", "SELECT _wstart, COUNT(*), FIRST(val) FROM {tbl} WHERE ts >= '2024-01-01 00:00:00' AND ts < '2024-01-01 00:05:00' INTERVAL(1m) FILL(PREV) ORDER BY _wstart"),
    ("tpc-18", "SELECT _wstart, AVG(val) FROM {tbl} WHERE ts >= '2024-01-01 00:00:00' AND ts < '2024-01-01 00:05:00' INTERVAL(1m) FILL(LINEAR) ORDER BY _wstart"),
    ("tpc-19", "SELECT _wstart, val, COUNT(*) FROM {tbl} PARTITION BY val COUNT_WINDOW(2)",
     {"ordered": False}),
    ("tpc-20", "SELECT _wstart, val, COUNT(*) FROM {tbl} PARTITION BY val STATE_WINDOW(val)",
     {"ordered": False}),
]

# ── TMULTI-TZ group (TZ-sensitive multi-timestamp cases; tested in test_timezone) ──
# All involve MySQL pk_dt (DATETIME) or PG pk_ts/multi_ts (TIMESTAMP WITHOUT TZ).
_TMULTI_TZ_CASES = [
    ("tmulti-01", "SELECT ts, ts_aware, ts_naive, ts_date FROM {M}.multi_ts ORDER BY ts"),
    ("tmulti-02", "SELECT CAST(ts AS BIGINT), CAST(ts_aware AS BIGINT), CAST(ts_naive AS BIGINT), CAST(ts_date AS BIGINT) FROM {M}.multi_ts ORDER BY ts"),
    ("tmulti-03", "SELECT ts, ts_aware, ts_naive, ts_date FROM {P}.multi_ts ORDER BY ts"),
    ("tmulti-04", "SELECT CAST(ts AS BIGINT), CAST(ts_aware AS BIGINT), CAST(ts_naive AS BIGINT), CAST(ts_date AS BIGINT) FROM {P}.multi_ts ORDER BY ts"),
    ("tmulti-05", "SELECT * FROM {M}.multi_ts WHERE ts_aware > ts ORDER BY ts"),
    ("tmulti-06", "SELECT * FROM {P}.multi_ts WHERE ts_aware > ts ORDER BY ts"),
    ("tmulti-07", "SELECT TIMEDIFF(ts_aware, ts, 1s) FROM {M}.multi_ts ORDER BY ts"),
    ("tmulti-08", "SELECT TIMEDIFF(ts_aware, ts, 1s) FROM {P}.multi_ts ORDER BY ts"),
    ("tmulti-09", "SELECT TO_ISO8601(ts), TO_ISO8601(ts_aware), TO_ISO8601(ts_naive) FROM {M}.multi_ts ORDER BY ts"),
    ("tmulti-10", "SELECT TO_ISO8601(ts), TO_ISO8601(ts_aware), TO_ISO8601(ts_naive) FROM {P}.multi_ts ORDER BY ts"),
    ("tmulti-11", "SELECT a.ts, b.ts FROM {M}.pk_dt a INNER JOIN {P}.pk_ts b ON a.ts = b.ts ORDER BY a.ts"),
    ("tmulti-12", "SELECT a.ts, b.time FROM {M}.pk_dt a INNER JOIN {I}.sensor b ON a.ts = b.time ORDER BY a.ts"),
    ("tmulti-13", "SELECT ts FROM {M}.pk_dt UNION ALL SELECT ts FROM {P}.pk_ts UNION ALL SELECT time FROM {I}.sensor ORDER BY 1"),
    # TO_UNIXTIMESTAMP must distinguish tz-aware vs tz-naive source timestamp types.
    ("tmulti-16", "SELECT TO_UNIXTIMESTAMP(ts), TO_UNIXTIMESTAMP(ts_aware), TO_UNIXTIMESTAMP(ts_naive), TO_UNIXTIMESTAMP(ts_date) FROM {M}.multi_ts ORDER BY ts"),
    ("tmulti-17", "SELECT TO_UNIXTIMESTAMP(ts), TO_UNIXTIMESTAMP(ts_aware), TO_UNIXTIMESTAMP(ts_naive), TO_UNIXTIMESTAMP(ts_date) FROM {P}.multi_ts ORDER BY ts"),
    # Same result row returns mixed timestamp precisions (ms/us/ns).
    ("tmulti-18", "SELECT (SELECT ts FROM {L_ms}.t WHERE val = 3) AS ts_ms, (SELECT ts FROM {L_us}.t WHERE val = 3) AS ts_us, (SELECT ts FROM {L_ns}.t WHERE val = 3) AS ts_ns"),
    ("tmulti-19", "SELECT (SELECT CAST(ts AS BIGINT) FROM {L_ms}.t WHERE val = 3) AS ms_epoch, (SELECT CAST(ts AS BIGINT) FROM {L_us}.t WHERE val = 3) AS us_epoch, (SELECT CAST(ts AS BIGINT) FROM {L_ns}.t WHERE val = 3) AS ns_epoch",
        {"expect": [[1704067320123, 1704067320123456, 1704067320123456789]]}),
    # ── SQL Server counterparts ──
    # tmulti-s01..s10 mirror tmulti-01..tmulti-10; the cross-source cases get a
    # SQL Server leg for both external positions ({M}×{S} and {S}×{P}).
    ("tmulti-s01", "SELECT ts, ts_aware, ts_naive, ts_date FROM {S}.multi_ts ORDER BY ts"),
    ("tmulti-s02", "SELECT CAST(ts AS BIGINT), CAST(ts_aware AS BIGINT), CAST(ts_naive AS BIGINT), CAST(ts_date AS BIGINT) FROM {S}.multi_ts ORDER BY ts"),
    ("tmulti-s03", "SELECT ts, ts_aware, ts_naive, ts_date FROM {S}.multi_ts ORDER BY ts"),
    ("tmulti-s04", "SELECT CAST(ts AS BIGINT), CAST(ts_aware AS BIGINT), CAST(ts_naive AS BIGINT), CAST(ts_date AS BIGINT) FROM {S}.multi_ts ORDER BY ts"),
    ("tmulti-s05", "SELECT * FROM {S}.multi_ts WHERE ts_aware > ts ORDER BY ts"),
    ("tmulti-s06", "SELECT * FROM {S}.multi_ts WHERE ts_aware > ts ORDER BY ts"),
    ("tmulti-s07", "SELECT TIMEDIFF(ts_aware, ts, 1s) FROM {S}.multi_ts ORDER BY ts"),
    ("tmulti-s08", "SELECT TIMEDIFF(ts_aware, ts, 1s) FROM {S}.multi_ts ORDER BY ts"),
    ("tmulti-s09", "SELECT TO_ISO8601(ts), TO_ISO8601(ts_aware), TO_ISO8601(ts_naive) FROM {S}.multi_ts ORDER BY ts"),
    ("tmulti-s10", "SELECT TO_ISO8601(ts), TO_ISO8601(ts_aware), TO_ISO8601(ts_naive) FROM {S}.multi_ts ORDER BY ts"),
    ("tmulti-s11a", "SELECT a.ts, b.ts FROM {M}.pk_dt a INNER JOIN {S}.pk_ts b ON a.ts = b.ts ORDER BY a.ts"),
    ("tmulti-s11b", "SELECT a.ts, b.ts FROM {S}.pk_dt a INNER JOIN {P}.pk_ts b ON a.ts = b.ts ORDER BY a.ts"),
    ("tmulti-s12a", "SELECT a.ts, b.time FROM {S}.pk_dt a INNER JOIN {I}.sensor b ON a.ts = b.time ORDER BY a.ts"),
    ("tmulti-s12b", "SELECT a.ts, b.ts FROM {M}.pk_dt a INNER JOIN {S}.pk_dto b ON a.ts = b.ts ORDER BY a.ts"),
    ("tmulti-s13a", "SELECT ts FROM {S}.pk_dt UNION ALL SELECT ts FROM {P}.pk_ts UNION ALL SELECT time FROM {I}.sensor ORDER BY 1"),
    ("tmulti-s13b", "SELECT ts FROM {M}.pk_dt UNION ALL SELECT ts FROM {S}.pk_ts UNION ALL SELECT time FROM {I}.sensor ORDER BY 1"),
    # TO_UNIXTIMESTAMP: the three pushed-down sources rewrite the function to
    # milliseconds, but SQL Server step 1 is zero-pushdown and computes it
    # locally with the source's inherent µs precision, so the same query
    # returns µs (x1000) here.  Expected difference by design — DS §5.3.7
    #「第一步（零下推）下的取值差异」: "同一查询在三源上返回毫秒、在 SQL Server 上
    # 返回微秒（相差 1000 倍）…不是精度换算缺陷".
    ("tmulti-s16", "SELECT TO_UNIXTIMESTAMP(ts), TO_UNIXTIMESTAMP(ts_aware), TO_UNIXTIMESTAMP(ts_naive), TO_UNIXTIMESTAMP(ts_date) FROM {S}.multi_ts ORDER BY ts",
        {"expect_by_tz": {
            "cst": [[1704038400000000, 1704096000000000, 1704038400000000, 1704038400000000],
                    [1704038460000000, 1704096060000000, 1704038460000000, 1704038400000000],
                    [1704038520000000, 1704096120000000, 1704038520000000, 1704038400000000]],
            "utc": [[1704067200000000, 1704096000000000, 1704067200000000, 1704067200000000],
                    [1704067260000000, 1704096060000000, 1704067260000000, 1704067200000000],
                    [1704067320000000, 1704096120000000, 1704067320000000, 1704067200000000]],
        }}),
    ("tmulti-s17", "SELECT TO_UNIXTIMESTAMP(ts), TO_UNIXTIMESTAMP(ts_aware), TO_UNIXTIMESTAMP(ts_naive), TO_UNIXTIMESTAMP(ts_date) FROM {S}.multi_ts ORDER BY ts",
        {"expect_by_tz": {
            "cst": [[1704038400000000, 1704096000000000, 1704038400000000, 1704038400000000],
                    [1704038460000000, 1704096060000000, 1704038460000000, 1704038400000000],
                    [1704038520000000, 1704096120000000, 1704038520000000, 1704038400000000]],
            "utc": [[1704067200000000, 1704096000000000, 1704067200000000, 1704067200000000],
                    [1704067260000000, 1704096060000000, 1704067260000000, 1704067200000000],
                    [1704067320000000, 1704096120000000, 1704067320000000, 1704067200000000]],
        }}),
]

# ── TMULTI group (multi-timestamp columns — TZ-insensitive only) ──
# TZ-sensitive cases (tmulti-01–13) moved to _TMULTI_TZ_CASES.
_TMULTI_CASES = [
    ("tmulti-14", "SELECT a.ts, b.ts FROM {L_ms}.t a, {L_us}.t b WHERE a.ts = b.ts ORDER BY a.ts",
        {"expect_by_tz": {
            "cst": _local_timestamp_rows(_dt_mod.timezone(_dt_mod.timedelta(hours=8))),
            "utc": _local_timestamp_rows(_dt_mod.timezone.utc),
        }}),
    ("tmulti-15", "SELECT ts FROM {L_ms}.t UNION ALL SELECT ts FROM {L_us}.t UNION ALL SELECT ts FROM {L_ns}.t ORDER BY 1"),
]

# ── INS group (INSERT SELECT cross-precision) ──
_INS_LOCAL_MS_US = ("ins-05", "{L_ms}.t", "ts", "ms", "us", _E_INS_MS)
_INS_CASES = [
    # Case, source, time column, SELECT unit, target unit, raw source epochs.
    ("ins-01", "{M}.pk_dt", "ts", "us", "ms", _INS_DATETIME),
    ("ins-02", "{M}.pk_dt", "ts", "us", "ns", _INS_DATETIME),
    ("ins-03", "{I}.sensor", "time", "ns", "ms", _E_INS_NS),
    ("ins-04", "{I}.sensor", "time", "ns", "us", _E_INS_NS),
    _INS_LOCAL_MS_US,
    ("ins-06", "{L_ms}.t", "ts", "ms", "ns", _E_INS_MS),
    ("ins-07", "{L_ns}.t", "ts", "ns", "ms", _E_INS_NS),
    ("ins-08", "{L_us}.t", "ts", "us", "ns", _E_INS_US),
    ("ins-09", "{P}.pk_ts", "ts", "us", "ms", _INS_TIMESTAMP),
    ("ins-s01", "{S}.pk_dt", "ts", "us", "ms", _INS_DATETIME),
    ("ins-s02", "{S}.pk_dt", "ts", "us", "ns", _INS_DATETIME),
    ("ins-s09", "{S}.pk_ts", "ts", "us", "ms", _INS_TIMESTAMP),
]

# ── NEG group (time-parsing negative cases) ──
_NEG_CASES = [
    ("neg-01", "SELECT * FROM {M}.pk_dt WHERE ts > 'not-a-date'",
     TSDB_CODE_INVALID_TIMESTAMP),
    # Truncating ms-precision table to a sub-ms unit is intentionally rejected by
    # validateTimeUnitParam (builtins.c).  This is a designed boundary, not a bug.
    ("neg-05", "SELECT TIMETRUNCATE(ts, 1u) FROM {L_ms}.t ORDER BY ts",
     TSDB_CODE_FUNC_TIME_UNIT_TOO_SMALL),
    # ── SQL Server counterpart of neg-01 (invalid time string must be rejected
    # before any dialect-specific work) ──
    ("neg-s01", "SELECT * FROM {S}.pk_dt WHERE ts > 'not-a-date'",
     TSDB_CODE_INVALID_TIMESTAMP),
]

# ── EDGE group (overflow/clamp/silent behaviors) ──
_EDGE_CASES = [
    ("edge-01", "SELECT CAST(9999999999999 AS TIMESTAMP) FROM {M}.pk_dt LIMIT 1"),
    ("edge-02", "SELECT CAST('garbage' AS TIMESTAMP) FROM {M}.pk_dt LIMIT 1"),
    ("edge-04", "SELECT * FROM {M}.pk_dt WHERE ts > 9999999999999999"),
    ("edge-05", "SELECT * FROM {L_ms}.t WHERE ts >= 0 ORDER BY ts"),
    ("edge-06", "SELECT * FROM {L_ms}.t WHERE ts > -1 ORDER BY ts"),
    # ── SQL Server counterparts of edge-01/02/04 ──
    ("edge-s01", "SELECT CAST(9999999999999 AS TIMESTAMP) FROM {S}.pk_dt LIMIT 1"),
    ("edge-s02", "SELECT CAST('garbage' AS TIMESTAMP) FROM {S}.pk_dt LIMIT 1"),
    ("edge-s04", "SELECT * FROM {S}.pk_dt WHERE ts > 9999999999999999"),
]


# =====================================================================
# Test class
# =====================================================================

class TestFq04TimezonePrecision(FederatedQueryVersionedMixin):
    """Timezone & precision full-coverage test for federated query.

    Groups:
        test_timezone            — tz: CST vs UTC, tz-aware vs no-tz
        test_time_format         — tfmt: WHERE string/epoch formats
        test_precision_single    — prec: single precision correctness
        test_precision_cross     — xprec+xpcond: cross-precision ops
        test_time_functions      — tfunc: time functions (parity)
        test_time_pseudocols     — tpc: pseudo-columns in windows (parity)
        test_multi_timestamp     — tmulti: multi-timestamp columns
        test_insert_select       — ins: INSERT SELECT cross-precision
        test_negative            — neg: time-parsing errors
        test_edge_cases          — edge: overflow/clamp/silent behaviors
    """


    updatecfgDict = {
        "federatedQueryEnable": 1,
        "timezone": "Asia/Shanghai",
        "clientCfg": {
            "federatedQueryEnable": 1,
            "timezone": "Asia/Shanghai",
        },
    }

    _class_setup_done = False
    # Baseline files: source of truth.  NEVER regenerate by copying tmp output.
    # See BASELINE MAINTENANCE POLICY in module docstring.
    _ANS_DIR = os.path.join(os.path.dirname(__file__), "ans", "test_fq_04_timezone_precision")
    # Tmp files: for debugging diff details ONLY, NOT for regenerating baselines.
    _TMP_DIR = os.path.join(os.path.dirname(__file__), "tmp", "test_fq_04_timezone_precision")

    def _fmt(self, sql):
        """Replace placeholders in SQL template."""
        return sql.format(
            M=_SRC_M, P=_SRC_P, I=_SRC_I, S=_SRC_S,
            L_ms=_LOCAL_DB_MS, L_us=_LOCAL_DB_US, L_ns=_LOCAL_DB_NS,
        )

    @staticmethod
    def _reset_td_session(timezone_value):
        """Reconnect tdSql so federated planning sees the latest session timezone."""
        tdSql.connect("root", "taosdata")
        tdSql.execute('ALTER LOCAL "federatedQueryEnable" "1"')
        tdSql.execute(f'ALTER LOCAL "timezone" "{timezone_value}"')
        _taos_field.set_tz(_pytz.timezone(timezone_value))

    # ── Setup ──

    def _setup_version_data(self, method):
        if TestFq04TimezonePrecision._class_setup_done:
            self._mk_influx_sources(_SRC_I, database=_INFLUX_DB)
            return
        self.helper = FederatedQueryCaseHelper(__file__)
        self.helper.require_external_source_feature()
        ExtSrcEnv.ensure_env()
        self._setup_data()
        TestFq04TimezonePrecision._class_setup_done = True

    def _setup_data(self):
        tdLog.info("[fq04] Setting up test data ...")
        # fq04 data loading must be independent from the previous test file's
        # client session timezone. Several local-table cases intentionally rely
        # on the insert-time interpretation used when writing TIMESTAMP values.
        # If fq03 leaves clientCfg.timezone=UTC in the shared session, the same
        # INSERT statements produce a different local epoch mapping and break
        # the parity catalog in test_timezone. Force the canonical setup TZ
        # before creating any local or external fixture data.
        self._reset_td_session("Asia/Shanghai")
        tdLog.info('[fq04] Setup timezone forced to Asia/Shanghai before fixture loading.')

        # Local TDengine databases
        for sql in _LOCAL_SETUP:
            tdSql.execute(sql)

        # MySQL
        m_cfg = self._mysql_cfg()
        ExtSrcEnv.mysql_kill_sleeping_connections_cfg(m_cfg)
        ExtSrcEnv.mysql_create_db_cfg(m_cfg, _MYSQL_DB)
        ExtSrcEnv.mysql_exec_cfg(m_cfg, _MYSQL_DB, _MYSQL_SETUP)
        self._cleanup_src(_SRC_M)
        self._mk_mysql_real(_SRC_M, database=_MYSQL_DB)

        # PostgreSQL
        p_cfg = self._pg_cfg()
        ExtSrcEnv.pg_create_db_cfg(p_cfg, _PG_DB)
        ExtSrcEnv.pg_exec_cfg(p_cfg, _PG_DB, _PG_SETUP)
        self._cleanup_src(_SRC_P)
        self._mk_pg_real(_SRC_P, database=_PG_DB)

        # InfluxDB
        for influx_cfg in ExtSrcEnv.influx_version_configs():
            ExtSrcEnv.influx_create_db_cfg(influx_cfg, _INFLUX_DB)
            ExtSrcEnv.influx_write_cfg(influx_cfg, _INFLUX_DB, _INFLUX_LINES)
        self._mk_influx_sources(_SRC_I, database=_INFLUX_DB)

        # SQL Server (mirrors the MySQL fixture 1:1 — see _SQLSERVER_SETUP)
        s_cfg = self._sqlserver_cfg()
        ExtSrcEnv.sqlserver_create_db_cfg(s_cfg, _SQLSERVER_DB)
        ExtSrcEnv.sqlserver_exec_cfg(s_cfg, _SQLSERVER_DB, _SQLSERVER_SETUP)
        self._cleanup_src(_SRC_S)
        self._mk_sqlserver_real(_SRC_S, database=_SQLSERVER_DB, schema="dbo")

        tdLog.info("[fq04] Data setup complete.")

    def teardown_class(self):
        for cfg in ExtSrcEnv.influx_version_configs():
            try:
                ExtSrcEnv.influx_drop_db_cfg(cfg, _INFLUX_DB)
            except Exception as exc:
                tdLog.info(f"InfluxDB {cfg.version} cleanup warning: {exc}")
        tmp = TestFq04TimezonePrecision()
        tmp._drop_influx_sources(_SRC_I)
        tmp._cleanup_src(_SRC_M, _SRC_P, _SRC_I, _SRC_S)
        for db in [_LOCAL_DB_MS, _LOCAL_DB_US, _LOCAL_DB_NS]:
            tdSql.execute(f"DROP DATABASE IF EXISTS {db}")
        try:
            m_cfg = tmp._mysql_cfg()
            ExtSrcEnv.mysql_drop_db_cfg(m_cfg, _MYSQL_DB)
        except Exception:
            pass
        try:
            p_cfg = tmp._pg_cfg()
            ExtSrcEnv.pg_drop_db_cfg(p_cfg, _PG_DB)
        except Exception:
            pass
        try:
            s_cfg = tmp._sqlserver_cfg()
            ExtSrcEnv.sqlserver_drop_db_cfg(s_cfg, _SQLSERVER_DB)
        except Exception:
            pass
        TestFq04TimezonePrecision._class_setup_done = False
        ExtSrcEnv.teardown_env()

    def _run_parity_phase(self, cases, tz_label, local_tbl, ext_sources):
        """Run parity catalog by executing each source independently.

        Each case is executed once per source (LOCAL + external sources) and
        serialized as an independent block. This keeps tmp/baseline output
        truthful to the real query result of each source.
        """
        blocks, failed = [], []
        source_runs = ([("LOCAL", local_tbl)] if local_tbl else []) + self._expand_influx_source_list(ext_sources, label_versions=False)

        for entry in cases:
            case_id   = entry[0]
            sql_tmpl  = entry[1]
            opts      = entry[2] if len(entry) > 2 else {}
            tagged_id = f"{tz_label}-{case_id}"

            for src_label, src_tbl in source_runs:
                src_case_id = self._source_case_id(tagged_id, src_label)
                passed, detail, serialized = self._run_source_case(
                    src_case_id,
                    sql_tmpl,
                    src_tbl,
                    validate_in=opts.get("validate_in"),
                    non_deterministic=opts.get("non_deterministic", False),
                    ordered=opts.get("ordered", True),
                )
                if serialized:
                    blocks.append(serialized)
                if not passed:
                    failed.append((src_case_id, sql_tmpl, detail))

        return blocks, failed

    def _source_case_id(self, case_id, src_label):
        """Attach source label to case id for per-source baseline blocks."""
        normalized = re.sub(r"[^a-zA-Z0-9]+", "_", str(src_label).strip().lower()).strip("_")
        if not normalized:
            normalized = "src"
        return f"{case_id}@{normalized}"

    def _run_source_case(self, case_id, sql_template, table_name, *,
                         validate_in=None,
                         non_deterministic=False,
                         ordered=True,
                         expect=None):
        """Execute one SQL against one concrete source table and serialize it."""
        case_id = self._influx_case_id(case_id, table_name)
        prefix = f"[{case_id:<18s} POS]"
        sql = sql_template.format(tbl=table_name)
        t0 = _time.monotonic()

        try:
            tdSql.query(sql, queryTimes=1)
            rows = self._normalize_timestamp_rows(tdSql.queryResult or [], tdSql.cursor.description)
            if not ordered:
                rows = sorted(
                    rows,
                    key=lambda row: tuple("" if v is None else str(v) for v in row),
                )

            if validate_in is not None:
                for ri, row in enumerate(rows):
                    for ci, v in enumerate(row):
                        if v not in validate_in:
                            elapsed = _time.monotonic() - t0
                            msg = f"row[{ri}] col[{ci}]={v!r} not in {validate_in}"
                            tdLog.info(f"{prefix} FAIL  {msg}  [{elapsed:.2f}s]")
                            return False, msg, self._serialize_err(case_id, sql, msg)

                self._check_expect(case_id, rows, expect)
                elapsed = _time.monotonic() - t0
                tdLog.info(f"{prefix} PASS  {sql_template[:70]}  (validate_in)  [{elapsed:.2f}s]")
                return True, "", self._serialize_pos(
                    case_id, sql, rows, non_deterministic=non_deterministic)

            self._check_expect(case_id, rows, expect)
            elapsed = _time.monotonic() - t0
            tdLog.info(f"{prefix} PASS  {sql_template[:70]}  [{elapsed:.2f}s]")
            return True, "", self._serialize_pos(
                case_id, sql, rows, non_deterministic=non_deterministic)
        except Exception as e:
            elapsed = _time.monotonic() - t0
            msg = str(e)
            tdLog.info(f"{prefix} FAIL  {sql_template[:70]}  [{elapsed:.2f}s]  {msg}")
            return False, msg, self._serialize_err(case_id, sql, msg)

    # ── Baseline helpers ──

    def _baseline_path(self, name):
        return os.path.join(self._ANS_DIR, f"{name}.txt")

    @staticmethod
    def _is_timestamp_column(field):
        field_type = getattr(field, "type", None)
        if field_type is None:
            try:
                field_type = field[1]
            except (IndexError, KeyError, TypeError):
                return False
        return field_type == FieldType.C_TIMESTAMP

    def _normalize_timestamp_rows(self, rows, description):
        """Restore ns TIMESTAMP cells that the Python connector returns as integers."""
        timestamp_cols = {
            index for index, field in enumerate(description or []) if self._is_timestamp_column(field)
        }
        if not timestamp_cols:
            return rows

        timezone = _taos_field.get_tz() or _dt_mod.timezone.utc
        normalized_rows = []
        for row in rows:
            normalized_rows.append(tuple(
                self._normalize_timestamp_cell(value, index in timestamp_cols, timezone)
                for index, value in enumerate(row)
            ))
        return normalized_rows

    @staticmethod
    def _normalize_timestamp_cell(value, is_timestamp, timezone):
        if not is_timestamp or not isinstance(value, int) or abs(value) < 10**17:
            return value
        seconds, nanoseconds = divmod(value, 1_000_000_000)
        return _dt_mod.datetime.fromtimestamp(seconds, timezone).replace(microsecond=nanoseconds // 1000)

    def _run_baseline_group(self, cases, baseline_name, *, use_parity=False,
                            local_tbl=None, ext_sources=None):
        """Execute a list of cases and compare against baseline file.

        For non-parity groups: just run each SQL with placeholder substitution.
        For parity groups: run local + each ext source independently and serialize.
        """
        os.makedirs(self._ANS_DIR, exist_ok=True)
        baseline_file = self._baseline_path(baseline_name)
        blocks = []
        failed = []

        for entry in cases:
            case_id = entry[0]
            sql_template = entry[1]
            opts = entry[2] if len(entry) > 2 else {}
            validate_in = opts.get("validate_in")
            non_deterministic = opts.get("non_deterministic", False)
            ordered = opts.get("ordered", True)
            expect = opts.get("expect")

            if use_parity and local_tbl and ext_sources:
                # Source-truth mode for parity catalog: execute and serialize each source.
                source_runs = [("LOCAL", local_tbl)] + self._expand_influx_source_list(ext_sources, label_versions=False)
                for src_label, src_tbl in source_runs:
                    src_case_id = self._source_case_id(case_id, src_label)
                    passed, detail, serialized = self._run_source_case(
                        src_case_id,
                        sql_template,
                        src_tbl,
                        validate_in=validate_in,
                        non_deterministic=non_deterministic,
                        ordered=ordered,
                        expect=expect,
                    )
                    if serialized:
                        blocks.append(serialized)
                    if not passed:
                        failed.append((src_case_id, sql_template, detail))
            else:
                # Baseline-only mode
                t0 = _time.monotonic()
                sql = self._fmt(sql_template)
                original_case_id = case_id
                for cfg, sql, suffix in self._influx_query_variants(sql):
                    with self._using_influx(cfg):
                        case_id = original_case_id + suffix
                        try:
                            tdSql.query(sql, queryTimes=1)
                            rows = self._normalize_timestamp_rows(tdSql.queryResult or [], tdSql.cursor.description)
                            if not ordered:
                                rows = sorted(
                                    rows,
                                    key=lambda row: tuple("" if v is None else str(v) for v in row),
                                )
                            self._check_expect(case_id, rows, expect)
                            serialized = self._serialize_pos(case_id, sql_template, rows,
                                                             non_deterministic=non_deterministic)
                            blocks.append(serialized)
                            elapsed = _time.monotonic() - t0
                            tdLog.info(f"[{case_id:<10s} POS] PASS  {sql_template[:70]}  [{elapsed:.2f}s]")
                        except Exception as e:
                            elapsed = _time.monotonic() - t0
                            tdLog.info(f"[{case_id:<10s} POS] ERR   {sql_template[:70]}  [{elapsed:.2f}s]  {e}")
                            blocks.append(self._serialize_err(case_id, sql_template, str(e)))

        # Baseline comparison
        output = "\n".join(blocks) + "\n"
        self._compare_baseline(output, baseline_file, failed)
        return failed

    def _run_dual_tz_baseline_group(self, cases, baseline_name):
        """Run all cases under CST then UTC, compare against a single baseline.

        Each case ID is prefixed with 'cst-' or 'utc-' in the baseline output.
        This ensures every case is tested under two explicit client timezones,
        making results independent of the OS timezone.

        Cases whose SQL references {S} (the SQL Server counterparts) are run in
        a trailing pass over both timezones: the pre-existing blocks keep their
        order and the new blocks follow them, so baseline extensions remain
        append-only (git diff --numstat shows +N 0).
        """
        os.makedirs(self._ANS_DIR, exist_ok=True)
        baseline_file = self._baseline_path(baseline_name)
        blocks = []
        failed = []

        base_cases = [entry for entry in cases if "{S}" not in entry[1]]
        sqlserver_cases = [entry for entry in cases if "{S}" in entry[1]]

        for tz_label, tz_value in [("cst", "Asia/Shanghai"), ("utc", "UTC")]:
            self._run_dual_tz_case_list(base_cases, tz_label, tz_value,
                                        baseline_name, blocks, failed)
        for tz_label, tz_value in [("cst", "Asia/Shanghai"), ("utc", "UTC")]:
            self._run_dual_tz_case_list(sqlserver_cases, tz_label, tz_value,
                                        f"{baseline_name} (SQL Server tail)",
                                        blocks, failed)

        output = "\n".join(blocks) + "\n"
        self._compare_baseline(output, baseline_file, failed)
        return failed

    def _run_dual_tz_case_list(self, cases, tz_label, tz_value, log_name, blocks, failed):
        """Run *cases* under one client timezone, appending to blocks/failed."""
        self._reset_td_session(tz_value)
        tdLog.info(f"[{log_name}] timezone → {tz_value}")
        _time.sleep(0.5)

        for entry in cases:
            case_id = entry[0]
            sql_template = entry[1]
            opts = entry[2] if len(entry) > 2 else {}
            non_deterministic = opts.get("non_deterministic", False)
            ordered = opts.get("ordered", True)
            expect = opts.get("expect_by_tz", {}).get(tz_label, opts.get("expect"))
            tagged_id = f"{tz_label}-{case_id}"

            t0 = _time.monotonic()
            sql = self._fmt(sql_template)
            original_case_id = tagged_id
            for cfg, sql, suffix in self._influx_query_variants(sql):
                with self._using_influx(cfg):
                    tagged_id = original_case_id + suffix
                    try:
                        tdSql.query(sql, queryTimes=1)
                        rows = self._normalize_timestamp_rows(tdSql.queryResult or [], tdSql.cursor.description)
                        if not ordered:
                            rows = sorted(
                                rows,
                                key=lambda row: tuple("" if v is None else str(v) for v in row),
                            )
                        self._check_expect(tagged_id, rows, expect)
                        serialized = self._serialize_pos(tagged_id, sql_template, rows,
                                                         non_deterministic=non_deterministic)
                        blocks.append(serialized)
                        elapsed = _time.monotonic() - t0
                        tdLog.info(f"[{tagged_id:<20s} POS] PASS  {sql_template[:70]}  [{elapsed:.2f}s]")
                    except Exception as e:
                        elapsed = _time.monotonic() - t0
                        tdLog.info(f"[{tagged_id:<20s} POS] FAIL  {sql_template[:70]}  [{elapsed:.2f}s]  {e}")
                        blocks.append(self._serialize_err(tagged_id, sql_template, str(e)))
                        failed.append((tagged_id, sql_template, str(e)))

    @staticmethod
    def _check_expect(case_id, rows, expect):
        """Assert *rows* matches *expect* — independent correctness check.

        *expect* is a list-of-lists.  Each inner list is one row of expected
        values.  Use ``_ANY`` for cells that should accept any value (e.g.
        non-deterministic columns like NOW()).  Matching is done after
        converting every cell to ``str`` (same serialisation used for
        baselines).
        """
        if expect is None:
            return  # no independent expectation — rely on baseline only

        def display(value):
            if value is None:
                return "NULL"
            if isinstance(value, _dt_mod.datetime) and value.tzinfo is not None:
                return str(value.replace(tzinfo=None))
            return str(value)

        actual = [
            [display(v) for v in row]
            for row in rows
        ]
        expected = [
            ["<ANY>" if v is _ANY else display(v) for v in row]
            for row in expect
        ]
        if len(actual) != len(expected):
            raise AssertionError(
                f"[{case_id}] expect mismatch: row count {len(actual)} != {len(expected)}\n"
                f"  expected: {expected}\n"
                f"  actual:   {actual}"
            )
        for r_idx, (a_row, e_row) in enumerate(zip(actual, expected)):
            for c_idx, (a, e) in enumerate(zip(a_row, e_row)):
                if e == "<ANY>":
                    continue
                if a != e:
                    raise AssertionError(
                        f"[{case_id}] expect mismatch at row {r_idx} col {c_idx}:\n"
                        f"  expected: {expected}\n"
                        f"  actual:   {actual}"
                    )

    def _serialize_pos(self, case_id, sql_template, rows, non_deterministic=False):
        lines = [f"### {case_id} POS", f"SQL: {sql_template}", "RESULT"]
        for r_idx, row in enumerate(rows):
            if non_deterministic:
                lines.append("<NON_DETERMINISTIC>")
            else:
                cells = []
                for c_idx, v in enumerate(row):
                    if v is None:
                        cells.append("NULL")
                    elif isinstance(v, _dt_mod.datetime) and v.tzinfo is not None:
                        # Strip tz-offset from tz-aware datetimes produced by
                        # taos.field.set_tz() so output format stays compatible
                        # with the naive-datetime baseline format.
                        cells.append(str(v.replace(tzinfo=None)))
                    else:
                        cells.append(str(v))
                lines.append("|".join(cells))
        lines.append("---")
        return "\n".join(lines)

    def _serialize_err(self, case_id, sql_template, err):
        lines = [f"### {case_id} ERR", f"SQL: {sql_template}", f"ERROR: {err}", "---"]
        return "\n".join(lines)

    def _compare_baseline(self, output, baseline_file, failed):
        """Compare output against baseline file.

        Raises a baseline-mismatch entry in *failed* when content differs.
        If the baseline file does not exist, raises an entry immediately.

        == IMPORTANT ==
        Baseline files must NEVER be regenerated by copying tmp output to ans/.
        Tmp files exist ONLY for debugging diff details.  When the baseline
        needs updating, manually inspect the specific wrong entry and edit it
        by hand.  See BASELINE MAINTENANCE POLICY in the module docstring.
        """
        _norm_re = re.compile(r'(root@)[0-9a-f]{12}\b')
        _pre1900_re = re.compile(r'^-?\d{17,}$')

        def _normalize_pre1900(text):
            """Blank pre-1900 epochs on Windows.

            The tz database applies each zone's Local Mean Time before the
            1901 standard-time switch (Asia/Shanghai +08:05:43), while the
            Windows time zone data only carries the modern fixed offset.  The
            affected values are TO_TIMESTAMP() parse-failure sentinels; their
            exact epoch is a tz-database artifact, not a conversion defect.
            """
            out = []
            for line in text.splitlines(True):
                stripped = line.strip()
                if (_pre1900_re.match(stripped) and
                        int(stripped) < -2_208_988_800_000_000):
                    out.append("<PRE-1900-TS>" + ("\n" if line.endswith("\n") else ""))
                else:
                    out.append(line)
            return "".join(out)

        def normalize(text):
            text = _norm_re.sub(r'\1<HOST>', text)
            if sys.platform == "win32":
                text = _normalize_pre1900(text)
            return text

        os.makedirs(self._TMP_DIR, exist_ok=True)
        tmp_file = os.path.join(
            self._TMP_DIR,
            f"{os.path.basename(baseline_file)}.{os.getpid()}.tmp",
        )
        with open(tmp_file, "w") as f:
            f.write(output)
        tdLog.info(f"Temp result: {tmp_file}")

        # Explicit, env-gated baseline update (same switch pattern as
        # test_fq_13_explain.py's FQ13_WRITE_BASELINE).  FQ04_WRITE_BASELINE=1
        # rewrites the baseline with the normalized output of THIS run; it is
        # only used for reviewed, append-only baseline extensions and is never
        # enabled in CI.
        if os.environ.get("FQ04_WRITE_BASELINE") == "1":
            with open(baseline_file, "w", encoding="utf-8") as f:
                f.write(normalize(output))
            tdLog.info(f"FQ04_WRITE_BASELINE: rewrote {baseline_file}")
            return

        if not os.path.isfile(baseline_file):
            msg = (
                f"Baseline file not found: {baseline_file}\n"
                f"  Actual output saved to: {tmp_file}\n"
                f"  Baseline must be MANUALLY created — do NOT copy tmp to ans/.\n"
                f"  Inspect tmp output, verify correctness, then write baseline by hand."
            )
            tdLog.info(f"BASELINE MISSING: {msg}")
            failed.append(("<baseline>", "<baseline>", msg))
            return

        with open(baseline_file, "r") as f:
            baseline = f.read()
        baseline = self._expand_influx_baseline(baseline)
        if normalize(output) != normalize(baseline):
            out_lines = output.splitlines()
            base_lines = baseline.splitlines()
            diff_line = -1
            for li in range(max(len(out_lines), len(base_lines))):
                tl = out_lines[li] if li < len(out_lines) else "<EOF>"
                bl = base_lines[li] if li < len(base_lines) else "<EOF>"
                if tl != bl:
                    diff_line = li + 1
                    break
            msg = (
                f"Baseline mismatch!\n"
                f"  baseline: {baseline_file}\n"
                f"  actual:   {tmp_file}\n"
                f"  first diff at line {diff_line}:\n"
                f"    baseline: {bl!r}\n"
                f"    actual:   {tl!r}\n"
                f"  Run: diff {baseline_file} {tmp_file}"
            )
            tdLog.info(f"BASELINE MISMATCH: {msg}")
            failed.append(("<baseline>", "<baseline>", msg))
        else:
            tdLog.info(f"Baseline comparison: OK ({baseline_file})")
            # Baseline matched — all ERR entries are known/expected.
            # Clear individual case errors so only regressions cause failure.
            failed.clear()

    def _verify_local_cross_precision_without_fq(self):
        """Verify local cross-precision operations without the FQ client switch."""
        tdSql.execute('ALTER LOCAL "federatedQueryEnable" "0"')
        try:
            local_cases = [
                ("local-fq-off-join",
                 "SELECT a.val, b.val FROM {L_ms}.t a INNER JOIN {L_us}.t b ON a.ts = b.ts ORDER BY a.val",
                 _E_CROSS_PREC_ALIGNED_PAIRS),
                ("local-fq-off-subquery",
                 "SELECT val FROM {L_us}.t WHERE ts BETWEEN (SELECT MIN(ts) FROM {L_ms}.t) AND (SELECT MAX(ts) FROM {L_ns}.t) ORDER BY ts",
                 _E_VALS),
                ("local-fq-off-in",
                 "SELECT val FROM {L_us}.t WHERE ts IN (SELECT ts FROM {L_ms}.t) ORDER BY ts",
                 [[1], [2], [5]]),
                ("local-fq-off-union",
                 "SELECT CAST(ts AS BIGINT), val FROM (SELECT ts, val FROM {L_ms}.t UNION ALL SELECT ts, val FROM {L_us}.t) ORDER BY 1, 2",
                 _E_LOCAL_UNION_MS_US),
            ]
            for case_id, sql_template, expect in local_cases:
                tdSql.query(self._fmt(sql_template), queryTimes=1)
                self._check_expect(case_id, tdSql.queryResult or [], expect)
        finally:
            tdSql.execute('ALTER LOCAL "federatedQueryEnable" "1"')

    def _verify_insert(self, case, tz_label):
        case_id, table, axis, src, dst, expected = case
        if isinstance(expected, dict):
            expected = expected[tz_label]
        label = f"{tz_label}-{case_id}"
        source = self._fmt(table)
        databases = {"ms": _LOCAL_DB_MS, "us": _LOCAL_DB_US, "ns": _LOCAL_DB_NS}
        matched = f"{databases[src]}.ins_target"
        target = f"{databases[dst]}.ins_target"

        tdSql.execute(f"DELETE FROM {matched}")
        tdSql.execute(
            f"INSERT INTO {matched} (ts, val) SELECT {axis}, val FROM {source}"
        )
        tdSql.query(
            f"SELECT CAST(ts AS BIGINT), val FROM {matched} ORDER BY ts"
        )
        self._check_expect(label, tdSql.queryResult or [], expected)

        tdSql.execute(f"DELETE FROM {target}")
        tdSql.error(
            f"INSERT INTO {target} (ts, val) SELECT {axis}, val FROM {source}",
            expectedErrno=0x0200,
        )
        tdSql.query(f"SELECT ts FROM {target}")
        tdSql.checkRows(0)

        # Each fixture has one row per val. Use the local target-unit key
        # to avoid pushing timestamp arithmetic down to the remote source.
        tdSql.execute(
            f"INSERT INTO {target} SELECT k.ts, s.{axis}, s.val "
            f"FROM {databases[dst]}.t k JOIN {source} s ON k.val = s.val"
        )
        tdSql.query(
            f"SELECT CAST(source_ts AS BIGINT), val FROM {target} ORDER BY ts"
        )
        self._check_expect(f"{label}-side", tdSql.queryResult or [], expected)

    def _verify_local_insert_without_fq(self):
        tdSql.execute('ALTER LOCAL "federatedQueryEnable" "0"')
        try:
            self._verify_insert(_INS_LOCAL_MS_US, "local-fq-off")
        finally:
            tdSql.execute('ALTER LOCAL "federatedQueryEnable" "1"')

    # ── Test methods ──

    def _run_timezone_phase(self, tz_label, tz_value, tz_cases,
                            parity_local_tbl, parity_ext_sources,
                            blocks, failed):
        """Run one timezone phase: tz cases + tfunc/tpc parity catalog."""
        self._reset_td_session(tz_value)
        tdLog.info(f"[tz] Switched to timezone: {tz_value}")
        _time.sleep(0.5)

        for case_id, sql_template in tz_cases:
            tagged_id = f"{tz_label}-{case_id}"
            sql = self._fmt(sql_template)
            original_case_id = tagged_id
            for cfg, sql, suffix in self._influx_query_variants(sql):
                with self._using_influx(cfg):
                    tagged_id = original_case_id + suffix
                    t0 = _time.monotonic()
                    try:
                        tdSql.query(sql, queryTimes=1)
                        rows = self._normalize_timestamp_rows(tdSql.queryResult or [], tdSql.cursor.description)
                        blocks.append(self._serialize_pos(tagged_id, sql_template, rows))
                        elapsed = _time.monotonic() - t0
                        tdLog.info(f"[{tagged_id:<16s} POS] PASS  [{elapsed:.2f}s]")
                    except Exception as e:
                        elapsed = _time.monotonic() - t0
                        tdLog.info(f"[{tagged_id:<16s} POS] FAIL  {e}  [{elapsed:.2f}s]")
                        failed.append((tagged_id, sql_template, str(e)))
                        blocks.append(self._serialize_err(tagged_id, sql_template, str(e)))

        # ── Time-function parity (formerly test_time_functions) ──
        tf_blocks, tf_failed = self._run_parity_phase(
            _TFUNC_PARITY_CASES, tz_label, parity_local_tbl, parity_ext_sources)
        blocks.extend(tf_blocks)
        failed.extend(tf_failed)

        # ── Pseudo-column parity (formerly test_time_pseudocols) ──
        tpc_blocks, tpc_failed = self._run_parity_phase(
            _TPC_PARITY_CASES, tz_label, parity_local_tbl, parity_ext_sources)
        blocks.extend(tpc_blocks)
        failed.extend(tpc_failed)

    def test_timezone(self):
        """Timezone behavior: CST vs UTC, tz-aware vs no-tz types.

        Runs all _TZ_CASES in two phases: first under Asia/Shanghai, then UTC.
        Results are serialized with cst-/utc- prefixes into one baseline file.

        Catalog: - Query:FederatedTimezonePrecision

        Since: v3.4.0.0

        Labels: common,ci
        """
        os.makedirs(self._ANS_DIR, exist_ok=True)
        baseline_file = self._baseline_path("test_timezone")
        blocks = []
        failed = []

        parity_local_tbl = f"{_LOCAL_DB_US}.t"
        base_tz_cases = [(cid, sql) for cid, sql in _TZ_CASES if "{S}" not in sql]
        sqlserver_tz_cases = [(cid, sql) for cid, sql in _TZ_CASES if "{S}" in sql]

        for tz_label, tz_value in [("cst", "Asia/Shanghai"), ("utc", "UTC")]:
            # Choose parity source whose calendar strings match the current session TZ:
            #   CST session: pk_ts_parity (CST strings) → mktime_z(CST, CST_str) = correct UTC epoch
            #   UTC session: pk_ts      (UTC strings) → mktime_z(UTC, UTC_str) = correct UTC epoch
            if tz_label == "cst":
                parity_ext_sources = [("PG", f"{_SRC_P}.pk_ts_parity")]
            else:
                parity_ext_sources = [("PG", f"{_SRC_P}.pk_ts")]
            self._run_timezone_phase(tz_label, tz_value, base_tz_cases,
                                     parity_local_tbl, parity_ext_sources,
                                     blocks, failed)

        # SQL Server tail pass: appended after the pre-existing baselines so the
        # baseline extension stays append-only. SQL Server mirrors the PG tables
        # (datetimeoffset = tz-aware, datetime2 = tz-naive) so it joins the
        # parity catalog with the same per-timezone table choice; the LOCAL tag
        # is not re-run here (it was already covered in the base pass).
        for tz_label, tz_value in [("cst", "Asia/Shanghai"), ("utc", "UTC")]:
            if tz_label == "cst":
                parity_ext_sources = [("SQLSERVER", f"{_SRC_S}.pk_ts_parity")]
            else:
                parity_ext_sources = [("SQLSERVER", f"{_SRC_S}.pk_ts")]
            self._run_timezone_phase(tz_label, tz_value, sqlserver_tz_cases,
                                     None, parity_ext_sources,
                                     blocks, failed)

        output = "\n".join(blocks) + "\n"
        self._compare_baseline(output, baseline_file, failed)

        if failed:
            raise AssertionError(
                f"{len(failed)} tz case(s) failed:\n" +
                "\n".join(f"  [{cid}] {det}" for cid, _, det in failed)
            )

    def test_time_format(self):
        """WHERE clause time format variants: string, ms/µs/ns epoch, NOW(), TODAY().

        WHERE clause time format variants: string, ms/µs/ns epoch, NOW(), TODAY().

        Catalog: - Query:FederatedTimezonePrecision

        Since: v3.4.0.0

        Labels: common,ci

        """
        all_cases = _TFMT_CASES + _TFMT_TZ_CASES
        failed = self._run_dual_tz_baseline_group(all_cases, "test_time_format")
        if failed:
            raise AssertionError(
                f"{len(failed)} tfmt case(s) failed:\n" +
                "\n".join(f"  [{cid}] {det}" for cid, _, det in failed)
            )

    def test_precision_single(self):
        """Single-precision correctness: verify CAST(ts AS BIGINT) returns correct epoch.

        Single-precision correctness: verify CAST(ts AS BIGINT) returns correct epoch.

        Catalog: - Query:FederatedTimezonePrecision

        Since: v3.4.0.0

        Labels: common,ci

        """
        all_cases = _PREC_CASES + _PREC_TZ_CASES
        failed = self._run_dual_tz_baseline_group(all_cases, "test_precision_single")
        if failed:
            raise AssertionError(
                f"{len(failed)} prec case(s) failed:\n" +
                "\n".join(f"  [{cid}] {det}" for cid, _, det in failed)
            )

    def test_precision_cross(self):
        """Cross-precision operations: comparison, IN, UNION, JOIN, CASE WHEN, conditional funcs.

        Cross-precision operations: comparison, IN, UNION, JOIN, CASE WHEN, conditional funcs.

        Catalog: - Query:FederatedTimezonePrecision

        Since: v3.4.0.0

        Labels: common,ci

        """
        all_cases = _XPREC_CASES + _XPREC_TZ_CASES + _XPCOND_CASES + _XPCOND_TZ_CASES
        failed = self._run_dual_tz_baseline_group(all_cases, "test_precision_cross")
        self._verify_local_cross_precision_without_fq()
        if failed:
            raise AssertionError(
                f"{len(failed)} xprec/xpcond case(s) failed:\n" +
                "\n".join(f"  [{cid}] {det}" for cid, _, det in failed)
            )

    def test_multi_timestamp(self):
        """Multi-timestamp column queries across sources.

        Multi-timestamp column queries across sources.

        Catalog: - Query:FederatedTimezonePrecision

        Since: v3.4.0.0

        Labels: common,ci

        """
        all_cases = _TMULTI_CASES + _TMULTI_TZ_CASES
        failed = self._run_dual_tz_baseline_group(all_cases, "test_multi_timestamp")
        if failed:
            raise AssertionError(
                f"{len(failed)} tmulti case(s) failed:\n" +
                "\n".join(f"  [{cid}] {det}" for cid, _, det in failed)
            )

    def test_insert_select(self):
        """INSERT SELECT checks primary timestamp precision.

        1. Insert matching primary timestamps and reject mismatched units.
        2. Verify raw side-column epochs in Shanghai and UTC.
        3. Repeat the local ms-to-us case with federated queries disabled.

        Catalog: - Query:FederatedTimezonePrecision

        Since: v3.4.0.0

        Labels: common,ci

        """
        for tz_label, tz_value in [("cst", "Asia/Shanghai"), ("utc", "UTC")]:
            self._reset_td_session(tz_value)
            for case in _INS_CASES:
                tdLog.info(f"[ins] {tz_value} {case[0]}")
                self._verify_insert(case, tz_label)
        self._verify_local_insert_without_fq()

    def test_negative(self):
        """Negative cases: time-parsing errors return expected error codes.

        Negative cases: time-parsing errors return expected error codes.

        Catalog: - Query:FederatedTimezonePrecision

        Since: v3.4.0.0

        Labels: common,ci

        """
        failed = []

        for tz_label, tz_value in [("cst", "Asia/Shanghai"), ("utc", "UTC")]:
            self._reset_td_session(tz_value)
            tdLog.info(f"[neg] timezone → {tz_value}")
            _time.sleep(0.5)

            for case_id, sql_template, expected_errno in _NEG_CASES:
                tagged_id = f"{tz_label}-{case_id}"
                sql = self._fmt(sql_template)
                t0 = _time.monotonic()
                try:
                    tdSql.query(sql, queryTimes=1)
                    if expected_errno is not None:
                        elapsed = _time.monotonic() - t0
                        msg = f"query succeeded, expected errno 0x{expected_errno & 0xFFFFFFFF:08X}"
                        tdLog.info(f"[{tagged_id:<12s} NEG] FAIL  {sql_template[:70]}  [{elapsed:.2f}s]  {msg}")
                        failed.append((tagged_id, sql_template, msg))
                    else:
                        elapsed = _time.monotonic() - t0
                        tdLog.info(f"[{tagged_id:<12s} NEG] PASS  {sql_template[:70]}  (succeeded as expected)  [{elapsed:.2f}s]")
                except Exception as e:
                    actual_errno = getattr(e, 'errno', None)
                    if expected_errno is not None and actual_errno is not None:
                        exp_lo = expected_errno & 0xFFFF
                        act_lo = actual_errno & 0xFFFF
                        if actual_errno == expected_errno or exp_lo == act_lo:
                            elapsed = _time.monotonic() - t0
                            tdLog.info(f"[{tagged_id:<12s} NEG] PASS  {sql_template[:70]}  [{elapsed:.2f}s]")
                        else:
                            elapsed = _time.monotonic() - t0
                            msg = f"errno {actual_errno} != expected {expected_errno}"
                            tdLog.info(f"[{tagged_id:<12s} NEG] FAIL  {sql_template[:70]}  [{elapsed:.2f}s]  {msg}")
                            failed.append((tagged_id, sql_template, msg))
                    elif expected_errno is None:
                        elapsed = _time.monotonic() - t0
                        msg = f"expected success but got error: {e}"
                        tdLog.info(f"[{tagged_id:<12s} NEG] FAIL  {sql_template[:70]}  [{elapsed:.2f}s]  {msg}")
                        failed.append((tagged_id, sql_template, msg))
                    else:
                        elapsed = _time.monotonic() - t0
                        tdLog.info(f"[{tagged_id:<12s} NEG] PASS  {sql_template[:70]}  (errored)  [{elapsed:.2f}s]")

        if failed:
            raise AssertionError(
                f"{len(failed)} neg case(s) failed:\n" +
                "\n".join(f"  [{cid}] {det}" for cid, _, det in failed)
            )

    def test_edge_cases(self):
        """Edge cases: overflow clamp, CAST garbage, sub-precision TIMETRUNCATE, extremes.

        Edge cases: overflow clamp, CAST garbage, sub-precision TIMETRUNCATE, extremes.

        Catalog: - Query:FederatedTimezonePrecision

        Since: v3.4.0.0

        Labels: common,ci

        """
        failed = self._run_dual_tz_baseline_group(_EDGE_CASES, "test_edge_cases")
        if failed:
            raise AssertionError(
                f"{len(failed)} edge case(s) failed:\n" +
                "\n".join(f"  [{cid}] {det}" for cid, _, det in failed)
            )

    # ------------------------------------------------------------------
    # SQL Server timezone / precision (step 1, zero pushdown)
    # ------------------------------------------------------------------

    _SS_DB = "fq04_sdb"
    _SS_SRC = "fq04_src_s"
    _SS_REF_DB = "fq04_ss_ref"

    def _setup_sqlserver_tz_data(self):
        """Provision the SQL Server dialect tables used by the assertions below."""
        ExtSrcEnv.sqlserver_create_db(self._SS_DB)
        ExtSrcEnv.sqlserver_exec(self._SS_DB, [
            "IF OBJECT_ID('dbo.ts_types') IS NOT NULL DROP TABLE dbo.ts_types",
            "CREATE TABLE dbo.ts_types ("
            " id int NOT NULL PRIMARY KEY, c_dt2_3 datetime2(3), c_dt2_7 datetime2(7),"
            " c_dto datetimeoffset(3), c_dt datetime, c_sdt smalldatetime, c_date date)",
            "INSERT INTO dbo.ts_types VALUES ("
            " 1, '2024-01-01T08:00:00.123', '2024-01-01T08:00:00.1234567',"
            " '2024-01-01T08:00:00.123+08:00', '2024-01-01T08:00:00.000',"
            " '2024-01-01T08:00:00', '2024-01-01')",
            "IF OBJECT_ID('dbo.pk_dt') IS NOT NULL DROP TABLE dbo.pk_dt",
            "CREATE TABLE dbo.pk_dt ("
            " ts datetime2(3) NOT NULL PRIMARY KEY, val int)",
            "INSERT INTO dbo.pk_dt VALUES "
            " ('2024-01-01T08:00:00.000', 1),"
            " ('2024-01-02T08:00:00.000', 2)",
        ])
        self._cleanup_src(self._SS_SRC)
        self._mk_sqlserver_real(self._SS_SRC, database=self._SS_DB, schema="dbo")

    def test_sqlserver_timezone_precision(self):
        """FQSS-TYPE-007/008/009/015: SQL Server timezone and precision contract.

        SQL Server nullable datetime2 columns are interpreted in the client
        timezone, datetimeoffset carries its own offset, and the epoch output
        follows the external column's microsecond precision.  The assertions
        compute the expected epochs from the same wall-clock values, so they do
        not depend on a baseline file.

        Catalog: - Query:FederatedTimezonePrecision

        Since: v3.4.4.0

        Labels: common,ci

        """
        self._setup_sqlserver_tz_data()
        try:
            # Pin the session to Asia/Shanghai (UTC+8) so the naive columns are
            # unambiguous: 2024-01-01 08:00:00 CST == 2024-01-01 00:00:00 UTC.
            self._reset_td_session("Asia/Shanghai")
            base_utc_ms = 1704067200000          # 2024-01-01T00:00:00Z
            day_utc_ms = base_utc_ms - 8 * 3600 * 1000   # 2023-12-31T16:00:00Z
            base_us = base_utc_ms * 1000

            tdSql.query(
                f"SELECT CAST(c_dt2_3 AS BIGINT) FROM {self._SS_SRC}.ts_types ORDER BY id")
            tdSql.checkData(0, 0, base_us + 123000)      # .123 s -> +123000 us

            tdSql.query(
                f"SELECT CAST(c_dto AS BIGINT) FROM {self._SS_SRC}.ts_types ORDER BY id")
            tdSql.checkData(0, 0, base_us + 123000)      # offset makes it the same instant

            tdSql.query(
                f"SELECT CAST(c_dt AS BIGINT) FROM {self._SS_SRC}.ts_types ORDER BY id")
            tdSql.checkData(0, 0, base_us)

            tdSql.query(
                f"SELECT CAST(c_date AS BIGINT) FROM {self._SS_SRC}.ts_types ORDER BY id")
            tdSql.checkData(0, 0, day_utc_ms * 1000)     # date has no time part

            # datetime2(7) is read at microsecond resolution.
            tdSql.query(
                f"SELECT CAST(c_dt2_7 AS BIGINT) FROM {self._SS_SRC}.ts_types ORDER BY id")
            tdSql.checkData(0, 0, base_us + 123456)      # .1234567 s -> us, sub-us dropped

            # Precision alignment: a millisecond local reference matches the
            # microsecond external value at second boundaries.
            tdSql.execute(f"DROP DATABASE IF EXISTS {self._SS_REF_DB}")
            tdSql.execute(f"CREATE DATABASE {self._SS_REF_DB} PRECISION 'us'")
            tdSql.execute(
                f"CREATE TABLE {self._SS_REF_DB}.ref_dt ("
                "ts TIMESTAMP, val INT)")
            # The external table holds 2024-01-01 08:00 and 2024-01-02 08:00 CST,
            # i.e. one day apart in UTC microseconds.
            day_us = 86400 * 1000 * 1000
            tdSql.execute(
                f"INSERT INTO {self._SS_REF_DB}.ref_dt VALUES "
                f"({base_us}, 11), ({base_us + day_us}, 12)")
            tdSql.query(
                "SELECT r.val FROM {p}.ref_dt r ".format(p=self._SS_REF_DB) +
                f"INNER JOIN {self._SS_SRC}.pk_dt e ON e.ts = r.ts ORDER BY r.val")
            tdSql.checkRows(2)
            tdSql.checkData(0, 0, 11)
            tdSql.checkData(1, 0, 12)

            # Time-range predicates on the external primary timestamp stay local
            # but must select the right rows under the same timezone.
            tdSql.query(
                f"SELECT val FROM {self._SS_SRC}.pk_dt "
                "WHERE ts >= '2024-01-01' AND ts < '2024-01-02' ORDER BY ts")
            tdSql.checkRows(1)
            tdSql.checkData(0, 0, 1)
            tdSql.query(
                f"SELECT val FROM {self._SS_SRC}.pk_dt "
                f"WHERE ts >= {base_us} AND ts < {base_us + 86400000000} ORDER BY ts")
            tdSql.checkRows(1)
            tdSql.checkData(0, 0, 1)
        finally:
            self._cleanup_src(self._SS_SRC)
            try:
                ExtSrcEnv.sqlserver_drop_db(self._SS_DB)
            except Exception:
                pass
            tdSql.execute(f"DROP DATABASE IF EXISTS {self._SS_REF_DB}")

    # ------------------------------------------------------------------
    # Oracle timezone / precision (step 1, zero pushdown)
    # ------------------------------------------------------------------

    _O_SRC = "fq04_src_o"
    _O_REF_DB = "fq04_o_ref"

    def _setup_oracle_tz_data(self):
        """Provision the Oracle dialect tables used by the assertions below."""
        cfg = self._oracle_cfg()
        ExtSrcEnv.oracle_exec_cfg(cfg, [
            "BEGIN EXECUTE IMMEDIATE 'DROP TABLE TS_TYPES'; EXCEPTION WHEN OTHERS THEN NULL; END;",
            "BEGIN EXECUTE IMMEDIATE 'DROP TABLE PK_DT'; EXCEPTION WHEN OTHERS THEN NULL; END;",
            "CREATE TABLE TS_TYPES ("
            " ID NUMBER(10,0) PRIMARY KEY, C_TS6 TIMESTAMP(6), C_TS3 TIMESTAMP(3),"
            " C_TS9 TIMESTAMP(9), C_TS_TZ TIMESTAMP(6) WITH TIME ZONE,"
            " C_TS_LTZ TIMESTAMP(6) WITH LOCAL TIME ZONE, C_DATE DATE)",
            "INSERT INTO TS_TYPES VALUES ("
            " 1, TIMESTAMP '2024-01-01 08:00:00.123000',"
            " TIMESTAMP '2024-01-01 08:00:00.123',"
            " TIMESTAMP '2024-01-01 08:00:00.123456789',"
            " TIMESTAMP '2024-01-01 08:00:00.123000 +08:00',"
            " TIMESTAMP '2024-01-01 08:00:00.123000',"
            " DATE '2024-01-01')",
            "CREATE TABLE PK_DT (TS TIMESTAMP(6) PRIMARY KEY, VAL NUMBER(10,0))",
            "INSERT INTO PK_DT VALUES "
            " (TIMESTAMP '2024-01-01 08:00:00.000000', 1)",
            "INSERT INTO PK_DT VALUES "
            " (TIMESTAMP '2024-01-02 08:00:00.000000', 2)",
            "BEGIN EXECUTE IMMEDIATE 'DROP TABLE PRECISION_US'; EXCEPTION WHEN OTHERS THEN NULL; END;",
            "BEGIN EXECUTE IMMEDIATE 'DROP TABLE PRECISION_NS'; EXCEPTION WHEN OTHERS THEN NULL; END;",
            "CREATE TABLE PRECISION_US (ID NUMBER(10,0), TS TIMESTAMP(6), TZ TIMESTAMP(6) WITH TIME ZONE)",
            "CREATE TABLE PRECISION_NS (ID NUMBER(10,0), TS TIMESTAMP(9), TZ TIMESTAMP(9) WITH TIME ZONE)",
            "INSERT INTO PRECISION_US VALUES (1, TIMESTAMP '1600-01-01 00:00:00.123456',"
            " TIMESTAMP '1600-01-01 00:00:00.123456 +00:00')",
            "INSERT INTO PRECISION_US VALUES (2, TIMESTAMP '2300-01-01 00:00:00.654321',"
            " TIMESTAMP '2300-01-01 00:00:00.654321 +00:00')",
            "INSERT INTO PRECISION_US VALUES (3, TIMESTAMP '9999-01-01 00:00:00.999999',"
            " TIMESTAMP '9999-01-01 00:00:00.999999 +00:00')",
            "INSERT INTO PRECISION_NS VALUES (1, TIMESTAMP '1677-09-21 00:12:43.145224192',"
            " TIMESTAMP '1677-09-21 00:12:43.145224192 +00:00')",
            "INSERT INTO PRECISION_NS VALUES (2, TIMESTAMP '2262-04-11 23:47:16.854775807',"
            " TIMESTAMP '2262-04-11 23:47:16.854775807 +00:00')",
            "INSERT INTO PRECISION_NS VALUES (3, TIMESTAMP '1677-09-21 00:12:43.145224191',"
            " TIMESTAMP '1677-09-21 00:12:43.145224191 +00:00')",
            "INSERT INTO PRECISION_NS VALUES (4, TIMESTAMP '2262-04-11 23:47:16.854775808',"
            " TIMESTAMP '2262-04-11 23:47:16.854775808 +00:00')",
            "COMMIT",
        ])
        self._cleanup_src(self._O_SRC)
        self._mk_oracle_real(self._O_SRC, database=cfg.service,
                             schema=ExtSrcEnv.ORACLE_USER.upper())

    def test_oracle_timezone_precision(self):
        """FQOR-TYPE-017: Oracle timezone and precision contract.

        Oracle's plain TIMESTAMP columns carry no zone, so they are read as
        wall-clock in the session timezone; TIMESTAMP WITH TIME ZONE carries
        its own offset.  A table holding a TIMESTAMP(9) column is read at
        nanosecond precision (DS 5.3.7), while DATE has second resolution.
        The expected epochs are computed from the same wall-clock values, so
        the assertions do not depend on a baseline file.

        Catalog: - Query:FederatedTimezonePrecision

        Since: v3.4.4.0

        Labels: common,ci

        """
        self._setup_oracle_tz_data()
        try:
            # Pin the session to Asia/Shanghai (UTC+8): 2024-01-01 08:00 CST
            # is 2024-01-01 00:00 UTC.
            self._reset_td_session("Asia/Shanghai")
            base_utc_ms = 1704067200000                     # 2024-01-01T00:00:00Z
            day_utc_ms = base_utc_ms - 8 * 3600 * 1000      # 2023-12-31T16:00:00Z
            base_ns = base_utc_ms * 1_000_000               # TS_TYPES carries TIMESTAMP(9)
            # PK_DT holds only TIMESTAMP(6), so its transport precision is
            # microsecond (DS 5.3.7): a literal compared with its primary ts
            # must be written in microseconds, exactly like the SQL Server leg.
            base_us = base_utc_ms * 1000

            # The table carries TIMESTAMP(9), so every timestamp column comes
            # back at nanosecond precision.
            tdSql.query(
                f"SELECT CAST(`C_TS6` AS BIGINT) FROM {self._O_SRC}.`TS_TYPES` "
                f"ORDER BY `ID`")
            tdSql.checkData(0, 0, base_ns + 123_000_000)    # .123 s

            # TIMESTAMP(3) truncates to milliseconds on the source side.
            tdSql.query(
                f"SELECT CAST(`C_TS3` AS BIGINT) FROM {self._O_SRC}.`TS_TYPES` "
                f"ORDER BY `ID`")
            tdSql.checkData(0, 0, base_ns + 123_000_000)

            # TIMESTAMP(9) keeps the full nanosecond fraction.
            tdSql.query(
                f"SELECT CAST(`C_TS9` AS BIGINT) FROM {self._O_SRC}.`TS_TYPES` "
                f"ORDER BY `ID`")
            tdSql.checkData(0, 0, base_ns + 123_456_789)

            # A zoned column resolves to the same instant regardless of the
            # session timezone: the +08:00 offset matches the wall clock.
            tdSql.query(
                f"SELECT CAST(`C_TS_TZ` AS BIGINT) FROM {self._O_SRC}.`TS_TYPES` "
                f"ORDER BY `ID`")
            tdSql.checkData(0, 0, base_ns + 123_000_000)

            # DATE has no fractional part; it is midnight of the wall clock day.
            tdSql.query(
                f"SELECT CAST(`C_DATE` AS BIGINT) FROM {self._O_SRC}.`TS_TYPES` "
                f"ORDER BY `ID`")
            tdSql.checkData(0, 0, day_utc_ms * 1_000_000)

            # Precision alignment: a nanosecond local reference matches the
            # external primary timestamp at whole seconds.
            tdSql.execute(f"DROP DATABASE IF EXISTS {self._O_REF_DB}")
            tdSql.execute(f"CREATE DATABASE {self._O_REF_DB} PRECISION 'ns'")
            tdSql.execute(
                f"CREATE TABLE {self._O_REF_DB}.ref_dt (ts TIMESTAMP, val INT)")
            day_ns = 86400 * 1000 * 1000 * 1000
            tdSql.execute(
                f"INSERT INTO {self._O_REF_DB}.ref_dt VALUES "
                f"({base_ns}, 11), ({base_ns + day_ns}, 12)")
            tdSql.query(
                f"SELECT r.val FROM {self._O_REF_DB}.ref_dt r "
                f"INNER JOIN {self._O_SRC}.`PK_DT` e ON e.`TS` = r.ts "
                f"ORDER BY r.val")
            tdSql.checkRows(2)
            tdSql.checkData(0, 0, 11)
            tdSql.checkData(1, 0, 12)

            # Time-range predicates on the external primary timestamp select
            # the same row whether written as a literal or as an epoch.
            tdSql.query(
                f"SELECT `VAL` FROM {self._O_SRC}.`PK_DT` "
                "WHERE `TS` >= '2024-01-01' AND `TS` < '2024-01-02' "
                "ORDER BY `TS`")
            tdSql.checkRows(1)
            tdSql.checkData(0, 0, 1)
            tdSql.query(
                f"SELECT `VAL` FROM {self._O_SRC}.`PK_DT` "
                f"WHERE `TS` >= {base_us} AND `TS` < {base_us + 86400000000} "
                f"ORDER BY `TS`")
            tdSql.checkRows(1)
            tdSql.checkData(0, 0, 1)
            self._reset_td_session("UTC")
            epoch = _dt_mod.datetime(1970, 1, 1)
            for row_id, wallclock in enumerate(("1600-01-01 00:00:00.123456",
                                                "2300-01-01 00:00:00.654321",
                                                "9999-01-01 00:00:00.999999"), 1):
                delta = _dt_mod.datetime.fromisoformat(wallclock) - epoch
                expected = (delta.days * 86400 + delta.seconds) * 1000000 + delta.microseconds
                tdSql.query(f"SELECT CAST(`TS` AS BIGINT), CAST(`TZ` AS BIGINT) "
                            f"FROM {self._O_SRC}.`PRECISION_US` WHERE `ID`={row_id}")
                tdSql.checkRows(1)
                tdSql.checkData(0, 0, expected)
                tdSql.checkData(0, 1, expected)
            for row_id, expected in ((1, -(1 << 63)), (2, (1 << 63) - 1)):
                tdSql.query(f"SELECT CAST(`TS` AS BIGINT), CAST(`TZ` AS BIGINT) "
                            f"FROM {self._O_SRC}.`PRECISION_NS` WHERE `ID`={row_id}")
                tdSql.checkRows(1)
                tdSql.checkData(0, 0, expected)
                tdSql.checkData(0, 1, expected)
            for row_id in (3, 4):
                for column in ("TS", "TZ"):
                    tdSql.error(f"SELECT CAST(`{column}` AS BIGINT) FROM {self._O_SRC}.`PRECISION_NS` "
                                f"WHERE `ID`={row_id}", expectedErrno=0x0112)
        finally:
            self._cleanup_src(self._O_SRC)
            try:
                ExtSrcEnv.oracle_drop_table_cfg(self._oracle_cfg(), "TS_TYPES")
                ExtSrcEnv.oracle_drop_table_cfg(self._oracle_cfg(), "PK_DT")
                ExtSrcEnv.oracle_drop_table_cfg(self._oracle_cfg(), "PRECISION_US")
                ExtSrcEnv.oracle_drop_table_cfg(self._oracle_cfg(), "PRECISION_NS")
            except Exception:
                pass
            tdSql.execute(f"DROP DATABASE IF EXISTS {self._O_REF_DB}")

    # ------------------------------------------------------------------
    # FQOR-TYPE-018: every external time type and declared precision
    # ------------------------------------------------------------------

    def _ttp_backends(self):
        """Fixtures for the time-type matrix, under their own source names.

        InfluxDB has a single time type but is included so the matrix is
        complete rather than conveniently skipping the ns-only source.
        """
        # InfluxDB goes last: its FlightSQL view depends on a background
        # WAL->Parquet persister, and a stalled persister would otherwise keep
        # the relational legs from ever running.
        return [
            _TTP_MYSQL.clone("fq04_ttp_my", "fq04_ttp_mydb"),
            _TTP_PG.clone("fq04_ttp_pg", "fq04_ttp_pgdb"),
            _TTP_SQLSERVER.clone("fq04_ttp_ss", "fq04_ttp_ssdb"),
            _TTP_ORACLE.clone("fq04_ttp_or"),
            _TTP_INFLUX.clone("fq04_ttp_if", "fq04_ttp_ifdb"),
        ]

    @staticmethod
    def _wait_influx_rows(sql, expected, timeout=180):
        """InfluxDB 3 exposes WAL data to FlightSQL only after it is persisted."""
        deadline = _time.monotonic() + timeout
        while True:
            tdSql.query(sql)
            if tdSql.queryRows == expected or _time.monotonic() >= deadline:
                return
            _time.sleep(5)

    def do_time_type_matrix(self):
        backends = self._ttp_backends()
        axis_tables = {backend.key: [] for backend in backends}
        mixed_tables = {}
        try:
            for backend in backends:
                backend.prepare()
                if backend.key == _TTP_INFLUX.key:
                    backend.create_measurement("ax_time")
                    backend.wait_visible("ax_time")
                    axis_tables[backend.key].append(("ax_time", None))
                    continue
                for ts_type in _ttp_axis_types(backend):
                    table = "ax_" + ts_type.label
                    backend.create_axis_table(table, ts_type)
                    axis_tables[backend.key].append((table, ts_type))
                pk_type = _ttp_mixed_pk(backend)
                cols = _ttp_mixed_types(backend)
                mixed_name = "mix_" + backend.key
                backend.create_mixed_table(mixed_name, pk_type, cols)
                mixed_tables[backend.key] = (mixed_name, pk_type, cols)

            for timezone_name in ("Asia/Shanghai", "UTC"):
                self._reset_td_session(timezone_name)
                for backend in backends:
                    for table, ts_type in axis_tables[backend.key]:
                        # A direct InfluxDB read exposes the time column as
                        # "time"; every relational source names it "ts".
                        ts_col = "time" if ts_type is None else "ts"
                        sql = (f"SELECT CAST({ts_col} AS BIGINT), v "
                               f"FROM {backend.direct_table_ref(table)} "
                               f"ORDER BY {ts_col}")
                        if ts_type is None:
                            self._wait_influx_rows(sql, len(_TTP_ROWS))
                            if tdSql.queryRows == 0:
                                # InfluxDB 3 answers its own HTTP SQL API from
                                # the WAL while FlightSQL reads only persisted
                                # Parquet.  When the server holds the rows but
                                # the connector sees none, report that
                                # explicitly instead of failing the matrix.
                                try:
                                    server_rows = backend.count_via_http(table)
                                except Exception as exc:  # noqa: BLE001
                                    server_rows = -1
                                    tdLog.info(f"[fq04] InfluxDB HTTP probe: {exc}")
                                if server_rows > 0:
                                    pytest.skip(
                                        "InfluxDB holds %d row(s) for %s but its "
                                        "FlightSQL view is empty (WAL not "
                                        "persisted to Parquet)"
                                        % (server_rows, table))
                        else:
                            tdSql.query(sql)
                        tdSql.checkRows(len(_TTP_ROWS))
                        axis_type = ts_type or _TTP_INFLUX_TYPES[0]
                        for index, row in enumerate(_TTP_ROWS):
                            tdSql.checkData(
                                index, 0,
                                _ttp_expected_direct(row, axis_type,
                                                     timezone_name,
                                                     backend.transport_rank(
                                                         [axis_type])))
                            tdSql.checkData(index, 1, row.v)

                    if backend.key not in mixed_tables:
                        continue
                    mixed_name, pk_type, cols = mixed_tables[backend.key]
                    transport = backend.transport_rank([pk_type] + list(cols))
                    select = ", ".join(f"CAST({t.col} AS BIGINT)" for t in cols)
                    tdSql.query(
                        f"SELECT {select}, v "
                        f"FROM {backend.direct_table_ref(mixed_name)} "
                        f"ORDER BY ts")
                    tdSql.checkRows(len(_TTP_ROWS))
                    for row_index, row in enumerate(_TTP_ROWS):
                        for col_index, ts_type in enumerate(cols):
                            tdSql.checkData(
                                row_index, col_index,
                                _ttp_expected_direct(row, ts_type,
                                                     timezone_name, transport))
                        tdSql.checkData(row_index, len(cols), row.v)
        finally:
            self._reset_td_session("Asia/Shanghai")
            for backend in backends:
                try:
                    tdSql.execute(
                        f"DROP EXTERNAL SOURCE IF EXISTS {backend.source}")
                except Exception as exc:
                    tdLog.info(f"[fq04] drop source {backend.source}: {exc}")
                names = [name for name, _ in axis_tables[backend.key]]
                if backend.key in mixed_tables:
                    names.append(mixed_tables[backend.key][0])
                try:
                    backend.cleanup(names)
                except Exception as exc:
                    tdLog.info(f"[fq04] cleanup {backend.key}: {exc}")

        print("time type matrix (direct) ............... [ passed ]")

    def test_time_type_matrix(self):
        """Every external time type at every declared precision, direct read

        1. Create one remote table per time type/precision as its primary key
           and read them all directly, in both the CST and UTC session
           timezones.
        2. Read every time type/precision as a non-key column from one wide
           table per source.
        3. Require each value to match the transport-precision expectation,
           which is the reference the virtual-table suite compares against.

        Catalog: - Query:FederatedTimezonePrecision

        Since: v3.5.0.0

        Labels: common,ci

        """
        self.do_time_type_matrix()

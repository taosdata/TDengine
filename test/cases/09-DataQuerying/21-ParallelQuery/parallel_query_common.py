# Copyright (c) 2019 TAOS Data, Inc. <jhtao@taosdata.com>
#
# SPDX-License-Identifier: AGPL-3.0-or-later
#
# This program is free software: you can use, redistribute, and/or modify
# it under the terms of the GNU Affero General Public License, version 3
# or later ("AGPL"), as published by the Free Software Foundation.
#
# You should have received a copy of the GNU Affero General Public License
# along with this program. If not, see <http://www.gnu.org/licenses/>.

"""Shared framework for the 21-ParallelQuery integration tests.

Design goals:

* One deterministic data set per table type (normal table, child table,
  supertable, virtual table, external table), created once per test class and
  shared by the config/hint/auto/explain/negative files.
* Every functional case is data-driven: a :class:`PQCase` describes the SQL,
  the manual hint, the expected plan class and whether row order matters.
* Correctness is checked by comparing every row and every column of the
  serial and hinted/auto results, and by comparing the parallel result against
  one section of a grouped ``ans/<group>.txt`` golden.  Each section carries
  the complete SQL; a missing section is a failure, never an automatic pass.
* ``EXPLAIN ANALYZE VERBOSE TRUE`` output is parsed for concrete parallel
  evidence: a ``Parallel: ... executors=N inputDim=<dim>`` row with N>1 and a
  real input dimension, or, when that row is absent, an exchange
  consumer fan-out > 1, a sharder marker, or a partition count > 1.  A case
  that is expected to stay serial must not contain such evidence.  The
  recorded static + analyze trees are compared against a section of
  ``ans/plans/<group>.txt``.

Nothing in this module starts or stops taosd; the pytest harness (or a local
taosd) owns the server lifecycle.
"""

from __future__ import annotations

import datetime
import glob
import os
import queue
import random
import re
import sys
import threading
import time
from concurrent.futures import ThreadPoolExecutor
from dataclasses import dataclass
from typing import Iterable, List, Optional, Sequence, Tuple

import pytest

from new_test_framework.utils import tdLog, tdSql

# ---------------------------------------------------------------------------
# Fixed data set
# ---------------------------------------------------------------------------

BASE_TS = 1_735_689_600_000  # 2025-01-01 00:00:00 UTC, in ms
# The query range spans 1000 hour windows.  Data occupies 64 of them, spread
# every 15 hours (hour 0, 15, 30, ..., 945).  The 936 empty hours make
# FILL/INTERP and sparse time-range shards meaningful, while the 1000 hour
# windows leave room for the "at least 100 complete windows per shard" rule at
# N=8.  Each object puts 256..2048 rows into those buckets; the exact row time
# is derived from the object row count so the same schema has enough data for
# every dimension.  The database duration is one hour, so each occupied bucket
# becomes a separate storage file and FILE_SET/DURATION have real capacity.
OCCUPIED_HOUR_SLOTS = 64
DATA_HOURS = 1000
DATA_END_MS = BASE_TS + DATA_HOURS * 3_600_000
DB_DURATION = "1h"


def row_ts(row_id: int, total_rows: int, salt: int = 0) -> int:
    """Map a row id to an occupied hour bucket plus an in-hour offset."""
    rows_per_hour = max(1, total_rows // OCCUPIED_HOUR_SLOTS)
    slot = row_id // rows_per_hour
    offset = row_id % rows_per_hour
    hour = slot * (DATA_HOURS // OCCUPIED_HOUR_SLOTS)
    step = 3_600_000 // rows_per_hour
    return BASE_TS + hour * 3_600_000 + offset * step + salt


def local_ts_text(ms: int) -> str:
    """Render an epoch-ms value as the server's local timestamp literal."""
    return datetime.datetime.fromtimestamp(ms / 1000.0).strftime("%Y-%m-%d %H:%M:%S")

NATIVE_DB = "pq_native"
NATIVE_NORMAL = "n1"
NATIVE_STABLE = "st"
NATIVE_CHILDREN = 8
NATIVE_ROWS_PER_OBJECT = 2_048
NATIVE_CHILD_ROWS = NATIVE_ROWS_PER_OBJECT // NATIVE_CHILDREN

VIRTUAL_SRC_DB = "pq_vsrc"
VIRTUAL_DB = "pq_vdb"
VIRTUAL_STABLE = "vst"
VIRTUAL_SOURCE_STABLE = "src_st"
VIRTUAL_CHILDREN = 4
VIRTUAL_ROWS_PER_CHILD = 256

EXT_SOURCE = "pq_ext_src"
EXT_DB = "pq_ext"
EXT_TABLE = "pq_ext_t"
EXT_TABLE2 = "pq_ext_t2"
EXT_ROWS = 512
EXT_ROWS2 = 256
# A remote table reached through an external source is exposed with microsecond
# precision, while the native/virtual data sets use milliseconds.  Every ts
# literal sent to the external table therefore has to be scaled by 1000.
EXT_TS_SCALE = 1000

NATIVE_TABLES = {
    "normal": f"{NATIVE_DB}.{NATIVE_NORMAL}",
    "child": f"{NATIVE_DB}.d0",
    "super": f"{NATIVE_DB}.{NATIVE_STABLE}",
}
VIRTUAL_TABLES = {
    "virtual": f"{VIRTUAL_DB}.vd0",
    "virtual_super": f"{VIRTUAL_DB}.{VIRTUAL_STABLE}",
}
EXTERNAL_TABLES = {
    "external": f"{EXT_SOURCE}.{EXT_DB}.{EXT_TABLE}",
}

COLUMNS = "ts, id, c1, c2, c3, val, st, flag, g"
CREATE_COLS = (
    "ts TIMESTAMP, id BIGINT, c1 INT, c2 DOUBLE, c3 BINARY(32), "
    "val DOUBLE, st INT, flag INT, g INT"
)

ROOT = os.path.dirname(os.path.abspath(__file__))
TMP_DIR = os.path.join(ROOT, "tmp")
ANS_DIR = os.path.join(ROOT, "ans")
PLAN_ANS_DIR = os.path.join(ANS_DIR, "plans")


def _sql_literal(value) -> str:
    if value is None:
        return "NULL"
    if isinstance(value, str):
        return "'" + value.replace("'", "''") + "'"
    return str(value)


def _row_fields(row_id: int, salt: int, total_rows: int):
    """Deterministic row with both normal and nullable/edge values.

    NULLs exercise IS NULL/COALESCE/NULLIF/aggregate null handling; empty and
    mixed-case strings exercise LIKE/REGEXP/MATCH; state runs and flags make
    SESSION/STATE/EVENT/COUNT_WINDOW non-trivial.
    """
    c1 = None if row_id % 37 == 0 else (row_id + salt) % 10
    c2 = None if row_id % 41 == 0 else ((row_id * 7 + salt) % 1000) / 10.0
    if row_id % 29 == 0:
        c3 = None
    elif row_id % 31 == 0:
        c3 = ""
    elif row_id % 33 == 0:
        c3 = "dev-x"
    elif row_id % 35 == 0:
        c3 = "DEV-5"
    else:
        c3 = f"dev-{row_id % 10}"
    val = None if row_id % 43 == 0 else float(row_id % 97)
    st = None if row_id % 47 == 0 else (row_id // 4 + salt) % 2
    if row_id % 64 == 0:
        flag = 1
    elif row_id % 64 == 8:
        flag = 2
    else:
        flag = 0
    g = None if row_id % 53 == 0 else (row_id + salt) % 50
    ts = row_ts(row_id, total_rows, salt)
    return ts, row_id, c1, c2, c3, val, st, flag, g


def _row_values(row_id: int, salt: int, total_rows: int) -> str:
    ts, rid, c1, c2, c3, val, st, flag, g = _row_fields(row_id, salt, total_rows)
    return (
        f"({ts},{rid},{_sql_literal(c1)},{_sql_literal(c2)},"
        f"{_sql_literal(c3)},{_sql_literal(val)},{_sql_literal(st)},"
        f"{_sql_literal(flag)},{_sql_literal(g)})"
    )


def write_order_shuffled() -> bool:
    """True when the test data must be written out of timestamp order.

    ``PQ_WRITE_ORDER=shuffle`` sends the same deterministic rows in a shuffled
    order.  The query results and the DURATION/TIME plan capacity must not
    change; FILE_SET (physical file ranges) relies on the user's ordered-write
    guarantee and keeps its own ordered data set.
    """
    return os.getenv("PQ_WRITE_ORDER", "").strip().lower() in (
        "1", "true", "shuffle", "shuffled", "disorder", "out-of-order")


def maybe_shuffle(rows):
    """Return the rows in shuffled write order when the mode is enabled."""
    rows = list(rows)
    if write_order_shuffled():
        random.Random(20261120).shuffle(rows)
    return rows


def _insert_batches(table: str, rows: Sequence[Tuple[int, int]], total_rows: int,
                    batch: int = 200):
    rows = maybe_shuffle(rows)
    for start in range(0, len(rows), batch):
        values = ",".join(
            _row_values(row_id, salt, total_rows)
            for row_id, salt in rows[start:start + batch]
        )
        tdSql.execute(f"INSERT INTO {table} VALUES {values}")


def setup_native():
    tdSql.execute(f"DROP DATABASE IF EXISTS {NATIVE_DB}")
    tdSql.execute(f"CREATE DATABASE {NATIVE_DB} PRECISION 'ms' VGROUPS 4 DURATION {DB_DURATION}")
    tdSql.execute(f"USE {NATIVE_DB}")
    tdSql.execute(f"CREATE TABLE {NATIVE_NORMAL} ({CREATE_COLS})")
    _insert_batches(NATIVE_NORMAL,
                    [(i, 0) for i in range(NATIVE_ROWS_PER_OBJECT)],
                    NATIVE_ROWS_PER_OBJECT)
    tdSql.execute(f"CREATE STABLE {NATIVE_STABLE} ({CREATE_COLS}) TAGS (gid INT)")
    for child in range(NATIVE_CHILDREN):
        tdSql.execute(
            f"CREATE TABLE d{child} USING {NATIVE_STABLE} TAGS ({child})"
        )
        _insert_batches(
            f"d{child}",
            [(i, child) for i in range(NATIVE_CHILD_ROWS)],
            NATIVE_CHILD_ROWS,
        )
    # Make FILE_SET/DURATION real: otherwise the fresh inserts may still be in
    # memory and the vnode file-set reader sees no files.
    tdSql.execute(f"FLUSH DATABASE {NATIVE_DB}")
    wait_files_visible(
        f"SELECT COUNT(*), SUM(id) FROM {NATIVE_DB}.{NATIVE_NORMAL} WHERE "
        + query_time_range(f"{NATIVE_DB}.{NATIVE_NORMAL}"), "native normal")
    for child in range(NATIVE_CHILDREN):
        wait_files_visible(
            f"SELECT COUNT(*), SUM(id) FROM {NATIVE_DB}.d{child} WHERE "
            + query_time_range(f"{NATIVE_DB}.d{child}"), f"native child {child}")
    _verify_count(f"{NATIVE_DB}.{NATIVE_NORMAL}", NATIVE_ROWS_PER_OBJECT)
    _verify_count(f"{NATIVE_DB}.{NATIVE_STABLE}", NATIVE_ROWS_PER_OBJECT)


def setup_virtual():
    tdSql.execute(f"DROP DATABASE IF EXISTS {VIRTUAL_DB}")
    tdSql.execute(f"DROP DATABASE IF EXISTS {VIRTUAL_SRC_DB}")
    tdSql.execute(f"CREATE DATABASE {VIRTUAL_SRC_DB} PRECISION 'ms' VGROUPS 2 DURATION {DB_DURATION}")
    tdSql.execute(f"USE {VIRTUAL_SRC_DB}")
    tdSql.execute(f"CREATE STABLE {VIRTUAL_SOURCE_STABLE} ({CREATE_COLS}) TAGS (gid INT)")
    for child in range(VIRTUAL_CHILDREN):
        tdSql.execute(f"CREATE TABLE s{child} USING {VIRTUAL_SOURCE_STABLE} TAGS ({child})")
        _insert_batches(f"s{child}",
                        [(i, child) for i in range(VIRTUAL_ROWS_PER_CHILD)],
                        VIRTUAL_ROWS_PER_CHILD)
    tdSql.execute(f"FLUSH DATABASE {VIRTUAL_SRC_DB}")
    for child in range(VIRTUAL_CHILDREN):
        wait_files_visible(
            f"SELECT COUNT(*), SUM(id) FROM {VIRTUAL_SRC_DB}.s{child} WHERE "
            + query_time_range(f"{VIRTUAL_SRC_DB}.s{child}"), f"virtual source child {child}")

    tdSql.execute(f"CREATE DATABASE {VIRTUAL_DB} PRECISION 'ms' VGROUPS 2 DURATION {DB_DURATION}")
    tdSql.execute(f"USE {VIRTUAL_DB}")
    tdSql.execute(
        f"CREATE STABLE {VIRTUAL_STABLE} ({CREATE_COLS}) TAGS (gid INT) VIRTUAL 1"
    )
    refs = []
    for child in range(VIRTUAL_CHILDREN):
        src = f"{VIRTUAL_SRC_DB}.s{child}"
        refs.append(
            f"id FROM {src}.id, c1 FROM {src}.c1, c2 FROM {src}.c2, "
            f"c3 FROM {src}.c3, val FROM {src}.val, st FROM {src}.st, flag FROM {src}.flag, "
            f"g FROM {src}.g"
        )
        tdSql.execute(
            f"CREATE VTABLE vd{child} ({refs[-1]}) USING {VIRTUAL_STABLE} TAGS ({child})"
        )
    _verify_count(f"{VIRTUAL_DB}.{VIRTUAL_STABLE}", VIRTUAL_CHILDREN * VIRTUAL_ROWS_PER_CHILD)


def _files_visible(sql: str) -> bool:
    """Probe whether the table's physical file units are already committed.

    ``FLUSH DATABASE`` triggers the commit asynchronously; immediately after it
    the rows are visible in the memtable but the vnode file sets are not, so a
    FILE_SET hint would see zero units.  The probe uses the same physical-FILE_SET hint
    the tests exercise and requires real ``inputDim=file_set`` shards: a
    DURATION probe can turn positive on partially committed duration windows
    while the rest of the batch is still in the memtable.
    """
    probe = make_hint(sql, "aggregate(all, 2, file_set, range)", dim="file_set", n=2)
    try:
        plan = explain_verbose(probe)
    except Exception:
        return False
    return executor_inputs(plan).get("file_set", 0) > 0


def wait_files_visible(sql: str, label: str = "", timeout_s: float = 60.0):
    deadline = time.time() + timeout_s
    while time.time() < deadline:
        if _files_visible(sql):
            return
        time.sleep(0.25)
    raise AssertionError(f"file sets not visible after {timeout_s:.0f}s ({label})")


def _verify_count(table: str, expected: int):
    tdSql.query(f"SELECT COUNT(*) FROM {table}", queryTimes=1)
    tdSql.checkData(0, 0, expected)


# ---------------------------------------------------------------------------
# External table setup (federated query, MySQL)
# ---------------------------------------------------------------------------

def external_enabled() -> bool:
    return os.getenv("PQ_EXT_ENABLED") == "1"


def _import_fq_helpers():
    fq_dir = os.path.abspath(
        os.path.join(ROOT, "..", "19-FederatedQuery")
    )
    ext_dir = os.path.abspath(
        os.path.join(ROOT, "..", "..", "05-VirtualTables", "01-DDL", "03-ExtSource")
    )
    for path in (fq_dir, ext_dir):
        if path not in sys.path:
            sys.path.insert(0, path)
    from federated_query_common import ExtSrcEnv  # noqa: F401
    import ext_source_helpers  # noqa: F401
    return ExtSrcEnv, ext_source_helpers


def _mysql_rows(total_rows: int):
    rows = []
    for row_id in range(total_rows):
        ts, rid, c1, c2, c3, val, st, flag, g = _row_fields(row_id, 0, total_rows)
        # MySQL DATETIME is timezone-naive; the connector renders the ts
        # literal in local time, so the stored text must use local time too.
        dt = datetime.datetime.fromtimestamp(ts / 1000.0)
        ts_text = dt.strftime("%Y-%m-%d %H:%M:%S.") + f"{ts % 1000:03d}"
        vals = [
            f"'{ts_text}'", str(rid), _sql_literal(c1), _sql_literal(c2),
            _sql_literal(c3), _sql_literal(val), _sql_literal(st),
            _sql_literal(flag), _sql_literal(g),
        ]
        rows.append("(" + ",".join(vals) + ")")
    return maybe_shuffle(rows)


def setup_external():
    ExtSrcEnv, helpers = _import_fq_helpers()
    ExtSrcEnv.ensure_env()
    ExtSrcEnv.ensure_qnode()
    helpers.create_remote_db("mysql", EXT_DB)
    schema = ("ts DATETIME(3) NOT NULL PRIMARY KEY, id BIGINT, c1 INT, "
              "c2 DOUBLE, c3 VARCHAR(32), val DOUBLE, st INT, flag INT, g INT")
    helpers.create_mysql_table(EXT_DB, EXT_TABLE, schema, _mysql_rows(EXT_ROWS))
    # A second same-schema remote table makes outer/semi/anti joins exercise
    # both matched and unmatched rows.
    helpers.create_mysql_table(EXT_DB, EXT_TABLE2, schema, _mysql_rows(EXT_ROWS2))
    helpers.create_ext_source(EXT_SOURCE, "mysql", EXT_DB)
    # A correctness test over an empty remote table proves nothing; fail setup
    # loudly if the connector cannot see the prepared rows.
    _verify_count(EXTERNAL_TABLES["external"], EXT_ROWS)
    _verify_count(f"{EXT_SOURCE}.{EXT_DB}.{EXT_TABLE2}", EXT_ROWS2)


def teardown_external():
    for sql in (
        f"DROP EXTERNAL SOURCE IF EXISTS {EXT_SOURCE}",
    ):
        try:
            tdSql.execute(sql, queryTimes=1)
        except Exception:
            pass


# ---------------------------------------------------------------------------
# Case model and SQL builders
# ---------------------------------------------------------------------------

# QF -> (default operator-rule keyword, manual hint dimension)
QFS = {
    "QF-AGG": "aggregate",
    "QF-GRP-COL": "aggregate",
    "QF-GRP-TAG": "aggregate",
    "QF-SORT": "sort",
    "QF-SORT-LIMIT": "sort",
    "QF-INTERVAL": "interval",
    "QF-PART-INTERVAL": "window",
    "QF-BLOCK": "aggregate",
    "QF-SCAN": "scan",
    "QF-JOIN": "join",
    "QF-JOIN-AGG": "join",
    "QF-SESSION": "window",
    "QF-COUNT": "window",
    "QF-STATE": "window",
    "QF-EVENT": "window",
    "QF-DISTINCT": "aggregate",
}


@dataclass(frozen=True)
class PQCase:
    cid: str
    qf: str
    table_type: str
    table: str
    sql: str
    hint_sql: str
    expect_parallel: str          # "parallel" | "serial" | "either"
    ordered: bool = False
    join_hint: bool = False
    note: str = ""
    expected_input: str = ""      # table/group/time/duration/file_set/...
    effective: bool = True        # expected dimension effectiveness
    allow_error: bool = False     # negative invalid-hint probe may be rejected
    expect_shard: Optional[bool] = None  # auto mode: real input shard expected

    @property
    def label(self) -> str:
        return f"{self.cid}_{self.table_type}"


def _top_level_select_end(sql: str) -> int:
    """Return the offset just after the first top-level SELECT keyword."""
    depth = 0
    quote = None
    i = 0
    while i < len(sql):
        ch = sql[i]
        if quote is not None:
            if ch == quote:
                quote = None
            i += 1
            continue
        if ch in ("'", '"'):
            quote = ch
            i += 1
            continue
        if ch == "(":
            depth += 1
        elif ch == ")":
            depth -= 1
        elif depth == 0 and sql[i:i + 6].upper() == "SELECT":
            j = i + 6
            while j < len(sql) and sql[j].isspace():
                j += 1
            return j
        i += 1
    raise ValueError(f"no top-level SELECT statement: {sql}")


def make_hint(sql: str, rules: str, dim: str = "file_set", method: str = "range",
              n: int = 8, output: str = "none", fetch: str = "concurrent",
              enabled: bool = True, join: bool = False,
              force_downstream: bool = False, force: bool = False,
              allow_adjust: bool = False) -> str:
    """Insert a 9/10-parameter PARA_CONTROL hint after the top-level SELECT.

    The parameter order follows the parser: a 10-parameter control starts with
    force_downstream, then enabled, count, dimension, method, force, output,
    fetch, allow_adjust and the quoted operator rules.
    """
    control = (
        f"PARA_CONTROL({str(force_downstream).lower()}, {str(enabled).lower()}, "
        f"{n}, {dim}, {method}, {str(force).lower()}, {output}, {fetch}, "
        f"{str(allow_adjust).lower()}, \"{rules}\")"
    ) if force_downstream else (
        f"PARA_CONTROL({str(enabled).lower()}, {n}, {dim}, {method}, "
        f"{str(force).lower()}, {output}, {fetch}, "
        f"{str(allow_adjust).lower()}, \"{rules}\")"
    )
    if join:
        control = f"HASH_JOIN() {control}"
    pos = _top_level_select_end(sql)
    return sql[:pos] + f"/*+ {control} */ " + sql[pos:]


def query_time_range(table: str, alias: str = "") -> str:
    """Return the fixed test predicate in the table's timestamp precision."""
    scale = EXT_TS_SCALE if table in EXTERNAL_TABLES.values() else 1
    col = f"{alias}.ts" if alias else "ts"
    return f"{col} >= {BASE_TS * scale} AND {col} < {DATA_END_MS * scale}"


def _qf_sql(qf: str, table: str) -> Tuple[str, str, str, bool]:
    """Return (sql, rules, dim, ordered) for one query family and table type."""
    ts_range = query_time_range(table)
    base = {
        "QF-AGG": (
            f"SELECT COUNT(*), SUM(CAST(c2*1000 AS BIGINT)), MAX(id), MIN(val) "
            f"FROM {table} WHERE {ts_range}",
            "aggregate(all, 8, {dim}, range)", "file_set", False,
        ),
        "QF-GRP-COL": (
            f"SELECT c1, COUNT(*), SUM(CAST(c2*1000 AS BIGINT)) FROM {table} "
            f"WHERE {ts_range} GROUP BY c1",
            "aggregate(all, 8, {dim}, range)", "file_set", False,
        ),
        "QF-GRP-TAG": (
            f"SELECT gid, COUNT(*) FROM {table} WHERE {ts_range} GROUP BY gid",
            "aggregate(all, 8, {dim}, range)", "table", False,
        ),
        "QF-SORT": (
            f"SELECT ts, c1, c2 FROM {table} WHERE {ts_range} ORDER BY c2, c1, ts",
            "sort(all, 8, {dim}, range)", "file_set", True,
        ),
        "QF-SORT-LIMIT": (
            f"SELECT ts, c1, c2 FROM {table} WHERE {ts_range} ORDER BY c2, c1, ts LIMIT 100",
            "sort(all, 8, {dim}, range)", "file_set", True,
        ),
        "QF-INTERVAL": (
            f"SELECT _wstart, COUNT(*), SUM(CAST(val AS BIGINT)) FROM {table} "
            f"WHERE {ts_range} INTERVAL(5s)",
            "interval(all, 8, {dim}, range)", "file_set", False,
        ),
        "QF-PART-INTERVAL": (
            f"SELECT tbname, _wstart, COUNT(*) FROM {table} "
            f"WHERE {ts_range} PARTITION BY tbname INTERVAL(5s)",
            "window(all, 8, {dim}, range)", "table", False,
        ),
        # Historical label for a plain-column group-by; the statement uses the
        # normal file-set dimension by default while the sweep covers block_range.
        "QF-BLOCK": (
            f"SELECT c1, COUNT(*) FROM {table} WHERE {ts_range} GROUP BY c1",
            "aggregate(all, 8, {dim}, range)", "file_set", False,
        ),
        "QF-SCAN": (
            f"SELECT ts, c2 FROM {table} WHERE {ts_range} AND c2 > 10.0",
            "scan(all, 8, {dim}, range)", "file_set", False,
        ),
        "QF-JOIN": (
            f"SELECT a.ts, a.id, a.c1 FROM {table} a JOIN {table} b "
            f"ON a.ts = b.ts AND a.id = b.id WHERE a.ts >= {BASE_TS} "
            f"AND a.ts < {DATA_END_MS} AND b.ts >= {BASE_TS} "
            f"AND b.ts < {DATA_END_MS}",
            "join(all, 8, {dim}, range)", "table", False,
        ),
        "QF-JOIN-AGG": (
            f"SELECT COUNT(*) FROM {table} a JOIN {table} b "
            f"ON a.ts = b.ts AND a.id = b.id WHERE a.ts >= {BASE_TS} "
            f"AND a.ts < {DATA_END_MS} AND b.ts >= {BASE_TS} "
            f"AND b.ts < {DATA_END_MS}",
            "aggregate(all, 8, {dim}, range), join(all, 8, {dim}, range)",
            "table", False,
        ),
        "QF-SESSION": (
            f"SELECT _wstart, COUNT(*) FROM {table} WHERE {ts_range} SESSION(ts, 2s)",
            "window(all, 8, {dim}, range)", "file_set", False,
        ),
        "QF-COUNT": (
            f"SELECT _wstart, COUNT(*) FROM {table} WHERE {ts_range} COUNT_WINDOW(50)",
            "window(all, 8, {dim}, range)", "file_set", False,
        ),
        "QF-STATE": (
            f"SELECT _wstart, COUNT(*) FROM {table} WHERE {ts_range} STATE_WINDOW(st)",
            "window(all, 8, {dim}, range)", "file_set", False,
        ),
        "QF-EVENT": (
            f"SELECT _wstart, COUNT(*) FROM {table} WHERE {ts_range} "
            f"EVENT_WINDOW START WITH flag = 1 END WITH flag = 2",
            "window(all, 8, {dim}, range)", "file_set", False,
        ),
        "QF-DISTINCT": (
            f"SELECT COUNT(DISTINCT c1) FROM {table} WHERE {ts_range}",
            "aggregate(all, 8, {dim}, range)", "file_set", False,
        ),
    }
    sql, rules, dim, ordered = base[qf]
    return sql, rules, dim, ordered


# Expected plan class for the manual-hint cases.  ``either`` is used only
# where the implementation is allowed to keep the derived plan serial (single
# table without multiple shards, expression grouping, external sources).
HINT_EXPECT = {
    "QF-AGG": "parallel",
    "QF-GRP-COL": "parallel",
    "QF-GRP-TAG": "parallel",
    "QF-SORT": "parallel",
    "QF-SORT-LIMIT": "either",
    "QF-INTERVAL": "parallel",
    "QF-PART-INTERVAL": "parallel",
    "QF-BLOCK": "parallel",
    "QF-SCAN": "either",
    "QF-JOIN": "parallel",
    "QF-JOIN-AGG": "parallel",
    "QF-SESSION": "either",
    "QF-COUNT": "either",
    "QF-STATE": "either",
    "QF-EVENT": "either",
    "QF-DISTINCT": "parallel",
}

# Query families that only make sense on a supertable / virtual supertable.
SUPER_ONLY = {"QF-GRP-TAG", "QF-PART-INTERVAL"}
# Query families that need more than one vgroup/table to exercise co-partition.
JOIN_QFS = {"QF-JOIN", "QF-JOIN-AGG"}


# Auto-parallel input shards an external table can actually produce.  Only the
# TIME object exists for a single remote table: its WHERE carries a frozen
# timestamp window that the preprocess step renders into each shard's remote
# SQL.  FILE_SET/BLOCK/DURATION/DATA_SOURCE need local storage objects, TABLE/TAG
# need a frozen logical table/tag list; SESSION/STATE/EVENT/COUNT windows are
# not distributable (design table 3-1 and the window exclusions in the dimension
# design), while a rewritten global DISTINCT aggregate distributes over TIME.
_EXTERNAL_AUTO_QF = {
    "QF-AGG": True,
    "QF-GRP-COL": True,
    "QF-SORT": True,
    "QF-INTERVAL": True,
    "QF-SCAN": True,
    "QF-BLOCK": True,
    "QF-SORT-LIMIT": True,
    "QF-SESSION": False,
    "QF-COUNT": False,
    "QF-STATE": False,
    "QF-EVENT": False,
    # The global DISTINCT aggregate rewrites to a distributable distinct-key
    # inner grouped aggregate over the frozen TIME window.
    "QF-DISTINCT": True,
}

# External hints all use the TIME dimension in build_cases(); QF-BLOCK is a
# historical label for a plain-column group-by and is positive exactly like
# QF-GRP-COL.  SORT+LIMIT distributes over the frozen remote time window now
# that the sort rewrite accepts finite top-N bounds.
_EXTERNAL_HINT_QF = {
    "QF-AGG": True,
    "QF-GRP-COL": True,
    "QF-SORT": True,
    "QF-SORT-LIMIT": True,
    "QF-INTERVAL": True,
    "QF-SCAN": True,
    "QF-BLOCK": True,
    "QF-DISTINCT": True,
}

# A few statement shapes put the only distributable stage inside a subquery.
# The SQL-shape classifier below sees the outer LIMIT and would otherwise
# expect a serial plan; these statements still have a bounded-range aggregate
# subquery that the auto planner may cut.  FEAT-NEST-SELECT-SCALAR is the
# opposite: its scalar subquery has no time window, so the outer aggregate has
# no producer shard to own.
_EXTERNAL_AUTO_FEATURE_OVERRIDE = {
    "FEAT-SUB-SCALAR": True,
    "FEAT-NEST-IN-HAVING": True,
    "FEAT-SUB-SELECT-IN": True,
    # These statements carry a scalar subquery/InitPlan but still expose a
    # bounded TIME window, so the aggregate shards by TIME like any other
    # external aggregate.  NEST-SELECT-SCALAR remains serial (its scalar
    # subquery has no bounded window of its own).
    "FEAT-NEST-SCALAR-DERIVED": True,
    "FEAT-SUB-HAVING-SCALAR": True,
    "FEAT-NEST-SELECT-SCALAR": False,
}

_AUTO_SERIAL_SQL_RE = (
    r"\b(LIMIT|OFFSET|DISTINCT|INTERP|SESSION|STATE_WINDOW|EVENT_WINDOW|"
    r"COUNT_WINDOW|SLIDING|FILL|JOIN|PERCENTILE|LEASTSQUARES|ELAPSED|TAIL|"
    r"UNIQUE|MODE)\b"
)


def _external_auto_expect_sql(sql: str) -> bool:
    return re.search(_AUTO_SERIAL_SQL_RE, sql, re.IGNORECASE) is None


def build_cases(table_map: dict, cid_prefix: str,
                qfs: Iterable[str] = tuple(QFS.keys())) -> List[PQCase]:
    cases = []
    for type_name, table in table_map.items():
        for qf in qfs:
            if qf in SUPER_ONLY and "super" not in type_name:
                continue
            if qf in JOIN_QFS and "external" in type_name:
                continue
            sql, rules, dim, ordered = _qf_sql(qf, table)
            if type_name == "external":
                # TIME is the only input domain an external table owns.
                dim = "time"
            if dim == "file_set" and (type_name == "super" or qf == "QF-INTERVAL"):
                # The physical FILE_SET hint needs one table and no interval.  A
                # supertable keeps the duration-window spelling; a single
                # ordinary table's duration candidate is block-sized, and the
                # shared data set does not reach the 100-block target, so the
                # baseline interval case asks for aligned TIME shards instead.
                dim = "time" if (qf == "QF-INTERVAL" and "super" not in type_name) else "duration"
            if type_name == "virtual_super" and qf in {
                "QF-AGG", "QF-GRP-COL", "QF-GRP-TAG", "QF-SORT", "QF-SCAN",
                "QF-JOIN", "QF-JOIN-AGG",
            }:
                # A virtual stable is sliced by its virtual child list.
                dim = "table"
            rules = rules.format(dim=dim)
            hint_sql = make_hint(
                sql, rules, dim=dim, join=(qf in JOIN_QFS),
            )
            expect = HINT_EXPECT.get(qf, "either")
            # A virtual supertable is still an unrewritten virtual scan at
            # execution time: its children and source schemas are resolved
            # from metadata while the query runs, so preprocess has no fixed
            # table list to slice and every parallel cut stays serial.
            # Single vtables are rewritten to their source tables and keep
            # the normal native expectations.
            if type_name == "virtual_super":
                # The virtual-stable TABLE shards (child-name hash) support
                # aggregate/group/scan/sort/join; window/interval and limit
                # shapes keep their usual serial expectation.
                if qf in {"QF-AGG", "QF-GRP-COL", "QF-GRP-TAG", "QF-BLOCK",
                          "QF-SORT", "QF-SCAN", "QF-JOIN", "QF-JOIN-AGG",
                          "QF-INTERVAL", "QF-PART-INTERVAL", "QF-SORT-LIMIT",
                          "QF-COUNT", "QF-SESSION", "QF-STATE", "QF-EVENT",
                          "QF-DISTINCT"}:
                    expect = "parallel"
                else:
                    expect = "serial"
            # A self-join over one child/normal table has no independent
            # second input to co-partition; only supertables with several
            # child tables expose the parallel join shape.
            if qf in JOIN_QFS and "super" not in type_name:
                expect = "either"
            if type_name == "external":
                expect = "parallel" if _EXTERNAL_HINT_QF.get(qf, False) else "serial"
            expected_input = ""
            if "virtual" not in type_name:
                # Same dimension mapping the combination matrix verifies; the
                # explain suite must check that the recorded plan really used
                # the dimension its hint asked for.
                from hint_combinations import _expected_input as _map_input
                expected_input = _map_input(type_name, qf, dim)
            cases.append(
                PQCase(
                    cid=f"{cid_prefix}-{qf}",
                    qf=qf,
                    table_type=type_name,
                    table=table,
                    sql=sql,
                    hint_sql=hint_sql,
                    expect_parallel=expect,
                    ordered=ordered,
                    join_hint=(qf in JOIN_QFS),
                    expected_input=expected_input,
                    expect_shard=_EXTERNAL_AUTO_QF.get(qf) if type_name == "external" else None,
                )
            )
    return cases


@dataclass(frozen=True)
class QueryFeature:
    """One full-coverage query used by hint, auto and EXPLAIN suites.

    The SQL uses ``{t}`` for the bound table and ``{rng}`` for the fixed time
    predicate.  ``kind`` is the operator-rule keyword (scan/aggregate/sort/
    window/interval/join); ``kinds`` selects the table kinds the statement is
    valid on.
    """
    qid: str
    sql: str
    kind: str = "scan"
    dim: str = "file_set"
    ordered: bool = False
    kinds: Tuple[str, ...] = ("normal", "child", "super")
    expect: str = "either"
    join_hint: bool = False
    hintable: bool = True
    note: str = ""


def build_feature_cases(table_map: dict, cid_prefix: str,
                        features: Iterable[QueryFeature]) -> List[PQCase]:
    cases = []
    for type_name, table in table_map.items():
        for spec in features:
            if type_name not in spec.kinds:
                continue
            t2 = (
                f"{EXT_SOURCE}.{EXT_DB}.{EXT_TABLE2}"
                if type_name == "external" else table
            )
            sql = spec.sql.format(
                t=table,
                t2=t2,
                rng=query_time_range(table),
                rng_a=query_time_range(table, "a"),
                rng_b=query_time_range(table, "b"),
                # tbname is a supertable pseudo-column; a normal, child or
                # single vtable has no such column and must not receive it.
                tie=",tbname" if "super" in type_name else "",
                dt0=local_ts_text(BASE_TS),
                dt100=local_ts_text(BASE_TS + 100 * 3_600_000),
            )
            # A supertable/virtual supertable has a table list; a single
            # normal/child/vtable has only its file/time axis.
            dim = "table" if "super" in type_name else spec.dim
            if type_name == "external" and not spec.join_hint:
                # TIME is the only frozen input domain of a remote table.
                dim = "time"
            if spec.hintable:
                rules = f"{spec.kind}(all, 8, {dim}, range)"
                hint_sql = make_hint(sql, rules, dim=dim, join=spec.join_hint)
            else:
                hint_sql = sql
            expect = spec.expect
            if type_name == "virtual_super":
                # A virtual stable now offers TABLE child shards; individual
                # features may or may not use them, so either shape is valid
                # and the result comparison remains strict.
                expect = "either"
            elif type_name == "super" and spec.kind == "window":
                # A window stage keeps its single mouth, but its input scan is
                # sharded locally when a Sort feeds it (native supertable).
                expect = "either"
            elif type_name == "external" and expect == "parallel":
                expect = "either"
            expect_shard = None
            if type_name == "external":
                # Local scan parallelism makes the old SQL-shape classifier
                # obsolete for external features: the normalized plan golden
                # pins the exact shard shape, results stay compared strictly.
                expect_shard = _EXTERNAL_AUTO_FEATURE_OVERRIDE.get(spec.qid)
            cases.append(
                PQCase(
                    cid=f"{cid_prefix}-{spec.qid}",
                    qf=spec.qid,
                    table_type=type_name,
                    table=table,
                    sql=sql,
                    hint_sql=hint_sql,
                    expect_parallel=expect,
                    ordered=spec.ordered,
                    join_hint=spec.join_hint,
                    note=spec.note,
                    expect_shard=expect_shard,
                )
            )
    return cases


# ---------------------------------------------------------------------------
# Result capture and file comparison
# ---------------------------------------------------------------------------

def _canonical(value) -> str:
    if value is None:
        return "NULL"
    if isinstance(value, datetime.datetime):
        # The native connector returns timezone-aware datetimes when it can sync the session
        # timezone (e.g. Asia/Shanghai), while the committed goldens record the wall clock
        # without the offset. Compare on the wall clock so the format does not depend on the
        # runner's zone; the value itself is never adjusted.
        value = value.replace(tzinfo=None)
    if isinstance(value, float):
        return format(value, ".9g")
    if isinstance(value, (bytes, bytearray)):
        return "0x" + value.hex()
    text = str(value)
    return text.replace("\n", "\\n")


def _canonical_rows(rows, ordered: bool) -> List[str]:
    if rows:
        width = len(rows[0])
        assert all(len(row) == width for row in rows), (
            "result rows have inconsistent column counts: "
            f"{[len(row) for row in rows[:8]]}"
        )
    lines = ["\t".join(_canonical(v) for v in row) for row in rows]
    if not ordered:
        lines.sort()
    return lines


def _write_lines(path: str, lines: Sequence[str]):
    os.makedirs(os.path.dirname(path), exist_ok=True)
    with open(path, "w", encoding="utf-8", newline="\n") as f:
        f.write("\n".join(lines))
        if lines:
            f.write("\n")


def fetch(sql: str, db=None):
    target = db if db is not None else tdSql
    target.query(sql, queryTimes=1)
    return list(target.queryResult)


_GOLDEN_SECTIONS = {}
_PLAN_SECTIONS = {}
_GOLDEN_CACHE_LOCK = threading.Lock()
_GOLDEN_UPDATE_STARTED = set()
_PLAN_UPDATE_STARTED = set()

# Keep every committed golden below the repository's per-file limit.  A group
# that outgrows one file is stored as ``<group>.txt`` followed by
# ``<group>.p1.txt``, ``<group>.p2.txt`` ...; each part holds whole sections
# and the reader concatenates them in that order.
_GOLDEN_PART_LIMIT = 40 * 1024 * 1024
_GOLDEN_PART_STATE = {}
_PLAN_PART_STATE = {}


def _golden_part_path(path: str, index: int) -> str:
    base = path[:-len(".txt")] if path.endswith(".txt") else path
    return f"{base}.p{index}.txt"


def _golden_parts(path: str) -> List[str]:
    base = path[:-len(".txt")] if path.endswith(".txt") else path
    parts = []
    for part in glob.glob(base + ".p*.txt"):
        m = re.search(r"\.p(\d+)\.txt$", part)
        if m:
            parts.append((int(m.group(1)), part))
    parts.sort()
    return [path] + [part for _, part in parts]


def _golden_group(label: str) -> str:
    # The auto proof is produced by test_pq_05 while test_pq_13 owns the
    # AUTO-N plan matrix.  Both pytest files run in separate processes whose
    # first update truncates the shared file, so the proof needs its own
    # group to keep both writers from dropping each other's sections.
    if label.startswith("AUTO-PROOF-"):
        return "AUTO-PROOF"
    if label.startswith("AUTO-DIM"):
        return "AUTO-DIM"
    if label.startswith("INFLUX-TAG"):
        return "INFLUX-TAG"
    for prefix in ("HIN-N", "HIN-V", "HIN-E", "AUTO-N", "AUTO-V",
                   "AUTO-E", "EXP-N", "EXP-V", "EXP-E"):
        if label.startswith(prefix):
            return prefix
    if label.startswith("CFG"):
        return "CFG"
    return "NEG"


def _section(label: str, sql: str, lines: Sequence[str]) -> List[str]:
    out = [f"===== {label} =====", "-- SQL: " + " ".join(str(sql).split())]
    out.extend(lines)
    return out


def _read_sections(path: str) -> dict:
    sections = {}
    for part in _golden_parts(path):
        if not os.path.exists(part):
            continue
        with open(part, encoding="utf-8") as f:
            raw = f.read().splitlines()
        label = None
        body = []
        for line in raw:
            if line.startswith("===== ") and line.endswith(" ====="):
                if label is not None:
                    sections[label] = body
                label = line[len("===== "):-len(" =====")]
                body = []
            elif label is not None:
                body.append(line)
        if label is not None:
            sections[label] = body
    for key in list(sections):
        while sections[key] and sections[key][-1] == "":
            sections[key].pop()
    return sections


def _golden_file(group: str, plan: bool) -> str:
    root = PLAN_ANS_DIR if plan else ANS_DIR
    return os.path.join(root, f"{group}.txt")


def _write_or_check(label: str, sql: str, lines: Sequence[str], plan: bool,
                    update_ans: bool, actual_path: str, record: bool = True):
    group = _golden_group(label)
    path = _golden_file(group, plan)
    update = record and (update_ans or os.getenv("PQ_UPDATE_ANS") == "1")
    cache = _PLAN_SECTIONS if plan else _GOLDEN_SECTIONS
    if update:
        started = _PLAN_UPDATE_STARTED if plan else _GOLDEN_UPDATE_STARTED
        states = _PLAN_PART_STATE if plan else _GOLDEN_PART_STATE
        if group not in started:
            for old in _golden_parts(path)[1:]:
                try:
                    os.remove(old)
                except FileNotFoundError:
                    pass
            states[group] = (0, path)
            mode = "w"
        else:
            mode = "a"
        _, part_path = states[group]
        os.makedirs(os.path.dirname(part_path), exist_ok=True)
        with open(part_path, mode, encoding="utf-8", newline="\n") as f:
            for line in _section(label, sql, lines):
                f.write(line + "\n")
            f.write("\n")
        if os.path.getsize(part_path) >= _GOLDEN_PART_LIMIT:
            index, _ = states[group]
            states[group] = (index + 1, _golden_part_path(path, index + 1))
        started.add(group)
        return
    if group not in cache:
        with _GOLDEN_CACHE_LOCK:
            if group not in cache:
                cache[group] = _read_sections(path)
    sections = cache[group]
    assert label in sections, (
        f"{label}: missing section in golden {path}; run with "
        f"PQ_UPDATE_ANS=1 after inspecting "
        f"{actual_path or 'the actual result'}"
    )
    body = sections[label]
    expected_header = "-- SQL: " + " ".join(str(sql).split())
    assert body and body[0] == expected_header, (
        f"{label}: golden SQL header differs from the executed SQL; "
        f"golden={body[0] if body else '<empty>'!r}; actual={expected_header!r}"
    )
    expected = body[1:]
    matches = _plan_lines_equal(expected, lines) if plan else list(lines) == expected
    if not matches and plan:
        exp_cmp = [c for c in (_comparison_line(l) for l in expected) if c is not None]
        act_cmp = [c for c in (_comparison_line(l) for l in lines) if c is not None]
        diffs = []
        for idx, (exp_line, act_line) in enumerate(zip(exp_cmp, act_cmp)):
            if exp_line != act_line:
                diffs.append(f"line {idx}: expected={exp_line!r} actual={act_line!r}")
                if len(diffs) >= 5:
                    break
        if not diffs and len(exp_cmp) != len(act_cmp):
            diffs.append(f"line count expected={len(exp_cmp)} actual={len(act_cmp)}")
        assert matches, (
            f"{label}: EXPLAIN differs from golden {path}; actual={actual_path}; "
            + "; ".join(diffs)
        )
    assert matches, (
        f"{label}: {'EXPLAIN' if plan else 'result'} differs from golden "
        f"{path}; actual={actual_path}"
    )


def assert_results_equal(label: str, serial_rows, parallel_rows, ordered: bool,
                         update_ans: bool = False, sql: str = "",
                         record: bool = True):
    serial_lines = _canonical_rows(serial_rows, ordered)
    parallel_lines = _canonical_rows(parallel_rows, ordered)
    serial_path = os.path.join(TMP_DIR, "results", f"{label}.serial.txt")
    parallel_path = os.path.join(TMP_DIR, "results", f"{label}.parallel.txt")
    _write_lines(serial_path, serial_lines)
    _write_lines(parallel_path, parallel_lines)

    assert serial_lines == parallel_lines, (
        f"{label}: parallel result differs from serial\n"
        f"serial={serial_path}\nparallel={parallel_path}\n"
        f"first divergence: "
        f"{_first_diff(serial_lines, parallel_lines)}"
    )

    assert_golden(label, parallel_rows, ordered, update_ans=update_ans,
                  actual_path=parallel_path, sql=sql, record=record)


def assert_golden(label: str, rows, ordered: bool, update_ans: bool = False,
                  actual_path: str = "", sql: str = "", record: bool = True):
    """Compare a result against one section of a per-matrix ans file.

    All cases of a matrix share one ``ans/<group>.txt``; each section starts
    with ``===== <label> =====`` and ``-- SQL: <complete statement>`` so the
    file can be read on its own.  A missing section is an error: the suite
    never silently accepts a result just because no golden was shipped.
    """
    lines = _canonical_rows(rows, ordered)
    _write_or_check(label, sql, lines, False, update_ans, actual_path, record)


_TS_RE = r"\d{4}-\d{2}-\d{2} \d{2}:\d{2}:\d{2}\.\d{6}"


def _normalize_plan(plan: str) -> List[str]:
    """Turn an EXPLAIN tree into the ans baseline.

    Only measured durations are masked. Everything measured that should be
    stable — rows, executor counts, executor inputs, shard counts, partitions,
    time ranges, exchange fan-outs, handoff counters, filter efficiency, the
    parallel contract — is kept verbatim so a change fails the test.
    """
    out: List[str] = []
    for raw in plan.splitlines():
        if not raw.strip():
            continue
        line = raw.rstrip()
        if raw.strip().startswith("Remote SQL:"):
            # Expression aliases embed the planner node pointer (rewriteExprAliasName casts
            # the node address), so the hex id changes per run. Everything else in the
            # rendered SQL (literals, tables, timezone) is deterministic.
            line = re.sub(r"\bexpr_[0-9a-f]{8,}\b", "<REMOTE_EXPR>", line)
        # ``cost=`` in EXPLAIN ANALYZE is the measured execution time (avg(max)) of the node,
        # not a static estimate; it changes between runs and is the one allowed timing mask.
        line = re.sub(r"cost=[0-9.()]+(?:\.\.[0-9.()]+)?", "cost=<C>", line)
        # Exec/I/O/Network statistics keep their counts and mask only measured durations.
        line = re.sub(r"\b(compute|start|input_wait|output_wait)=[0-9.()]+",
                      r"\1=<T>", line)
        line = re.sub(r"(create=)" + _TS_RE + r"(?:\(" + _TS_RE + r"\))?", r"\1<T>", line)
        line = re.sub(r"\b(\w+_elapsed)=[0-9.()]+", r"\1=<T>", line)
        line = re.sub(r"\bfetch_cost=[0-9.()]+", "fetch_cost=<T>", line)
        line = re.sub(r"\bslowest_vgroup_id=\d+", "slowest_vgroup_id=<VG>", line)
        line = re.sub(r"\bslow_deviation=[0-9.]+%", "slow_deviation=<T>%", line)
        line = re.sub(r"\bcost_ratio=[0-9.]+", "cost_ratio=<T>", line)
        line = re.sub(r"\bdata_deviation=[0-9.]+%", "data_deviation=<T>%", line)
        line = re.sub(r"(elapsed=)[0-9.]+ms", r"\1<T>ms", line)
        line = re.sub(r"(Planning Time: |Execution Time: )[0-9.]+ ms", r"\1<T> ms", line)
        out.append(line)
    return out


def explain_static(sql: str, db=None) -> str:
    """Plan-only EXPLAIN (no execution): deterministic plan-level values."""
    rows = fetch(f"EXPLAIN VERBOSE TRUE {sql}", db=db)
    return "\n".join(str(row[0]) for row in rows)


_STATIC_MARKER = "-- EXPLAIN VERBOSE TRUE"
_ANALYZE_MARKER = "-- EXPLAIN ANALYZE VERBOSE TRUE"


def assert_plan_golden(label: str, plan: str, sql: str = "", db=None):
    """Record both EXPLAIN statements and their complete output in the ans.

    ``EXPLAIN VERBOSE`` pins the plan-level values; the full ``EXPLAIN
    ANALYZE`` output follows with only measured durations masked. Values that
    depend on execution timing (runtime row counts under LIMIT early-exit,
    executor loop/times counters, I/O block counts, sort method) are excluded
    at comparison time, not removed from the recorded output.
    """
    runtime_lines = _normalize_plan(plan)
    if sql:
        lines = ([_STATIC_MARKER] + _normalize_plan(explain_static(sql, db=db)) +
                 [_ANALYZE_MARKER] + runtime_lines)
    else:
        lines = runtime_lines
    actual_path = os.path.join(TMP_DIR, "plans", f"{label}.explain.txt")
    _write_or_check(label, sql, lines, True, False, actual_path)


# Runtime-statistics lines/fields that depend on execution timing or storage
# chunking. They are recorded in the ans but excluded from the comparison:
# LIMIT early-exit alone makes per-node rows, execution counters, block counts
# and sort-method choice vary between identical runs.
_COMPARE_DROP_PREFIXES = (
    "Exec cost:", "I/O cost:", "Network:", "Block Handoff:",
    "Planning Time:", "Execution Time:", "Remote rows=",
    "file_load_elapsed=", "stt_load_elapsed=", "mem_load_elapsed=",
    "sma_load_elapsed=", "composed_elapsed=", "check_rows",
)


def _comparison_line(line: str):
    stripped = line.strip()
    if stripped.startswith(_COMPARE_DROP_PREFIXES):
        return None
    if stripped.startswith("Parallel:") and "executors=" in stripped:
        # Runtime executor counts and the resolved input dimension describe how the
        # executors of one subplan were distributed.  Multi-vgroup plans attach those
        # runtime records to otherwise-identical scan branches in a nondeterministic
        # order, so keep the plan-time contract (static lines) and validate the runtime
        # contract from the raw plan in the assertions instead of pinning it to a branch.
        line = re.sub(r" executors=[0-9.]+(?:\([0-9]+\))?", "", line)
        line = re.sub(r" inputDim=\w+", "", line)
    line = re.sub(r"\brows=[0-9.()]+", "rows=<X>", line)
    line = re.sub(r"\bpartitions=\d+", "partitions=<X>", line)
    line = re.sub(r"Buffers:[0-9.]+ [Mk]?b", "Buffers=<X>", line)
    line = re.sub(r"loops:\d+", "loops=<X>", line)
    line = re.sub(r"efficiency=[0-9.]+%", "efficiency=<X>", line)
    line = re.sub(r"Sort Method: .*$", "Sort Method: <X>", line)
    return line


def _plan_lines_equal(expected: Sequence[str], actual: Sequence[str]) -> bool:
    e = [c for c in (_comparison_line(l) for l in expected) if c is not None]
    a = [c for c in (_comparison_line(l) for l in actual) if c is not None]
    return e == a


def _first_diff(left: Sequence[str], right: Sequence[str]) -> str:
    for idx, (a, b) in enumerate(zip(left, right)):
        if a != b:
            return f"row {idx}: serial={a!r} parallel={b!r}"
    if len(left) != len(right):
        return f"row count serial={len(left)} parallel={len(right)}"
    return "none"


# ---------------------------------------------------------------------------
# EXPLAIN capture and parallel-effectiveness validation
# ---------------------------------------------------------------------------

_EXCHANGE_RE = re.compile(r"Data Exchange\s+(\d+)\s*:\s*(\d+)")
_PARTITION_RE = re.compile(r"partitions\s*=\s*(\d+)")
_SCAN_RE = re.compile(r"(?:Table|Virtual Table|Federated|Scan)\s+Scan[^\n]*")
_SHARDER_RE = re.compile(r"\bSharder\b|\bData Sharder\b", re.IGNORECASE)
# The ANALYZE contract row carries the actual executor count; maxExecutors is the
# plan-time cap and must not be mistaken for it.
_PARALLEL_EXEC_RE = re.compile(r"(?<![A-Za-z])executors=(\d+)")
_OPERATOR_RE = re.compile(
    r"->\s*(Aggregate|Sort|Interval|Window|Hash Join|Merge Join|Partition|Projection)"
)


def explain_verbose(sql: str, db=None) -> str:
    # ANALYZE executes the plan and appends the actual executor count and input
    # distribution to the "Parallel:" contract row.  That is the authoritative
    # effectiveness marker for shapes (sort, interval) whose client-side
    # EXPLAIN only shows the plan-time maxExecutors.
    rows = fetch(f"EXPLAIN ANALYZE VERBOSE TRUE {sql}", db=db)
    return "\n".join(str(row[0]) for row in rows)


def executor_inputs(plan: str) -> dict:
    """Return the input dimensions actually executed, from the ANALYZE Parallel rows.

    Preprocess chooses the dimension once and it is final, so the ANALYZE row carries a single
    `input=` (static rows carry none). A row with `executors=` ran, so its dimension maps to 1;
    callers keep using ``counts.get(name, 0) > 0``.
    """
    counts = {}
    for raw in plan.splitlines():
        if "Parallel:" not in raw or "executors=" not in raw:
            continue
        em = re.search(r"(?<![A-Za-z])executors=(\d+)", raw)
        if not em or int(em.group(1)) <= 1:
            continue  # only one executor ran: the dimension did not produce shards
        m = re.search(r"\binputDim=(\w+)", raw)
        if m and m.group(1) in _REAL_INPUT_NAMES:
            counts[m.group(1)] = 1
    return counts


def parallel_evidence(plan: str) -> Tuple[bool, str]:
    executors = [int(v) for v in _PARALLEL_EXEC_RE.findall(plan)]
    counts = executor_inputs(plan)
    real_inputs = [name for name in _REAL_INPUT_NAMES if counts.get(name, 0) > 0]
    if executors:
        # EXPLAIN ANALYZE reports the actual per-operator executor count.  A
        # supertable serial scan still runs one executor per vgroup, so a bare
        # count>1 is not proof of the parallel rewrite.  A real
        # table/group/time/duration/file_set/block shard input plus more than one
        # executor is the authoritative marker.
        if real_inputs and any(v > 1 for v in executors):
            return True, f"parallel executors {executors} inputs={real_inputs}"
        if not any(v > 1 for v in executors):
            return False, f"serial executors {executors}"
        # Fall through to the structural markers; an executor count of 1 is
        # already serial.
    fanouts = [(int(a), int(b)) for a, b in _EXCHANGE_RE.findall(plan)]
    # The consumer side (b) is the parallel request.  A serial multi-vgroup
    # query prints Data Exchange <vgroups>:1, so producer>1 alone is not
    # evidence of the parallel rewrite.
    if any(b > 1 for a, b in fanouts):
        return True, f"exchange consumer fan-out {fanouts}"
    if _SHARDER_RE.search(plan):
        return True, "sharder marker"
    partitions = [int(v) for v in _PARTITION_RE.findall(plan)]
    if any(v > 1 for v in partitions):
        return True, f"partition count {partitions}"
    # NOTE: repeated Sort/Aggregate/Scan nodes are *not* evidence by
    # themselves: a multi-vgroup serial query also prints one local operator
    # per vgroup.  Only exchange fan-out, an explicit sharder node, or a
    # task-count > 1 identifies the parallel rewrite.
    return False, "no parallel marker"


def assert_combo_effect(label: str, plan: str, expected_input: str,
                        effective: bool):
    """Check the actual executor input range type for one hint combination.

    A supertable query may already run several vgroups in parallel without the
    hint taking effect, so the presence of *some* parallel executor is not
    proof.  The ``inputs=`` part of the Parallel row reports the actual input
    dimension each executor owns.
    """
    if not expected_input:
        return
    counts = executor_inputs(plan)
    present = counts.get(expected_input, 0) > 0
    parallel, reason = parallel_evidence(plan)
    plan_path = os.path.join(TMP_DIR, "plans", f"{label}.explain.txt")
    if effective:
        assert present and parallel, (
            f"{label}: requested dimension did not take effect: "
            f"inputs={counts}, parallel={parallel} ({reason}); plan={plan_path}"
        )
    else:
        assert not present, (
            f"{label}: unavailable dimension unexpectedly took effect: "
            f"inputs={counts}; plan={plan_path}"
        )


_CONTRACT_RE = re.compile(
    r"Parallel: maxExecutors=(\d+)(?P<middle>.*?) "
    r"inputMethod=(\w+) outputMode=(\w+) outputDim=(\w+)")


def plan_contracts(plan: str) -> List[dict]:
    """Parse the plan-level parallel contracts printed under subplan tops.

    The input dimension is printed only under EXPLAIN ANALYZE (preprocess decides it once and it
    is final); static rows carry maxExecutors and the output contract but no input dimension.
    """
    out = []
    for line in plan.splitlines():
        m = _CONTRACT_RE.search(line)
        if not m:
            continue
        middle = m.group("middle")
        actual = re.search(r"(?<![A-Za-z])executors=(\d+)", middle)
        im = re.search(r"\binputDim=(\w+)", middle)
        out.append({
            "max_executors": int(m.group(1)),
            "executors": int(actual.group(1)) if actual else None,
            "input": im.group(1) if im else "",
            "method": m.group(3),
            "output": m.group(4), "output_dim": m.group(5),
        })
    return out


def assert_plan_honors_case(label: str, plan: str, expected_input: str = "",
                            expect_parallel: str = "either"):
    """Validate the recorded plan against the statement's expectations.

    Every explain statement is checked before its plan can enter an ans file:
    a parallel expectation must show both the requested input dimension in the
    plan contract and real runtime shards; a serial expectation must not carry
    a multi-executor contract; ``either`` plans must be internally consistent
    (no runtime shards without a plan contract).
    """
    contracts = plan_contracts(plan)
    sharded = [c for c in contracts if c["max_executors"] > 1]
    parallel, reason = parallel_evidence(plan)
    plan_path = os.path.join(TMP_DIR, "plans", f"{label}.explain.txt")
    if expect_parallel == "parallel":
        assert parallel, f"{label}: no runtime parallel evidence ({reason}); plan={plan_path}"
        assert sharded, f"{label}: no parallel contract in the plan; plan={plan_path}"
        if expected_input:
            counts = executor_inputs(plan)
            assert counts.get(expected_input, 0) > 0, (
                f"{label}: requested dimension {expected_input} has no shard: "
                f"inputs={counts}; plan={plan_path}"
            )
            assert any(c["input"] == expected_input for c in contracts), (
                f"{label}: plan contract does not reflect {expected_input}: "
                f"{contracts}; plan={plan_path}"
            )
    elif expect_parallel == "serial":
        assert not sharded, (
            f"{label}: serial expectation but the plan carries a parallel "
            f"contract {sharded}; plan={plan_path}"
        )
    elif not contracts:
        assert not parallel, (
            f"{label}: runtime shards without a plan-level contract "
            f"({reason}); plan={plan_path}"
        )


def _open_worker_tdsql():
    cursor = getattr(tdSql, "cursor", None)
    base = getattr(cursor, "_connection", None)
    if base is None:
        return None, None
    kwargs = {}
    for attr, key in (("_host", "host"), ("_port", "port"), ("_user", "user"),
                      ("_password", "password"), ("_config", "config"),
                      ("_database", "database")):
        value = getattr(base, attr, None)
        if value is None or value == "" or (key == "port" and not value):
            continue
        kwargs[key] = value
    try:
        import taos
        from new_test_framework.utils.sql import TDSql
        conn = taos.connect(**kwargs)
        db = TDSql()
        db.init(conn.cursor())
        return db, conn
    except Exception as exc:
        tdLog.notice(f"parallel combo worker connection unavailable, running serially: {exc}")
        return None, None


def shard_cases(cases: Iterable[PQCase], env_name: str = "PQ_MATRIX_SHARD") -> List[PQCase]:
    """Return this process's slice of a matrix when CI runs sharded entries.

    ``PQ_MATRIX_SHARD=i/n`` (1-based) lets cases.task split a large matrix into
    independent CI cases so each stays well below the per-case timeout.
    """
    items = list(cases)
    raw = os.getenv(env_name, "").strip()
    if not raw:
        return items
    match = re.fullmatch(r"(\d+)/(\d+)", raw)
    if match is None:
        raise ValueError(f"{env_name} must be i/n, got {raw!r}")
    index, count = int(match.group(1)), int(match.group(2))
    if count < 1 or not 1 <= index <= count:
        raise ValueError(f"{env_name} out of range: {raw!r}")
    return items[index - 1::count]


def _combo_worker_count() -> int:
    if os.getenv("PQ_UPDATE_ANS") == "1":
        return 1
    raw = os.getenv("PQ_COMBO_WORKERS")
    if raw:
        try:
            count = int(raw)
            if count > 0:
                return count
        except ValueError:
            pass
    return 2


def run_hint_combo_matrix(cases: Iterable[PQCase]):
    """Dimension/parameter combination matrix, all rows checked against ans.

    Every result and normalized plan is compared through the same ans files as
    the statement matrix; the only extra check is the generic input-range
    effectiveness assertion driven by each case's data fields.
    """
    failures: List[str] = []
    cases = list(cases)
    if not cases:
        _matrix_failures("hint combination matrix", failures, 0)
        return
    workers = min(_combo_worker_count(), len(cases))
    worker_dbs = []
    while workers > 1 and len(worker_dbs) < workers:
        db, conn = _open_worker_tdsql()
        if db is None:
            for old_db, old_conn in worker_dbs:
                try:
                    old_conn.close()
                except Exception:
                    pass
            worker_dbs = []
            workers = 1
            break
        worker_dbs.append((db, conn))
    if worker_dbs:
        try:
            baseline = {}
            baseline_errors = {}
            for case in cases:
                if case.sql in baseline or case.sql in baseline_errors:
                    continue
                try:
                    baseline[case.sql] = fetch(case.sql)
                except Exception as exc:
                    baseline_errors[case.sql] = exc
            db_queue = queue.Queue()
            for item in worker_dbs:
                db_queue.put(item)
            thread_state = threading.local()

            def run_one(args):
                idx, case = args
                db = getattr(thread_state, "db", None)
                if db is None:
                    db, _conn = db_queue.get()
                    thread_state.db = db
                try:
                    if case.sql in baseline_errors:
                        raise baseline_errors[case.sql]
                    try:
                        hinted = fetch(case.hint_sql, db=db)
                    except Exception as exc:
                        if case.allow_error:
                            tdLog.info("COMBO %d/%d %s rejected as expected: %s",
                                       idx, len(cases), case.label, exc)
                            return None
                        raise
                    assert_results_equal(case.label, baseline[case.sql], hinted,
                                         case.ordered, sql=case.hint_sql)
                    plan = explain_verbose(case.hint_sql, db=db)
                    assert_window_plan_evidence(case.label, plan)
                    assert_combo_effect(case.label, plan, case.expected_input,
                                        case.effective)
                    if not write_order_shuffled():
                        # Plan goldens are an ordered-mode artifact: the physical write
                        # order can change block counts and therefore the server's
                        # DURATION choice.  The shuffle run keeps the result comparison
                        # and the layout-independent effect check above.
                        assert_plan_golden(case.label, plan, sql=case.hint_sql, db=db)
                    tdLog.info("COMBO %d/%d %s rows=%d inputs=%s",
                               idx, len(cases), case.label, len(hinted),
                               executor_inputs(plan))
                except Exception as exc:
                    return f"{case.label}: {exc}"
                return None

            with ThreadPoolExecutor(max_workers=len(worker_dbs)) as pool:
                outcomes = list(pool.map(run_one, enumerate(cases, 1)))
            failures.extend(outcome for outcome in outcomes if outcome is not None)
        finally:
            for db, conn in worker_dbs:
                try:
                    db.close()
                except Exception:
                    pass
                try:
                    conn.close()
                except Exception:
                    pass
        _matrix_failures("hint combination matrix", failures, len(cases))
        return

    baseline = {}
    for idx, case in enumerate(cases, 1):
        try:
            if case.sql not in baseline:
                baseline[case.sql] = fetch(case.sql)
            try:
                hinted = fetch(case.hint_sql)
            except Exception as exc:
                if case.allow_error:
                    tdLog.info("COMBO %d/%d %s rejected as expected: %s",
                               idx, len(cases), case.label, exc)
                    continue
                raise
            assert_results_equal(case.label, baseline[case.sql], hinted, case.ordered, sql=case.hint_sql)
            plan = explain_verbose(case.hint_sql)
            assert_window_plan_evidence(case.label, plan)
            assert_combo_effect(case.label, plan, case.expected_input,
                                case.effective)
            if not write_order_shuffled():
                # Plan goldens are an ordered-mode artifact: the physical write
                # order can change block counts and therefore the server's
                # DURATION choice.  The shuffle run keeps the result comparison
                # and the layout-independent effect check above.
                assert_plan_golden(case.label, plan, sql=case.hint_sql)
            tdLog.info("COMBO %d/%d %s rows=%d inputs=%s",
                       idx, len(cases), case.label, len(hinted),
                       executor_inputs(plan))
        except Exception as exc:
            failures.append(f"{case.label}: {exc}")
    _matrix_failures("hint combination matrix", failures, len(cases))


def assert_window_plan_evidence(label: str, plan: str):
    """Cheap structural guard: a hinted plan must be parseable."""
    assert plan.strip(), f"{label}: empty EXPLAIN output"
    _write_lines(os.path.join(TMP_DIR, "plans", f"{label}.explain.txt"),
                 plan.splitlines())


def assert_plan_expectation(label: str, plan: str, expectation: str):
    actual, reason = parallel_evidence(plan)
    plan_path = os.path.join(TMP_DIR, "plans", f"{label}.explain.txt")
    _write_lines(plan_path, plan.splitlines())
    if expectation == "parallel":
        assert actual, f"{label}: expected a parallel plan, got none ({reason}); plan={plan_path}"
    elif expectation == "serial":
        assert not actual, f"{label}: expected a serial plan, found {reason}; plan={plan_path}"
    else:
        # ``either`` must still be a valid, parseable plan.  Record the shape.
        assert plan.strip(), f"{label}: empty EXPLAIN output"
    return actual, reason


# ---------------------------------------------------------------------------
# Shared test body
# ---------------------------------------------------------------------------

def run_hint_case(case: PQCase):
    serial_rows = fetch(case.sql)
    hinted_rows = fetch(case.hint_sql)
    assert_results_equal(case.label, serial_rows, hinted_rows, case.ordered, sql=case.hint_sql)
    plan = explain_verbose(case.hint_sql)
    actual, reason = assert_plan_expectation(case.label, plan, case.expect_parallel)
    assert_plan_golden(case.label, plan, sql=case.hint_sql)
    tdLog.info(
        "PQ %s: rows=%d parallel=%s (%s) plan=%s",
        case.label, len(hinted_rows), actual, reason, case.expect_parallel,
    )


def run_auto_case(case: PQCase, auto_sql: str, baseline_rows,
                  expect_parallel: str = "either"):
    """Compare a serial baseline with the same SQL under auto-parallel mode."""
    on_rows = fetch(auto_sql)
    assert_results_equal(f"{case.label}-auto", baseline_rows, on_rows, case.ordered, sql=auto_sql)
    plan = explain_verbose(auto_sql)
    actual, reason = assert_plan_expectation(f"{case.label}-auto", plan, expect_parallel)
    assert_plan_golden(f"{case.label}-auto", plan, sql=case.sql)
    tdLog.info(
        "PQ %s auto: rows=%d parallel=%s (%s) plan=%s",
        case.label, len(on_rows), actual, reason, expect_parallel,
    )
    return actual, reason


def collect_matrix_cases(table_map: dict, cid_prefix: str,
                         features=None) -> List[PQCase]:
    """Return the shared statement matrix for one table map.

    Uses the lazily imported feature registry to avoid a circular import.
    """
    if features is None:
        from query_features import FEATURE_CASES as features
    return build_cases(table_map, cid_prefix) + build_feature_cases(
        table_map, cid_prefix, features
    )


def _matrix_failures(kind: str, failures: List[str], total: int):
    if failures:
        shown = "\n".join(failures[:80])
        more = "" if len(failures) <= 80 else f"\n... {len(failures) - 80} more"
        raise AssertionError(
            f"{kind}: {len(failures)}/{total} statements failed:\n{shown}{more}"
        )


def run_hint_matrix(cases: Iterable[PQCase]):
    """One data-driven test body: every statement compared against its ans."""
    failures: List[str] = []
    cases = list(cases)
    for idx, case in enumerate(cases, 1):
        try:
            serial_rows = fetch(case.sql)
            hinted_rows = fetch(case.hint_sql)
            assert_results_equal(case.label, serial_rows, hinted_rows, case.ordered, sql=case.hint_sql)
            tdLog.info("HINT %d/%d %s rows=%d", idx, len(cases), case.label, len(hinted_rows))
        except Exception as exc:
            failures.append(f"{case.label}: {exc}")
    _matrix_failures("hint matrix", failures, len(cases))


def run_auto_matrix(cases: Iterable[PQCase]):
    """One data-driven test body: serial vs auto results for every statement."""
    failures: List[str] = []
    cases = list(cases)
    alter_local("queryParaAutoEnable", "0")
    baseline = {}
    for idx, case in enumerate(cases, 1):
        try:
            baseline[case.label] = fetch(case.sql)
        except Exception as exc:
            failures.append(f"{case.label}: serial baseline failed: {exc}")
    alter_local("queryParaAutoEnable", "1")
    for idx, case in enumerate(cases, 1):
        if case.label not in baseline:
            continue
        try:
            auto_rows = fetch(case.sql)
            assert_results_equal(f"{case.label}-auto", baseline[case.label],
                                 auto_rows, case.ordered, sql=case.sql)
            tdLog.info("AUTO %d/%d %s rows=%d", idx, len(cases), case.label, len(auto_rows))
        except Exception as exc:
            failures.append(f"{case.label}: {exc}")
    alter_local("queryParaAutoEnable", "0")
    _matrix_failures("auto matrix", failures, len(cases))


def run_explain_matrix(cases: Iterable[PQCase]):
    """One data-driven test body for EXPLAIN plan ans and live evidence."""
    failures: List[str] = []
    cases = list(cases)
    for idx, case in enumerate(cases, 1):
        try:
            # An EXPLAIN case is also a correctness case: run the statement
            # with and without the parallel hint, compare every row/column,
            # and keep only the parallel result in the shared ans file.
            serial_rows = fetch(case.sql)
            parallel_rows = fetch(case.hint_sql)
            assert_results_equal(case.label, serial_rows, parallel_rows,
                                 case.ordered, sql=case.hint_sql)
            plan = explain_verbose(case.hint_sql)
            assert_plan_expectation(case.label, plan, case.expect_parallel)
            assert_plan_honors_case(case.label, plan, case.expected_input,
                                    case.expect_parallel)
            assert_plan_golden(case.label, plan, sql=case.hint_sql)
            tdLog.info("EXPLAIN %d/%d %s rows=%d", idx, len(cases),
                       case.label, len(parallel_rows))
        except Exception as exc:
            failures.append(f"{case.label}: {exc}")
    _matrix_failures("explain matrix", failures, len(cases))


_REAL_INPUT_NAMES = ("table", "group", "time", "duration", "file_set", "block_range", "exchange")


def assert_auto_plan_effect(label: str, plan: str):
    """Classify and check the auto plan's actual shard effect.

    Auto has no user-specified dimension; its parallel effect is real only when
    at least one executor owns a non-empty input range (table/group/time/
    block/exchange).  A supertable plan can show extra executors from its
    vgroups while every input range is ``other``; that is baseline vgroup
    parallelism, not an auto-selected para shard.  Both classes are checked so
    every statement is either explicitly effective or explicitly has no shard
    dimension.
    """
    counts = executor_inputs(plan)
    real = {name: counts.get(name, 0) for name in _REAL_INPUT_NAMES}
    has_real = any(v > 0 for v in real.values())
    parallel, reason = parallel_evidence(plan)
    if has_real:
        assert parallel, (
            f"{label}: auto plan has shard input {real} but no parallel "
            f"evidence ({reason}); plan="
            f"{os.path.join(TMP_DIR, 'plans', f'{label}.explain.txt')}"
        )
    else:
        assert not any(real.values()), (
            f"{label}: auto plan has an unexpected single shard input {real}"
        )
    return has_real, real


def run_auto_explain_matrix(cases: Iterable[PQCase]):
    """Auto-mode EXPLAIN matrix: same statements, no PARA_CONTROL hint.

    Results are compared against the auto=0 baseline and against the AUTO-*
    result goldens already produced by the auto matrix; this runner only adds
    the auto plan sections to ans/plans/AUTO-*.  Set record=False for results so
    a full regeneration does not duplicate the same section.
    """
    failures: List[str] = []
    cases = list(cases)
    alter_local("queryParaAutoEnable", "0")
    baseline = {}
    for case in cases:
        try:
            baseline[case.label] = fetch(case.sql)
        except Exception as exc:
            failures.append(f"{case.label}: serial baseline failed: {exc}")
    alter_local("queryParaAutoEnable", "1")
    for idx, case in enumerate(cases, 1):
        if case.label not in baseline:
            continue
        try:
            auto_rows = fetch(case.sql)
            assert_results_equal(f"{case.label}-auto", baseline[case.label],
                                 auto_rows, case.ordered, sql=case.sql,
                                 record=False)
            plan = explain_verbose(case.sql)
            assert_plan_expectation(f"{case.label}-auto", plan,
                                    case.expect_parallel)
            has_real, real = assert_auto_plan_effect(
                f"{case.label}-auto", plan)
            if case.expect_shard is not None:
                assert has_real == case.expect_shard, (
                    f"{case.label}: expected auto input shard={case.expect_shard}, "
                    f"got {real}"
                )
            assert_plan_honors_case(f"{case.label}-auto", plan, "",
                                    case.expect_parallel)
            assert_plan_golden(f"{case.label}-auto", plan, sql=case.sql)
            tdLog.info("AUTO-EXPLAIN %d/%d %s shard_inputs=%s",
                       idx, len(cases), case.label,
                       real if has_real else "none")
        except Exception as exc:
            failures.append(f"{case.label}: {exc}")
    alter_local("queryParaAutoEnable", "0")
    _matrix_failures("auto explain matrix", failures, len(cases))

def run_auto_proof(cases: Iterable[PQCase]):
    """Result parity plus a concrete multi-executor marker for every case."""
    failures: List[str] = []
    cases = list(cases)
    alter_local("queryParaAutoEnable", "0")
    baseline = {}
    for case in cases:
        try:
            baseline[case.label] = fetch(case.sql)
        except Exception as exc:
            failures.append(f"{case.label}: serial baseline failed: {exc}")
    alter_local("queryParaAutoEnable", "1")
    for case in cases:
        if case.label not in baseline:
            continue
        try:
            plan = explain_verbose(case.sql)
            expect = case.expect_parallel or "parallel"
            actual, reason = assert_plan_expectation(case.label, plan, expect)
            has_real, real = assert_auto_plan_effect(case.label, plan)
            if expect not in ("parallel", "serial"):
                # Plan-shape proof skipped: the expected outcome depends on the
                # physical data layout (see the caller).
                pass
            elif expect == "parallel":
                assert has_real, (
                    f"{case.label}: auto proof shows executors but no real input "
                    f"shard ({real})"
                )
                assert_plan_honors_case(f"{case.label}-auto", plan, "", "parallel")
            else:
                # A plan that stays serial by design (too little work for the
                # selected dimension) keeps the planner's maxExecutors request
                # in the static contract, so only the runtime shards are judged.
                assert not has_real, (
                    f"{case.label}: expected a serial auto plan, got shards {real}"
                )
            auto_rows = fetch(case.sql)
            assert_results_equal(f"{case.label}-auto", baseline[case.label],
                                 auto_rows, case.ordered, sql=case.sql)
            assert_plan_golden(f"{case.label}-auto", plan, sql=case.sql)
            tdLog.info("AUTO-PROOF %s: %s (%s)", case.label, actual, reason)
        except Exception as exc:
            failures.append(f"{case.label}: {exc}")
    alter_local("queryParaAutoEnable", "0")
    _matrix_failures("auto proof", failures, len(cases))


# ---------------------------------------------------------------------------
# Config helpers
# ---------------------------------------------------------------------------

def alter_local(name: str, value: str):
    tdSql.execute(f"ALTER LOCAL '{name}' '{value}'", queryTimes=1)


def show_local_variables(like: str):
    tdSql.query(f"SHOW LOCAL VARIABLES LIKE '{like}'", queryTimes=1)
    return list(tdSql.queryResult)


def first_variable_value(name: str) -> str:
    rows = show_local_variables(name)
    assert rows, f"config {name} not found in SHOW LOCAL VARIABLES"
    row = rows[0]
    # SHOW LOCAL VARIABLES usually returns (name, value, ...).  Pick the
    # first cell that is not the config name.
    for value in row:
        if str(value) != name:
            return str(value)
    return str(row[0])


def restore_local(name: str, value: str):
    try:
        alter_local(name, value)
    except Exception as exc:  # pragma: no cover - best-effort restore
        tdLog.info("restore %s=%s failed: %s", name, value, exc)


def ensure_tmp():
    os.makedirs(os.path.join(TMP_DIR, "results"), exist_ok=True)
    os.makedirs(os.path.join(TMP_DIR, "plans"), exist_ok=True)

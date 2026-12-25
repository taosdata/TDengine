# Copyright (c) 2026 TAOS Data, Inc.
#
# SPDX-License-Identifier: AGPL-3.0-or-later
#
# Shared deterministic data sets and exact Python oracles for the recent parallel
# join / time-partition / dense-aggregate / multi-stage query features.  These
# tests do not rely on stored EXPLAIN or result goldens: every parallel result is
# checked against an independently computed expected value and against the serial
# baseline.

from __future__ import annotations

import datetime
from typing import Iterable, List, Sequence, Tuple

import parallel_query_common as pq
from new_test_framework.utils import tdLog, tdSql

BASE_TS = 1_735_689_600_000  # 2025-01-01 00:00:00 UTC in ms
FEATURE_DB = "pq_feature"
HINT_DB = "pq_hint"

T_ROW_COUNT = 1200
ST_CHILDREN = 4
ST_ROWS = 40

# Rows of the normal table t: (ts, id, k, v).  k and v contain deterministic
# NULLs, negative values and repeated keys for grouping.
T_ROWS = [
    (
        BASE_TS + i * 1000,
        i,
        None if i % 37 == 0 else (i % 10) - 4,
        None if i % 41 == 0 else float((i % 97) - 30),
    )
    for i in range(T_ROW_COUNT)
]

ST_GID = [j % 2 for j in range(ST_CHILDREN)]

# Rows of the stable st: every child holds the same timestamp grid, with two
# children per tag group so tag-equality joins create multiple table pairs.
ST_ROWS_DATA = [
    (
        BASE_TS + r * 1000,
        j * 1000 + r,
        (j * 3 + r) % 7 - 3,
        None if (j + r) % 11 == 0 else float((j * 5 + r) % 23 - 11),
        ST_GID[j],
        j,
    )
    for j in range(ST_CHILDREN)
    for r in range(ST_ROWS)
]

# Dense-group aggregate input: (ts, id, g, d).  Group g == 7 has only NULL d to
# exercise an all-NULL SUM; g is NULL on one row in 23 and d on one row in 13.
DENSE_ROWS = []
for i in range(220):
    g = None if i % 23 == 0 else i % 11
    if g == 7 or i % 13 == 0:
        d = None
    else:
        d = float((i % 29) - 14)
    DENSE_ROWS.append((BASE_TS + i * 1000, i, g, d))


def canon_value(value):
    if value is None:
        return "NULL"
    if isinstance(value, datetime.datetime):
        value = value.replace(tzinfo=None)
        return value.strftime("%Y-%m-%d %H:%M:%S")
    if isinstance(value, float):
        return format(value, ".9g")
    return str(value)


def canon_rows(rows: Iterable[Sequence], ordered: bool = True) -> List[Tuple[str, ...]]:
    out = [tuple(canon_value(v) for v in row) for row in rows]
    return out if ordered else sorted(out)


def fetch(sql: str):
    return pq.fetch(sql)


def assert_same_rows(label: str, actual, expected, ordered: bool = True):
    actual_rows = canon_rows(actual, ordered)
    expected_rows = canon_rows(expected, ordered)
    if actual_rows != expected_rows:
        diff_actual = [r for r in actual_rows if r not in expected_rows][:5]
        diff_expected = [r for r in expected_rows if r not in actual_rows][:5]
        raise AssertionError(
            f"{label}: result mismatch\n"
            f"actual ({len(actual_rows)} rows), first unexpected: {diff_actual}\n"
            f"expected ({len(expected_rows)} rows), first missing: {diff_expected}")
    return actual_rows


def assert_query_matches(label: str, sql: str, expected, ordered: bool = True):
    rows = fetch(sql)
    assert_same_rows(label, rows, expected, ordered)
    return rows


def insert_values(table: str, values: Sequence[str], batch: int = 200):
    for start in range(0, len(values), batch):
        tdSql.execute(f"INSERT INTO {table} VALUES " + ",".join(values[start:start + batch]))


def _sql_literal(value):
    if value is None:
        return "NULL"
    if isinstance(value, str):
        return "'" + value.replace("'", "''") + "'"
    return str(value)


def setup_feature_db(db: str = FEATURE_DB):
    tdSql.execute(f"DROP DATABASE IF EXISTS {db}", queryTimes=1)
    tdSql.execute(f"CREATE DATABASE {db} PRECISION 'ms' VGROUPS 2 DURATION 1h")
    tdSql.execute(f"USE {db}")
    tdSql.execute("CREATE TABLE t (ts TIMESTAMP, id INT, k INT, v DOUBLE)")
    insert_values(
        "t",
        [
            f"({ts},{rid},{_sql_literal(k)},{_sql_literal(v)})"
            for ts, rid, k, v in T_ROWS
        ],
    )
    tdSql.execute(
        "CREATE STABLE st (ts TIMESTAMP, id INT, k INT, v DOUBLE) TAGS (gid INT)"
    )
    for j in range(ST_CHILDREN):
        tdSql.execute(f"CREATE TABLE s{j} USING st TAGS ({ST_GID[j]})")
        rows = [r for r in ST_ROWS_DATA if r[5] == j]
        insert_values(
            f"s{j}",
            [
                f"({ts},{rid},{_sql_literal(k)},{_sql_literal(v)})"
                for ts, rid, k, v, _gid, _j in rows
            ],
        )
    tdSql.execute("CREATE TABLE td (ts TIMESTAMP, id INT, g INT, d DOUBLE)")
    insert_values(
        "td",
        [
            f"({ts},{rid},{_sql_literal(g)},{_sql_literal(d)})"
            for ts, rid, g, d in DENSE_ROWS
        ],
    )
    tdSql.execute(f"FLUSH DATABASE {db}")
    assert int(fetch(f"SELECT COUNT(*) FROM {db}.t")[0][0]) == T_ROW_COUNT
    assert int(fetch(f"SELECT COUNT(*) FROM {db}.st")[0][0]) == ST_CHILDREN * ST_ROWS
    assert int(fetch(f"SELECT COUNT(*) FROM {db}.td")[0][0]) == len(DENSE_ROWS)


def setup_hint_db(db: str = HINT_DB):
    setup_feature_db(db)


def teardown_db(db: str = FEATURE_DB):
    try:
        tdSql.execute(f"DROP DATABASE IF EXISTS {db}", queryTimes=1)
    except Exception as exc:  # pragma: no cover - best effort cleanup
        tdLog.info("drop %s failed: %s", db, exc)


def time_range(start_idx: int = 0, end_idx: int = T_ROW_COUNT, prefix: str = ""):
    col = f"{prefix}ts"
    return (f"{col} >= {BASE_TS + start_idx * 1000} AND "
            f"{col} < {BASE_TS + end_idx * 1000}")


def rows_in_range(start_idx: int, end_idx: int):
    return T_ROWS[start_idx:end_idx]


def make_manual_hint(sql: str, rules: str, dim: str = "time",
                     method: str = "range", n: int = 4,
                     output: str = "keep", fetch: str = "concurrent",
                     enabled: bool = True, force: bool = False,
                     adjust: bool = False, force_downstream: bool = False,
                     join: bool = False) -> str:
    return pq.make_hint(
        sql, rules, dim=dim, method=method, n=n, output=output,
        fetch=fetch, enabled=enabled, join=join, force=force,
        allow_adjust=adjust, force_downstream=force_downstream)


from contextlib import contextmanager


@contextmanager
def auto_parallel(enabled: bool):
    saved = pq.first_variable_value("queryParaAutoEnable")
    pq.alter_local("queryParaAutoEnable", "1" if enabled else "0")
    try:
        yield
    finally:
        pq.restore_local("queryParaAutoEnable", saved)


def explain_static(sql: str) -> str:
    rows = fetch("EXPLAIN VERBOSE TRUE " + sql)
    return "\n".join(str(r[0]) for r in rows)


def assert_plan_parallel(label: str, sql: str):
    plan = explain_static(sql)
    assert "Parallel:" in plan, f"{label}: hinted query did not produce a parallel plan:\n{plan}"
    return plan

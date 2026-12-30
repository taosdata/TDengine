#!/usr/bin/env python3
"""Collect per-operator cost measurements and fit the planner's static coefficients.

The tool creates a fixed dataset in a dedicated database, runs a small matrix of
single-task queries through EXPLAIN ANALYZE VERBOSE, parses the per-operator
compute/rows/blocks, fits a linear model per operator, and writes both the raw
measurements and a coefficients JSON that gen_coeff_header.py consumes.

It is product code: keep the dataset and the query matrix stable, and re-run it
when the hardware or software version changes.
"""

import argparse
import hashlib
import json
import math
import platform
import re
import statistics
import sys
import time
from typing import Dict, Iterable, List, Optional, Tuple

try:
    import taos
except ImportError:  # pragma: no cover - environment guard
    taos = None

NODE_LINE = re.compile(r"^(?P<indent> *)-> (?P<name>[^(]+)")
ROWS = re.compile(r"rows=(\d+)")
COLUMNS = re.compile(r"columns=(\d+)")
WIDTH = re.compile(r"width=(\d+)")
EXEC_COST = re.compile(
    r"Exec cost: compute=([0-9.]+) create=.* start=([0-9.]+) times=(\d+) "
    r"input_wait=([0-9.]+) output_wait=([0-9.]+)"
)
IO_COST = re.compile(r"I/O cost: total_blocks=(\d+)")
CHECK_ROWS = re.compile(r"check_rows=(\d+)")
EXEC_TIME = re.compile(r"Execution Time: ([0-9.]+) ms")

OP_MAP = {
    "Table Scan": "SCAN",
    "Tag Scan": "SCAN",
    "Systable Scan": "SCAN",
    "Projection": "PROJECT",
    "Aggregate": "AGG",
    "GroupAggregate": "AGG",
    "HashAggregate": "AGG",
    "Window": "WINDOW",
    "Interval": "WINDOW",
    "Sort": "SORT",
    "Join": "JOIN",
    "Hash Join": "JOIN",
    "Partition": "PARTITION",
    "Exchange": "EXCHANGE",
    "Merge": "MERGE",
}

ENUM = {
    "SCAN": "QUERY_NODE_LOGIC_PLAN_SCAN",
    "PROJECT": "QUERY_NODE_LOGIC_PLAN_PROJECT",
    "AGG": "QUERY_NODE_LOGIC_PLAN_AGG",
    "WINDOW": "QUERY_NODE_LOGIC_PLAN_WINDOW",
    "SORT": "QUERY_NODE_LOGIC_PLAN_SORT",
    "JOIN": "QUERY_NODE_LOGIC_PLAN_JOIN",
    "PARTITION": "QUERY_NODE_LOGIC_PLAN_PARTITION",
    "EXCHANGE": "QUERY_NODE_LOGIC_PLAN_EXCHANGE",
    "MERGE": "QUERY_NODE_LOGIC_PLAN_MERGE",
    "INDEF_ROWS_FUNC": "QUERY_NODE_LOGIC_PLAN_INDEF_ROWS_FUNC",
    "INTERP_FUNC": "QUERY_NODE_LOGIC_PLAN_INTERP_FUNC",
}

DEFAULT_OPS = {
    "SCAN": (0.050, 5.000, 20.000),
    "PROJECT": (0.010, 1.000, 5.000),
    "AGG": (0.050, 0.200, 10.000),
    "WINDOW": (0.050, 0.100, 10.000),
    "SORT": (0.200, 4.000, 20.000),
    "JOIN": (0.100, 4.000, 30.000),
    "PARTITION": (0.020, 2.000, 10.000),
    "EXCHANGE": (0.000, 5.000, 10.000),
    "MERGE": (0.020, 2.000, 10.000),
    "INDEF_ROWS_FUNC": (0.020, 2.000, 10.000),
    "INTERP_FUNC": (0.020, 2.000, 10.000),
}

QUERIES = [
    ("scan_all", "SELECT v FROM cb_st WHERE v >= -1"),
    ("filter_10", "SELECT v FROM cb_st WHERE v >= 90"),
    ("global_agg", "SELECT COUNT(*), SUM(v) FROM cb_st"),
    ("group_agg", "SELECT k, COUNT(*) FROM cb_st GROUP BY k"),
    ("window_1s", "SELECT _wstart, COUNT(*) FROM cb_st INTERVAL(1s)"),
    ("sort_limit", "SELECT v FROM cb_st ORDER BY v LIMIT 10"),
]


def connect(args):
    if taos is None:
        raise RuntimeError("python taos connector is required")
    kwargs = {"host": args.host}
    if args.config:
        kwargs["config"] = args.config
    if args.user:
        kwargs["user"] = args.user
    if args.password:
        kwargs["password"] = args.password
    return taos.connect(**kwargs)


def exec_sql(cur, sql, fetch=False):
    cur.execute(sql)
    return cur.fetchall() if fetch else None


def create_dataset(cur, tables: int, rows: int, recreate: bool):
    if recreate:
        exec_sql(cur, "DROP DATABASE IF EXISTS costbench")
    exec_sql(cur, "CREATE DATABASE IF NOT EXISTS costbench KEEP 3650")
    exec_sql(cur, "USE costbench")
    exec_sql(cur, "CREATE STABLE IF NOT EXISTS cb_st (ts TIMESTAMP, v DOUBLE, k INT) TAGS (t INT)")
    for i in range(tables):
        exec_sql(cur, f"CREATE TABLE IF NOT EXISTS cb_t{i} USING cb_st TAGS ({i})")
    count = exec_sql(cur, "SELECT COUNT(*) FROM cb_st", fetch=True)[0][0]
    if count > 0:
        return
    base = 1700000000000
    for i in range(tables):
        values = []
        for r in range(rows):
            ts = base + r * 1000
            values.append(f"({ts}, {float(r)}, {r % 10})")
        for start in range(0, len(values), 500):
            chunk = ",".join(values[start:start + 500])
            exec_sql(cur, f"INSERT INTO cb_t{i} VALUES {chunk}")


def parse_explain(lines: Iterable[str]) -> Tuple[List[dict], Optional[float]]:
    nodes: List[dict] = []
    current = None
    exec_time = None
    for raw in lines:
        line = raw.rstrip("\n")
        m = NODE_LINE.match(line)
        if m:
            name = m.group("name").strip().split(" on ")[0]
            current = {
                "indent": len(m.group("indent")),
                "name": name,
                "rows": 0,
                "columns": 0,
                "width": 0,
                "compute_ms": None,
                "start_ms": None,
                "times": None,
                "input_wait_ms": None,
                "output_wait_ms": None,
                "blocks": 0,
                "check_rows": 0,
            }
            for regex, key in ((ROWS, "rows"), (COLUMNS, "columns"), (WIDTH, "width")):
                mm = regex.search(line)
                if mm:
                    current[key] = int(mm.group(1))
            nodes.append(current)
            continue
        if current is not None:
            mm = EXEC_COST.search(line)
            if mm:
                current["compute_ms"] = float(mm.group(1))
                current["start_ms"] = float(mm.group(2))
                current["times"] = int(mm.group(3))
                current["input_wait_ms"] = float(mm.group(4))
                current["output_wait_ms"] = float(mm.group(5))
                continue
            mm = IO_COST.search(line)
            if mm:
                current["blocks"] = int(mm.group(1))
                continue
            mm = CHECK_ROWS.search(line)
            if mm:
                current["check_rows"] = int(mm.group(1))
                continue
        mm = EXEC_TIME.search(line)
        if mm:
            exec_time = float(mm.group(1))
    return nodes, exec_time


def collect(cur, repeats: int) -> List[dict]:
    measurements = []
    for key, sql in QUERIES:
        samples = []
        for attempt in range(repeats + 1):
            started = time.perf_counter()
            rows = exec_sql(cur, f"EXPLAIN ANALYZE VERBOSE true {sql}", fetch=True)
            elapsed = (time.perf_counter() - started) * 1000.0
            nodes, exec_ms = parse_explain([r[0] for r in rows])
            if attempt == 0:
                continue  # warm-up
            samples.append({"nodes": nodes, "exec_ms": exec_ms, "wall_ms": elapsed})
        if not samples:
            continue
        median = statistics.median(s["wall_ms"] for s in samples)
        representative = min(samples, key=lambda s: abs(s["wall_ms"] - median))
        measurements.append({
            "query": key,
            "sql": sql,
            "wall_ms": median,
            "exec_ms": representative["exec_ms"],
            "nodes": representative["nodes"],
        })
    return measurements


def child_rows(nodes: List[dict], index: int) -> int:
    node = nodes[index]
    for nxt in nodes[index + 1:]:
        if nxt["indent"] > node["indent"]:
            return int(nxt["rows"])
        if nxt["indent"] <= node["indent"]:
            break
    return int(node["rows"])


def solve_n(m: List[List[float]], b: List[float], n: int) -> Optional[List[float]]:
    a = [row[:] + [b[i]] for i, row in enumerate(m)]
    for col in range(n):
        pivot = max(range(col, n), key=lambda r: abs(a[r][col]))
        if abs(a[pivot][col]) < 1e-12:
            return None
        a[col], a[pivot] = a[pivot], a[col]
        div = a[col][col]
        for j in range(col, n + 1):
            a[col][j] /= div
        for r in range(n):
            if r == col:
                continue
            factor = a[r][col]
            for j in range(col, n + 1):
                a[r][j] -= factor * a[col][j]
    return [a[i][n] for i in range(n)]


def fit(measurements: List[dict]) -> Dict[str, Tuple[float, float, float]]:
    samples: Dict[str, List[Tuple[float, float, float]]] = {}
    for m in measurements:
        nodes = m["nodes"]
        for i, node in enumerate(nodes):
            op = OP_MAP.get(node["name"])
            if op is None or node["compute_ms"] is None:
                continue
            x1 = max(float(node["check_rows"] or child_rows(nodes, i) or node["rows"]), 1.0)
            if op in ("AGG", "WINDOW"):
                x2 = float(max(node["rows"], 1))
            elif op in ("SCAN", "EXCHANGE", "MERGE"):
                x2 = float(max(node["blocks"], 1))
            else:
                x2 = 0.0
            y = node["compute_ms"] * 1000.0
            samples.setdefault(op, []).append((x1, x2, y))

    fitted: Dict[str, Tuple[float, float, float]] = {}
    for op, data in samples.items():
        uses_second = op in ("AGG", "WINDOW", "SCAN", "EXCHANGE", "MERGE")
        n = 3 if uses_second else 2
        if len(data) < n:
            continue
        m = [[0.0] * n for _ in range(n)]
        b = [0.0] * n
        for x1, x2, y in data:
            feats = [x1, x2, 1.0] if uses_second else [x1, 1.0]
            for i in range(n):
                b[i] += feats[i] * y
                for j in range(n):
                    m[i][j] += feats[i] * feats[j]
        sol = solve_n(m, b, n)
        if sol is None:
            continue
        row = max(sol[0], 0.0)
        second = max(sol[1], 0.0) if uses_second else 0.0
        startup = max(sol[n - 1], 0.0)
        fitted[op] = (row, second, startup)
    return fitted


def build_coeffs(fitted: Dict[str, Tuple[float, float, float]], env: str) -> dict:
    ops = []
    for op, enum_name in ENUM.items():
        row, second, startup = fitted.get(op, DEFAULT_OPS[op])
        ops.append({
            "opType": enum_name,
            "usPerInputRow": round(row, 6),
            "usPerOutputRow": 0.0,
            "usPerBlock": round(second, 6) if op in ("SCAN", "EXCHANGE", "MERGE") else 0.0,
            "usPerGroup": round(second, 6) if op in ("AGG", "WINDOW") else 0.0,
            "startupUs": round(startup, 6),
            "memBytesPerRow": 0.0,
            "defaultSelectivity": 0.5 if op == "PROJECT" else 1.0,
            "defaultExpansion": 1.0,
        })
    return {
        "version": 1,
        "envHash": int.from_bytes(hashlib.sha256(env.encode("utf-8")).digest()[:8], "big") >> 1,
        "env": env,
        "policy": {
            "startupTaskUs": 200.0,
            "startupParaUs": 50.0,
            "handoffLocalUsPerBlock": 0.5,
            "handoffCopyUsPerBlock": 2.0,
            "handoffCopyUsPerByte": 0.001,
            "handoffNetUsPerBlock": 10.0,
            "handoffNetUsPerByte": 0.010,
            "netRttUs": 200.0,
            "targetRowsPerPara": 100000.0,
            "cutMargin": 1.2,
            "minStageWorkUs": 50.0,
            "skewDefault": 1.2,
        },
        "ops": ops,
    }


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--host", default="127.0.0.1")
    parser.add_argument("--config", default=None)
    parser.add_argument("--user", default=None)
    parser.add_argument("--password", default=None)
    parser.add_argument("--tables", type=int, default=8)
    parser.add_argument("--rows", type=int, default=600)
    parser.add_argument("--repeats", type=int, default=3)
    parser.add_argument("--recreate", action="store_true")
    parser.add_argument("--measurements", default="costbench_measurements.json")
    parser.add_argument("--coeffs", default="costbench_coeffs.json")
    args = parser.parse_args()

    conn = connect(args)
    try:
        cur = conn.cursor()
        create_dataset(cur, args.tables, args.rows, args.recreate)
        measurements = collect(cur, args.repeats)
    finally:
        conn.close()

    env = f"{platform.platform()}|{platform.machine()}|py={sys.version.split()[0]}"
    coeffs = build_coeffs(fit(measurements), env)
    with open(args.measurements, "w", encoding="utf-8") as f:
        json.dump(measurements, f, indent=2, sort_keys=True)
    with open(args.coeffs, "w", encoding="utf-8") as f:
        json.dump(coeffs, f, indent=2, sort_keys=True)
    print(f"wrote {args.measurements} and {args.coeffs}")
    return 0


if __name__ == "__main__":
    sys.exit(main())

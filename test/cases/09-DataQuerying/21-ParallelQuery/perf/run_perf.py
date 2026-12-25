#!/usr/bin/env python3
"""Query-parallelism performance benchmark runner.

Runs the performance cases from TS sections 8.1-8.8 (``ts_cases.py``):

  S  serial       (no hint, queryParaAutoEnable=0)
  A  auto         (no hint, queryParaAutoEnable=1)
  H  manual hint  (PARA_CONTROL statement stored in the case, or serial when
                   the TS table records no effective hint)

Each statement invocation uses the committed native client ``fqbench.c`` and
the committed client configs (``cfg_serial`` / ``cfg_auto`` / ``cfg_manual``).
Results are appended to ``raw.jsonl``; ``summary.csv``, ``summary.json`` and a
printed table compare every case's median with the TS baseline values and check
rows/checksum parity across runs and modes.

The server must already be running with the committed ``cfg_server`` and with
the same ``TSDB_CRC_OFF`` setting as the client (the TS performance runs use
``TSDB_CRC_OFF=1`` on both sides).
"""

import argparse
import csv
import json
import os
import statistics
import subprocess
import sys
import tempfile
import time

from ts_cases import CASES, CASES_BY_KEY

HERE = os.path.dirname(os.path.abspath(__file__))
MODES = ("S", "A", "H")


def client_include_dir(build_dir: str) -> str:
    candidates = [
        os.path.abspath(os.path.join(build_dir, "..", "..", "source", "taos-community", "include", "client")),
        os.path.abspath(os.path.join(HERE, "..", "..", "..", "..", "..", "..", "include", "client")),
        os.path.abspath(os.path.join(HERE, "..", "..", "..", "..", "..", "..", "..", "source", "taos-community", "include", "client")),
    ]
    for candidate in candidates:
        if os.path.isfile(os.path.join(candidate, "taos.h")):
            return candidate
    raise SystemExit("cannot locate taos.h; pass --build-dir of a configured build tree")


def build_bench(build_dir: str, out_dir: str) -> str:
    os.makedirs(out_dir, exist_ok=True)
    target = os.path.join(out_dir, "fqbench")
    src = os.path.join(HERE, "fqbench.c")
    include = client_include_dir(build_dir)
    libdir = os.path.join(build_dir, "lib")
    cmd = [
        "cc", "-O2", "-I", include, src,
        "-L", libdir, "-ltaos", "-Wl,-rpath," + libdir,
        "-o", target,
    ]
    subprocess.run(cmd, check=True)
    return target


def add_hint(sql: str, hint):
    if hint is None:
        return sql
    if "/*+" in sql:
        return sql.replace("/*+", "/*+ " + hint + " ", 1)
    return sql.replace("SELECT", "SELECT /*+ " + hint + " */", 1)


def case_sql(case: dict, mode: str) -> str:
    if mode == "H":
        return add_hint(case["sql"], case["manual_hint"])
    return case["sql"]


def case_config(case_dir: str, mode: str) -> str:
    if mode == "A":
        return os.path.join(case_dir, "cfg_auto")
    if mode == "H":
        return os.path.join(case_dir, "cfg_manual")
    return os.path.join(case_dir, "cfg_serial")


def case_extra(case: dict, mode: str):
    if mode == "H":
        return list(case["manual_extra"])
    return list(case["auto_extra"])


def case_runs(case: dict, mode: str, override: int) -> int:
    if override > 0:
        return override
    if mode == "A":
        return int(case["auto_runs"])
    if mode == "H":
        return int(case["manual_runs"])
    return 1


def case_timeout(case: dict, mode: str, override: int) -> int:
    if override > 0:
        return override
    if mode == "A":
        return int(case["auto_timeout"])
    if mode == "H":
        return max(int(case["manual_timeout"]), 60)
    return 1200


def parse_result_line(stdout: str, sql_id: str):
    parsed = None
    for line in stdout.splitlines():
        parts = line.split(",")
        if len(parts) == 7 and parts[1] == sql_id:
            parsed = parts
    return parsed


def run_one(bench: str, cfg: str, sql: str, label: str, auto: bool,
            timeout: int, libdir: str, extra=None):
    """Run one statement once and return its timing/rows/checksum result.

    Kept compatible with the pq_12 smoke test: returns elapsed_us, secs,
    rows, checksum and status. ``timeout`` is in seconds.
    """
    fd, path = tempfile.mkstemp(prefix="fqbench-", suffix=".sql")
    try:
        with os.fdopen(fd, "w", encoding="utf-8") as f:
            f.write("q1|" + sql + "\n")
        cmd = [bench, "--config-dir", cfg, "--sql-file", path,
               "--runs", "1", "--warmup", "0", "--label", label]
        if auto:
            cmd += ["--auto", "1"]
        if extra:
            cmd += list(extra)
        env = dict(os.environ)
        env["LD_LIBRARY_PATH"] = libdir + (":" + env["LD_LIBRARY_PATH"] if env.get("LD_LIBRARY_PATH") else "")
        env["FQBENCH_TIMEOUT"] = str(max(1, int(timeout)))
        start = time.time()
        try:
            proc = subprocess.run(cmd, env=env, capture_output=True, text=True, timeout=timeout + 10)
            wall = time.time() - start
            rc = proc.returncode
            stdout, stderr = proc.stdout, proc.stderr
        except subprocess.TimeoutExpired:
            return {
                "elapsed_us": timeout * 1_000_000, "secs": float(timeout),
                "rows": "", "checksum": "", "status": "timeout",
                "rc": -999, "wall_s": round(time.time() - start, 3),
                "err": f"timeout after {timeout}s",
            }
        line = parse_result_line(stdout, "q1")
        if line is None:
            err = (stderr.strip().splitlines() or ["no output"])[-1]
            return {
                "elapsed_us": int(wall * 1_000_000), "secs": wall,
                "rows": "", "checksum": "", "status": "error:" + err[-300:],
                "rc": rc, "wall_s": round(wall, 3), "err": stderr[-300:],
            }
        return {
            "elapsed_us": int(line[3]), "secs": wall,
            "rows": line[4], "checksum": line[5],
            "status": "ok" if line[6] == "ok" else "error",
            "rc": rc, "wall_s": round(wall, 3), "err": stderr[-300:],
        }
    finally:
        try:
            os.unlink(path)
        except OSError:
            pass


def run_bench_file(bench: str, cfg: str, sql_file: str, label: str, auto: bool,
                   timeout: int, libdir: str, extra=None):
    """Like run_one but executes an already written SQL file (used by the TS runner)."""
    cmd = [bench, "--config-dir", cfg, "--sql-file", sql_file,
           "--runs", "1", "--warmup", "0", "--label", label]
    if auto:
        cmd += ["--auto", "1"]
    if extra:
        cmd += list(extra)
    env = dict(os.environ)
    env["LD_LIBRARY_PATH"] = libdir + (":" + env["LD_LIBRARY_PATH"] if env.get("LD_LIBRARY_PATH") else "")
    env["FQBENCH_TIMEOUT"] = str(max(1, int(timeout)))
    start = time.time()
    try:
        proc = subprocess.run(cmd, env=env, capture_output=True, text=True, timeout=timeout + 10)
        wall = time.time() - start
        rc = proc.returncode
        stdout, stderr = proc.stdout, proc.stderr
    except subprocess.TimeoutExpired:
        return {
            "elapsed_us": timeout * 1_000_000, "secs": float(timeout),
            "rows": "", "checksum": "", "status": "timeout",
            "rc": -999, "wall_s": round(time.time() - start, 3),
            "err": f"timeout after {timeout}s",
        }
    sql_id = os.path.splitext(os.path.basename(sql_file))[0]
    # run_one uses q1 as the SQL id; this helper writes "<case>|<sql>" so
    # the label must match the id passed on the file line.
    line = parse_result_line(stdout, sql_id)
    if line is None:
        err = (stderr.strip().splitlines() or ["no output"])[-1]
        return {
            "elapsed_us": int(wall * 1_000_000), "secs": wall,
            "rows": "", "checksum": "", "status": "error:" + err[-300:],
            "rc": rc, "wall_s": round(wall, 3), "err": stderr[-300:],
        }
    return {
        "elapsed_us": int(line[3]), "secs": wall,
        "rows": line[4], "checksum": line[5],
        "status": "ok" if line[6] == "ok" else "error",
        "rc": rc, "wall_s": round(wall, 3), "err": stderr[-300:],
    }


def baseline_for(case: dict, mode: str):
    if mode == "A":
        return case["ts_auto_ms"]
    if mode == "H":
        return case["ts_manual_ms"]
    return case["ts_serial_ms"]


def load_raw(path: str):
    records = {}
    if not os.path.exists(path):
        return records
    with open(path, encoding="utf-8") as f:
        for line in f:
            line = line.strip()
            if not line:
                continue
            rec = json.loads(line)
            records[(rec["key"], rec["mode"], int(rec["run"]))] = rec
    return records


def write_summary(records, out_dir: str, warn_pct: float):
    summary = []
    keys = sorted({k for k, _, _ in records}, key=lambda k: [c["key"] for c in CASES].index(k)
                  if k in CASES_BY_KEY else 9999)
    for key in keys:
        case = CASES_BY_KEY[key]
        mode_values = {}
        for mode in MODES:
            recs = sorted((r for (rk, rm, _), r in records.items() if rk == key and rm == mode),
                          key=lambda r: int(r["run"]))
            if not recs:
                continue
            ok = [r for r in recs if r.get("status") == "ok"]
            times = [r["elapsed_us"] / 1000.0 for r in ok if r.get("elapsed_us") is not None]
            med = statistics.median(times) if times else None
            base = baseline_for(case, mode)
            delta = ((med - base) / base * 100.0) if med is not None and base else None
            rows = sorted({r.get("rows") for r in recs if r.get("rows") not in (None, "")})
            checksums = sorted({r.get("checksum") for r in recs if r.get("checksum") not in (None, "")})
            statuses = sorted({r.get("status") for r in recs})
            bad = any(s != "ok" for s in statuses)
            if bad:
                verdict = "ERROR"
            elif len(rows) > 1 or len(checksums) > 1:
                verdict = "CHECKSUM_MISMATCH"
            elif delta is not None and delta > warn_pct:
                verdict = "SLOWER"
            else:
                verdict = "OK"
            row = {
                "key": key,
                "mode": mode,
                "runs_ok": len(ok),
                "runs_total": len(recs),
                "median_ms": round(med, 3) if med is not None else None,
                "min_ms": round(min(times), 3) if times else None,
                "max_ms": round(max(times), 3) if times else None,
                "baseline_ms": base,
                "delta_pct": round(delta, 1) if delta is not None else None,
                "rows": rows,
                "checksums": checksums,
                "statuses": statuses,
                "verdict": verdict,
            }
            summary.append(row)
            mode_values[mode] = row
        # Cross-mode parity: compare rows/checksums of all modes for this case.
        present = [m for m in MODES if m in mode_values]
        if len(present) > 1:
            sigs = {(tuple(mode_values[m]["rows"]), tuple(mode_values[m]["checksums"])) for m in present}
            if len(sigs) > 1:
                for m in present:
                    mode_values[m]["verdict"] = "MODE_MISMATCH"
    csv_path = os.path.join(out_dir, "summary.csv")
    json_path = os.path.join(out_dir, "summary.json")
    with open(csv_path, "w", newline="", encoding="utf-8") as f:
        writer = csv.DictWriter(f, fieldnames=[
            "key", "mode", "runs_ok", "runs_total", "median_ms", "min_ms", "max_ms",
            "baseline_ms", "delta_pct", "rows", "checksums", "statuses", "verdict"])
        writer.writeheader()
        for row in summary:
            writer.writerow(row)
    with open(json_path, "w", encoding="utf-8") as f:
        json.dump(summary, f, ensure_ascii=False, indent=1)
    return summary, csv_path, json_path


def print_summary(summary):
    print("\nKEY\tMODE\tOK\tMEDIAN_MS\tBASE_MS\tDELTA\tROWS\tVERDICT")
    for row in summary:
        print(f"{row['key']}\t{row['mode']}\t{row['runs_ok']}/{row['runs_total']}\t"
              f"{row['median_ms']}\t{row['baseline_ms']}\t"
              f"{row['delta_pct'] if row['delta_pct'] is not None else '-'}%\t"
              f"{row['rows'][0] if len(row['rows']) == 1 else row['rows']}\t{row['verdict']}")


def main():
    ap = argparse.ArgumentParser(description=__doc__,
                                 formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--build-dir", required=True,
                    help="build tree containing lib/libtaos.so")
    ap.add_argument("--modes", default="A,H", help="comma-separated modes: S,A,H (default A,H)")
    ap.add_argument("--cases", default="", help="comma-separated case keys (e.g. P1_sub,J1-1)")
    ap.add_argument("--runs", type=int, default=0, help="override runs per case/mode (default: TS protocol)")
    ap.add_argument("--timeout", type=int, default=0, help="override per-run timeout seconds")
    ap.add_argument("--out-dir", default="",
                    help="result directory (default perf/results/<timestamp>)")
    ap.add_argument("--resume", action="store_true", help="reuse completed runs in --out-dir/raw.jsonl")
    ap.add_argument("--warn-pct", type=float, default=10.0,
                    help="mark cases slower than baseline by this percent as SLOWER (default 10)")
    ap.add_argument("--fail-over-pct", type=float, default=0.0,
                    help="return nonzero if any case is slower than baseline by this percent")
    args = ap.parse_args()

    modes = [m.strip().upper() for m in args.modes.split(",") if m.strip()]
    for m in modes:
        if m not in MODES:
            raise SystemExit(f"invalid mode {m!r}; choose from S,A,H")
    selected = list(CASES)
    if args.cases:
        keys = [k.strip() for k in args.cases.split(",") if k.strip()]
        missing = [k for k in keys if k not in CASES_BY_KEY]
        if missing:
            raise SystemExit(f"unknown cases: {missing}")
        selected = [CASES_BY_KEY[k] for k in keys]

    out_dir = args.out_dir or os.path.join(HERE, "results", time.strftime("%Y%m%d-%H%M%S"))
    os.makedirs(out_dir, exist_ok=True)
    work_dir = os.path.join(out_dir, "sql")
    os.makedirs(work_dir, exist_ok=True)
    bench = build_bench(args.build_dir, out_dir)
    libdir = os.path.join(args.build_dir, "lib")
    raw_path = os.path.join(out_dir, "raw.jsonl")
    records = load_raw(raw_path) if args.resume else {}
    if not args.resume and os.path.exists(raw_path):
        os.unlink(raw_path)

    for case in selected:
        key = case["key"]
        for mode in modes:
            n_runs = case_runs(case, mode, args.runs)
            timeout = case_timeout(case, mode, args.timeout)
            cfg = case_config(HERE, mode)
            extra = case_extra(case, mode)
            sql = case_sql(case, mode)
            sql_file = os.path.join(work_dir, f"{key}.sql")
            with open(sql_file, "w", encoding="utf-8") as f:
                f.write(f"{key}|{sql}\n")
            for idx in range(n_runs):
                rk = (key, mode, idx)
                if args.resume and rk in records and records[rk].get("status") == "ok":
                    continue
                t0 = time.time()
                res = run_bench_file(bench, cfg, sql_file, key, False, timeout, libdir, extra)
                rec = {
                    "key": key, "mode": mode, "run": idx,
                    "elapsed_ms": round(res["elapsed_us"] / 1000.0, 3),
                    "elapsed_us": res["elapsed_us"],
                    "rows": res["rows"], "checksum": res["checksum"],
                    "status": res["status"], "rc": res["rc"],
                    "wall_s": res["wall_s"], "extra": extra,
                }
                records[rk] = rec
                with open(raw_path, "a", encoding="utf-8") as f:
                    f.write(json.dumps(rec) + "\n")
                print(f"{key:8s} {mode} run{idx + 1}/{n_runs} "
                      f"ms={rec['elapsed_ms']} rows={rec['rows']} ck={rec['checksum']} "
                      f"st={rec['status']} wall={rec['wall_s']} ({time.time() - t0:.1f}s)",
                      flush=True)
                if rec["status"] != "ok":
                    break

    summary, csv_path, json_path = write_summary(records, out_dir, args.warn_pct)
    print_summary(summary)
    print(f"\nRAW {raw_path}")
    print(f"CSV {csv_path}")
    print(f"JSON {json_path}")
    errors = [r for r in summary if r["verdict"] in ("ERROR", "CHECKSUM_MISMATCH", "MODE_MISMATCH")]
    slower = [r for r in summary if r["verdict"] == "SLOWER"]
    print(f"SUMMARY rows={len(summary)} errors={len(errors)} slower>{args.warn_pct:.0f}%={len(slower)}")
    if errors:
        for row in errors:
            print("ERROR_ROW", row, file=sys.stderr)
        return 1
    if args.fail_over_pct > 0:
        over = [r for r in summary if r["delta_pct"] is not None and r["delta_pct"] > args.fail_over_pct]
        if over:
            for row in over:
                print("REGRESSION", row, file=sys.stderr)
            return 2
    return 0


if __name__ == "__main__":
    raise SystemExit(main())

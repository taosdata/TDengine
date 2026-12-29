#!/usr/bin/env python3
"""Prepare the fq_sub / fq_super2 data sets for the TS performance suite.

Builds the committed ``fqwrite.c`` bulk writer, creates the schema in
``data/schema.sql`` and writes the two 1-billion-row data sets plus their
``wins`` tables. The data layout matches TS §7 so the performance cases can be
re-run on a fresh server:

  fq_sub.d0        1,000,000,000 rows (1 child table, cycles of 1000 rows)
  fq_sub.wins      100,000 external-window rows (cycle layout)
  fq_super2.st_super 1,000,000 child tables × 1000 rows = 1,000,000,000 rows
  fq_super2.wins   100,000 external-window rows (child layout)

The server must already be running (preferably with the committed
``cfg_server/taos.cfg`` and matching TSDB_CRC_OFF). A full write needs about
16 GiB of data space and a large WAL budget; use ``--data sub`` / ``--data
super`` to run one data set at a time.
"""

import argparse
import os
import subprocess
import sys
import time

HERE = os.path.dirname(os.path.abspath(__file__))


def client_include_dir(build_dir: str) -> str:
    for rel in (
        ("..", "..", "source", "taos-community", "include", "client"),
        ("..", "..", "include", "client"),
    ):
        candidate = os.path.abspath(os.path.join(build_dir, *rel))
        if os.path.isfile(os.path.join(candidate, "taos.h")):
            return candidate
    raise SystemExit("cannot locate taos.h; pass --build-dir of a configured build tree")


def build_writer(build_dir: str, out_dir: str) -> str:
    os.makedirs(out_dir, exist_ok=True)
    target = os.path.join(out_dir, "fqwrite")
    src = os.path.join(HERE, "fqwrite.c")
    include = client_include_dir(build_dir)
    libdir = os.path.join(build_dir, "lib")
    cmd = [
        "cc", "-O2", "-I", include, src,
        "-L", libdir, "-ltaos", "-Wl,-rpath," + libdir,
        "-lpthread", "-o", target,
    ]
    subprocess.run(cmd, check=True)
    return target


def run_cmd(cmd, env=None):
    print("+", " ".join(cmd), flush=True)
    proc = subprocess.run(cmd, env=env)
    if proc.returncode != 0:
        raise SystemExit(f"command failed ({proc.returncode}): {' '.join(cmd)}")


def run_sql_file(sql_file: str, taos_bin: str, config_dir: str, env):
    print(f"+ {taos_bin} -c {config_dir} -f {sql_file}", flush=True)
    proc = subprocess.run([taos_bin, "-c", config_dir, "-f", sql_file], env=env,
                          capture_output=True, text=True)
    if proc.stdout:
        print(proc.stdout, end="")
    if proc.stderr:
        print(proc.stderr, end="", file=sys.stderr)
    if proc.returncode != 0 or "DB error" in proc.stdout or "DB error" in proc.stderr:
        raise SystemExit(f"SQL script failed ({proc.returncode}): {sql_file}")


def main():
    ap = argparse.ArgumentParser(description=__doc__,
                                 formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--build-dir", required=True, help="build tree with bin/taos and lib/libtaos.so")
    ap.add_argument("--config-dir", default=os.path.join(HERE, "cfg_server"),
                    help="server/client config directory (default perf/cfg_server)")
    ap.add_argument("--out-dir", default=os.path.join(HERE, "results", "data-prep"),
                    help="directory for the built fqwrite binary and logs")
    ap.add_argument("--data", choices=("schema", "sub", "super", "wins", "all"), default="all",
                    help="data set to prepare (default all)")
    ap.add_argument("--rows", type=int, default=1_000_000_000, help="fq_sub row count")
    ap.add_argument("--children", type=int, default=1_000_000, help="fq_super2 child count")
    ap.add_argument("--rows-per-child", type=int, default=1000, help="fq_super2 rows per child")
    ap.add_argument("--wins", type=int, default=100_000, help="rows in each wins table")
    ap.add_argument("--threads", type=int, default=8, help="writer threads")
    ap.add_argument("--sub-batch", type=int, default=5000, help="rows per sub INSERT")
    ap.add_argument("--super-batch", type=int, default=50, help="children per super INSERT")
    ap.add_argument("--verify", action="store_true", help="run data/verify.sql after writing")
    args = ap.parse_args()

    build_dir = os.path.abspath(args.build_dir)
    config_dir = os.path.abspath(args.config_dir)
    out_dir = os.path.abspath(args.out_dir)
    taos_bin = os.path.join(build_dir, "bin", "taos")
    if not os.path.isfile(taos_bin):
        raise SystemExit(f"taos client not found: {taos_bin}")
    env = dict(os.environ)
    libdir = os.path.join(build_dir, "lib")
    env["LD_LIBRARY_PATH"] = libdir + (":" + env["LD_LIBRARY_PATH"] if env.get("LD_LIBRARY_PATH") else "")

    writer = build_writer(build_dir, out_dir)
    common = ["--config-dir", config_dir]
    do_schema = args.data in ("schema", "all")
    do_sub = args.data in ("sub", "all")
    do_super = args.data in ("super", "all")
    do_wins = args.data in ("wins", "all")

    if do_schema:
        run_sql_file(os.path.join(HERE, "data", "schema.sql"), taos_bin, config_dir, env)

    if do_sub:
        t0 = time.time()
        run_cmd([writer, "--mode", "sub", "--db", "fq_sub", "--prefix", "d0",
                 "--rows", str(args.rows), "--threads", str(args.threads),
                 "--batch", str(args.sub_batch)] + common, env=env)
        run_cmd([writer, "--mode", "wins", "--db", "fq_sub",
                 "--wins", str(args.wins), "--wins-layout", "cycle",
                 "--threads", str(args.threads)] + common, env=env)
        print(f"fq_sub done in {time.time() - t0:.1f}s", flush=True)
    if do_super:
        t0 = time.time()
        run_cmd([writer, "--mode", "super", "--db", "fq_super2", "--stable", "st_super",
                 "--prefix", "d", "--start-child", "0", "--end-child", str(args.children),
                 "--rows-per-child", str(args.rows_per_child),
                 "--threads", str(args.threads), "--batch", str(args.super_batch)] + common, env=env)
        run_cmd([writer, "--mode", "wins", "--db", "fq_super2",
                 "--wins", str(args.wins), "--wins-layout", "child",
                 "--rows-per-child", str(args.rows_per_child),
                 "--threads", str(args.threads)] + common, env=env)
        print(f"fq_super2 done in {time.time() - t0:.1f}s", flush=True)
    if args.data == "wins":
        run_cmd([writer, "--mode", "wins", "--db", "fq_sub",
                 "--wins", str(args.wins), "--wins-layout", "cycle",
                 "--threads", str(args.threads)] + common, env=env)
        run_cmd([writer, "--mode", "wins", "--db", "fq_super2",
                 "--wins", str(args.wins), "--wins-layout", "child",
                 "--rows-per-child", str(args.rows_per_child),
                 "--threads", str(args.threads)] + common, env=env)

    if args.verify:
        run_sql_file(os.path.join(HERE, "data", "verify.sql"), taos_bin, config_dir, env)


if __name__ == "__main__":
    main()

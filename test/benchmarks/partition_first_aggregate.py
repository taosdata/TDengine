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

"""Run on an isolated local taosd with QRY debug logging enabled."""

import argparse
import re
import statistics
import time
import uuid
from pathlib import Path

import taos


def populate(cursor, table, rows, width, ticks_per_ms):
    payload = "x" * width
    start = int(time.time() * 1000) - rows
    batch = max(1, 400000 // (width + 80))
    for offset in range(0, rows, batch):
        values = "".join(
            f"({(start+i)*ticks_per_ms},{i%2},{i%512},{i},'{payload}')"
            for i in range(offset, min(rows, offset + batch))
        )
        cursor.execute(f"insert into {table} values " + values)


def read_spill_summaries(log, spill_counts):
    deadline = time.monotonic() + 5
    summaries = []
    pending = b""
    while True:
        lines, _, pending = (pending + log.read()).rpartition(b"\n")
        summaries.extend(re.findall(
            rb"partition spill completed,[^\n]+?spillBytes:(\d+),"
            rb"[^\n]+?loadBytes:(\d+)", lines
        ))
        # A zero count is only conclusive at the end of the observation window.
        if summaries and len(summaries) >= max(spill_counts):
            return summaries
        remaining = deadline - time.monotonic()
        if remaining <= 0:
            return summaries
        time.sleep(min(0.1, remaining))


def measure(cursor, table, key, aggregates, expected, log, runs, spill_counts,
            rows, groups):
    statements = []
    plans = []
    for hint in ("", "/*+ PARTITION_FIRST() */"):
        for clause in ("group by", "partition by"):
            sql = (f"select {hint} {key},{aggregates} from {table} "
                   f"{clause} {key}")
            cursor.execute("explain " + sql)
            plan = [r[0] for r in cursor.fetchall()]
            assert any("Partition on Column" in s for s in plan) == bool(hint)
            statements.append(sql)
            plans.append(plan)
    assert plans[2] == plans[3]
    samples = [[] for _ in statements]
    log.seek(0, 2)
    for run in range(runs):
        for offset in range(len(statements)):
            index = (run + offset) % len(statements)
            start = time.perf_counter()
            cursor.execute(statements[index])
            result = cursor.fetchall()
            samples[index].append(1000 * (time.perf_counter() - start))
            assert sorted(result) == expected
    summaries = read_spill_summaries(log, spill_counts)
    assert len(summaries) in spill_counts, (table, aggregates, summaries)
    assert all(int(w) > 0 and int(w) == int(r) for w, r in summaries)
    ms = [round(statistics.median(values), 2) for values in samples]
    print(rows, groups, aggregates, ms, sorted(set(summaries)), flush=True)


def check_multi_row_spill(cursor, log, runs, ticks_per_ms):
    groups = 220000
    table = "pf_multi_" + uuid.uuid4().hex
    cursor.execute(f"create table {table}(ts timestamp,k int,v int)")
    try:
        rows = groups * 2
        start = int(time.time() * 1000) - rows
        for offset in range(0, rows, 5000):
            values = "".join(
                f"({(start+i)*ticks_per_ms},{i%groups},{i%97})"
                for i in range(offset, min(rows, offset + 5000))
            )
            cursor.execute(f"insert into {table} values " + values)
        for expr in ("top(v,2)", "bottom(v,2)",
                     "histogram(v,'user_input','[-1,40,97]',0)"):
            cursor.execute(f"select k,{expr} from {table} group by k")
            expected = sorted(cursor.fetchall())
            assert len(expected) == rows
            measure(cursor, table, "k", expr, expected, log, runs, {2 * runs},
                    rows, groups)
    finally:
        cursor.execute(f"drop table {table}")


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--config", required=True)
    parser.add_argument("--port", type=int, default=6030)
    parser.add_argument("--database", required=True)
    parser.add_argument("--server-log", required=True, type=Path)
    parser.add_argument("--runs", type=int, default=4)
    args = parser.parse_args()
    if args.runs < 1:
        parser.error("--runs must be positive")
    conn = taos.connect(host="localhost", port=args.port, config=args.config,
                        database=args.database)
    try:
        cursor = conn.cursor()
        cursor.execute("select `precision` from "
                       "information_schema.ins_databases where name=database()")
        precision = cursor.fetchone()[0]
        ticks_per_ms = {"ms": 1, "us": 1000, "ns": 1_000_000}[precision]
        with args.server_log.open("rb") as log:
            for rows, width in ((8192, 17408), (262144, 768)):
                table = "pf_matrix_" + uuid.uuid4().hex
                cursor.execute(
                    f"create table {table}(ts timestamp,k2 int,k512 int,"
                    f"v int,payload varchar({width}))"
                )
                try:
                    populate(cursor, table, rows, width, ticks_per_ms)
                    for key, groups in (("k2", 2), ("k512", 512)):
                        expected = [(k, rows // groups, rows - groups)
                                    for k in range(groups)]
                        for arg in ("v", "payload"):
                            expr = f"count({arg}),spread(v)"
                            spills = {0} if arg == "v" else {2 * args.runs}
                            if rows == 8192 and groups == 2:
                                spills.add(0)
                            measure(cursor, table, key, expr, expected, log,
                                    args.runs, spills, rows, groups)
                finally:
                    cursor.execute(f"drop table {table}")
            check_multi_row_spill(cursor, log, args.runs, ticks_per_ms)
    finally:
        conn.close()


if __name__ == "__main__":
    main()

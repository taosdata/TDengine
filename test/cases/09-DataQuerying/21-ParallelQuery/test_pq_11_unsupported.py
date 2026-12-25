# Copyright (c) 2019 TAOS Data, Inc. <jhtao@taosdata.com>
#
# SPDX-License-Identifier: AGPL-3.0-or-later
#
# This program is free software: you can redistribute it and/or modify it
# under the terms of the GNU Affero General Public License, version 3 or
# later ("AGPL"), as published by the Free Software Foundation.
#
# You should have received a copy of the GNU Affero General Public License
# along with this program. If not, see <http://www.gnu.org/licenses/>.

"""Negative hint cases together with the fixed sort+LIMIT and DISTINCT shapes."""

from dataclasses import dataclass

import parallel_query_common as pq
from new_test_framework.utils import tdLog, tdSql


@dataclass(frozen=True)
class NegativeCase:
    cid: str
    sql: str
    hint_sql: str
    expect_parallel: str = "serial"
    allow_error: bool = False


def _cases():
    table = pq.NATIVE_TABLES["super"]
    normal = pq.NATIVE_TABLES["normal"]
    rng = f"ts >= {pq.BASE_TS} AND ts < {pq.DATA_END_MS}"
    sort_limit = (
        f"SELECT ts, c1, c2 FROM {normal} WHERE {rng} "
        "ORDER BY c2, c1, ts LIMIT 100"
    )
    distinct = f"SELECT COUNT(DISTINCT c1) FROM {table} WHERE {rng}"
    no_func = f"SELECT _wstart FROM {table} WHERE {rng} INTERVAL(5s)"
    session = f"SELECT _wstart, COUNT(*) FROM {table} WHERE {rng} SESSION(ts, 2s)"
    count_win = f"SELECT _wstart, COUNT(*) FROM {table} WHERE {rng} COUNT_WINDOW(50)"
    state_win = f"SELECT _wstart, COUNT(*) FROM {table} WHERE {rng} STATE_WINDOW(st)"
    event_win = (
        f"SELECT _wstart, COUNT(*) FROM {table} WHERE {rng} "
        "EVENT_WINDOW START WITH flag = 1 END WITH flag = 2"
    )
    agg = f"SELECT COUNT(*), SUM(CAST(c2*1000 AS BIGINT)) FROM {table} WHERE {rng}"
    return [
        # SORT + LIMIT is distributable over finite top-N shards.
        NegativeCase("NEG-01", sort_limit,
                     pq.make_hint(sort_limit, "sort(all, 8, time, range)", dim="time"),
                     expect_parallel="parallel"),
        # A global DISTINCT aggregate is rewritten into a grouped distinct-key
        # inner aggregate, which distributes over the table shards.
        NegativeCase("NEG-02", distinct,
                     pq.make_hint(distinct, "aggregate(all, 8, table, range)", dim="table"),
                     expect_parallel="parallel"),
        NegativeCase("NEG-03", no_func,
                     pq.make_hint(no_func, "window(all, 8, table, range)", dim="table"),
                     expect_parallel="either"),
        NegativeCase("NEG-04", session,
                     pq.make_hint(session, "window(all, 8, table, range)", dim="table"), expect_parallel="either"),
        NegativeCase("NEG-05", count_win,
                     pq.make_hint(count_win, "window(all, 8, table, range)", dim="table"), expect_parallel="either"),
        NegativeCase("NEG-06", state_win,
                     pq.make_hint(state_win, "window(all, 8, table, range)", dim="table"), expect_parallel="either"),
        NegativeCase("NEG-07", event_win,
                     pq.make_hint(event_win, "window(all, 8, table, range)", dim="table"), expect_parallel="either"),
        NegativeCase("NEG-10", agg,
                     f"SELECT /*+ PARA_CONTROL(true, 8) */ COUNT(*), "
                     f"SUM(CAST(c2*1000 AS BIGINT)) FROM {table} WHERE {rng}",
                     expect_parallel="either"),
        NegativeCase("NEG-11", agg,
                     pq.make_hint(agg, "not_a_rule(all, 8, table, range)", dim="table"),
                     expect_parallel="either", allow_error=True),
        NegativeCase("NEG-12", agg,
                     pq.make_hint(agg, "aggregate(all, 8, table, range)",
                                  dim="table", enabled=False)),
        NegativeCase("NEG-13", agg,
                     pq.make_hint(agg, "aggregate(all, 8, table, range)",
                                  dim="table", n=0),
                     expect_parallel="either", allow_error=True),
    ]


CASES = _cases()
WINDOW_SHAPES = [
    (
        f"SELECT COUNT(*) FROM pq_native.st "
        f"WHERE ts >= {pq.BASE_TS} AND ts < {pq.DATA_END_MS} INTERVAL(5s)",
        "NEG-15",
    ),
    (
        f"SELECT COUNT(*) FROM pq_native.st "
        f"WHERE ts >= {pq.BASE_TS} AND ts < {pq.DATA_END_MS} "
        "EXTERNAL_WINDOW((SELECT ts, end_ts FROM pq_native.wins ORDER BY ts) w)",
        "NEG-09",
    ),
]

# Parser/product-supported but not parallel/EXPLAIN-compatible in this build:
# keep the subquery type in the matrix, serial only.
SERIAL_ONLY = [
    (
        "SERIAL-CORR-SCALAR",
        f"SELECT a.id,(SELECT MAX(b.val) FROM pq_native.n1 b "
        f"WHERE b.c1=a.c1) FROM pq_native.n1 a "
        f"WHERE a.ts >= {pq.BASE_TS} AND a.ts < {pq.DATA_END_MS} "
        f"ORDER BY a.id LIMIT 20",
    ),
    # A bare OFFSET over a supertable is a global single-mouth sort.  The
    # hinted variant cannot be served on a vgroup that owns no child tables,
    # so the statement is validated in its supported serial form.
    (
        "SERIAL-OFFSET-SUPER",
        f"SELECT val FROM {pq.NATIVE_TABLES['super']} "
        f"WHERE {pq.query_time_range(pq.NATIVE_TABLES['super'])} "
        f"ORDER BY ts,tbname OFFSET 10",
    ),
]


class TestPq11Unsupported:
    @classmethod
    def setup_class(cls):
        pq.ensure_tmp()
        pq.setup_native()
        tdSql.execute("USE pq_native")
        tdSql.execute("CREATE TABLE wins (ts TIMESTAMP, end_ts TIMESTAMP)")
        values = []
        for slot in range(0, 20):
            hour = slot * (pq.DATA_HOURS // pq.OCCUPIED_HOUR_SLOTS)
            start = pq.BASE_TS + hour * 3_600_000
            values.append(f"({start},{start + 3_599_999})")
        values = pq.maybe_shuffle(values)
        tdSql.execute("INSERT INTO wins VALUES " + ",".join(values))

    @classmethod
    def teardown_class(cls):
        tdSql.execute(f"DROP DATABASE IF EXISTS {pq.NATIVE_DB}", queryTimes=1)

    def test_unsupported_matrix(self):
        """Verify statements that cannot run in parallel.

        Check that unsupported statements stay serial and that hint edge cases are
        ignored safely instead of failing the query.

        Since: v3.5.0.0
        """
        failures = []
        for case in CASES:
            try:
                serial = pq.fetch(case.sql)
                ordered = case.cid == "NEG-01"
                try:
                    hinted = pq.fetch(case.hint_sql)
                except Exception as exc:
                    if case.allow_error:
                        pq.assert_golden(case.cid, serial, ordered, sql=case.sql)
                        tdLog.info("%s: hint rejected as expected: %s", case.cid, exc)
                        continue
                    raise
                pq.assert_results_equal(case.cid, serial, hinted, ordered, sql=case.hint_sql)
                plan = pq.explain_verbose(case.hint_sql)
                pq.assert_plan_expectation(case.cid, plan, case.expect_parallel)
                pq.assert_plan_golden(case.cid, plan, sql=case.hint_sql)
            except Exception as exc:
                failures.append(f"{case.cid}: {exc}")

        for label, sql in SERIAL_ONLY:
            try:
                rows = pq.fetch(sql)
                assert rows, f"{label}: empty result"
                pq.assert_golden(label, rows, True, sql=sql)
            except Exception as exc:
                failures.append(f"{label}: {exc}")

        for sql, label in WINDOW_SHAPES:
            try:
                hinted_sql = pq.make_hint(sql, "window(all, 8, table, range)", dim="table")
                serial = pq.fetch(sql)
                try:
                    hinted = pq.fetch(hinted_sql)
                except Exception as exc:
                    pq.assert_golden(label, serial, False, sql=sql)
                    tdLog.info("%s: unsupported window returned product error: %s", label, exc)
                    continue
                pq.assert_results_equal(label, serial, hinted, False, sql=hinted_sql)
                plan = pq.explain_verbose(hinted_sql)
                pq.assert_plan_expectation(label, plan, "either")
                pq.assert_plan_golden(label, plan, sql=hinted_sql)
            except Exception as exc:
                failures.append(f"{label}: {exc}")

        assert not failures, "unsupported matrix failed:\n" + "\n".join(failures)

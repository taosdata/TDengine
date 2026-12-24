# Copyright (c) 2019 TAOS Data, Inc. <jhtao@taosdata.com>
#
# SPDX-License-Identifier: AGPL-3.0-or-later
#
# This program is free software: you can use, redistribute, and/or modify it
# under the terms of the GNU Affero General Public License, version 3 or
# later ("AGPL"), as published by the Free Software Foundation.
#
# This program is distributed in the hope that it will be useful, but WITHOUT
# ANY WARRANTY; without even the implied warranty of MERCHANTABILITY or
# FITNESS FOR A PARTICULAR PURPOSE. See the GNU Affero General Public License
# for more details.
#
# You should have received a copy of the GNU Affero General Public License
# along with this program. If not, see <http://www.gnu.org/licenses/>.

"""InfluxDB external tag dimension: tag-value input shards.

An InfluxDB external table exposes tag columns (`isTag`).  A TAG hint keeps the
local aggregate/scan stage and preprocess enumerates the tag value list, slices
it across executors, and narrows each clone's remote WHERE to its value set.
Every case compares the full serial and hinted results and requires the plan to
show a real `group>1` input shard.  A SORT hint is deliberately rejected: tag
shards are not time-ordered, so the sort merge cannot consume them.
"""

import os
import re

import parallel_query_common as pq
from new_test_framework.utils import tdLog, tdSql

INFLUX_DB = "pq_influx_tag"
SRC = "pq_influx_tag_src"
TABLE = f"{SRC}.{INFLUX_DB}.cpu"
BIG_TABLE = f"{SRC}.{INFLUX_DB}.cpu_big"
BASE_NS = 1735689600000000000
STEP_NS = 3600 * 1000 * 1000 * 1000
ROWS = 4
HOSTS = [f"h{i}" for i in range(8)]
# More distinct hosts than the value-set cap forces the hash fallback.
BIG_HOSTS = 4200
TS_RANGE = f"time >= {BASE_NS} AND time < {BASE_NS + ROWS * STEP_NS}"
_TAG_IN_RE = re.compile(r'"([A-Za-z_][A-Za-z0-9_]*)" IN \([^)]*\)')


def _lines():
    lines = []
    for step in range(ROWS):
        for idx, host in enumerate(HOSTS):
            region = "us" if idx % 2 == 0 else "eu"
            ts = BASE_NS + step * STEP_NS
            lines.append(f"cpu,host={host},region={region} usage={idx + step}.0 {ts}")
    # One series without the host tag: its host reads as an empty string and
    # must stay covered by the value-set / hash predicate.
    lines.append(f"cpu,region=us usage=99.0 {BASE_NS}")
    return lines


def _big_lines():
    lines = []
    for idx in range(BIG_HOSTS):
        lines.append(f"cpu_big,host=b{idx} usage=1.0 {BASE_NS + idx}")
    return lines


def _mask_shard_values(plan):
    """Mask the per-executor shard predicate: EXPLAIN shows one shard.

    The chosen executor's value set (IN list) and hash range differ between
    runs; the golden only pins that a predicate of the right kind exists.
    """
    masked = _TAG_IN_RE.sub(lambda m: f'"{m.group(1)}" IN (<SHARD_VALUES>)', plan)
    lines = []
    for line in masked.splitlines():
        if "MD5(" in line and " WHERE " in line:
            line = line[:line.index(" WHERE ")] + " WHERE <TAG_HASH_SHARD>"
        lines.append(line)
    return "\n".join(lines)


def _sql_agg(table):
    return f"SELECT COUNT(*), SUM(usage) FROM {table} WHERE {TS_RANGE}"


def _sql_grp(table):
    return (f"SELECT host, COUNT(*), SUM(usage) FROM {table} WHERE {TS_RANGE} "
            f"GROUP BY host")


def _sql_scan(table):
    return f"SELECT time, host, usage FROM {table} WHERE {TS_RANGE}"


def _sql_sort(table):
    return f"SELECT host, usage FROM {table} WHERE {TS_RANGE} ORDER BY time"


CASES = [
    pq.PQCase(
        cid="INFLUX-TAG-AGG", table_type="external", qf="QF-AGG",
        table=TABLE, sql=_sql_agg(TABLE),
        hint_sql=pq.make_hint(_sql_agg(TABLE), "aggregate(all, 8, tag, range)",
                              dim="tag", n=8),
        expect_parallel="parallel",
        ordered=False,
    ),
    pq.PQCase(
        cid="INFLUX-TAG-GRP", table_type="external", qf="QF-GRP-TAG",
        table=TABLE, sql=_sql_grp(TABLE),
        hint_sql=pq.make_hint(_sql_grp(TABLE), "aggregate(all, 8, tag, range)",
                              dim="tag", n=8),
        expect_parallel="parallel",
        ordered=False,
    ),
    pq.PQCase(
        cid="INFLUX-TAG-SCAN", table_type="external", qf="QF-SCAN",
        table=TABLE, sql=_sql_scan(TABLE),
        hint_sql=pq.make_hint(_sql_scan(TABLE), "scan(all, 8, tag, range)",
                              dim="tag", n=8),
        expect_parallel="parallel",
        ordered=False,
    ),
    pq.PQCase(
        cid="INFLUX-TAG-HASH", table_type="external", qf="QF-AGG",
        table=TABLE, sql=_sql_agg(TABLE),
        hint_sql=pq.make_hint(_sql_agg(TABLE), "aggregate(all, 8, tag, hash)",
                              dim="tag", n=8, method="hash"),
        expect_parallel="parallel",
        ordered=False,
    ),
    pq.PQCase(
        cid="INFLUX-TAG-OVERFLOW", table_type="external", qf="QF-AGG",
        table=BIG_TABLE, sql=_sql_agg(BIG_TABLE),
        hint_sql=pq.make_hint(_sql_agg(BIG_TABLE), "aggregate(all, 8, tag, range)",
                              dim="tag", n=8),
        expect_parallel="parallel",
        ordered=False,
    ),
]

# A sort consumer merges time-ordered ranges; tag shards are not time ordered,
# so the hint must be ignored and the plan must stay serial.
SERIAL_CASE = pq.PQCase(
    cid="INFLUX-TAG-SORT-SERIAL", table_type="external", qf="QF-SORT",
    table=TABLE, sql=_sql_sort(TABLE),
    hint_sql=pq.make_hint(_sql_sort(TABLE), "sort(all, 8, tag, range)",
                          dim="tag", n=8),
    expect_parallel="serial",
    ordered=False,
)


class TestPq16InfluxTag:
    @classmethod
    def setup_class(cls):
        pq.ensure_tmp()
        ExtSrcEnv, _ = pq._import_fq_helpers()
        ExtSrcEnv.ensure_env()
        ExtSrcEnv.ensure_qnode()
        cfg = next(ExtSrcEnv.influx_version_configs())
        ExtSrcEnv.influx_create_db_cfg(cfg, INFLUX_DB)
        ExtSrcEnv.influx_write_cfg(cfg, INFLUX_DB, _lines())
        ExtSrcEnv.influx_write_cfg(cfg, INFLUX_DB, _big_lines())
        protocol = os.getenv("FQ_INFLUX_PROTOCOL", "flight_sql")
        tdSql.execute(f"DROP EXTERNAL SOURCE IF EXISTS {SRC}", queryTimes=1)
        tdSql.execute(
            f"CREATE EXTERNAL SOURCE {SRC} type='influxdb' host='{cfg.host}' "
            f"port={cfg.port} user='u' password='' database={INFLUX_DB} "
            f"options('api_token'='{cfg.token}','protocol'='{protocol}')",
            queryTimes=1,
        )
        # A correctness test over an empty remote table proves nothing.
        serial = pq.fetch(_sql_agg(TABLE))
        assert serial and serial[0][0] == len(HOSTS) * ROWS + 1, (
            f"influx tag data not visible, got {serial}"
        )

    @classmethod
    def teardown_class(cls):
        try:
            tdSql.execute(f"DROP EXTERNAL SOURCE IF EXISTS {SRC}", queryTimes=1)
        except Exception:
            pass

    def test_influx_tag_matrix(self):
        """Run the Influx-style tag query matrix.

        Compare the tag query shapes with the serial baseline.

        Since: v3.5.0.0
        """
        failures = []
        for case in CASES:
            try:
                self._check_effective(case)
            except Exception as exc:
                failures.append(f"{case.cid}: {exc}")
        try:
            self._check_serial(SERIAL_CASE)
        except Exception as exc:
            failures.append(f"{SERIAL_CASE.cid}: {exc}")
        if failures:
            raise AssertionError(
                f"influx tag matrix: {len(failures)}/{len(CASES) + 1} "
                f"statements failed:\n" + "\n".join(failures))

    def _check_effective(self, case):
        serial = pq.fetch(case.sql)
        hinted = pq.fetch(case.hint_sql)
        pq.assert_results_equal(case.label, serial, hinted, case.ordered,
                                sql=case.hint_sql)
        plan = pq.explain_verbose(case.hint_sql)
        real = pq.executor_inputs(plan)
        # executor_inputs() reports each executed input dimension once (the
        # ANALYZE rows carry the final dimension, not a per-dimension count).
        assert real.get("group", 0) > 0, (
            f"{case.label}: tag hint produced no group shard, inputs={real}"
        )
        parallel, reason = pq.parallel_evidence(plan)
        assert parallel, f"{case.label}: no parallel evidence ({reason})"
        pq.assert_plan_golden(case.label, _mask_shard_values(plan),
                              sql=case.hint_sql)
        tdLog.info("INFLUX-TAG %s group_inputs=%s", case.cid, real.get("group"))

    def _check_serial(self, case):
        serial = pq.fetch(case.sql)
        hinted = pq.fetch(case.hint_sql)
        pq.assert_results_equal(case.label, serial, hinted, case.ordered,
                                sql=case.hint_sql)
        plan = pq.explain_verbose(case.hint_sql)
        real = pq.executor_inputs(plan)
        assert not real.get("group", 0), (
            f"{case.label}: sort must not consume tag shards, inputs={real}"
        )
        parallel, reason = pq.parallel_evidence(plan)
        assert not parallel, (
            f"{case.label}: sort hint unexpectedly parallel ({reason})"
        )
        pq.assert_plan_golden(case.label, _mask_shard_values(plan),
                              sql=case.hint_sql)
        tdLog.info("INFLUX-TAG %s stays serial", case.cid)

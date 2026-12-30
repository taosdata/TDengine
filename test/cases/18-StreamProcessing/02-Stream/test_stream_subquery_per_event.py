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

import time

from new_test_framework.utils import (
    tdLog,
    tdSql,
    tdStream,
    StreamCheckItem,
)


_run_id = str(int(time.time()))[-6:]


def _create_db(db):
    """Create database with a per-run unique name (no drop needed)."""
    tdSql.execute(f"create database {db} vgroups 1 buffer 8")
    tdSql.execute(f"use {db}")


class TestStreamSubqueryPerEvent:
    """Per-event re-evaluation of stream WHERE subqueries (customer ticket).

    The customer reproducer originally relied on a scalar subquery in the
    stream body to provide a per-event lower bound on a secondary source:

        WHERE ts >= (SELECT last_row(ts) FROM inicio_descarga)

    In stream mode every trigger event MUST refetch the subquery; the
    older code cached the result on the first event and silently
    replayed it forever.  This file pins the per-event semantics for the
    original reproducer, the workaround control path, and all four
    remote-subquery flavours that flow through sclInitParam:

      1. test_where_subquery (REMOTE_VALUE)
         The original SQL shape with a scalar subquery in WHERE.
         Exercises qFetchRemoteNode, sclInitParam REMOTE_VALUE,
         setTaskScalarExtraInfo on every fetch worker thread, and
         (event 4) the slot-clear that makes empty later events take
         the first-call NULL branch instead of replaying the prior
         value, plus (event 5) setValueFromResBlock resetting
         pRes->isNull so the next non-NULL fetch isn't masked.

      2. test_twstart_workaround
         The customer-suggested workaround using _twstart.  Control
         test for the trigger / count_window engine, independent of
         the subquery code.

      3. test_in_list_subquery (REMOTE_VALUE_LIST)
         WHERE x IN (subquery) re-evaluation.  Pins the LIST cache
         invalidation: pHashFilter must be freed and
         VALUELIST_FLAG_VAL_UNSET re-armed every event.

      4. test_row_subquery (REMOTE_ROW)
         WHERE x > ANY (subquery) re-evaluation.  Pins the ROW cache
         invalidation: pRemote->valSet must be cleared every event.

      5. test_exists_subquery (REMOTE_ZERO_ROWS)
         EXISTS (subquery) re-evaluation.  Pins the ZERO_ROWS cache
         invalidation: setZeroRowsResValue rewrites node->type to
         QUERY_NODE_VALUE, and stream mode must restore it to
         QUERY_NODE_REMOTE_ZERO_ROWS so later events refetch.
    """

    def setup_class(cls):
        tdLog.debug(f"start to execute {__file__}")
        try:
            tdStream.createSnode()
        except Exception as e:
            if "Only one snode" not in str(e):
                raise

    def test_subquery_per_event(self):
        """All remote-subquery flavours must be refreshed per stream event.

        Runs all 5 subquery variants in parallel via a single checkAll
        to overlap stream processing time:
          1. WHERE scalar subquery (REMOTE_VALUE)
          2. _twstart workaround (control)
          3. IN-list subquery (REMOTE_VALUE_LIST)
          4. Row-comparison subquery (REMOTE_ROW)
          5. EXISTS subquery (REMOTE_ZERO_ROWS)

        Since: v3.4.0.0

        Labels: common,ci,integration,functional

        Jira: None

        History:
            - 2026-05-11 Created to pin customer reproducer behavior
            - 2026-05-14 Added LIST, ROW, EXISTS variants
            - 2026-05-26 Merged into single checkAll for parallel processing
        """
        streams = [
            self.WhereSubqueryDynamic(),
            self.SubqueryWorkaround(),
            self.InListPerEvent(),
            self.RowPerEvent(),
            self.ExistsPerEvent(),
        ]
        tdStream.checkAll(streams)

    def test_subquery_multiple_vgroups(self):
        """Compare stream subqueries across three vgroups with ordinary queries.

        Compare projections, aggregates, ORDER BY LIMIT, IN, and EXISTS with
        ordinary queries. Change lookup rows and verify real-time calculation
        and manual recalculation of a previous window.

        Since: v3.4.4.2

        Labels: common,ci,integration,functional

        History:
            - 2026-12-04 Codex Added cross-vgroup stream subquery coverage
        """
        self.do_subquery_multiple_vgroups()

    def do_subquery_multiple_vgroups(self):
        source = f"tsqsource{_run_id}"
        lookup = f"tsqlookup{_run_id}"
        day1, day2, day3, day4 = ("2026-05-01", "2026-05-02", "2026-05-03", "2026-05-04")
        tdSql.execute(f"create database {source} vgroups 1 buffer 8 keep 3650")
        tdSql.execute(f"create database {lookup} vgroups 3 buffer 8 keep 3650")
        tdSql.execute(f"create stable {source}.readings (ts timestamp, reading int) tags (lookup_key int)")
        tdSql.execute(f"create table {source}.reading_a using {source}.readings tags (42)")
        tdSql.execute(f"create stable {lookup}.filters (ts timestamp, lookup_key int, cutoff int) tags (part int)")
        for start in range(0, 512, 8):
            tdSql.execute("create table " + " ".join(
                f"{lookup}.f{i} using {lookup}.filters tags ({i})" for i in range(start, start + 8)
            ))
            tdSql.query("select table_name, vgroup_id from information_schema.ins_tables "
                        f"where db_name='{lookup}' and stable_name='filters'")
            parts = {vgroup: table for table, vgroup in tdSql.queryResult}
            if len(parts) == 3:
                break
        else:
            raise AssertionError(f"Expected tables on 3 vgroups in {lookup} after 512 children, found {parts}")
        first, second, third = sorted(parts.values())

        tdSql.execute(
            f"insert into {lookup}.{first} values ('{day1} 01:00:00', 77, 100) "
            f"{lookup}.{second} values ('{day1} 01:00:00', 42, 15) ('{day1} 02:00:00', 77, 100) "
            f"('{day1} 03:00:00', 77, 100) "
            f"{lookup}.{third} values ('{day1} 01:00:00', 77, 100) ('{day1} 02:00:00', 77, 100) "
            f"('{day1} 04:00:00', 77, 15)"
        )
        tdSql.execute(
            f"insert into {lookup}.{first} values ('{day1} 05:00:00', 88, 10) "
            f"{lookup}.{second} values ('{day1} 05:00:00', 88, 20) "
            f"{lookup}.{third} values ('{day1} 05:00:00', 88, 20)"
        )
        tdSql.execute(
            f"insert into {source}.reading_a values "
            f"('{day1} 08:00:00', 10) ('{day1} 09:00:00', 20) ('{day2} 12:00:00', 0)"
        )
        tdSql.execute(f"flush database {source}")

        filters = f"{lookup}.filters"
        cases = {
            "scalar_pick": (f"reading > (select cutoff from {filters} where lookup_key = %%2)", 20),
            "scalar_count": (f"reading - 4 > (select count(*) from {filters} where lookup_key = 77)", 20),
            "scalar_sum": (f"reading > (select sum(cutoff)/50 from {filters} where lookup_key = 77)", 20),
            "scalar_last": (f"reading > (select last(cutoff) from {filters} where lookup_key = 77)", 20),
            "scalar_limit": (
                f"reading > (select cutoff from {filters} where lookup_key = 77 order by ts desc limit 1)",
                20,
            ),
            "in_list": (f"reading in (select cutoff from {filters} where lookup_key = 88)", 30),
            "in_distinct": (f"reading in (select distinct cutoff from {filters} where lookup_key = 88)", 30),
            "in_grouped": (f"reading in (select min(cutoff) from {filters} where lookup_key = 88 group by part)", 30),
            "any_match": (f"reading > any (select cutoff from {filters} where lookup_key = 77)", 20),
            "nested_last": (
                f"reading > (select last(cutoff) from {filters} "
                f"where lookup_key = (select max(lookup_key) from {filters} where lookup_key <= 77))",
                20,
            ),
            "nested_in": (
                f"reading in (select cutoff from {filters} where lookup_key = 88 "
                f"and cutoff in (select cutoff from {filters} where lookup_key = 88 and cutoff = 20))",
                20,
            ),
            "union_in": (
                f"reading in (select cutoff from {filters} where lookup_key = 88 and cutoff = 10 "
                f"union all select cutoff from {filters} where lookup_key = 88 and cutoff = 20)",
                30,
            ),
            "exists_match": (f"exists (select cutoff from {filters} where lookup_key = 77 and cutoff = 15)", 30),
        }
        for name, (predicate, expected) in cases.items():
            query_predicate = predicate.replace("%%2", "42")
            tdSql.checkResultsByArray(
                f"select sum(reading) from {source}.reading_a where ts >= '{day1}' and ts < '{day2}' "
                f"and {query_predicate}",
                [(expected,)],
            )
            tdSql.execute(
                f"create stream {source}.{name} interval(1d) sliding(1d) from {source}.readings "
                f"partition by tbname, lookup_key stream_options(fill_history | max_delay(3s)) "
                f"into {source}.out_{name} as select _twstart as ts, sum(reading) as result from %%tbname "
                f"where ts >= _twstart and ts < _twend and {predicate}"
            )

        def check_result(name, day, value):
            tdSql.checkResultsByArray(
                f"select sum(result) from {source}.out_{name} where ts = '{day} 00:00:00'",
                [(value,)],
                retry=60,
            )

        for name, (_, expected) in cases.items():
            check_result(name, day1, expected)

        tdSql.execute(
            f"insert into {lookup}.{second} values ('{day1} 01:00:00', 42, 5) "
            f"{lookup}.{third} values ('{day1} 04:00:00', 77, 5)"
        )
        tdSql.execute(
            f"insert into {source}.reading_a values "
            f"('{day3} 08:00:00', 7) ('{day3} 09:00:00', 8) ('{day4} 12:00:00', 0)"
        )
        for name in ("scalar_pick", "scalar_last"):
            check_result(name, day3, 15)
            tdSql.execute(f"recalculate stream {source}.{name} from '{day1}' to '{day2}'")
            check_result(name, day1, 30)
        print("cross-vgroup stream subqueries ................ [ passed ]")

    class WhereSubqueryDynamic(StreamCheckItem):
        def __init__(self):
            self.db = f"tswh{_run_id}"

        def create(self):
            tdLog.info(f"=== create db {self.db} and source tables ===")
            _create_db(self.db)

            tdSql.execute(
                "create table linea_descarga  (ts timestamp, pressure int)"
            )
            tdSql.execute(
                "create table cumple_descarga (ts timestamp, cumple int, total int)"
            )
            tdSql.execute(
                "create table inicio_descarga (ts timestamp, dummy int)"
            )

            # Pre-seed cumple_descarga so SUM differs by lower bound.
            tdSql.execute(
                "insert into cumple_descarga values "
                "('2026-05-01 00:00:00', 1, 1),"
                "('2026-05-01 00:00:01', 1, 1),"
                "('2026-05-01 00:00:02', 1, 1)"
            )

            # Subquery must resolve at CREATE STREAM time -> seed one row.
            tdSql.execute(
                "insert into inicio_descarga values ('2026-05-01 00:00:00', 1)"
            )

            deadline = time.time() + 5
            while True:
                tdSql.query("select last_row(ts) from inicio_descarga")
                if (
                    tdSql.queryResult
                    and tdSql.queryResult[0]
                    and tdSql.queryResult[0][0] is not None
                ):
                    break
                if time.time() >= deadline:
                    raise AssertionError(
                        "Timed out waiting for inicio_descarga seed row to become "
                        f"visible (got {tdSql.queryResult!r})"
                    )
                time.sleep(0.2)

            tdLog.info(f"=== create stream a68{_run_id} ===")
            tdSql.execute(
                f"create stream a68{_run_id} count_window(1, 1, pressure) "
                f"from linea_descarga "
                f"into resultado_descarga as "
                f"select _twstart as ts, "
                f"       sum(cumple) as acumulado_cumple, "
                f"       sum(total)  as acumulado_total "
                f"from cumple_descarga "
                f"where ts >= (select last_row(ts) from inicio_descarga)"
            )

        def insert1(self):
            tdLog.info("=== event 1: trigger at 00:00:00 (inicio last_row=00:00:00) ===")
            tdSql.execute(
                "insert into linea_descarga values ('2026-05-01 00:00:00', 1)"
            )

        def check1(self):
            tdLog.info("=== check after event 1: 1 row, SUM=(3, 3) ===")
            tdSql.checkResultsByFunc(retry=60,
                sql=f"select acumulado_cumple, acumulado_total "
                    f"from {self.db}.resultado_descarga order by ts",
                func=lambda: tdSql.getRows() == 1
                and tdSql.compareData(0, 0, 3)
                and tdSql.compareData(0, 1, 3),
            )

        def insert2(self):
            tdLog.info(
                "=== advance inicio to 00:00:01, then trigger at 00:00:01 ==="
            )
            tdSql.execute(
                "insert into inicio_descarga values ('2026-05-01 00:00:01', 1)"
            )
            tdSql.execute(
                "insert into linea_descarga values ('2026-05-01 00:00:01', 1)"
            )

        def check2(self):
            tdLog.info("=== check after event 2: 2 rows, (3,3) then (2,2) ===")
            tdSql.checkResultsByFunc(retry=60,
                sql=f"select acumulado_cumple, acumulado_total "
                    f"from {self.db}.resultado_descarga order by ts",
                func=lambda: tdSql.getRows() == 2
                and tdSql.compareData(0, 0, 3)
                and tdSql.compareData(0, 1, 3)
                and tdSql.compareData(1, 0, 2)
                and tdSql.compareData(1, 1, 2),
            )

        def insert3(self):
            tdLog.info(
                "=== advance inicio to 00:00:02, then trigger at 00:00:02 ==="
            )
            tdSql.execute(
                "insert into inicio_descarga values ('2026-05-01 00:00:02', 1)"
            )
            tdSql.execute(
                "insert into linea_descarga values ('2026-05-01 00:00:02', 1)"
            )

        def check3(self):
            tdLog.info("=== check after event 3: 3 rows, (3,3) (2,2) (1,1) ===")
            # Per-event re-evaluation: each event sees inicio_descarga's
            # last_row(ts) at trigger time (00:00:00, 00:00:01, 00:00:02),
            # so the matching cumple_descarga rows shrink with each event.
            tdSql.checkResultsByFunc(retry=60,
                sql=f"select acumulado_cumple, acumulado_total "
                    f"from {self.db}.resultado_descarga order by ts",
                func=lambda: tdSql.getRows() == 3
                and tdSql.compareData(0, 0, 3)
                and tdSql.compareData(0, 1, 3)
                and tdSql.compareData(1, 0, 2)
                and tdSql.compareData(1, 1, 2)
                and tdSql.compareData(2, 0, 1)
                and tdSql.compareData(2, 1, 1),
            )
            self._rows_after_e3 = 3

        def insert4(self):
            # Empty inicio_descarga, then trigger event 4. The subquery
            # now returns ZERO rows. Without the qFetchRemoteNode stream
            # branch clearing the per-subquery slot before refetch,
            # handleRemoteValueRes would fall into its "EOF after data"
            # branch and silently retain event 3's lower bound (00:00:02),
            # so event 4 would emit acumulado_cumple=1 just like event 3.
            tdLog.info(
                "=== empty inicio_descarga, then trigger event 4 ==="
            )
            tdSql.execute("delete from inicio_descarga")
            tdSql.execute(
                "insert into linea_descarga values ('2026-05-01 00:00:03', 1)"
            )

        def check4(self):
            # Validate the event-4 suppression against the known-good
            # row count captured after event 3, rather than taking a new
            # post-event-4 baseline.  This avoids missing a stale row
            # that is already present when we look, and also catches a
            # delayed event-4 row before event 5 is driven.
            sql = (
                f"select acumulado_cumple, acumulado_total "
                f"from {self.db}.resultado_descarga order by ts"
            )
            expected_rows = self._rows_after_e3
            deadline = time.time() + 3
            while time.time() < deadline:
                tdSql.query(sql)
                rows = tdSql.getRows()
                if rows != expected_rows:
                    raise AssertionError(
                        f"event 4 unexpectedly produced output before event 5: "
                        f"expected {expected_rows} rows, got {rows}"
                    )
                time.sleep(0.2)
            self._rows_pre_e5 = expected_rows
            tdLog.info(
                f"=== check4 verified no event-4 output: rows={self._rows_pre_e5} "
                f"(stale-(1,1) check remains deferred to check5) ==="
            )

        def insert5(self):
            # Re-populate inicio_descarga and trigger again.  This checks
            # the NULL-to-non-NULL transition after event 4's empty fetch:
            # setValueFromResBlock must reset pRes->isNull = false so
            # event 5's newly fetched value is not masked by the
            # isNull=true left over from event 4.  With the bug, event 5's
            # WHERE evaluates against a NULL lower bound and matches no
            # cumple rows -> aggregate NULL.  With the fix, the lower
            # bound is 00:00:01 again and exactly two cumple rows match
            # -> SUM=(2, 2).
            tdLog.info(
                "=== event 5: re-insert inicio @ 00:00:01, trigger linea ==="
            )
            tdSql.execute(
                f"insert into {self.db}.inicio_descarga "
                f"values ('2026-05-01 00:00:01', 1)"
            )
            tdSql.execute(
                f"insert into {self.db}.linea_descarga "
                f"values ('2026-05-01 00:00:04', 1)"
            )

        def check5(self):
            sql = (
                f"select acumulado_cumple, acumulado_total "
                f"from {self.db}.resultado_descarga order by ts"
            )
            rows_pre_e5 = self._rows_pre_e5
            # Wait for event 5's (2,2) row to arrive; this also flushes
            # any pending event-4 output, so we can scan the new tail
            # for the stale (1,1) marker.
            tdSql.checkResultsByFunc(retry=60,
                sql=sql,
                func=lambda: tdSql.getRows() > rows_pre_e5
                and tdSql.getData(tdSql.getRows() - 1, 0) == 2
                and tdSql.getData(tdSql.getRows() - 1, 1) == 2,
            )
            tdSql.query(sql)
            rows_after_e5 = tdSql.getRows()
            assert rows_after_e5 > rows_pre_e5, (
                f"event 5 produced no new row (was {rows_pre_e5}, "
                f"now {rows_after_e5}); stream stalled after empty event"
            )
            # Verify event 4 did not silently reuse event 3's value (1,1).
            # Any row appended between rows_pre_e5 and the final event-5
            # row (last_row) belongs to event 4.
            last_row = rows_after_e5 - 1
            for i in range(rows_pre_e5, last_row):
                v0 = tdSql.getData(i, 0)
                v1 = tdSql.getData(i, 1)
                assert not (v0 == 1 and v1 == 1), (
                    f"event 4 reused event 3's stale subquery value "
                    f"(1,1) at row {i}; qFetchRemoteNode stream branch "
                    f"is not clearing the subResNodes slot before refetch"
                )
            v0 = tdSql.getData(last_row, 0)
            v1 = tdSql.getData(last_row, 1)
            assert v0 == 2 and v1 == 2, (
                f"event 5 produced ({v0},{v1}); expected (2,2). "
                f"setValueFromResBlock did not reset pRes->isNull, so "
                f"event 4's NULL state masked the new subquery value."
            )

    class SubqueryWorkaround(StreamCheckItem):
        def __init__(self):
            self.db = f"tswa{_run_id}"

        def create(self):
            tdLog.info(f"=== create db {self.db} and source tables ===")
            _create_db(self.db)

            tdSql.execute(
                "create table linea_descarga  (ts timestamp, pressure int)"
            )
            tdSql.execute(
                "create table cumple_descarga (ts timestamp, cumple int, total int)"
            )
            tdSql.execute(
                "create table inicio_descarga (ts timestamp, dummy int)"
            )

            tdSql.execute(
                "insert into cumple_descarga values "
                "('2026-05-01 00:00:00', 1, 1),"
                "('2026-05-01 00:00:01', 1, 1),"
                "('2026-05-01 00:00:02', 1, 1)"
            )

            tdLog.info("=== create workaround stream analisis_wa ===")
            # inicio_descarga is the trigger; each row forms its own
            # count_window(1) window; _twstart binds the per-window
            # lower bound dynamically into the cumple_descarga filter.
            tdSql.execute(
                f"create stream awa{_run_id} count_window(1, 1, dummy) "
                f"from inicio_descarga "
                f"into resultado_descarga as "
                f"select _twstart as ts, "
                f"       sum(cumple) as acumulado_cumple, "
                f"       sum(total)  as acumulado_total "
                f"from cumple_descarga "
                f"where ts >= _twstart"
            )

        def insert1(self):
            tdLog.info("=== inicio at 00:00:00 (matches all 3 cumple rows) ===")
            tdSql.execute(
                "insert into inicio_descarga values ('2026-05-01 00:00:00', 1)"
            )

        def check1(self):
            tdLog.info("=== check after inicio 1: 1 row, SUM=(3, 3) ===")
            tdSql.checkResultsByFunc(retry=60,
                sql=f"select acumulado_cumple, acumulado_total "
                    f"from {self.db}.resultado_descarga order by ts",
                func=lambda: tdSql.getRows() == 1
                and tdSql.compareData(0, 0, 3)
                and tdSql.compareData(0, 1, 3),
            )

        def insert2(self):
            tdLog.info(
                "=== inicio at 00:00:01 (matches cumple rows at 01, 02) ==="
            )
            tdSql.execute(
                "insert into inicio_descarga values ('2026-05-01 00:00:01', 1)"
            )

        def check2(self):
            tdLog.info(
                "=== check after inicio 2: 2 rows, second SUM=(2, 2) ==="
            )
            tdSql.checkResultsByFunc(retry=60,
                sql=f"select acumulado_cumple, acumulado_total "
                    f"from {self.db}.resultado_descarga order by ts",
                func=lambda: tdSql.getRows() == 2
                and tdSql.compareData(0, 0, 3)
                and tdSql.compareData(0, 1, 3)
                and tdSql.compareData(1, 0, 2)
                and tdSql.compareData(1, 1, 2),
            )

        def insert3(self):
            tdLog.info(
                "=== inicio at 00:00:02 (matches only cumple row at 02) ==="
            )
            tdSql.execute(
                "insert into inicio_descarga values ('2026-05-01 00:00:02', 1)"
            )

        def check3(self):
            tdLog.info(
                "=== check after inicio 3: 3 rows, third SUM=(1, 1) ==="
            )
            tdSql.checkResultsByFunc(retry=60,
                sql=f"select acumulado_cumple, acumulado_total "
                    f"from {self.db}.resultado_descarga order by ts",
                func=lambda: tdSql.getRows() == 3
                and tdSql.compareData(0, 0, 3)
                and tdSql.compareData(0, 1, 3)
                and tdSql.compareData(1, 0, 2)
                and tdSql.compareData(1, 1, 2)
                and tdSql.compareData(2, 0, 1)
                and tdSql.compareData(2, 1, 1),
            )

    # ------------------------------------------------------------------
    # IN-list subquery (REMOTE_VALUE_LIST)
    # ------------------------------------------------------------------

    # ------------------------------------------------------------------
    # IN-list subquery (REMOTE_VALUE_LIST)
    # ------------------------------------------------------------------

    class InListPerEvent(StreamCheckItem):
        def __init__(self):
            self.db = f"tsin{_run_id}"

        def _wait_seed_visible(self, count_sql, label, timeout=5):
            deadline = time.time() + timeout
            while time.time() < deadline:
                try:
                    tdSql.query(count_sql)
                    if tdSql.getData(0, 0) == 1:
                        return
                except Exception:
                    pass
                time.sleep(0.2)
            raise RuntimeError(
                f"{label} seed row did not become queryable before CREATE STREAM"
            )

        def create(self):
            tdLog.info(f"=== create db {self.db} ===")
            _create_db(self.db)

            tdSql.execute("create table linea     (ts timestamp, p int)")
            tdSql.execute("create table data      (ts timestamp, f1 int, v int)")
            tdSql.execute("create table whitelist (ts timestamp, id int)")

            tdSql.execute(
                "insert into data values "
                "('2026-05-01 00:00:00', 1, 10),"
                "('2026-05-01 00:00:01', 2, 20),"
                "('2026-05-01 00:00:02', 3, 30)"
            )
            # Seed whitelist so the IN-subquery resolves at CREATE STREAM.
            tdSql.execute(
                "insert into whitelist values ('2026-05-01 00:00:00', 1)"
            )

            self._wait_seed_visible(
                "select count(*) from whitelist "
                "where ts = '2026-05-01 00:00:00' and id = 1",
                "whitelist",
            )
            tdLog.info(f"=== create stream siw{_run_id} ===")
            tdSql.execute(
                f"create stream siw{_run_id} count_window(1, 1, p) "
                f"from linea "
                f"into r as "
                f"select _twstart as ts, sum(v) as total "
                f"from data "
                f"where f1 in (select id from whitelist)"
            )

        def insert1(self):
            tdLog.info("=== event 1: whitelist={1} -> match f1=1 -> SUM=10 ===")
            tdSql.execute(
                "insert into linea values ('2026-05-01 00:00:00', 1)"
            )

        def check1(self):
            tdSql.checkResultsByFunc(retry=60,
                sql=f"select total from {self.db}.r order by ts",
                func=lambda: tdSql.getRows() == 1
                and tdSql.compareData(0, 0, 10),
            )

        def insert2(self):
            tdLog.info("=== add id=2 to whitelist, trigger event 2 ===")
            tdSql.execute(
                "insert into whitelist values ('2026-05-01 00:00:01', 2)"
            )
            tdSql.execute(
                "insert into linea values ('2026-05-01 00:00:01', 1)"
            )

        def check2(self):
            # Event 2 must see whitelist={1,2}: SUM=10+20=30.
            # Bug-without-fix would cache {1} and emit 10 again.
            tdSql.checkResultsByFunc(retry=60,
                sql=f"select total from {self.db}.r order by ts",
                func=lambda: tdSql.getRows() == 2
                and tdSql.compareData(0, 0, 10)
                and tdSql.compareData(1, 0, 30),
            )

        def insert3(self):
            tdLog.info("=== whitelist -> {}, trigger event 3 ===")
            tdSql.execute(
                "delete from whitelist where ts = '2026-05-01 00:00:00'"
            )
            tdSql.execute(
                "delete from whitelist where ts = '2026-05-01 00:00:01'"
            )
            tdSql.execute(
                "insert into linea values ('2026-05-01 00:00:02', 1)"
            )

        def check3(self):
            # Event 3 empties the whitelist so no rows match IN and the
            # stream body emits no output.  Wait long enough for the stream
            # to process, then verify no stale row appeared.
            time.sleep(3)
            for _ in range(3):
                tdSql.query(f"select total from {self.db}.r order by ts")
                assert tdSql.getRows() == 2, (
                    f"event 3 stale IN-list: got {tdSql.getRows()} rows, "
                    f"expected 2 (cached IN-list was not invalidated)"
                )
                time.sleep(1)

        def insert4(self):
            # Re-add id=1 to whitelist and trigger event 4.  Whitelist is
            # now {1} so the correct SUM is 10 (only f1=1, v=10 matches).
            # A stale IN-list from event 3 would have used {1,2} and
            # produced SUM=30, which is distinct from 10 and raises the
            # row count above rows_after_e2+1, catching the regression.
            tdLog.info("=== add id=1 to whitelist, trigger event 4 ===")
            tdSql.execute(
                "insert into whitelist values ('2026-05-01 00:00:03', 1)"
            )
            tdSql.execute(
                "insert into linea values ('2026-05-01 00:00:03', 1)"
            )

        def check4(self):
            # Event 4: whitelist={1}, so only f1=1 (v=10) matches -> SUM=10.
            # check3 already verified event 3 produced no stale row, so we
            # just wait for the correct event-4 output.
            tdSql.checkResultsByFunc(retry=60,
                sql=f"select total from {self.db}.r order by ts",
                func=lambda: tdSql.getRows() == 3
                and tdSql.compareData(0, 0, 10)
                and tdSql.compareData(1, 0, 30)
                and tdSql.compareData(2, 0, 10),
            )

    # ------------------------------------------------------------------
    # Row-comparison subquery (REMOTE_ROW)
    # ------------------------------------------------------------------

    class RowPerEvent(StreamCheckItem):
        def __init__(self):
            self.db = f"tsro{_run_id}"

        def _wait_seed_visible(self, count_sql, label, timeout=5):
            deadline = time.time() + timeout
            while time.time() < deadline:
                try:
                    tdSql.query(count_sql)
                    if tdSql.getData(0, 0) == 1:
                        return
                except Exception:
                    pass
                time.sleep(0.2)
            raise RuntimeError(
                f"{label} seed row did not become queryable before CREATE STREAM"
            )

        def create(self):
            tdLog.info(f"=== create db {self.db} ===")
            _create_db(self.db)

            tdSql.execute("create table linea     (ts timestamp, p int)")
            tdSql.execute("create table data      (ts timestamp, v int)")
            tdSql.execute("create table threshold (ts timestamp, t int)")

            tdSql.execute(
                "insert into data values "
                "('2026-05-01 00:00:00', 10),"
                "('2026-05-01 00:00:01', 20),"
                "('2026-05-01 00:00:02', 30),"
                "('2026-05-01 00:00:03', 40)"
            )
            # Seed threshold so the row-subquery resolves at CREATE STREAM.
            tdSql.execute(
                "insert into threshold values ('2026-05-01 00:00:00', 35)"
            )

            self._wait_seed_visible(
                "select count(*) from threshold "
                "where ts = '2026-05-01 00:00:00' and t = 35",
                "threshold",
            )
            tdLog.info(f"=== create stream sgt{_run_id} ===")
            tdSql.execute(
                f"create stream sgt{_run_id} count_window(1, 1, p) "
                f"from linea "
                f"into r as "
                f"select _twstart as ts, sum(v) as total "
                f"from data "
                f"where v > any (select t from threshold)"
            )

        def insert1(self):
            tdLog.info("=== event 1: threshold={35} -> v>35 -> SUM=40 ===")
            tdSql.execute(
                "insert into linea values ('2026-05-01 00:00:00', 1)"
            )

        def check1(self):
            tdSql.checkResultsByFunc(retry=60,
                sql=f"select total from {self.db}.r order by ts",
                func=lambda: tdSql.getRows() == 1
                and tdSql.compareData(0, 0, 40),
            )

        def insert2(self):
            tdLog.info("=== add t=15 (new min), trigger event 2 ===")
            tdSql.execute(
                "insert into threshold values ('2026-05-01 00:00:01', 15)"
            )
            tdSql.execute(
                "insert into linea values ('2026-05-01 00:00:01', 1)"
            )

        def check2(self):
            # Event 2 must see new min 15: rows v in {20,30,40}, SUM=90.
            # Bug-without-fix would cache 35 and emit 40 again.
            tdSql.checkResultsByFunc(retry=60,
                sql=f"select total from {self.db}.r order by ts",
                func=lambda: tdSql.getRows() == 2
                and tdSql.compareData(0, 0, 40)
                and tdSql.compareData(1, 0, 90),
            )

        def insert3(self):
            tdLog.info("=== threshold -> {5}, trigger event 3 ===")
            tdSql.execute("delete from threshold")
            tdSql.execute(
                "insert into threshold values ('2026-05-01 00:00:02', 5)"
            )
            tdSql.execute(
                "insert into linea values ('2026-05-01 00:00:02', 1)"
            )

        def check3(self):
            # Event 3: threshold={5}, all 4 rows match, SUM=100.
            tdSql.checkResultsByFunc(retry=60,
                sql=f"select total from {self.db}.r order by ts",
                func=lambda: tdSql.getRows() == 3
                and tdSql.compareData(0, 0, 40)
                and tdSql.compareData(1, 0, 90)
                and tdSql.compareData(2, 0, 100),
            )

    # ------------------------------------------------------------------
    # EXISTS subquery (REMOTE_ZERO_ROWS)
    # ------------------------------------------------------------------

    class ExistsPerEvent(StreamCheckItem):
        def __init__(self):
            self.db = f"tsex{_run_id}"

        def _wait_seed_visible(self, count_sql, label, timeout=5):
            deadline = time.time() + timeout
            while time.time() < deadline:
                try:
                    tdSql.query(count_sql)
                    if tdSql.getData(0, 0) >= 1:
                        return
                except Exception:
                    pass
                time.sleep(0.2)
            raise RuntimeError(
                f"{label} seed row did not become queryable before CREATE STREAM"
            )

        def create(self):
            tdLog.info(f"=== create db {self.db} ===")
            _create_db(self.db)

            tdSql.execute("create table linea  (ts timestamp, p int)")
            tdSql.execute("create table data   (ts timestamp, v int)")
            tdSql.execute("create table gate   (ts timestamp, on_off int)")

            tdSql.execute(
                "insert into data values "
                "('2026-05-01 00:00:00', 10),"
                "('2026-05-01 00:00:01', 20),"
                "('2026-05-01 00:00:02', 30)"
            )
            # Seed gate so EXISTS resolves to TRUE at CREATE STREAM.
            tdSql.execute(
                "insert into gate values ('2026-05-01 00:00:00', 1)"
            )
            self._wait_seed_visible(
                "select count(*) from gate", "gate",
            )

            tdLog.info(f"=== create stream sgo{_run_id} ===")
            # Use EXISTS inside the projection so every trigger event emits a
            # row regardless of gate state. flag is 1 when gate has rows,
            # 0 otherwise.  Without the REMOTE_ZERO_ROWS type-restore fix,
            # the AST node is rewritten to QUERY_NODE_VALUE on event 1 and
            # the walker stops re-dispatching the case, so event 2 keeps
            # replaying flag=1 even after the gate is emptied.
            tdSql.execute(
                f"create stream sgo{_run_id} count_window(1, 1, p) "
                f"from linea "
                f"into r as "
                f"select _twstart as ts, "
                f"max(case when exists (select * from gate) "
                f"then 1 else 0 end) as flag "
                f"from data"
            )

        def insert1(self):
            tdLog.info("=== event 1: gate non-empty -> flag=1 ===")
            tdSql.execute(
                "insert into linea values ('2026-05-01 00:00:00', 1)"
            )

        def check1(self):
            tdSql.checkResultsByFunc(retry=60,
                sql=f"select flag from {self.db}.r order by ts",
                func=lambda: tdSql.getRows() == 1
                and tdSql.compareData(0, 0, 1),
            )

        def insert2(self):
            tdLog.info("=== event 2: empty gate -> flag must be 0 ===")
            tdSql.execute("delete from gate")
            tdSql.execute(
                "insert into linea values ('2026-05-01 00:00:01', 1)"
            )

        def check2(self):
            sql = f"select flag from {self.db}.r order by ts"
            deadline = time.time() + 30
            while time.time() < deadline:
                tdSql.query(sql)
                if tdSql.getRows() >= 2:
                    break
                time.sleep(1)
            tdSql.query(sql)
            rows = tdSql.getRows()
            for i in range(rows):
                tdLog.info(f"check2 row{i} flag={tdSql.getData(i, 0)!r}")
            assert rows == 2, (
                f"event 2 produced no new row (rows={rows}); stream stalled "
                f"or output was suppressed"
            )
            v = tdSql.getData(1, 0)
            assert v == 0, (
                f"event 2 emitted flag={v} (expected 0); REMOTE_ZERO_ROWS "
                f"node replayed event 1's cached row count instead of "
                f"refetching after the gate was emptied"
            )

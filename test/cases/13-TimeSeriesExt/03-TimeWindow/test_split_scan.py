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

from new_test_framework.utils import tdLog, tdSql


class TestSplitScan:

    def setup_class(self):
        tdLog.debug(f"start to execute {__file__}")

    # --- util ---
    def _rows(self, sql):
        tdSql.query(sql, queryTimes=1)
        return [
            [tdSql.getData(row, col) for col in range(len(tdSql.cursor.description))]
            for row in range(tdSql.getRows())
        ]

    def _handoff_stats(self, sql):
        """Planned handoff modes plus the transfer and recycle counts for this query.

        The split scan path hands blocks from the producer subplan straight to the consumer
        instead of copying them. Nothing about the query result proves that happened -- a copy
        produces exactly the same rows -- so the run itself has to report it. EXPLAIN ANALYZE
        prints one row per operator as ``handoff=<mode>:<count>``: the mode is what the plan
        decided, the count is what actually happened.

        Both halves matter. A zero count on a node planned for copy is the decision being
        honoured; a zero count on a node planned for transfer means the transfer path was
        planned but never ran, which is exactly the failure a results-only test cannot see.

        The same row carries the recycle half, ``returned=<n> reused=<n>``: how many blocks came
        back to the producer's pool and how many pops found one there. A handoff count alone
        cannot tell a working pool from a leaking one, so both are returned here.

        Returns ``(modes, handoffs, returned, reused)``, each count being the largest seen on any
        node (the multi-node form is ``<avg>(<max>)``, and the max is the interesting one).
        """
        tdSql.query(f"explain analyze {sql}", queryTimes=1)
        modes = set()
        handoffs = 0
        returned = 0
        reused = 0
        for row in tdSql.queryResult:
            line = " ".join(str(col) for col in row if col is not None)
            marker = "Block Handoff:"
            if marker not in line:
                continue
            for field in line.split(marker, 1)[1].split():
                key, _, value = field.partition("=")
                if key == "handoff":
                    mode, _, count = value.partition(":")
                    modes.add(mode)
                    if "(" in count:
                        count = count.split("(", 1)[1].rstrip(")")
                    handoffs = max(handoffs, int(float(count)))
                elif key == "returned":
                    if "(" in value:
                        value = value.split("(", 1)[1].rstrip(")")
                    returned = max(returned, int(float(value)))
                elif key == "reused":
                    if "(" in value:
                        value = value.split("(", 1)[1].rstrip(")")
                    reused = max(reused, int(float(value)))
        return modes, handoffs, returned, reused

    def _assert_same_rows(self, expected, actual):
        expected = sorted(expected, key=repr)
        actual = sorted(actual, key=repr)
        # A plain assert so the mismatch itself reaches the failure output; checkAssert only
        # reports the last SQL text.
        assert expected == actual, f"split_scan result mismatch: expected={expected}, actual={actual}"

    # --- impl ---
    def do_prepare_data(self):
        tdSql.prepare("db_split_scan", drop=True, vgroups=2)
        tdSql.execute("use db_split_scan")
        tdSql.execute("create stable st(ts timestamp, v double) tags(t int)")

        base = 1704067200000
        for table in range(4):
            tdSql.execute(f"create table ct{table} using st tags({table})")
            values = " ".join(
                f"({base + window * 10000}, {table * 10 + window + 1}.0)"
                for window in range(3)
            )
            tdSql.execute(f"insert into ct{table} values {values}")

        # A second, disjoint range with enough rows to make the producer hand over many blocks.
        # The recycle checks need that: a block goes back to the pool only when the consumer asks
        # for the next one, so a query that produces one or two blocks has nothing observable to
        # recycle within its own lifetime.
        dense = 1705000000000
        for table in range(4):
            values = " ".join(
                f"({dense + row * 1000}, {table * 10 + (row % 7) + 1}.0)"
                for row in range(2000)
            )
            tdSql.execute(f"insert into ct{table} values {values}")

        print("prepare split scan data .............. [ passed ]")

    def do_verify_split_scan(self):
        sql = (
            "select tbname, _wstart as time, avg(v) as v from st "
            "where ts >= 1704067200000 and ts < 1704067230000 "
            "partition by tbname interval(10s)"
        )
        split_sql = sql.replace("select", "select /*+ split_scan() */", 1)

        expected = self._rows(sql)
        tdSql.checkRows(12)

        tdSql.query(f"explain verbose true {split_sql}", queryTimes=1)
        plan = "\n".join(str(row) for row in tdSql.queryResult)
        tdSql.checkAssert("Data Exchange" in plan, f"split_scan exchange missing: {plan}")
        tdSql.checkAssert("Table Scan" in plan, f"split_scan table scan missing: {plan}")

        for _ in range(3):
            self._assert_same_rows(expected, self._rows(split_sql))

        print("split scan interval results .......... [ passed ]")

    def do_verify_block_handoff(self):
        """The split path must actually transfer blocks, not just produce the same rows.

        Every query below runs through a producer subplan that is planned for ownership transfer
        automatically -- no client configuration is involved. EXPLAIN ANALYZE reports how many
        blocks each operator handed over; a zero everywhere would mean the transfer path is
        unreachable while all the result comparisons above still pass.
        """
        cases = {
            "interval": (
                "select tbname, _wstart as time, avg(v) as v from st "
                "where ts >= 1704067200000 and ts < 1704067230000 "
                "partition by tbname interval(10s)",
                True,
            ),
            # Multi-group end-of-group markers travel as their own blocks; a pooled block that
            # carried a stale baseGId would make an ordinary block look like one of these.
            "interval_group_end": (
                "select _wstart as time, count(*) as c from st "
                "where ts >= 1704067200000 and ts < 1704067230000 "
                "interval(10s)",
                True,
            ),
            # An empty range produces no block at all: the executor never publishes a zero-row
            # block and the sink rejects one, so there is nothing to transfer. The point of this
            # case is that the split path still returns an empty result, not that it hands
            # anything over -- asserting a handoff here would be asserting a contradiction.
            "empty_result": (
                "select tbname, _wstart as time, avg(v) as v from st "
                "where ts >= 1800000000000 and ts < 1800000010000 "
                "partition by tbname interval(10s)",
                False,
            ),
            # LIMIT stops the producer mid-stream, so the operator is not exhausted when it hands
            # the last block over -- the case where a "replenish only if not done" rule misfires.
            "limit": (
                "select tbname, _wstart as time, avg(v) as v from st "
                "where ts >= 1704067200000 and ts < 1704067230000 "
                "partition by tbname interval(10s) limit 5",
                True,
            ),
        }

        for name, (sql, expectHandoff) in cases.items():
            with_name = sql.replace("select", "select /*+ split_scan() */", 1)
            expected = self._rows(sql)
            actual = self._rows(with_name)
            self._assert_same_rows(expected, actual)

            modes, count, returned, reused = self._handoff_stats(with_name)
            tdSql.checkAssert(
                "transfer" in modes,
                f"split_scan {name}: no operator was planned for transfer, "
                f"the split path did not set up a handoff: modes={modes}",
            )
            if expectHandoff:
                tdSql.checkAssert(
                    count > 0,
                    f"split_scan {name}: an operator was planned for transfer but none reported a "
                    f"block handoff, the transfer path did not run",
                )
            else:
                tdSql.checkAssert(
                    count == 0,
                    f"split_scan {name}: an empty result reported a block handoff "
                    f"({count}), a zero-row block should never be transferred",
                )
            tdLog.info(
                f"split_scan {name}: modes={modes}, max handoff count={count}, "
                f"returned={returned}, reused={reused}"
            )

        self.do_verify_recycle()
        print("split scan block handoff ............. [ passed ]")

    def do_verify_recycle(self):
        """Handed-off blocks must come back to the producer's pool, and be reused from it.

        ``handoff=transfer:<n>`` only says blocks left the operator. It cannot tell a working
        pool from one that silently drops every block it is given, or from one that is never
        consulted -- in all three cases the query returns the same rows and reports the same
        transfer count. ``returned=`` and ``reused=`` are what separate them:

        * ``returned == 0`` -- the return path never ran; every block leaked.
        * ``reused == 0`` -- blocks came home but nothing ever took one out again, so every round
          still allocated a fresh block and the pool bought nothing.

        The query has to be big enough for this to be observable at all: a block is returned only
        when the consumer asks for the next one, so a query that produces one or two blocks
        finishes with them still in flight. Hence the dense range prepared in `do_prepare_data`.

        The counts are not asserted equal. EXPLAIN ANALYZE snapshots them while the exchange may
        still hold the last few blocks in ``pInFlight``; those go back on teardown. Exact
        one-for-one accounting is asserted at the unit level in
        ``ExecInfoReportsTheHandoffCounter``, where the consumer returns immediately.
        """
        sql = (
            "select tbname, _wstart as time, avg(v) as v from st "
            "where ts >= 1705000000000 and ts < 1705002000000 "
            "partition by tbname interval(1s)"
        )
        split_sql = sql.replace("select", "select /*+ split_scan() */", 1)

        self._assert_same_rows(self._rows(sql), self._rows(split_sql))

        modes, count, returned, reused = self._handoff_stats(split_sql)
        tdSql.checkAssert("transfer" in modes, f"split_scan recycle: no transfer planned: modes={modes}")
        # Well over a handful: the point of this case is that the pool is exercised repeatedly.
        tdSql.checkAssert(count >= 8, f"split_scan recycle: only {count} blocks were handed over")
        tdSql.checkAssert(
            returned > 0,
            f"split_scan recycle: {count} blocks were handed over but none came back to the "
            f"producer's pool, the return path never ran",
        )
        tdSql.checkAssert(
            reused > 0,
            f"split_scan recycle: {returned} blocks were returned to the pool but none was ever "
            f"reused, every round allocated a new block",
        )
        # Only blocks still in flight can be missing, and in-flight is bounded by the consumer's
        # fetch pipeline -- a few blocks, not a fraction of the total. A large shortfall means
        # blocks were dropped rather than deferred.
        tdSql.checkAssert(
            returned * 2 >= count,
            f"split_scan recycle: {count} blocks were handed over but only {returned} came back, "
            f"far more than could still be in flight -- blocks went missing",
        )
        tdLog.info(f"split_scan recycle: handoff={count}, returned={returned}, reused={reused}")
        print("split scan block recycle ............. [ passed ]")

    def do_verify_sma(self):
        """SMA-derived blocks must cross the handoff intact.

        A table scan can satisfy an interval max from block-level SMA instead of reading rows,
        and it then publishes a one-row block whose original row count lives outside the block
        data (data_load=sma in the plan). That representation has to survive a transfer: the
        consumer reads the same memory the producer would have copied, so a consumer that
        rewrote or dropped that side channel would show up as a wrong max, not as a crash.
        """
        sql = (
            "select tbname, _wstart as time, max(v) as v from st "
            "where ts >= 1704067200000 and ts < 1704067230000 "
            "partition by tbname interval(10s)"
        )
        split_sql = sql.replace("select", "select /*+ split_scan() */", 1)

        expected = self._rows(sql)
        self._assert_same_rows(expected, self._rows(split_sql))

        tdSql.query(f"explain verbose true {split_sql}", queryTimes=1)
        plan = "\n".join(str(row) for row in tdSql.queryResult)
        tdSql.checkAssert("data_load=sma" in plan, f"split_scan sma: plan did not use SMA: {plan}")

        modes, count, _, _ = self._handoff_stats(split_sql)
        tdSql.checkAssert("transfer" in modes, f"split_scan sma: no transfer planned: modes={modes}")
        tdSql.checkAssert(count > 0, "split_scan sma: no block handoff reported")

        print("split scan sma blocks ................ [ passed ]")

    def do_verify_cross_vgroup(self):
        """The handoff has to work across vgroups, not just within one.

        A query without a partition-by-tbname clause is split by vgroup instead: each vgroup
        plans its own producer and the consumer merges their streams. Every vgroup that lands in
        a different process than the consumer would force a copy or lose locality, so each one
        that does transfer must still be pinned to the consumer's execution node -- the same rule
        a single-vgroup split follows.
        """
        sql = (
            "select _wstart as time, count(*) as c, max(v) as m from st "
            "where ts >= 1704067200000 and ts < 1704067230000 interval(10s)"
        )
        split_sql = sql.replace("select", "select /*+ split_scan() */", 1)

        expected = self._rows(sql)
        self._assert_same_rows(expected, self._rows(split_sql))

        modes, count, _, _ = self._handoff_stats(split_sql)
        tdSql.checkAssert("transfer" in modes, f"split_scan cross-vgroup: no transfer planned: modes={modes}")
        tdSql.checkAssert(count > 0, "split_scan cross-vgroup: no block handoff reported")

        print("split scan cross-vgroup .............. [ passed ]")

    def do_verify_split_scan_varlen(self):
        """Variable-length payloads must survive the handoff.

        A transferred block is the same allocation the producer would otherwise have copied, so a
        consumer that frees or reallocates a column buffer it does not own shows up here and
        nowhere else. The payloads are deliberately longer than a pointer so the column data lives
        in a separate heap buffer, not inline in the block.
        """
        tdSql.execute("drop stable if exists st_varlen")
        tdSql.execute("create stable st_varlen(ts timestamp, s varchar(256)) tags(t int)")
        base = 1704067200000
        for table in range(2):
            tdSql.execute(f"create table vs{table} using st_varlen tags({table})")
            values = " ".join(
                f"({base + i * 10000}, '{{\"t\": {table}, \"i\": {i}, \"pad\": \"{'x' * (16 * (i + 1))}\"}}')"
                for i in range(3)
            )
            tdSql.execute(f"insert into vs{table} values {values}")

        sql = (
            "select tbname, _wstart as time, max(s) as s from st_varlen "
            "where ts >= 1704067200000 and ts < 1704067230000 "
            "partition by tbname interval(10s)"
        )
        split_sql = sql.replace("select", "select /*+ split_scan() */", 1)
        expected = self._rows(sql)
        self._assert_same_rows(expected, self._rows(split_sql))
        modes, count, _, _ = self._handoff_stats(split_sql)
        tdSql.checkAssert("transfer" in modes, f"split_scan varlen: no transfer planned: modes={modes}")
        tdSql.checkAssert(count > 0, "split_scan varlen: no block handoff reported")

        print("split scan varlen payloads ........... [ passed ]")

    # --- main ---
    def test_split_scan(self):
        """Split scan interval result and plan isolation

        1. Verify SPLIT_SCAN() preserves partition-by-tbname interval results
        2. Verify the split execution plan contains a data exchange and table scan
        3. Verify an eligible split path automatically transfers blocks (handoff counts > 0)
        4. Verify varlen payloads survive the transfer unchanged
        5. Verify SMA-derived one-row blocks survive the transfer unchanged
        6. Verify the handoff also happens when the split runs across vgroups
        7. Verify handed-off blocks are returned to the producer's pool and reused from it
        8. Run this in a dedicated CI case so the successful class teardown destroys taosd

        Catalog: Timeseries:TimeWindow

        Since: v3.4.2.0

        Labels: common,ci

        Jira: None

        History:
            - 2026-09-30 wpan Add SPLIT_SCAN regression coverage
            - 2026-10-22 dapan Add block handoff count, varlen, SMA and cross-vgroup coverage
            - 2026-10-22 dapan Gate the handoff on queryLocalBlockHandoff and cover the default off
            - 2026-10-23 dapan Assert the blocks come back to the pool and are reused from it
            - 2026-12-17 dapan Remove the config gate; eligible split queries transfer automatically

        """
        self.do_prepare_data()
        self.do_verify_split_scan()
        self.do_verify_block_handoff()
        self.do_verify_split_scan_varlen()
        self.do_verify_sma()
        self.do_verify_cross_vgroup()

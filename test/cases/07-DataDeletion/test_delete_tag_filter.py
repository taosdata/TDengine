# Copyright (c) 2016 TAOS Data, Inc. <jhtao@taosdata.com>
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

# -*- coding: utf-8 -*-

import glob
import os

from new_test_framework.utils import tdLog, tdSql, tdDnodes, clusterComCheck


class TestDeleteTagFilter:
    """DELETE on a super table narrowed by a TAG condition.

    Covers three engine-side behaviours that a tag-filtered DELETE depends on:

    - the TAG condition selects exactly the matching child tables, whether or not the tag
      carries an index (the index is only ever a pre-filter, so both must agree);
    - a DELETE matching no rows reports 0 affected rows instead of failing, which is the
      answer every vgroup holding none of the targeted child tables produces;
    - a vgroup whose DELETE scan matches nothing short-circuits on the leader
      (`TSDB_CODE_MSG_PREPROCESSED`) instead of proposing an empty Raft/WAL write round.

    Run with `-N 3 -M 3` so the database is created with 3 replicas and both the leader and
    follower paths are exercised; on a single-node dev cluster it falls back to replica 1.
    """

    # The vnode logs the empty-write short-circuit at debug level, which is not enabled by
    # default in the CI config.
    updatecfgDict = {"vDebugFlag": 135}

    SKIP_EMPTY_WRITE_LOG = "delete matched no rows, skip proposing an empty write"

    @staticmethod
    def _log_files():
        files = []
        for dnode in tdDnodes.dnodes:
            log_dir = getattr(dnode, "logDir", None)
            if not log_dir:
                continue
            files.extend(
                path
                for path in glob.glob(os.path.join(log_dir, "taosdlog.*"))
                if os.path.basename(path).startswith("taosdlog.")
            )
        return files

    def _replica(self):
        # Multi-replica coverage when the cluster has at least 3 ready dnodes; keep the case
        # runnable on a single-node dev cluster.
        return 3 if int(getattr(self, "dnode_nums", 1) or 1) >= 3 else 1

    @classmethod
    def _snapshot_logs(cls):
        snapshot = {}
        for path in cls._log_files():
            try:
                st = os.stat(path)
            except FileNotFoundError:
                continue
            snapshot[path] = (st.st_dev, st.st_ino, st.st_size)
        return snapshot

    @classmethod
    def _count_new_log(cls, snapshot, marker):
        """Count `marker` occurrences appended to taosd logs since `snapshot`."""
        count = 0
        for path in cls._log_files():
            try:
                st = os.stat(path)
            except FileNotFoundError:
                continue
            base = snapshot.get(path)
            if base is not None and base[0] == st.st_dev and base[1] == st.st_ino:
                start = base[2]
            else:
                # The file was created or rotated after the snapshot: read all of it.
                start = 0
            if st.st_size <= start:
                continue
            with open(path, "rb") as log_file:
                log_file.seek(start)
                count += log_file.read(st.st_size - start).decode("utf-8", "ignore").count(marker)
        return count

    def setup_class(cls):
        tdLog.debug("start to execute %s" % __file__)
        cls.dbname = "db_delete_tag_filter"
        # More vgroups than child tables, so the targeted table cannot be in all of them and the
        # empty-vgroup path is exercised on every tag-filtered delete below.
        cls.vgroups = 4
        cls.stbname = "scada_value"
        cls.devices = ["dev_a", "dev_b", "dev_c"]
        cls.rows_per_device = 10
        cls.ts = 1537146000000

    def prepare_data(self, indexed):
        """Rebuild the super table, optionally with an index on the second tag.

        The first tag (id) carries the automatic index the engine creates for a super table's
        first tag; raw_tag is never indexed and grp has none unless indexed=True, which adds an
        explicit index on grp to prove the index is only ever a pre-filter. raw_tag gives every
        run a tag that is guaranteed unindexed regardless of the indexed switch.
        """
        replica = self._replica()
        tdSql.execute(f"drop database if exists {self.dbname}")
        tdSql.execute(
            f"create database {self.dbname} vgroups {self.vgroups} replica {replica}"
        )
        if replica > 1:
            clusterComCheck.checkDbReady(self.dbname)
        tdSql.execute(f"use {self.dbname}")
        tdSql.execute(
            f"create table {self.stbname} (ts timestamp, val int) tags (id binary(32), grp binary(32), raw_tag binary(32))"
        )
        if indexed:
            tdSql.execute(f"create index idx_grp on {self.stbname} (grp)")

        for device in self.devices:
            tdSql.execute(
                f"create table t_{device} using {self.stbname} tags ('{device}', 'g_{device}', 'r_{device}')"
            )
            rows = " ".join(
                f"({self.ts + row * 1000}, {row})" for row in range(self.rows_per_device)
            )
            tdSql.execute(f"insert into t_{device} values {rows}")

    def do_tag_filtered_delete(self, indexed):
        self.prepare_data(indexed)
        total = len(self.devices) * self.rows_per_device
        tdSql.query(f"select count(*) from {self.stbname}")
        tdSql.checkData(0, 0, total)

        # Delete a closed sub-range of one device selected by its grp tag: 4 rows of dev_a and
        # nothing else. grp is unindexed for indexed=False and carries idx_grp for indexed=True.
        start = self.ts + 2 * 1000
        end = self.ts + 6 * 1000
        tdSql.execute(
            f"delete from {self.stbname} where ts >= {start} and ts < {end} and grp = 'g_dev_a'"
        )
        tdSql.checkAffectedRows(4)

        tdSql.query(f"select count(*) from {self.stbname} where grp = 'g_dev_a'")
        tdSql.checkData(0, 0, self.rows_per_device - 4)
        # The other devices must be untouched -- a tag filter that leaked would show up here.
        for device in self.devices[1:]:
            tdSql.query(f"select count(*) from {self.stbname} where grp = 'g_{device}'")
            tdSql.checkData(0, 0, self.rows_per_device)
        tdSql.query(f"select count(*) from {self.stbname}")
        tdSql.checkData(0, 0, total - 4)

        # The surviving dev_a rows must be exactly those outside the deleted window.
        tdSql.query(f"select ts from {self.stbname} where grp = 'g_dev_a' order by ts")
        expected = [
            self.ts + row * 1000
            for row in range(self.rows_per_device)
            if not (start <= self.ts + row * 1000 < end)
        ]
        tdSql.checkRows(len(expected))
        for index, value in enumerate(expected):
            tdSql.checkData(index, 0, value)

        print("tag filtered delete ...................... [ passed ]")

    def do_delete_on_auto_indexed_tag(self):
        # The first tag id carries the automatic index, which is the exact shape of the field
        # defect: a super table DELETE narrowed by the indexed tag must not change the result.
        self.prepare_data(False)
        total = len(self.devices) * self.rows_per_device

        start = self.ts + 3 * 1000
        end = self.ts + 7 * 1000
        tdSql.execute(
            f"delete from {self.stbname} where ts >= {start} and ts < {end} and id = 'dev_a'"
        )
        tdSql.checkAffectedRows(4)

        tdSql.query(f"select count(*) from {self.stbname} where id = 'dev_a'")
        tdSql.checkData(0, 0, self.rows_per_device - 4)
        tdSql.query(f"select count(*) from {self.stbname}")
        tdSql.checkData(0, 0, total - 4)

        print("delete on auto indexed tag ............... [ passed ]")

    def do_delete_matching_nothing(self, indexed):
        self.prepare_data(indexed)
        total = len(self.devices) * self.rows_per_device

        # A tag value no child table carries: every vgroup matches nothing.
        snapshot = self._snapshot_logs()
        tdSql.execute(
            f"delete from {self.stbname} where ts >= {self.ts} and grp = 'g_missing'"
        )
        tdSql.checkAffectedRows(0)
        # The vnodes holding no matching rows must short-circuit on the leader rather than
        # propose an empty Raft/WAL write round.
        assert self._count_new_log(snapshot, self.SKIP_EMPTY_WRITE_LOG) > 0, (
            "zero-row TAG-filtered DELETE did not take the empty-write short-circuit"
        )

        # An existing device, but a time range holding no rows.
        future = self.ts + 10000 * 1000
        snapshot = self._snapshot_logs()
        tdSql.execute(
            f"delete from {self.stbname} where ts >= {future} and id = 'dev_a'"
        )
        tdSql.checkAffectedRows(0)
        assert self._count_new_log(snapshot, self.SKIP_EMPTY_WRITE_LOG) > 0, (
            "zero-row time-window DELETE did not take the empty-write short-circuit"
        )

        # Nothing may have been removed by either statement.
        tdSql.query(f"select count(*) from {self.stbname}")
        tdSql.checkData(0, 0, total)

        # A delete that does match still works afterwards, so the no-op path left the vgroups
        # in a state that accepts further writes.
        tdSql.execute(
            f"delete from {self.stbname} where ts >= {self.ts} and grp = 'g_dev_a'"
        )
        tdSql.checkAffectedRows(self.rows_per_device)
        tdSql.query(f"select count(*) from {self.stbname}")
        tdSql.checkData(0, 0, total - self.rows_per_device)

        print("delete matching nothing ................... [ passed ]")

    def do_delete_with_column_filter_and_tag(self, indexed):
        self.prepare_data(indexed)
        total = len(self.devices) * self.rows_per_device

        # A TAG condition together with two ordinary-column predicates. The column filter becomes
        # a top-level AND on the scan's pConditions, while the TAG condition lives on the scan's
        # own tag fields. The optimizer must keep the TAG condition: dropping it would let the
        # val range delete rows from every device, not only from dev_a.
        start = self.ts + 1 * 1000
        end = self.ts + 9 * 1000
        tdSql.execute(
            f"delete from {self.stbname} where ts >= {start} and ts < {end} "
            f"and id = 'dev_a' and val > 2 and val < 6"
        )
        tdSql.checkAffectedRows(3)

        tdSql.query(f"select count(*) from {self.stbname} where id = 'dev_a'")
        tdSql.checkData(0, 0, self.rows_per_device - 3)
        # The other devices must keep all their rows: the TAG filter was not lost.
        for device in self.devices[1:]:
            tdSql.query(f"select count(*) from {self.stbname} where id = '{device}'")
            tdSql.checkData(0, 0, self.rows_per_device)
        tdSql.query(f"select count(*) from {self.stbname}")
        tdSql.checkData(0, 0, total - 3)

        # The surviving dev_a rows must be exactly those outside the deleted values.
        tdSql.query(f"select ts from {self.stbname} where id = 'dev_a' order by ts")
        expected = [
            self.ts + row * 1000
            for row in range(self.rows_per_device)
            if not (2 < row < 6)
        ]
        tdSql.checkRows(len(expected))
        for index, value in enumerate(expected):
            tdSql.checkData(index, 0, value)

        # Same shape narrowed by the second tag (unindexed or explicitly indexed depending on
        # the case), deleting rows 3..5 of dev_b.
        tdSql.execute(
            f"delete from {self.stbname} where grp = 'g_dev_b' and val > 2 and val < 6"
        )
        tdSql.checkAffectedRows(3)
        tdSql.query(f"select count(*) from {self.stbname} where grp = 'g_dev_b'")
        tdSql.checkData(0, 0, self.rows_per_device - 3)
        tdSql.query(f"select count(*) from {self.stbname}")
        tdSql.checkData(0, 0, total - 6)

        # An OR of column predicates is not a top-level AND; the tag condition must survive too.
        tdSql.execute(
            f"delete from {self.stbname} where id = 'dev_c' and (val = 0 or val = 1)"
        )
        tdSql.checkAffectedRows(2)
        tdSql.query(f"select count(*) from {self.stbname} where id = 'dev_c'")
        tdSql.checkData(0, 0, self.rows_per_device - 2)
        tdSql.query(f"select count(*) from {self.stbname}")
        tdSql.checkData(0, 0, total - 8)

        # A column filter that matches no row leaves everything untouched and reports 0.
        tdSql.execute(
            f"delete from {self.stbname} where id = 'dev_a' and val > 100 and val < 200"
        )
        tdSql.checkAffectedRows(0)
        tdSql.query(f"select count(*) from {self.stbname}")
        tdSql.checkData(0, 0, total - 8)

        # A delete that does match still works afterwards.
        tdSql.execute(f"delete from {self.stbname} where id = 'dev_a' and val = 0")
        tdSql.checkAffectedRows(1)
        tdSql.query(f"select count(*) from {self.stbname} where id = 'dev_a'")
        tdSql.checkData(0, 0, self.rows_per_device - 4)
        tdSql.query(f"select count(*) from {self.stbname}")
        tdSql.checkData(0, 0, total - 9)

        print("delete with column filter and tag ........ [ passed ]")

    def do_mixed_and_unindexed_tag_filters(self, indexed):
        """TAG conditions mixing indexed and unindexed tags, plus operators the index cannot serve.

        The tag index is only a pre-filter: the exact TAG condition must decide the result for
        an AND mixing indexed/unindexed tags, for an OR mixing them, for an operator on an
        indexed tag that the index reports as not-indexable, and for an unindexed-only filter.
        """
        self.prepare_data(indexed)
        total = len(self.devices) * self.rows_per_device

        # AND of the auto-indexed tag id and the always-unindexed tag raw_tag: only the indexed
        # conjunct can go to the index, the exact condition must still apply both.
        start = self.ts + 2 * 1000
        end = self.ts + 5 * 1000
        tdSql.execute(
            f"delete from {self.stbname} where ts >= {start} and ts < {end} "
            f"and id = 'dev_a' and raw_tag = 'r_dev_a'"
        )
        tdSql.checkAffectedRows(3)
        tdSql.query(f"select count(*) from {self.stbname} where id = 'dev_a'")
        tdSql.checkData(0, 0, self.rows_per_device - 3)
        tdSql.query(f"select count(*) from {self.stbname}")
        tdSql.checkData(0, 0, total - 3)

        # Contradicting tags: the indexed tag alone matches dev_b, but the exact condition also
        # requires raw_tag = 'r_dev_a'. Using the coarse index condition as the only filter would
        # delete rows of dev_b here.
        tdSql.execute(
            f"delete from {self.stbname} where ts >= {start} and ts < {end} "
            f"and id = 'dev_b' and raw_tag = 'r_dev_a'"
        )
        tdSql.checkAffectedRows(0)
        for device in self.devices[1:]:
            tdSql.query(f"select count(*) from {self.stbname} where id = '{device}'")
            tdSql.checkData(0, 0, self.rows_per_device)
        tdSql.query(f"select count(*) from {self.stbname}")
        tdSql.checkData(0, 0, total - 3)

        # OR mixing an indexed and an unindexed tag: the index cannot cover the whole disjunction
        # (it reports NOT_INDEX), so the exact tag condition must select rows 5..6 of dev_a and
        # dev_c, and leave dev_b untouched.
        start = self.ts + 5 * 1000
        end = self.ts + 7 * 1000
        tdSql.execute(
            f"delete from {self.stbname} where ts >= {start} and ts < {end} "
            f"and (id = 'dev_a' or raw_tag = 'r_dev_c')"
        )
        tdSql.checkAffectedRows(4)
        tdSql.query(f"select count(*) from {self.stbname} where id = 'dev_a'")
        tdSql.checkData(0, 0, self.rows_per_device - 5)
        tdSql.query(f"select count(*) from {self.stbname} where id = 'dev_c'")
        tdSql.checkData(0, 0, self.rows_per_device - 2)
        tdSql.query(f"select count(*) from {self.stbname} where id = 'dev_b'")
        tdSql.checkData(0, 0, self.rows_per_device)

        # LIKE on the indexed tag: the index layer reports NOT_INDEX even though the index gate
        # is set, so the exact condition must still match rows 7..8 of dev_a.
        start = self.ts + 7 * 1000
        end = self.ts + 9 * 1000
        tdSql.execute(
            f"delete from {self.stbname} where ts >= {start} and ts < {end} and id like 'dev_a'"
        )
        tdSql.checkAffectedRows(2)
        tdSql.query(f"select count(*) from {self.stbname} where id = 'dev_a'")
        tdSql.checkData(0, 0, self.rows_per_device - 7)

        # Unindexed-only TAG filter: the index gate is not set at all, so the executor must fall
        # back to reading each candidate table's tags.
        tdSql.execute(
            f"delete from {self.stbname} where ts >= {self.ts} and ts < {self.ts + 1000} "
            f"and raw_tag = 'r_dev_b'"
        )
        tdSql.checkAffectedRows(1)
        tdSql.query(f"select count(*) from {self.stbname} where id = 'dev_b'")
        tdSql.checkData(0, 0, self.rows_per_device - 1)

        # A delete mixing both tags still works afterwards.
        tdSql.execute(
            f"delete from {self.stbname} where ts >= {self.ts} and ts < {self.ts + 1000} "
            f"and id = 'dev_c' and raw_tag = 'r_dev_c'"
        )
        tdSql.checkAffectedRows(1)
        tdSql.query(f"select count(*) from {self.stbname} where id = 'dev_c'")
        tdSql.checkData(0, 0, self.rows_per_device - 3)
        tdSql.query(f"select count(*) from {self.stbname}")
        tdSql.checkData(0, 0, total - 11)

        print("delete with mixed/unindexed tag filters ..... [ passed ]")

    def do_cleanup(self):
        tdSql.execute(f"drop database {self.dbname}")

    def test_delete_tag_filter_with_column_filter(self):
        """Delete from a super table filtered by TAG and an ordinary column filter

        1. Create a super table spread over several vgroups with one child table per device
        2. Delete a time sub-range of a single device filtered by the auto-indexed TAG and two
           ordinary-column predicates
        3. Verify only that device lost rows and the other devices are untouched
        4. Repeat with the second TAG, with and without an explicit index on it
        5. Delete with an OR of column predicates combined with a TAG
        6. Check a column filter that matches no rows reports 0 affected rows and removes nothing
        7. Verify the affected row counts and remaining data are exact

        Since: v3.4.4.0

        Labels: common,ci

        Jira: None

        History:
            - 2026-12-28 Added to cover the TAG condition surviving a multi-predicate column
              filter push-down
        """
        for indexed in [False, True]:
            tdLog.debug(f"tag-filtered delete with column filter, indexed tag: {indexed}")
            self.do_delete_with_column_filter_and_tag(indexed)

        self.do_cleanup()

    def test_delete_tag_filter_mixed_and_unindexed(self):
        """Delete from a super table with mixed indexed/unindexed TAG conditions

        1. Create a super table with an auto-indexed first tag, an optionally indexed second
           tag, and a third tag that is never indexed
        2. Delete with an AND of the indexed tag and the unindexed tag and verify only matching
           rows are removed
        3. Delete with contradicting tags and verify nothing is removed
        4. Delete with an OR mixing the indexed and unindexed tags, which the index cannot serve
        5. Delete with LIKE on the indexed tag, which the index reports as not-indexable
        6. Delete with only the unindexed tag, forcing the full per-table tag evaluation
        7. Verify the affected row counts and remaining data are exact

        Since: v3.4.4.0

        Labels: common,ci

        Jira: None

        History:
            - 2026-12-28 Added to pin the tag index as a pre-filter for mixed and unindexed
              TAG conditions on DELETE
        """
        for indexed in [False, True]:
            tdLog.debug(f"mixed/unindexed tag delete, indexed grp: {indexed}")
            self.do_mixed_and_unindexed_tag_filters(indexed)

        self.do_cleanup()

    def test_delete_tag_filter(self):
        """Delete from a super table filtered by TAG

        1. Create a super table spread over several vgroups with one child table per device
        2. Delete a time sub-range of a single device selected by an unindexed TAG
        3. Repeat with an explicit index on the filtering tag, which must not change the result
        4. Delete a sub-range selected by the auto-indexed first tag
        5. Check a delete matching no rows reports 0 affected rows and removes nothing
        6. Check the vnodes that matched no rows short-circuit instead of proposing an empty
           write round

        Since: v3.4.4.0

        Labels: common,ci

        Jira: None

        History:
            - 2026-11-16 Added with the tag index pre-filter for DELETE
        """
        for indexed in [False, True]:
            tdLog.debug(f"tag-filtered delete, indexed tag: {indexed}")
            self.do_tag_filtered_delete(indexed)
            self.do_delete_matching_nothing(indexed)

        self.do_delete_on_auto_indexed_tag()
        self.do_cleanup()

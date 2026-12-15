# Copyright (c) 2019 TAOS Data, Inc. <jhtao@taosdata.com>
#
# SPDX-License-Identifier: AGPL-3.0-or-later
#
# This program is free software: you can use, redistribute, and/or modify
# it under the terms of the GNU Affero General Public License, version 3
# or later ("AGPL"), as published by the Free Software Foundation.
#
# This program is distributed in the hope that it will be useful, but
# WITHOUT ANY WARRANTY; without even the implied warranty of MERCHANTABILITY
# or FITNESS FOR A PARTICULAR PURPOSE. See the GNU Affero General Public
# License for more details.
#
# You should have received a copy of the GNU Affero General Public License
# along with this program. If not, see <http://www.gnu.org/licenses/>.

from new_test_framework.utils import tdLog, tdSql


class TestAsofJoinSingleVgroupTagFilter:
    """Regression coverage for per-scan tag filters in multi-scan subplans.

    On a single-vgroup database, several scan nodes can share one subplan.
    Their tag filters must stay bound to each scan instead of overwriting the
    single subplan-level tag condition.
    """

    VG1_DB = "test_asof_tag_vg1"
    VG2_DB = "test_asof_tag_vg2"

    def setup_class(self):
        tdLog.debug(f"start to execute {__file__}")
        for db, vgroups in ((self.VG1_DB, 1), (self.VG2_DB, 2)):
            tdSql.execute(f"DROP DATABASE IF EXISTS {db}")
            tdSql.execute(f"CREATE DATABASE {db} VGROUPS {vgroups}")
            tdSql.execute(f"USE {db}")
            tdSql.execute(
                "CREATE STABLE run ("
                "ts TIMESTAMP, event_time TIMESTAMP, power DOUBLE, "
                "wind_speed DOUBLE, status TINYINT"
                ") TAGS (turbine_id INT, location BINARY(64))"
            )
            tdSql.execute("CREATE STABLE fault (ts TIMESTAMP, fault_code NCHAR(16)) TAGS (turbine_id INT)")
            tdSql.execute("CREATE TABLE run_1 USING run TAGS (1, 'Beijing')")
            tdSql.execute("CREATE TABLE run_2 USING run TAGS (2, 'Beijing')")
            tdSql.execute("CREATE TABLE fault_1 USING fault TAGS (1)")
            tdSql.execute("CREATE TABLE fault_2 USING fault TAGS (2)")
            tdSql.execute(
                "INSERT INTO run_1 (ts, power) VALUES "
                "('2026-01-01 10:00:00', 1)('2026-01-01 10:01:00', 2)('2026-01-01 10:02:00', 3)"
            )
            tdSql.execute(
                "INSERT INTO run_2 (ts, power) VALUES "
                "('2026-01-01 10:00:30', 5)('2026-01-01 10:02:30', 6)"
            )
            tdSql.execute(
                "INSERT INTO fault_1 VALUES ('2026-01-01 10:00:30', 'F001')('2026-01-01 10:02:00', 'F002')"
            )
            tdSql.execute("INSERT INTO fault_2 VALUES ('2026-01-01 10:01:00', 'F001')")

    @staticmethod
    def query_rows(sql):
        tdSql.query(sql)
        return [tuple(row) for row in tdSql.queryResult]

    @staticmethod
    def _case1_sql(db, hint=""):
        return (
            f"SELECT {hint}f.turbine_id, f.ts, r.ts, r.power "
            f"FROM {db}.fault f LEFT ASOF JOIN {db}.run r "
            "ON f.ts > r.ts AND f.turbine_id = r.turbine_id "
            "JLIMIT 2 ORDER BY f.turbine_id, f.ts, r.ts"
        )

    @staticmethod
    def _case2_sql(db, hint=""):
        return (
            f"SELECT {hint}f.turbine_id, f.ts, r.ts "
            f"FROM {db}.fault f LEFT ASOF JOIN {db}.fault r "
            "ON f.ts >= r.ts AND f.turbine_id = r.turbine_id "
            "WHERE f.turbine_id = 1 ORDER BY f.turbine_id, f.ts, r.ts"
        )

    def test_asof_join_single_vgroup_different_tag_col_ids(self):
        """LEFT ASOF JOIN across stables with different tag column ids.

        The automatically added right-side NOT NULL tag filter must not be
        applied to the left scan (whose turbine_id tag has another colId).

        Catalog:
            - Query:Join

        Since: v3.4.4.0

        Labels: common,ci,integration,functional

        Jira: 7210377894
        """
        vg1 = self.query_rows(self._case1_sql(self.VG1_DB))
        vg2 = self.query_rows(self._case1_sql(self.VG2_DB))
        tdSql.checkRows(4)
        tdSql.checkEqual(vg1, vg2)
        tdSql.checkEqual([row[3] for row in vg1], [1.0, 1.0, 2.0, 5.0])

        hinted = self.query_rows(self._case1_sql(self.VG1_DB, "/*+ SPLIT_SCAN() */ "))
        tdSql.checkRows(4)
        tdSql.checkEqual(hinted, vg2)

        filter_sql = (
            "SELECT f.turbine_id, r.turbine_id, r.power "
            "FROM {db}.fault f LEFT ASOF JOIN {db}.run r "
            "ON f.ts > r.ts AND f.turbine_id = r.turbine_id "
            "WHERE f.turbine_id = 1 AND r.turbine_id = 1 "
            "ORDER BY f.turbine_id, f.ts, r.ts"
        )
        filtered_vg1 = self.query_rows(filter_sql.format(db=self.VG1_DB))
        tdSql.checkRows(2)
        filtered_vg2 = self.query_rows(filter_sql.format(db=self.VG2_DB))
        tdSql.checkRows(2)
        tdSql.checkEqual(filtered_vg1, filtered_vg2)
        tdSql.checkEqual([row[2] for row in filtered_vg1], [1.0, 2.0])

        right_filter_sql = (
            "SELECT f.turbine_id, r.turbine_id, r.power "
            "FROM {db}.fault f LEFT ASOF JOIN {db}.run r "
            "ON f.ts > r.ts AND f.turbine_id = r.turbine_id "
            "WHERE r.turbine_id = 2 ORDER BY f.turbine_id, f.ts, r.ts"
        )
        right_vg1 = self.query_rows(right_filter_sql.format(db=self.VG1_DB))
        tdSql.checkRows(1)
        right_vg2 = self.query_rows(right_filter_sql.format(db=self.VG2_DB))
        tdSql.checkRows(1)
        tdSql.checkEqual(right_vg1, right_vg2)
        tdSql.checkEqual(right_vg1, [(2, 2, 5.0)])

        tdSql.execute(f"FLUSH DATABASE {self.VG1_DB}")
        flushed = self.query_rows(self._case1_sql(self.VG1_DB))
        tdSql.checkEqual(flushed, vg2)

    def test_asof_join_single_vgroup_self_join_where_tag_filter(self):
        """Self LEFT ASOF JOIN must keep the left scan's WHERE tag filter.

        On a single-vgroup database the left and right scans share one subplan;
        the left WHERE tag predicate must not be overwritten by the right
        scan's automatically added NOT NULL tag predicate.

        Catalog:
            - Query:Join

        Since: v3.4.4.0

        Labels: common,ci,integration,functional

        Jira: 7210377894
        """
        vg1 = self.query_rows(self._case2_sql(self.VG1_DB))
        vg2 = self.query_rows(self._case2_sql(self.VG2_DB))
        tdSql.checkRows(2)
        tdSql.checkEqual(vg1, vg2)
        tdSql.checkEqual([row[0] for row in vg1], [1, 1])

        hinted = self.query_rows(self._case2_sql(self.VG1_DB, "/*+ SPLIT_SCAN() */ "))
        tdSql.checkRows(2)
        tdSql.checkEqual(hinted, vg2)

    def test_stable_hash_join_single_vgroup_where_tag_filter(self):
        """Inner stable self-join keeps its WHERE tag filter on one-vgroup data.

        The dynamic stable hash-join path places tag scans and table scans in
        one subplan, so each scan must apply its own tag condition instead of a
        shared subplan-level condition.

        Catalog:
            - Query:Join

        Since: v3.4.4.0

        Labels: common,ci,integration,functional

        Jira: 7210377894
        """
        sql = (
            "SELECT a.turbine_id, b.turbine_id, a.ts "
            "FROM {db}.fault a JOIN {db}.fault b "
            "ON a.ts = b.ts AND a.turbine_id = b.turbine_id "
            "WHERE a.turbine_id = 1 ORDER BY a.ts"
        )
        vg1 = self.query_rows(sql.format(db=self.VG1_DB))
        vg2 = self.query_rows(sql.format(db=self.VG2_DB))
        tdSql.checkRows(2)
        tdSql.checkEqual(vg1, vg2)
        tdSql.checkEqual([row[0] for row in vg1], [1, 1])

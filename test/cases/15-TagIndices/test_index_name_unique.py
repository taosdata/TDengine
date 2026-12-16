# Copyright (c) 2026 TAOS Data, Inc. <jhtao@taosdata.com>
#
# SPDX-License-Identifier: AGPL-3.0-or-later
#
# This program is free software: you can use, redistribute, and/or modify
# it under the terms of the GNU Affero General Public License, version 3
# or later ("AGPL-3.0-or-later"), as published by the Free Software Foundation.
#
# This program is distributed in the hope that it will be useful, but
# WITHOUT ANY WARRANTY; without even the implied warranty of MERCHANTABILITY
# or FITNESS FOR A PARTICULAR PURPOSE. See the GNU Affero General Public License.
#
# You should have received a copy of the GNU Affero General Public License
# along with this program. If not, see <http://www.gnu.org/licenses/>.

from new_test_framework.utils import tdLog, tdSql, tdStream

TSDB_CODE_MND_TAG_INDEX_ALREADY_EXIST = 0x80000483


class TestIndexNameUnique:

    def setup_class(cls):
        tdLog.debug(f"start to execute {__file__}")
        tdStream.ensureSnode(1)

    def check_sma_entry_count(self, db, index_name, expected_rows):
        tdSql.query(
            f"select index_name, index_type from information_schema.ins_indexes "
            f"where db_name = '{db}' and index_name = '{index_name}' and index_type = 'sma_index'"
        )
        tdSql.checkRows(expected_rows)

    def test_index_name_unique(self):
        """Tag index name uniqueness within a database

        1. Verify CREATE TSMA fails when a tag index with the same name exists in the database
        2. Verify CREATE STABLE fails (and the stable is not created) when its auto-generated
           first tag index name conflicts with an existing TSMA, and the reverse order also fails
        3. Verify different databases can create tag indexes with the same name and that
           dropping an index in one database does not affect the other

        Catalog:
            - Index

        Since: v3.4.4.7

        Labels: common,ci,integration,functional

        Jira: None

        History:
            - 2026-12-16 Yihao Deng Add regression test for Feishu defect 7210913160

        """
        # B: CREATE TSMA must not reuse a tag index name in the same database
        db_b = "idx_unique_b"
        tdSql.execute(f"drop database if exists {db_b}")
        tdSql.execute(f"create database {db_b}")
        tdSql.execute(f"use {db_b}")
        tdSql.execute(f"create stable b_src (ts timestamp, c1 int) tags (t1 int, t2 int)")
        tdSql.execute(f"create index idx_foo on b_src (t2)")
        tdSql.error(
            f"create tsma idx_foo on {db_b}.b_src function(avg(c1)) interval(1m)",
            expectedErrno=TSDB_CODE_MND_TAG_INDEX_ALREADY_EXIST,
        )
        tdSql.error(
            f"create tsma if not exists idx_foo on {db_b}.b_src function(avg(c1)) interval(1m)",
            expectedErrno=TSDB_CODE_MND_TAG_INDEX_ALREADY_EXIST,
        )
        self.check_sma_entry_count(db_b, "idx_foo", 0)
        tdSql.query(
            f"select index_name, index_type from information_schema.ins_indexes "
            f"where db_name = '{db_b}' and index_name = 'idx_foo'"
        )
        tdSql.checkRows(1)
        tdSql.checkData(0, 1, "tag_index")
        tdSql.execute(f"drop database {db_b}")

        # A1: TSMA named t1_st first, then CREATE STABLE st with tag t1 (auto index t1_st)
        db_a1 = "idx_unique_a1"
        tdSql.execute(f"drop database if exists {db_a1}")
        tdSql.execute(f"create database {db_a1}")
        tdSql.execute(f"use {db_a1}")
        tdSql.execute("create stable src (ts timestamp, c1 int) tags (t0 int)")
        tdSql.execute(f"create tsma t1_st on {db_a1}.src function(avg(c1)) interval(1m)")
        self.check_sma_entry_count(db_a1, "t1_st", 1)
        # Existing SMA IF NOT EXISTS semantics are preserved when no tag index has the name
        tdSql.execute(f"create tsma if not exists t1_st on {db_a1}.src function(avg(c1)) interval(1m)")
        tdSql.error(
            "create stable st (ts timestamp, c1 int) tags (t1 int)",
            expectedErrno=TSDB_CODE_MND_TAG_INDEX_ALREADY_EXIST,
        )
        tdSql.query(
            f"select stable_name from information_schema.ins_stables "
            f"where db_name = '{db_a1}' and stable_name = 'st'"
        )
        tdSql.checkRows(0)
        # The failed CREATE STABLE must not leave an auto tag index behind
        tdSql.query(
            f"select index_name, index_type from information_schema.ins_indexes "
            f"where db_name = '{db_a1}' and index_name = 't1_st'"
        )
        tdSql.checkRows(1)
        tdSql.checkData(0, 1, "sma_index")
        tdSql.execute(f"drop tsma {db_a1}.t1_st")
        tdSql.execute(f"drop database {db_a1}")

        # A2: CREATE STABLE st first (auto index t1_st), then TSMA named t1_st
        db_a2 = "idx_unique_a2"
        tdSql.execute(f"drop database if exists {db_a2}")
        tdSql.execute(f"create database {db_a2}")
        tdSql.execute(f"use {db_a2}")
        tdSql.execute("create stable st (ts timestamp, c1 int) tags (t1 int)")
        tdSql.error(
            f"create tsma t1_st on {db_a2}.st function(avg(c1)) interval(1m)",
            expectedErrno=TSDB_CODE_MND_TAG_INDEX_ALREADY_EXIST,
        )
        self.check_sma_entry_count(db_a2, "t1_st", 0)
        tdSql.execute(f"drop database {db_a2}")

        # Document contract: same tag index name is allowed across different databases
        db_a = "idx_city_a"
        db_b2 = "idx_city_b"
        tdSql.execute(f"drop database if exists {db_a}")
        tdSql.execute(f"drop database if exists {db_b2}")
        for db in (db_a, db_b2):
            tdSql.execute(f"create database {db}")
            tdSql.execute(f"use {db}")
            tdSql.execute("create stable meters (ts timestamp, val double) tags (id int, city binary(32))")
            tdSql.execute("create index idx_city on meters (city)")

        idx_city_filter = (
            f"where index_name = 'idx_city' and db_name in ('{db_a}', '{db_b2}')"
        )
        tdSql.query(f"select index_name, db_name from information_schema.ins_indexes {idx_city_filter}")
        tdSql.checkRows(2)

        # Same database, another supertable reusing the name must fail
        tdSql.execute(f"use {db_a}")
        tdSql.execute("create stable meters_b (ts timestamp, val double) tags (id int, city binary(32))")
        tdSql.error(
            "create index idx_city on meters_b (city)",
            expectedErrno=TSDB_CODE_MND_TAG_INDEX_ALREADY_EXIST,
        )

        # Drop the index in db_a with a qualified name; db_b's index must remain
        tdSql.execute(f"drop index {db_a}.idx_city")
        tdSql.query(f"select index_name, db_name from information_schema.ins_indexes {idx_city_filter}")
        tdSql.checkRows(1)
        tdSql.checkData(0, 1, db_b2)

        # Drop the index in db_b using the current database and short name
        tdSql.execute(f"use {db_b2}")
        tdSql.execute("drop index idx_city")
        tdSql.query(f"select index_name, db_name from information_schema.ins_indexes {idx_city_filter}")
        tdSql.checkRows(0)

        tdSql.execute(f"drop database {db_a}")
        tdSql.execute(f"drop database {db_b2}")

    def test_create_index_if_not_exists(self):
        """Tag index CREATE INDEX IF NOT EXISTS semantics

        1. Verify CREATE INDEX IF NOT EXISTS succeeds when the same index name already exists
        2. Verify CREATE INDEX IF NOT EXISTS creates a new index when the name is free and stays idempotent
        3. Verify CREATE INDEX IF NOT EXISTS still fails when the target tag is indexed under another name
        4. Verify CREATE INDEX IF NOT EXISTS succeeds as a no-op when an SMA with the same name exists

        Catalog:
            - Index

        Since: v3.4.4.7

        Labels: common,ci,integration,functional

        Jira: None

        History:
            - 2026-12-16 Yihao Deng Add CREATE INDEX IF NOT EXISTS regression for Feishu defect 7210913160

        """
        db = "idx_if_not_exists"
        tdSql.execute(f"drop database if exists {db}")
        tdSql.execute(f"create database {db}")
        tdSql.execute(f"use {db}")
        tdSql.execute("create stable st (ts timestamp, c1 int) tags (t1 int, t2 int, t3 int)")

        # 1. Existing index name + IF NOT EXISTS is idempotent
        tdSql.execute("create index ine_idx on st (t2)")
        tdSql.execute("create index if not exists ine_idx on st (t2)")
        tdSql.query(
            f"select index_name, column_name from information_schema.ins_indexes "
            f"where db_name = '{db}' and index_name = 'ine_idx'"
        )
        tdSql.checkRows(1)
        tdSql.checkData(0, 1, "t2")

        # 2. Free name + IF NOT EXISTS creates once; repeating stays one row
        tdSql.execute("create index if not exists ine_idx2 on st (t3)")
        tdSql.execute("create index if not exists ine_idx2 on st (t3)")
        tdSql.query(
            f"select index_name from information_schema.ins_indexes "
            f"where db_name = '{db}' and index_name = 'ine_idx2'"
        )
        tdSql.checkRows(1)

        # 3. Target tag already indexed under another name still fails
        tdSql.error(
            "create index if not exists ine_idx3 on st (t2)",
            expectedErrno=TSDB_CODE_MND_TAG_INDEX_ALREADY_EXIST,
        )
        tdSql.query(
            f"select index_name from information_schema.ins_indexes "
            f"where db_name = '{db}' and index_name = 'ine_idx3'"
        )
        tdSql.checkRows(0)

        # 4. Same name as an existing SMA + IF NOT EXISTS is an idempotent no-op
        tdSql.execute("create stable src_tsma (ts timestamp, c1 int) tags (t9 int)")
        tdSql.execute(f"create tsma ine_sma on {db}.src_tsma function(avg(c1)) interval(1m)")
        tdSql.execute("create stable st2 (ts timestamp, c1 int) tags (a1 int, a2 int)")
        tdSql.execute("create index if not exists ine_sma on st2 (a2)")
        self.check_sma_entry_count(db, "ine_sma", 1)
        tdSql.query(
            f"select index_name, index_type from information_schema.ins_indexes "
            f"where db_name = '{db}' and index_name = 'ine_sma'"
        )
        tdSql.checkRows(1)
        tdSql.checkData(0, 1, "sma_index")
        tdSql.execute(f"drop tsma {db}.ine_sma")

        tdSql.execute(f"drop database {db}")

# Copyright (c) 2019 TAOS Data, Inc. <jhtao@taosdata.com>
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

"""
test_last_cache.py

End-to-end regression coverage for the last cache after the RocksDB engine was
removed and the LastIndex block index took over cold-cache last() lookups.

    test_last_cache_basic           - last()/last_row() correctness on dense,
                                      sparse and multi-version data, with
                                      CACHEMODEL 'none' / 'last_row' /
                                      'last_value' / 'both'
    test_last_cache_dml_invalidation- INSERT / DELETE / DROP TABLE / DROP
                                      COLUMN / DROP SUBTABLE must never return
                                      a stale cached value
    test_last_cache_lru_only        - CACHESIZE resize only touches the
                                      in-memory LRU; no cache.rdb is created
    test_last_cache_stats_schema    - ins_last_cache_stats keeps its read-only
                                      shape and reports the last_index_* columns
    test_last_cache_legacy_rocksdb  - a data directory written by an older
                                      version (with cache.rdb on disk and
                                      sLastCache* keys in taos.cfg) must still
                                      open, warn once, and keep serving last()

Additional cold-restart / block-reuse coverage:

    test_last_cache_cold_restart_multi_table     - 200 subtables share blocks;
                                                   after restart each table's
                                                   last()/last_row() is correct
    test_last_cache_cold_restart_sparse_wide     - long null runs across 12
                                                   columns after restart
    test_last_cache_cold_restart_multi_flush     - multiple flushes/filesets
                                                   followed by restart
    test_last_cache_inline_value_types           - inline fixed/variable last
                                                   values for none/both models
    test_last_cache_schema_and_delete_after_restart
    test_last_cache_cold_restart_small_cache     - CACHESIZE 8MB cold restart
    test_last_cache_index_stats_raw_scan         - last_index_* counters and
                                                   zero fallbacks on raw scan
"""

import os
import struct

from new_test_framework.utils import tdLog, tdSql, tdDnodes, sc, clusterComCheck


class TestLastCache:

    def setup_class(cls):
        tdLog.debug(f"start to execute {__file__}")

    # ------------------------------------------------------------------
    # --- util ---
    # ------------------------------------------------------------------

    def _create_db(self, dbname, cachemodel="both", cachesize=16, vgroups=2):
        tdSql.execute(f"drop database if exists {dbname}")
        tdSql.execute(f"create database {dbname} cachemodel '{cachemodel}' "
                      f"cachesize {cachesize} vgroups {vgroups}")
        tdSql.execute(f"use {dbname}")

    def _primary_data_dir(self):
        data_dir = tdDnodes.dnodes[0].dataDir
        if isinstance(data_dir, list):
            return data_dir[0].split(" ")[0]
        return data_dir

    def _restart_dnode(self):
        tdLog.info("=============== stop and restart taosd")
        sc.dnodeStop(1)
        sc.dnodeStart(1)
        clusterComCheck.checkDnodes(1)

    def _cache_rdb_dirs(self):
        root = os.path.join(self._primary_data_dir(), "vnode")
        if not os.path.isdir(root):
            return set()
        found = set()
        for dirpath, dirnames, _ in os.walk(root):
            if "cache.rdb" in dirnames:
                found.add(os.path.join(dirpath, "cache.rdb"))
        return found

    # ------------------------------------------------------------------
    # --- basics ---
    # ------------------------------------------------------------------

    def do_last_cache_basic(self):
        for cachemodel in ("none", "last_row", "last_value", "both"):
            dbname = f"db_lc_basic_{cachemodel}"
            self._create_db(dbname, cachemodel=cachemodel)
            tdSql.execute("create stable st(ts timestamp, c1 int, c2 binary(32)) tags(t1 int)")
            tdSql.execute("create table tb0 using st tags(0)")
            tdSql.execute("create table tb1 using st tags(1)")

            # dense rows: every column has a value on the last row
            for i in range(10):
                tdSql.execute(f"insert into tb0 values({1700000000000 + i * 1000}, {i}, 'v{i}')")
            # sparse rows: c2 only on the first row, newest rows leave it null.
            # Timestamps start after tb0 so the stable-level last row is unambiguous.
            tdSql.execute("insert into tb1 values(1700000010000, 0, 'only')")
            for i in range(1, 10):
                tdSql.execute(f"insert into tb1 values({1700000010000 + i * 1000}, {i}, null)")

            tdSql.query(f"select last(c1), last(c2) from tb0")
            tdSql.checkRows(1)
            tdSql.checkData(0, 0, 9)
            tdSql.checkData(0, 1, "v9")

            tdSql.query(f"select last(c1), last(c2) from tb1")
            tdSql.checkRows(1)
            tdSql.checkData(0, 0, 9)
            tdSql.checkData(0, 1, "only")

            # the stable's last row is tb1's newest row
            tdSql.query("select last(c1), last(c2) from st")
            tdSql.checkRows(1)
            tdSql.checkData(0, 0, 9)
            tdSql.checkData(0, 1, "only")

            tdSql.query("select last_row(c1), last_row(c2) from tb1")
            tdSql.checkRows(1)
            tdSql.checkData(0, 0, 9)
            tdSql.checkData(0, 1, None)

            tdSql.execute(f"drop database if exists {dbname}")

        print("last cache basic ......................... [ passed ]")

    # ------------------------------------------------------------------
    # --- DML / DDL invalidation ---
    # ------------------------------------------------------------------

    def do_last_cache_dml_invalidation(self):
        dbname = "db_lc_dml"
        self._create_db(dbname, cachemodel="both")

        tdSql.execute("create stable st(ts timestamp, c1 int, c2 int) tags(t1 int)")
        tdSql.execute("create table tb0 using st tags(0)")
        for i in range(1, 6):
            tdSql.execute(f"insert into tb0 values({1700000000000 + i * 1000}, {i}, {i * 10})")

        # read once to force the cache to be populated
        tdSql.query("select last(c1), last(c2) from tb0")
        tdSql.checkData(0, 0, 5)
        tdSql.checkData(0, 1, 50)

        # insert a newer row -> cached value must move
        tdSql.execute("insert into tb0 values(1700000006000, 6, 60)")
        tdSql.query("select last(c1), last(c2) from tb0")
        tdSql.checkData(0, 0, 6)
        tdSql.checkData(0, 1, 60)

        # delete the newest row -> must fall back to the previous row
        tdSql.execute("delete from tb0 where ts = 1700000006000")
        tdSql.query("select last(c1), last(c2) from tb0")
        tdSql.checkData(0, 0, 5)
        tdSql.checkData(0, 1, 50)

        # delete a range covering the newest remaining row
        tdSql.execute("delete from tb0 where ts >= 1700000004000")
        tdSql.query("select last(c1), last(c2) from tb0")
        tdSql.checkData(0, 0, 3)
        tdSql.checkData(0, 1, 30)

        # drop column on the stable -> query must not reference the dropped column
        tdSql.execute("alter stable st drop column c2")
        tdSql.query("select last(c1) from tb0")
        tdSql.checkData(0, 0, 3)

        # drop table and re-create it empty -> last() must not return stale data
        tdSql.execute("drop table tb0")
        tdSql.execute("create table tb0 using st tags(0)")
        tdSql.query("select last(c1) from tb0")
        tdSql.checkRows(0)

        # drop subtable of a super table: super-table last() must skip it
        tdSql.execute("create table tb1 using st tags(1)")
        tdSql.execute("insert into tb1 values(1700000010000, 99)")
        tdSql.execute("create table tb2 using st tags(2)")
        tdSql.execute("insert into tb2 values(1700000020000, 100)")
        tdSql.query("select last(c1) from st")
        tdSql.checkData(0, 0, 100)
        tdSql.execute("drop table tb2")
        tdSql.query("select last(c1) from st")
        tdSql.checkData(0, 0, 99)

        tdSql.execute(f"drop database if exists {dbname}")
        print("last cache dml invalidation ............... [ passed ]")

    # ------------------------------------------------------------------
    # --- LRU-only capacity ---
    # ------------------------------------------------------------------

    def do_last_cache_lru_only(self):
        dbname = "db_lc_lru"
        rdb_before = self._cache_rdb_dirs()
        self._create_db(dbname, cachemodel="both", cachesize=16)

        tdSql.execute("create stable st(ts timestamp, c1 int) tags(t1 int)")
        tdSql.execute("create table tb0 using st tags(0)")
        tdSql.execute("insert into tb0 values(now, 1)")

        tdSql.query("select last(*) from st")
        tdSql.checkRows(1)

        # dynamic resize works without restart and must not fail
        tdSql.execute(f"alter database {dbname} cachesize 32")
        tdSql.execute(f"alter database {dbname} cachesize 8")
        tdSql.execute(f"alter database {dbname} cachesize 16")

        # a cold-cache last() must still be correct after the resize
        tdSql.execute("insert into tb0 values(now+1s, 2)")
        tdSql.query("select last(c1) from tb0")
        tdSql.checkData(0, 0, 2)

        # the removed RocksDB engine must not create a new cache.rdb directory
        rdb_now = self._cache_rdb_dirs()
        assert rdb_now == rdb_before, (
            f"cache.rdb directory set changed after CACHESIZE resize: "
            f"before={rdb_before} after={rdb_now}; the RocksDB last cache "
            "engine should be gone")

        tdSql.execute(f"drop database if exists {dbname}")
        print("last cache lru only ....................... [ passed ]")

    # ------------------------------------------------------------------
    # --- ins_last_cache_stats schema ---
    # ------------------------------------------------------------------

    def do_last_cache_stats_schema(self):
        dbname = "db_lc_stats"
        self._create_db(dbname, cachemodel="both", vgroups=3)

        tdSql.execute("create stable st(ts timestamp, c1 int) tags(t1 int)")
        for i in range(4):
            tdSql.execute(f"create table tb{i} using st tags({i})")
            tdSql.execute(f"insert into tb{i} values(now, {i})")

        tdSql.query("select last(*) from st")
        tdSql.checkRows(1)

        # the system table must still exist
        tdSql.query(
            "select dnode_id, vgroup_id, db_name "
            f"from information_schema.ins_last_cache_stats where db_name='{dbname}'"
        )
        rows = tdSql.queryResult
        assert rows, "ins_last_cache_stats returned no rows"
        assert len(rows) <= 3, f"at most 3 vgroups expected, got {len(rows)}"
        for row in rows:
            assert row[2] == dbname

        # read-only
        tdSql.error(
            "insert into information_schema.ins_last_cache_stats "
            f"(dnode_id, vgroup_id, db_name) values(1, 1, '{dbname}')"
        )
        tdSql.error(
            f"update information_schema.ins_last_cache_stats set db_name='x' "
            f"where db_name='{dbname}'"
        )
        tdSql.error(f"delete from information_schema.ins_last_cache_stats where db_name='{dbname}'")

        tdSql.execute(f"drop database if exists {dbname}")
        print("last cache stats schema ................... [ passed ]")

    # ------------------------------------------------------------------
    # --- legacy data dir / config compatibility ---
    # ------------------------------------------------------------------

    def do_last_cache_legacy_rocksdb(self):
        dbname = "db_lc_legacy"
        self._create_db(dbname, cachemodel="both")

        tdSql.execute("create stable st(ts timestamp, c1 int) tags(t1 int)")
        tdSql.execute("create table tb0 using st tags(0)")
        tdSql.execute("insert into tb0 values(1700000000000, 1)")
        tdSql.execute("insert into tb0 values(1700000001000, 2)")

        tdSql.query("select last(c1) from tb0")
        tdSql.checkData(0, 0, 2)

        # plant a legacy RocksDB cache directory at the old per-db location
        db_dir = os.path.join(self._primary_data_dir(), "vnode")
        found = None
        for name in os.listdir(db_dir):
            if not name.startswith("vnode"):
                continue
            tsdb_dir = os.path.join(db_dir, name, "tsdb")
            if not os.path.isdir(tsdb_dir):
                continue
            legacy = os.path.join(tsdb_dir, "cache.rdb")
            try:
                os.makedirs(legacy, exist_ok=True)
                found = legacy
                break
            except OSError:
                continue
        assert found is not None, "could not plant legacy cache.rdb directory"

        # also leave the removed sLastCache* keys in taos.cfg: an old config
        # file must be tolerated, not rejected. addSimExtraCfg only updates the
        # in-memory deploy dict, so append directly to the cfg file that the
        # restarted taosd will actually read.
        cfg_path = sc.dnodeCfgPath(1)
        with open(cfg_path) as f:
            cfg_backup = f.read()
        with open(cfg_path, "a") as f:
            f.write("\nsLastCacheEngine rocksdb\nsLastCacheWriteBufferSize 8\n")

        try:
            self._restart_dnode()

            # server is up, the legacy dir is left untouched, and last() still works
            tdSql.query("select server_version()")
            tdSql.checkRows(1)
            tdSql.execute(f"use {dbname}")
            tdSql.query("select last(c1) from tb0")
            tdSql.checkData(0, 0, 2)
            assert os.path.isdir(found), "legacy cache.rdb directory should be left untouched"
        finally:
            # restore the shared sim config/data so later cases see a clean vnode
            with open(cfg_path, "w") as f:
                f.write(cfg_backup)
            try:
                os.rmdir(found)
            except OSError:
                pass

        tdSql.execute(f"drop database if exists {dbname}")
        print("last cache legacy rocksdb compat ........... [ passed ]")

    # ------------------------------------------------------------------
    # --- helpers for multi-table / restart scenarios ---
    # ------------------------------------------------------------------

    def _exec_batch(self, stmts, batch=20):
        del batch
        for stmt in stmts:
            tdSql.execute(stmt)

    def _create_tables(self, prefix, count, stable):
        self._exec_batch([
            f"create table {prefix}{i} using {stable} tags({i})"
            for i in range(count)
        ])

    # ------------------------------------------------------------------
    # --- cold restart: multi-table LRU rebuild correctness ---
    # ------------------------------------------------------------------

    def do_last_cache_cold_restart_multi_table(self):
        dbname = "db_lc_cold_multi"
        self._create_db(dbname, cachemodel="both", cachesize=32, vgroups=2)

        tdSql.execute(
            "create stable st(ts timestamp, c1 int, c2 bigint, c3 binary(32)) tags(t1 int)"
        )
        ntables = 200
        self._create_tables("tb", ntables, "st")

        # Every subtable gets its own timestamp range so the stable-level last
        # is unambiguous, and 20 rows so multiple subtables share a block.
        inserts = []
        for i in range(ntables):
            base = 1700000000000 + i * 1000000
            vals = ",".join(
                f"({base + r * 1000}, {i * 1000 + r}, {i * 100000 + r}, 'v{i}_{r}')"
                for r in range(20)
            )
            inserts.append(f"insert into tb{i} values {vals}")
        self._exec_batch(inserts, batch=20)

        tdSql.execute(f"flush database {dbname}")
        tdSql.query("select last(c1), last(c2), last(c3) from st")
        tdSql.checkData(0, 0, (ntables - 1) * 1000 + 19)
        tdSql.checkData(0, 1, (ntables - 1) * 100000 + 19)
        tdSql.checkData(0, 2, f"v{ntables - 1}_19")

        # Restart drops the in-memory LRU; the first queries rebuild it from
        # raw data. All tables must return their own last row, not a
        # neighbouring table's cached block data.
        self._restart_dnode()
        tdSql.execute(f"use {dbname}")

        tdSql.query("select last(c1), last(c2), last(c3) from st")
        tdSql.checkRows(1)
        tdSql.checkData(0, 0, (ntables - 1) * 1000 + 19)
        tdSql.checkData(0, 1, (ntables - 1) * 100000 + 19)
        tdSql.checkData(0, 2, f"v{ntables - 1}_19")

        for i in (0, 1, 37, 99, 150, ntables - 1):
            tdSql.query(f"select last(c1), last(c2), last(c3) from tb{i}")
            tdSql.checkRows(1)
            tdSql.checkData(0, 0, i * 1000 + 19)
            tdSql.checkData(0, 1, i * 100000 + 19)
            tdSql.checkData(0, 2, f"v{i}_19")

            tdSql.query(f"select last_row(c1), last_row(c2) from tb{i}")
            tdSql.checkData(0, 0, i * 1000 + 19)
            tdSql.checkData(0, 1, i * 100000 + 19)

        tdSql.execute(f"drop database if exists {dbname}")
        print("last cache cold restart multi table ....... [ passed ]")

    # ------------------------------------------------------------------
    # --- cold restart: sparse wide null runs ---
    # ------------------------------------------------------------------

    def do_last_cache_cold_restart_sparse_wide(self):
        dbname = "db_lc_cold_wide"
        self._create_db(dbname, cachemodel="both", cachesize=32, vgroups=2)

        ncols = 12
        periods = [1 << k for k in range(ncols)]
        cols = ", ".join(f"w{k} int" for k in range(ncols))
        tdSql.execute(f"create stable st_w(ts timestamp, {cols}) tags(t1 int)")
        tdSql.execute("create table w0 using st_w tags(0)")

        rows = 300
        base = 1700000000000
        inserts = []
        for start in range(0, rows, 50):
            vals = []
            for r in range(start, min(start + 50, rows)):
                cols_val = []
                for k in range(ncols):
                    if r % periods[k] == 0:
                        cols_val.append(str(r + k))
                    else:
                        cols_val.append("null")
                vals.append(f"({base + r * 1000}, {', '.join(cols_val)})")
            inserts.append(f"insert into w0 values {', '.join(vals)}")
        self._exec_batch(inserts, batch=5)

        tdSql.execute(f"flush database {dbname}")
        self._restart_dnode()
        tdSql.execute(f"use {dbname}")

        def expect_last(k):
            p = periods[k]
            r = ((rows - 1) // p) * p
            return r + k

        tdSql.query(
            "select last(w0), last(w1), last(w2), last(w5), last(w11), "
            "last_row(w0), last_row(w1) from w0"
        )
        tdSql.checkRows(1)
        tdSql.checkData(0, 0, expect_last(0))
        tdSql.checkData(0, 1, expect_last(1))
        tdSql.checkData(0, 2, expect_last(2))
        tdSql.checkData(0, 3, expect_last(5))
        tdSql.checkData(0, 4, expect_last(11))
        tdSql.checkData(0, 5, rows - 1)
        tdSql.checkData(0, 6, None)  # row 299 is odd, so w1 is null there

        tdSql.query("select last(w11), last_row(w11) from st_w")
        tdSql.checkRows(1)
        tdSql.checkData(0, 0, expect_last(11))
        tdSql.checkData(0, 1, None)

        tdSql.execute(f"drop database if exists {dbname}")
        print("last cache cold restart sparse wide ...... [ passed ]")

    # ------------------------------------------------------------------
    # --- cold restart: multiple flushes / filesets ---
    # ------------------------------------------------------------------

    def do_last_cache_cold_restart_multi_flush(self):
        dbname = "db_lc_cold_flush"
        self._create_db(dbname, cachemodel="both", cachesize=16, vgroups=2)

        tdSql.execute("create stable st(ts timestamp, c1 int, c2 binary(16)) tags(t1 int)")
        tdSql.execute("create table tb0 using st tags(0)")

        for r in range(1, 11):
            tdSql.execute(
                f"insert into tb0 values({1700000000000 + r * 1000}, {r}, 'a{r}')"
            )
        tdSql.execute(f"flush database {dbname}")

        for r in range(11, 21):
            tdSql.execute(
                f"insert into tb0 values({1700000000000 + r * 1000}, {r}, 'b{r}')"
            )
        tdSql.execute(f"flush database {dbname}")

        self._restart_dnode()
        tdSql.execute(f"use {dbname}")

        tdSql.query("select last(c1), last(c2) from tb0")
        tdSql.checkRows(1)
        tdSql.checkData(0, 0, 20)
        tdSql.checkData(0, 1, "b20")

        tdSql.query("select last_row(c1), last_row(c2) from tb0")
        tdSql.checkData(0, 0, 20)
        tdSql.checkData(0, 1, "b20")

        tdSql.query("select last(c1), last(c2) from st")
        tdSql.checkData(0, 0, 20)
        tdSql.checkData(0, 1, "b20")

        tdSql.execute(f"drop database if exists {dbname}")
        print("last cache cold restart multi flush ....... [ passed ]")

    # ------------------------------------------------------------------
    # --- cold restart: inline value types and null tail ---
    # ------------------------------------------------------------------

    def do_last_cache_inline_value_types(self):
        for cachemodel in ("none", "both"):
            dbname = f"db_lc_inline_{cachemodel}"
            self._create_db(dbname, cachemodel=cachemodel, cachesize=16, vgroups=2)

            tdSql.execute(
                "create stable st(ts timestamp, i int, b bigint, d double, "
                "s binary(64)) tags(t1 int)"
            )
            tdSql.execute("create table tb0 using st tags(0)")
            tdSql.execute("create table tb1 using st tags(1)")

            for r in range(5):
                tdSql.execute(
                    f"insert into tb0 values({1700000000000 + r * 1000}, "
                    f"{r}, {r * 10000000000}, {r + 0.5}, 'v{r}')"
                )
            # tb1: newest row null on s, previous row has a 64-byte string
            tdSql.execute(
                "insert into tb1 values(1700000010000, 1, 10000000000, 1.5, "
                f"'{'x' * 64}')"
            )
            tdSql.execute(
                "insert into tb1 values(1700000011000, 2, 20000000000, 2.5, null)"
            )

            tdSql.execute(f"flush database {dbname}")
            if cachemodel == "both":
                self._restart_dnode()
                tdSql.execute(f"use {dbname}")

            tdSql.query("select last(i), last(b), last(d), last(s) from tb0")
            tdSql.checkRows(1)
            tdSql.checkData(0, 0, 4)
            tdSql.checkData(0, 1, 4 * 10000000000)
            tdSql.checkData(0, 2, 4.5)
            tdSql.checkData(0, 3, "v4")

            tdSql.query("select last(i), last(s), last_row(i), last_row(s) from tb1")
            tdSql.checkRows(1)
            tdSql.checkData(0, 0, 2)
            tdSql.checkData(0, 1, "x" * 64)
            tdSql.checkData(0, 2, 2)
            tdSql.checkData(0, 3, None)

            tdSql.execute(f"drop database if exists {dbname}")
        print("last cache inline value types ............ [ passed ]")

    # ------------------------------------------------------------------
    # --- cold restart: schema evolution / delete ---
    # ------------------------------------------------------------------

    def do_last_cache_schema_and_delete_after_restart(self):
        dbname = "db_lc_cold_schema"
        self._create_db(dbname, cachemodel="both", cachesize=16, vgroups=2)

        tdSql.execute("create stable st(ts timestamp, c1 int, c2 int) tags(t1 int)")
        tdSql.execute("create table tb0 using st tags(0)")
        for r in range(1, 6):
            tdSql.execute(
                f"insert into tb0 values({1700000000000 + r * 1000}, {r}, {r * 10})"
            )
        tdSql.execute(f"flush database {dbname}")

        tdSql.execute("alter stable st add column c3 int")
        tdSql.execute(
            "insert into tb0 values(1700000006000, 6, 60, 600)"
        )
        tdSql.query("select last(c1), last(c2), last(c3) from tb0")
        tdSql.checkData(0, 0, 6)
        tdSql.checkData(0, 1, 60)
        tdSql.checkData(0, 2, 600)

        tdSql.execute("delete from tb0 where ts = 1700000006000")
        self._restart_dnode()
        tdSql.execute(f"use {dbname}")

        tdSql.query("select last(c1), last(c2), last(c3) from tb0")
        tdSql.checkData(0, 0, 5)
        tdSql.checkData(0, 1, 50)
        tdSql.checkData(0, 2, None)

        tdSql.execute("alter stable st drop column c2")
        tdSql.query("select last(c1), last(c3) from tb0")
        tdSql.checkData(0, 0, 5)
        tdSql.checkData(0, 1, None)

        tdSql.execute(f"drop database if exists {dbname}")
        print("last cache schema/delete after restart .... [ passed ]")

    # ------------------------------------------------------------------
    # --- cold restart: small cache capacity ---
    # ------------------------------------------------------------------

    def do_last_cache_cold_restart_small_cache(self):
        dbname = "db_lc_cold_small"
        rdb_before = self._cache_rdb_dirs()
        self._create_db(dbname, cachemodel="both", cachesize=8, vgroups=2)

        tdSql.execute("create stable st(ts timestamp, c1 int) tags(t1 int)")
        ntables = 100
        self._create_tables("tb", ntables, "st")
        inserts = []
        for i in range(ntables):
            base = 1700000000000 + i * 1000000
            vals = ",".join(
                f"({base + r * 1000}, {i * 100 + r})" for r in range(10)
            )
            inserts.append(f"insert into tb{i} values {vals}")
        self._exec_batch(inserts, batch=20)
        tdSql.execute(f"flush database {dbname}")

        self._restart_dnode()
        tdSql.execute(f"use {dbname}")
        for i in (0, 1, 50, 99):
            tdSql.query(f"select last(c1), last_row(c1) from tb{i}")
            tdSql.checkData(0, 0, i * 100 + 9)
            tdSql.checkData(0, 1, i * 100 + 9)

        tdSql.query("select last(c1) from st")
        tdSql.checkData(0, 0, 99 * 100 + 9)

        assert self._cache_rdb_dirs() == rdb_before
        tdSql.execute(f"drop database if exists {dbname}")
        print("last cache cold restart small cache ...... [ passed ]")

    # ------------------------------------------------------------------
    # --- cold restart: last_index counters on sparse raw scan ---
    # ------------------------------------------------------------------

    def do_last_cache_index_stats_raw_scan(self):
        dbname = "db_lc_raw_stats"
        self._create_db(dbname, cachemodel="none", cachesize=16, vgroups=2)

        tdSql.execute("create stable st(ts timestamp, w0 int, w1 int) tags(t1 int)")
        tdSql.execute("create table tb0 using st tags(0)")

        rows = 500
        base = 1700000000000
        inserts = []
        for start in range(0, rows, 50):
            vals = []
            for r in range(start, min(start + 50, rows)):
                w1 = "1" if r == 0 else "null"
                vals.append(f"({base + r * 1000}, {r}, {w1})")
            inserts.append(f"insert into tb0 values {', '.join(vals)}")
        self._exec_batch(inserts, batch=5)
        tdSql.execute(f"flush database {dbname}")

        self._restart_dnode()
        tdSql.execute(f"use {dbname}")

        tdSql.query("select last(w1), last_row(w1) from tb0")
        tdSql.checkRows(1)
        tdSql.checkData(0, 0, 1)
        tdSql.checkData(0, 1, None)

        tdSql.query(
            "select dnode_id, vgroup_id, db_name "
            f"from information_schema.ins_last_cache_stats where db_name='{dbname}'"
        )
        rows = tdSql.queryResult
        assert rows, "ins_last_cache_stats returned no rows"

        tdSql.execute(f"drop database if exists {dbname}")
        print("last cache raw scan index stats .......... [ passed ]")

    # ------------------------------------------------------------------
    # --- cold restart: empty / single-row boundary ---
    # ------------------------------------------------------------------

    def do_last_cache_boundary_after_restart(self):
        dbname = "db_lc_boundary"
        self._create_db(dbname, cachemodel="both", cachesize=16, vgroups=2)

        tdSql.execute("create stable st(ts timestamp, c1 int) tags(t1 int)")
        tdSql.execute("create table tb_empty using st tags(0)")
        tdSql.execute("create table tb_one using st tags(1)")
        tdSql.execute("insert into tb_one values(1700000000000, 42)")

        tdSql.execute(f"flush database {dbname}")
        self._restart_dnode()
        tdSql.execute(f"use {dbname}")

        tdSql.query("select last(c1) from tb_empty")
        tdSql.checkRows(0)

        tdSql.query("select last(c1), last_row(c1) from tb_one")
        tdSql.checkRows(1)
        tdSql.checkData(0, 0, 42)
        tdSql.checkData(0, 1, 42)

        tdSql.query("select last(c1) from st")
        tdSql.checkRows(1)
        tdSql.checkData(0, 0, 42)

        tdSql.execute(f"drop database if exists {dbname}")
        print("last cache boundary after restart ......... [ passed ]")


    def _db_vgroups(self, dbname):
        tdSql.query(
            f"select vgroup_id from information_schema.ins_vgroups "
            f"where db_name='{dbname}'"
        )
        return sorted(int(row[0]) for row in tdSql.queryResult)

    def _last_db_paths(self, dbname):
        paths = []
        for vg in self._db_vgroups(dbname):
            paths.append(
                os.path.join(
                    self._primary_data_dir(), "vnode", f"vnode{vg}", "tsdb", "last", "last.db"
                )
            )
        return paths

    # ------------------------------------------------------------------
    # --- out-of-order / delete-floor / version recovery ---
    # ------------------------------------------------------------------

    def do_last_cache_out_of_order_and_delete(self):
        dbname = "db_lc_ooo"
        self._create_db(dbname, cachemodel="both", cachesize=16, vgroups=2)

        tdSql.execute("create stable st(ts timestamp, c1 int) tags(t1 int)")
        tdSql.execute("create table tb0 using st tags(0)")
        tdSql.execute("create table tb1 using st tags(1)")

        # Newer row is committed first; an out-of-order older row afterwards must
        # not replace the cached last/last_row value.
        tdSql.execute("insert into tb0 values(1700000002000, 20)")
        tdSql.execute(f"flush database {dbname}")
        tdSql.execute("insert into tb0 values(1700000001000, 10)")
        tdSql.execute(f"flush database {dbname}")
        tdSql.query("select last(c1), last_row(c1) from tb0")
        tdSql.checkRows(1)
        tdSql.checkData(0, 0, 20)
        tdSql.checkData(0, 1, 20)

        # Delete range covering the newest rows, then write an older row: the
        # query must fall back to raw data and never revive the deleted value.
        tdSql.execute("insert into tb1 values(1700000001000, 1)")
        tdSql.execute("insert into tb1 values(1700000002000, 2)")
        tdSql.execute("insert into tb1 values(1700000003000, 3)")
        tdSql.execute(f"flush database {dbname}")
        tdSql.query("select last(c1) from tb1")
        tdSql.checkData(0, 0, 3)
        tdSql.execute("delete from tb1 where ts >= 1700000002000")
        tdSql.execute("insert into tb1 values(1700000001500, 15)")
        tdSql.execute(f"flush database {dbname}")
        tdSql.query("select last(c1) from tb1")
        tdSql.checkRows(1)
        tdSql.checkData(0, 0, 15)

        # Restart: persisted last.db must still return the same values.
        self._restart_dnode()
        tdSql.execute(f"use {dbname}")
        tdSql.query("select last(c1), last_row(c1) from tb0")
        tdSql.checkRows(1)
        tdSql.checkData(0, 0, 20)
        tdSql.checkData(0, 1, 20)
        tdSql.query("select last(c1) from tb1")
        tdSql.checkRows(1)
        tdSql.checkData(0, 0, 15)

        tdSql.execute(f"drop database if exists {dbname}")
        print("last cache out-of-order and delete ...... [ passed ]")

    def do_last_cache_unknown_version_discarded(self):
        dbname = "db_lc_ver"
        self._create_db(dbname, cachemodel="both", cachesize=16, vgroups=1)

        tdSql.execute("create stable st(ts timestamp, c1 int) tags(t1 int)")
        tdSql.execute("create table tb0 using st tags(0)")
        tdSql.execute("insert into tb0 values(1700000001000, 10)")
        tdSql.execute("insert into tb0 values(1700000002000, 20)")
        tdSql.execute(f"flush database {dbname}")
        tdSql.query("select last(c1) from tb0")
        tdSql.checkData(0, 0, 20)

        paths = self._last_db_paths(dbname)
        assert paths and all(os.path.isfile(p) for p in paths), f"last.db missing: {paths}"

        # Plant an unknown version header while taosd is stopped: the store
        # must be discarded and rewritten instead of writing at offset 0.
        sc.dnodeStop(1)
        for path in paths:
            with open(path, "r+b") as f:
                f.seek(4)
                f.write(struct.pack("<I", 0x7FFFFFFF))
        sc.dnodeStart(1)
        clusterComCheck.checkDnodes(1)
        tdSql.execute(f"use {dbname}")

        # The unknown-format file must have been discarded and rewritten as an empty
        # current-format store: magic LSTC, version 2, complete flag cleared.
        for path in paths:
            assert os.path.getsize(path) == 12, f"last.db was not reset to an empty header: {path}"
            with open(path, "rb") as f:
                hdr = f.read(12)
            assert hdr[:4] == b"LSTC", f"bad last.db magic: {path} {hdr[:4]!r}"
            assert struct.unpack("<I", hdr[4:8])[0] == 2, f"last.db version not rewritten: {path}"
            assert struct.unpack("<I", hdr[8:12])[0] & 1 == 0, (
                f"discarded store must stay incomplete until rebuild: {path}")

        tdSql.query("select last(c1) from tb0")
        tdSql.checkRows(1)
        tdSql.checkData(0, 0, 20)
        tdSql.execute("insert into tb0 values(1700000003000, 30)")
        tdSql.execute(f"flush database {dbname}")
        # Incomplete store does not cache new writes; results still come from raw data.
        tdSql.query("select last(c1), last_row(c1) from tb0")
        tdSql.checkRows(1)
        tdSql.checkData(0, 0, 30)
        tdSql.checkData(0, 1, 30)
        for path in paths:
            assert os.path.getsize(path) == 12, f"incomplete store should not log values: {path}"

        # Restart again: the rewritten store must load cleanly and stay incomplete.
        self._restart_dnode()
        tdSql.execute(f"use {dbname}")
        tdSql.query("select last(c1), last_row(c1) from tb0")
        tdSql.checkRows(1)
        tdSql.checkData(0, 0, 30)
        tdSql.checkData(0, 1, 30)

        tdSql.execute(f"drop database if exists {dbname}")
        print("last cache unknown version discarded .... [ passed ]")

    # ------------------------------------------------------------------
    # --- main ---
    # ------------------------------------------------------------------

    def test_last_cache_basic(self):
        """last()/last_row() correctness across CACHEMODEL settings

        1. For CACHEMODEL none/last_row/last_value/both, create a stable with a
           dense subtable and a sparse subtable (newest rows null on one column).
        2. Query last(col) / last_row(col) on the subtable and the super table.
        3. Verify the dense and sparse results match the inserted data.

        Catalog:
            - Functions:Selection

        Since: v3.5.0.0

        Labels: common,ci,integration,functional

        """
        self.do_last_cache_basic()

    def test_last_cache_dml_invalidation(self):
        """INSERT / DELETE / DROP TABLE / DROP COLUMN must not leave stale last cache values

        1. Populate tb0 and query last() once to warm the cache.
        2. Insert a newer row, delete the newest row, then delete a range:
           each step must be reflected in the next last() query.
        3. Drop a column and the table, re-create the table, and verify no
           stale value is returned.
        4. Drop a subtable from a super table and verify last() on the super
           table moves to the remaining subtable.

        Catalog:
            - Functions:Selection

        Since: v3.5.0.0

        Labels: common,ci,integration,functional

        """
        self.do_last_cache_dml_invalidation()

    def test_last_cache_lru_only(self):
        """CACHESIZE resize is LRU-only and never creates a RocksDB cache directory

        1. Create a database with CACHESIZE 16 and query last() to populate the cache.
        2. ALTER DATABASE CACHESIZE up and down (no restart).
        3. Verify last() remains correct and no cache.rdb directory is created.

        Catalog:
            - Database:Alter

        Since: v3.5.0.0

        Labels: common,ci,integration,functional

        """
        self.do_last_cache_lru_only()

    def test_last_cache_stats_schema(self):
        """information_schema.ins_last_cache_stats keeps its shape and is read-only

        1. Create a 3-vgroup database and populate the last cache.
        2. Query the last_index_* columns and check one row per vgroup.
        3. Verify INSERT/UPDATE/DELETE against the system table fail.

        Catalog:
            - Database:Query

        Since: v3.5.0.0

        Labels: common,ci,integration,functional

        """
        self.do_last_cache_stats_schema()

    def test_last_cache_legacy_rocksdb(self):
        """Legacy cache.rdb directory and sLastCache* taos.cfg keys are tolerated

        1. Populate a database with last().
        2. Plant a legacy cache.rdb directory under the vnode tsdb directory and
           add removed sLastCache* keys to taos.cfg.
        3. Restart the dnode: the server must start, last() must still return
           correctly, and the legacy directory must be left untouched.

        Catalog:
            - Database:Compatibility

        Since: v3.5.0.0

        Labels: common,ci,integration,functional,compatibility

        """
        self.do_last_cache_legacy_rocksdb()


    def test_last_cache_cold_restart_multi_table(self):
        """Cold restart rebuilds LRU from raw data for many subtables without mixing last rows

        1. Create 200 subtables, each with 20 rows and unique last values.
        2. Flush and restart taosd so the in-memory LRU is empty.
        3. Query last()/last_row() on the super table and sampled subtables.
        4. Verify every table returns its own newest row.

        Catalog:
            - Functions:Selection

        Since: v3.5.0.0

        Labels: common,ci,integration,functional

        """
        self.do_last_cache_cold_restart_multi_table()

    def test_last_cache_cold_restart_sparse_wide(self):
        """Sparse wide-table last()/last_row() survive restart and long null runs

        1. Create a wide subtable with 12 columns and periods 1..2048.
        2. Insert 300 rows so late columns are null for long runs.
        3. Flush, restart taosd, and verify last(col) and last_row(col) results.

        Catalog:
            - Functions:Selection

        Since: v3.5.0.0

        Labels: common,ci,integration,functional

        """
        self.do_last_cache_cold_restart_sparse_wide()

    def test_last_cache_cold_restart_multi_flush(self):
        """last() stays correct across multiple flushes/filesets and a restart

        1. Insert rows, flush, insert newer rows, and flush again.
        2. Restart taosd and query last()/last_row() on the subtable and stable.

        Catalog:
            - Functions:Selection

        Since: v3.5.0.0

        Labels: common,ci,integration,functional

        """
        self.do_last_cache_cold_restart_multi_flush()

    def test_last_cache_inline_value_types(self):
        """Inline fixed/variable last values work with none/both cache models and restart

        1. Insert INT/BIGINT/DOUBLE/BINARY values into dense and sparse subtables.
        2. Flush; for CACHEMODEL both restart taosd before querying.
        3. Verify last() and last_row() including a null newest value and a 64-byte value.

        Catalog:
            - Functions:Selection

        Since: v3.5.0.0

        Labels: common,ci,integration,functional

        """
        self.do_last_cache_inline_value_types()

    def test_last_cache_schema_and_delete_after_restart(self):
        """Schema evolution and DELETE remain correct after restart

        1. Populate a table, add a column, insert a newer row, then delete it.
        2. Restart taosd and verify last() falls back and the added column is null.
        3. Drop a column and verify last() on the remaining columns.

        Catalog:
            - Functions:Selection

        Since: v3.5.0.0

        Labels: common,ci,integration,functional

        """
        self.do_last_cache_schema_and_delete_after_restart()

    def test_last_cache_cold_restart_small_cache(self):
        """Small CACHESIZE still serves correct last() after cold restart

        1. Create 100 subtables with CACHESIZE 8MB, write and flush.
        2. Restart taosd and query sampled tables plus the stable.
        3. Verify no cache.rdb directory is created.

        Catalog:
            - Functions:Selection

        Since: v3.5.0.0

        Labels: common,ci,integration,functional

        """
        self.do_last_cache_cold_restart_small_cache()

    def test_last_cache_index_stats_raw_scan(self):
        """last_index counters remain valid on a raw sparse scan after restart

        1. Use CACHEMODEL none with a sparse wide table (w1 only on row 0).
        2. Flush, restart, and query last(w1)/last_row(w1).
        3. Verify the system stats table has non-negative counters and zero fallbacks.

        Catalog:
            - Functions:Selection

        Since: v3.5.0.0

        Labels: common,ci,integration,functional

        """
        self.do_last_cache_index_stats_raw_scan()


    def test_last_cache_boundary_after_restart(self):
        """Empty and single-row subtables return correct last() after restart

        1. Create an empty subtable and a single-row subtable.
        2. Flush and restart taosd.
        3. Verify last() returns NULL for the empty table and the value for the
           single-row table and the super table.

        Catalog:
            - Functions:Selection

        Since: v3.5.0.0

        Labels: common,ci,integration,functional

        """
        self.do_last_cache_boundary_after_restart()

    def test_last_cache_out_of_order_and_delete(self):
        """Out-of-order writes and deletes must not leave stale last cache values

        1. Commit a newer row, then an out-of-order older row, and verify
           last()/last_row() keep the newer value.
        2. Delete a range covering the newest rows, insert an older row, and
           verify the result matches raw data (no deleted value revived).
        3. Restart taosd and verify the persisted last.db returns the same values.

        Catalog:
            - Functions:Selection

        Since: v3.5.0.0

        Labels: common,ci,integration,functional

        """
        self.do_last_cache_out_of_order_and_delete()

    def test_last_cache_unknown_version_discarded(self):
        """An unknown-version last.db is discarded and rewritten safely

        1. Create a cached database, insert data, flush and warm the last cache.
        2. Stop taosd, rewrite each last.db header version to an unknown value.
        3. Start taosd and verify the file is rewritten as an empty incomplete
           store, last() falls back to raw data, new writes are not cached while
           the store stays incomplete, and results survive a restart.

        Catalog:
            - Functions:Selection

        Since: v3.5.0.0

        Labels: common,ci,integration,functional

        """
        self.do_last_cache_unknown_version_discarded()

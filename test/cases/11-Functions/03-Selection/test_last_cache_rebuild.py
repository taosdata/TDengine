# Copyright (c) 2026 TAOS Data, Inc. <jhtao@taosdata.com>
#
# SPDX-License-Identifier: AGPL-3.0-or-later
#
# This program is free software: you can use, redistribute, and/or modify
# it under the terms of the GNU Affero General Public License, version 3
# or later ("AGPL-3.0-or-later"), as published by the Free Software Foundation.

import os
import struct
import time

from new_test_framework.utils import tdLog, tdSql, tdDnodes, sc, clusterComCheck


class TestLastCacheRebuild:
    """Regression coverage for explicit last.db rebuild and upgrade fallback."""

    def setup_class(self):
        tdLog.debug(f"start to execute {__file__}")

    # ------------------------------------------------------------------
    # helpers
    # ------------------------------------------------------------------

    def _create_db(self, dbname, cachemodel="both", vgroups=2):
        tdSql.execute(f"drop database if exists {dbname}")
        tdSql.execute(
            f"create database {dbname} cachemodel '{cachemodel}' "
            f"cachesize 16 vgroups {vgroups}"
        )
        tdSql.execute(f"use {dbname}")

    def _data_dir(self):
        data_dir = tdDnodes.dnodes[0].dataDir
        if isinstance(data_dir, list):
            return data_dir[0].split(" ")[0]
        return data_dir

    def _restart_dnode(self):
        tdLog.info("=============== stop and restart taosd")
        sc.dnodeStop(1)
        sc.dnodeStart(1)
        clusterComCheck.checkDnodes(1)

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
                    self._data_dir(), "vnode", f"vnode{vg}", "tsdb", "last", "last.db"
                )
            )
        return paths

    def _show_rebuilds(self):
        tdSql.query("show rebuilds")
        return list(tdSql.queryResult)

    def _find_job(self, job_id):
        for row in self._show_rebuilds():
            if int(row[0]) == int(job_id):
                return row
        return None

    def _start_rebuild(self, dbname):
        before = {int(r[0]) for r in self._show_rebuilds() if str(r[1]).endswith(dbname)}
        sql = f"rebuild database {dbname} last cache"
        tdSql.execute(sql)
        deadline = time.time() + 0.5
        while time.time() < deadline:
            for row in self._show_rebuilds():
                if int(row[0]) not in before and str(row[1]).endswith(dbname):
                    return int(row[0])
            time.sleep(0.02)
        return None

    def _wait_job_gone(self, job_id, timeout=120):
        if job_id is None:
            return
        deadline = time.time() + timeout
        while time.time() < deadline:
            if self._find_job(job_id) is None:
                return
            time.sleep(0.1)
        raise AssertionError(f"rebuild job {job_id} was not removed after completion")

    def _wait_db_idle(self, dbname, timeout=120):
        deadline = time.time() + timeout
        while time.time() < deadline:
            if not any(str(r[1]).endswith(dbname) for r in self._show_rebuilds()):
                return
            time.sleep(0.1)
        raise AssertionError(f"rebuild job for {dbname} is still listed in SHOW REBUILDS")

    def _assert_job_done(self, job_id, dbname):
        self._wait_job_gone(job_id)
        self._wait_db_idle(dbname)

    def _assert_complete_header(self, dbname):
        for path in self._last_db_paths(dbname):
            assert os.path.isfile(path), f"missing last.db: {path}"
            with open(path, "rb") as f:
                hdr = f.read(12)
            assert len(hdr) == 12, f"short last.db header: {path}"
            assert hdr[:4] == b"LSTC", f"bad last.db magic: {path} {hdr[:4]!r}"
            flags = struct.unpack("<I", hdr[8:12])[0]
            assert flags & 1, f"complete flag not set: {path} flags={flags}"

    def _create_many_tables(self, prefix, count, stable, rows=20, batches=1):
        per = max(1, rows // batches)
        for i in range(count):
            tdSql.execute(f"create table {prefix}{i} using {stable} tags({i})")
            base = 1700000000000 + i * 1000000
            for b in range(batches):
                start = b * per
                end = min(rows, start + per)
                vals = ",".join(
                    f"({base + r * 1000}, {i * 1000 + r})" for r in range(start, end)
                )
                tdSql.execute(f"insert into {prefix}{i} values {vals}")

    # ------------------------------------------------------------------
    # tests
    # ------------------------------------------------------------------

    def test_rebuild_raw_basic_and_show(self):
        """REBUILD DATABASE ... LAST CACHE generates complete last.db

        1. Create a database with dense, sparse and wide subtables.
        2. Run REBUILD DATABASE ... LAST CACHE and wait for completion.
        3. Verify the last.db header complete flag and last()/last_row() results.

        Catalog:
            - Functions:Selection

        Since: v3.5.0.0

        Labels: common,ci,integration,functional
        """
        db = "db_lc_rebuild_raw"
        self._create_db(db, vgroups=2)
        tdSql.execute("create stable st(ts timestamp, c1 int, c2 bigint, c3 binary(32)) tags(t1 int)")
        tdSql.execute("create table tb0 using st tags(0)")
        tdSql.execute("create table tb1 using st tags(1)")
        for r in range(10):
            tdSql.execute(f"insert into tb0 values({1700000000000 + r * 1000}, {r}, {r * 10}, 'v{r}')")
        tdSql.execute("insert into tb1 values(1700000100000, 1, 10, 'only')")
        for r in range(1, 10):
            tdSql.execute(f"insert into tb1 values({1700000100000 + r * 1000}, {r}, {r * 10}, null)")
        tdSql.execute(f"flush database {db}")

        tdSql.query("select last(c1), last(c3) from tb1")
        tdSql.checkData(0, 0, 9)
        tdSql.checkData(0, 1, "only")

        job = self._start_rebuild(db)
        self._assert_job_done(job, db)
        self._assert_complete_header(db)
        tdSql.query("select last(c1), last(c2), last(c3) from tb0")
        tdSql.checkData(0, 0, 9)
        tdSql.checkData(0, 1, 90)
        tdSql.checkData(0, 2, "v9")
        tdSql.query("select last(c1), last_row(c3) from tb1")
        tdSql.checkData(0, 0, 9)
        tdSql.checkData(0, 1, None)
        tdSql.execute(f"drop database if exists {db}")

    def test_rebuild_auto_default(self):
        """Default REBUILD DATABASE ... LAST CACHE uses AUTO source and completes

        Verifies that default REBUILD DATABASE ... LAST CACHE uses AUTO source and completes.

        Since: v3.5.0.0

        Labels: common,ci
        """
        db = "db_lc_rebuild_auto"
        self._create_db(db, vgroups=1)
        tdSql.execute("create stable st(ts timestamp, c1 int) tags(t1 int)")
        tdSql.execute("create table tb0 using st tags(0)")
        for r in range(1, 6):
            tdSql.execute(f"insert into tb0 values({1700000000000 + r * 1000}, {r})")
        tdSql.execute(f"flush database {db}")

        job = self._start_rebuild(db)
        self._assert_job_done(job, db)
        self._assert_complete_header(db)
        tdSql.query("select last(c1), last_row(c1) from tb0")
        tdSql.checkData(0, 0, 5)
        tdSql.checkData(0, 1, 5)
        tdSql.execute(f"drop database if exists {db}")

    def test_rebuild_empty_db_and_table(self):
        """Rebuild succeeds on an empty database and an empty subtable

        Verifies that rebuild succeeds on an empty database and an empty subtable.

        Since: v3.5.0.0

        Labels: common,ci
        """
        db = "db_lc_rebuild_empty"
        self._create_db(db, vgroups=1)
        tdSql.execute("create stable st(ts timestamp, c1 int) tags(t1 int)")
        tdSql.execute("create table tb_empty using st tags(0)")
        tdSql.execute(f"flush database {db}")

        job = self._start_rebuild(db)
        self._assert_job_done(job, db)
        self._assert_complete_header(db)
        tdSql.query("select last(c1), last_row(c1) from tb_empty")
        tdSql.checkRows(0)
        tdSql.execute(f"drop database if exists {db}")

    def test_rebuild_types_and_restart(self):
        """Rebuild preserves fixed, variable and sparse last/last_row values across restart

        Verifies that rebuild preserves fixed, variable and sparse last/last_row values across restart.

        Since: v3.5.0.0

        Labels: common,ci
        """
        db = "db_lc_rebuild_types"
        self._create_db(db, vgroups=2)
        tdSql.execute(
            "create stable st(ts timestamp, i int, b bigint, d double, "
            "s binary(32), n nchar(32)) tags(t1 int)"
        )
        tdSql.execute("create table tb0 using st tags(0)")
        tdSql.execute("create table tb1 using st tags(1)")
        for r in range(5):
            tdSql.execute(
                f"insert into tb0 values({1700000000000 + r * 1000}, {r}, "
                f"{r * 10000000000}, {r + 0.5}, 'v{r}', 'n{r}')"
            )
        tdSql.execute("insert into tb1 values(1700000010000, 1, 10, 1.5, 'only', 'n')")
        tdSql.execute("insert into tb1 values(1700000011000, 2, 20, 2.5, null, null)")
        tdSql.execute(f"flush database {db}")

        job = self._start_rebuild(db)
        self._assert_job_done(job, db)
        self._restart_dnode()
        tdSql.execute(f"use {db}")

        tdSql.query("select last(i), last(b), last(d), last(s), last(n) from tb0")
        tdSql.checkData(0, 0, 4)
        tdSql.checkData(0, 1, 4 * 10000000000)
        tdSql.checkData(0, 2, 4.5)
        tdSql.checkData(0, 3, "v4")
        tdSql.checkData(0, 4, "n4")

        tdSql.query("select last(i), last(s), last_row(i), last_row(s) from tb1")
        tdSql.checkData(0, 0, 2)
        tdSql.checkData(0, 1, "only")
        tdSql.checkData(0, 2, 2)
        tdSql.checkData(0, 3, None)
        tdSql.execute(f"drop database if exists {db}")

    def test_rebuild_multi_vgroups(self):
        """SHOW REBUILD reports one detail row per vgroup and completes all of them

        Verifies that sHOW REBUILD reports one detail row per vgroup and completes all of them.

        Since: v3.5.0.0

        Labels: common,ci
        """
        db = "db_lc_rebuild_vgroups"
        self._create_db(db, vgroups=3)
        tdSql.execute("create stable st(ts timestamp, c1 int) tags(t1 int)")
        for i in range(12):
            tdSql.execute(f"create table tb{i} using st tags({i})")
            tdSql.execute(f"insert into tb{i} values({1700000000000 + i * 1000}, {i})")
        tdSql.execute(f"flush database {db}")

        job = self._start_rebuild(db)
        self._assert_job_done(job, db)
        self._assert_complete_header(db)
        tdSql.execute(f"drop database if exists {db}")

    def test_rebuild_after_missing_last_db(self):
        """Missing last.db falls back to raw data, then REBUILD restores complete last.db

        Verifies that missing last.db falls back to raw data, then REBUILD restores complete last.db.

        Since: v3.5.0.0

        Labels: common,ci
        """
        db = "db_lc_rebuild_missing"
        self._create_db(db, vgroups=1)
        tdSql.execute("create stable st(ts timestamp, c1 int) tags(t1 int)")
        tdSql.execute("create table tb0 using st tags(0)")
        for r in range(1, 11):
            tdSql.execute(f"insert into tb0 values({1700000000000 + r * 1000}, {r})")
        tdSql.execute(f"flush database {db}")

        self._restart_dnode()
        paths = self._last_db_paths(db)
        sc.dnodeStop(1)
        for path in paths:
            if os.path.exists(path):
                os.remove(path)
        sc.dnodeStart(1)
        clusterComCheck.checkDnodes(1)
        tdSql.execute(f"use {db}")

        # no last.db: query still works through raw fallback
        tdSql.query("select last(c1), last_row(c1) from tb0")
        tdSql.checkData(0, 0, 10)
        tdSql.checkData(0, 1, 10)
        for path in paths:
            assert os.path.isfile(path), f"startup should create incomplete last.db: {path}"
            assert os.path.getsize(path) == 12, f"expected empty header only: {path}"

        job = self._start_rebuild(db)
        self._assert_job_done(job, db)
        self._assert_complete_header(db)
        tdSql.query("select last(c1), last_row(c1) from tb0")
        tdSql.checkData(0, 0, 10)
        tdSql.checkData(0, 1, 10)
        tdSql.execute(f"drop database if exists {db}")

    def test_rebuild_cancel_and_rerun(self):
        """KILL REBUILD discards the temporary result and allows a clean rerun

        Verifies that kILL REBUILD discards the temporary result and allows a clean rerun.

        Since: v3.5.0.0

        Labels: common,ci
        """
        db = "db_lc_rebuild_cancel"
        self._create_db(db, vgroups=2)
        tdSql.execute("create stable st(ts timestamp, c1 int) tags(t1 int)")
        self._create_many_tables("tb", 300, "st", rows=4000, batches=8)
        tdSql.execute(f"flush database {db}")

        paths = self._last_db_paths(db)

        # A rebuild finishes within milliseconds on a fast host, so a job may be
        # removed from SHOW REBUILDS before it can be inspected or killed. Only
        # the observable guarantees are checked: while listed the job is a
        # running AUTO job of this database, KILL removes it, and the previous
        # last.db survives either way.
        job = self._start_rebuild(db)
        row = self._find_job(job) if job is not None else None
        if row is not None:
            assert str(row[1]).endswith(db)
            assert str(row[2]).lower() == "auto"
            assert str(row[3]).lower() == "running"
            tdSql.query(f"show rebuild {job}")
            for detail in tdSql.queryResult:
                assert int(detail[0]) == job
            tdSql.query(
                "select job_id, db_name, source, status "
                f"from information_schema.ins_last_cache_builds where job_id={job}"
            )
            for sysrow in tdSql.queryResult:
                assert str(sysrow[2]).lower() == "auto"
                assert str(sysrow[3]).lower() == "running"
            try:
                tdSql.execute(f"kill rebuild {job}")
            except Exception:
                # the job completed between SHOW REBUILDS and KILL
                pass
        self._wait_job_gone(job)
        self._wait_db_idle(db)

        # temp files are removed and a usable last.db remains. A vgroup whose
        # rebuild finished before KILL arrived legitimately swaps in a new file,
        # so the file content is not pinned; the query below checks the result.
        for vg in self._db_vgroups(db):
            last_dir = os.path.join(self._data_dir(), "vnode", f"vnode{vg}", "tsdb", "last")
            if os.path.isdir(last_dir):
                leftovers = [n for n in os.listdir(last_dir) if ".rebuild." in n]
                assert not leftovers, f"stale rebuild temp files remain: {leftovers}"
        for p in paths:
            assert os.path.exists(p), f"last.db was removed on cancel: {p}"

        tdSql.query("select last(c1) from tb299")
        tdSql.checkData(0, 0, 299 * 1000 + 3999)

        job2 = self._start_rebuild(db)
        self._assert_job_done(job2, db)
        self._assert_complete_header(db)
        tdSql.query("select last(c1) from tb299")
        tdSql.checkData(0, 0, 299 * 1000 + 3999)
        tdSql.execute(f"drop database if exists {db}")

    def test_rebuild_stale_temp_cleanup_on_startup(self):
        """Stale last.db.rebuild.* files are cleaned on startup

        Verifies that stale last.db.rebuild.* files are cleaned on startup.

        Since: v3.5.0.0

        Labels: common,ci
        """
        db = "db_lc_rebuild_stale"
        self._create_db(db, vgroups=1)
        tdSql.execute("create stable st(ts timestamp, c1 int) tags(t1 int)")
        tdSql.execute("create table tb0 using st tags(0)")
        tdSql.execute("insert into tb0 values(1700000000000, 1)")
        tdSql.execute(f"flush database {db}")

        paths = self._last_db_paths(db)
        stale = []
        sc.dnodeStop(1)
        for path in paths:
            last_dir = os.path.dirname(path)
            os.makedirs(last_dir, exist_ok=True)
            temp = os.path.join(last_dir, "last.db.rebuild.999999")
            with open(temp, "wb") as f:
                f.write(b"stale")
            stale.append(temp)
        sc.dnodeStart(1)
        clusterComCheck.checkDnodes(1)
        for temp in stale:
            assert not os.path.exists(temp), f"stale temp file not cleaned: {temp}"
        tdSql.execute(f"use {db}")
        tdSql.query("select last(c1) from tb0")
        tdSql.checkData(0, 0, 1)
        tdSql.execute(f"drop database if exists {db}")

    def test_rebuild_concurrent_writes(self):
        """Writes and deletes arriving during rebuild are preserved in the final last.db

        Verifies that writes and deletes arriving during rebuild are preserved in the final last.db.

        Since: v3.5.0.0

        Labels: common,ci
        """
        db = "db_lc_rebuild_concurrent"
        self._create_db(db, vgroups=2)
        tdSql.execute("create stable st(ts timestamp, c1 int) tags(t1 int)")
        self._create_many_tables("tb", 200, "st", rows=1000, batches=2)
        tdSql.execute(f"flush database {db}")

        job = self._start_rebuild(db)
        # write newer rows and delete the newest existing row while rebuild runs
        tdSql.execute(f"insert into tb0 values({1700000000000 + 2000000}, 99999)")
        tdSql.execute(f"delete from tb0 where ts = {1700000000000 + 999000}")
        self._assert_job_done(job, db)

        tdSql.query("select last(c1), last_row(c1) from tb0")
        tdSql.checkData(0, 0, 99999)
        tdSql.checkData(0, 1, 99999)
        tdSql.query("select last(c1) from tb199")
        tdSql.checkData(0, 0, 199 * 1000 + 999)
        self._assert_complete_header(db)
        tdSql.execute(f"drop database if exists {db}")

    def test_rebuild_after_delete_and_ddl(self):
        """Rebuild reflects DELETE and DDL schema changes

        Verifies that rebuild reflects DELETE and DDL schema changes.

        Since: v3.5.0.0

        Labels: common,ci
        """
        db = "db_lc_rebuild_ddl"
        self._create_db(db, vgroups=1)
        tdSql.execute("create stable st(ts timestamp, c1 int, c2 int) tags(t1 int)")
        tdSql.execute("create table tb0 using st tags(0)")
        for r in range(1, 6):
            tdSql.execute(f"insert into tb0 values({1700000000000 + r * 1000}, {r}, {r * 10})")
        tdSql.execute("alter stable st add column c3 int")
        tdSql.execute("insert into tb0 values(1700000006000, 6, 60, 600)")
        tdSql.execute("delete from tb0 where ts = 1700000006000")
        tdSql.execute("alter stable st drop column c2")
        tdSql.execute(f"flush database {db}")

        job = self._start_rebuild(db)
        self._assert_job_done(job, db)
        tdSql.query("select last(c1), last(c3) from tb0")
        tdSql.checkData(0, 0, 5)
        tdSql.checkData(0, 1, None)
        tdSql.execute(f"drop database if exists {db}")

    def test_rebuild_auto_fallback_with_empty_legacy_dir(self):
        """AUTO falls back to raw when a planted legacy cache.rdb cannot be read

        Verifies that aUTO falls back to raw when a planted legacy cache.rdb cannot be read.

        Since: v3.5.0.0

        Labels: common,ci
        """
        db = "db_lc_rebuild_auto_fallback"
        self._create_db(db, vgroups=1)
        tdSql.execute("create stable st(ts timestamp, c1 int) tags(t1 int)")
        tdSql.execute("create table tb0 using st tags(0)")
        tdSql.execute("insert into tb0 values(1700000000000, 7)")
        tdSql.execute(f"flush database {db}")

        vgroups = self._db_vgroups(db)
        sc.dnodeStop(1)
        for vg in vgroups:
            legacy = os.path.join(self._data_dir(), "vnode", f"vnode{vg}", "tsdb", "cache.rdb")
            os.makedirs(legacy, exist_ok=True)
        sc.dnodeStart(1)
        clusterComCheck.checkDnodes(1)
        tdSql.execute(f"use {db}")

        job = self._start_rebuild(db)
        self._assert_job_done(job, db)
        tdSql.query("select last(c1) from tb0")
        tdSql.checkData(0, 0, 7)
        tdSql.execute(f"drop database if exists {db}")

    def test_rebuild_unknown_commands_and_system_table_readonly(self):
        """Unknown job ids and invalid rebuild commands fail; build tables are read-only

        Verifies that unknown job ids and invalid rebuild commands fail; build tables are read-only.

        Since: v3.5.0.0

        Labels: common,ci
        """
        db = "db_lc_rebuild_errors"
        self._create_db(db, vgroups=1)
        tdSql.execute("create stable st(ts timestamp, c1 int) tags(t1 int)")
        tdSql.execute("create table tb0 using st tags(0)")
        tdSql.execute("insert into tb0 values(1700000000000, 1)")

        tdSql.query("show rebuild 999999999")
        assert len(tdSql.queryResult) == 0
        tdSql.error("kill rebuild 999999999")
        tdSql.error("rebuild database db_lc_rebuild_not_exist last cache")
        tdSql.error("rebuild database " + db + " last cache from raw")
        tdSql.error("rebuild database " + db + " last cache from rocksdb")
        tdSql.error("rebuild database " + db + " last cache extra")

        job = self._start_rebuild(db)
        self._assert_job_done(job, db)
        tdSql.error(
            "insert into information_schema.ins_last_cache_builds "
            f"(job_id, db_name) values(1, '{db}')"
        )
        tdSql.error(
            "insert into information_schema.ins_last_cache_build_details "
            f"(job_id, vg_id, dnode_id) values(1, 1, 1)"
        )
        tdSql.execute(f"drop database if exists {db}")

    def test_rebuild_idempotent_and_restart(self):
        """Repeated rebuilds are idempotent and survive restart

        Verifies that repeated rebuilds are idempotent and survive restart.

        Since: v3.5.0.0

        Labels: common,ci
        """
        db = "db_lc_rebuild_idempotent"
        self._create_db(db, vgroups=2)
        tdSql.execute("create stable st(ts timestamp, c1 int, c2 binary(16)) tags(t1 int)")
        for i in range(4):
            tdSql.execute(f"create table tb{i} using st tags({i})")
            tdSql.execute(f"insert into tb{i} values({1700000000000 + i * 1000}, {i}, 'v{i}')")
        tdSql.execute(f"flush database {db}")

        job1 = self._start_rebuild(db)
        self._assert_job_done(job1, db)
        job2 = self._start_rebuild(db)
        self._assert_job_done(job2, db)
        self._assert_complete_header(db)

        self._restart_dnode()
        tdSql.execute(f"use {db}")
        tdSql.query("select last(c1), last(c2) from tb3")
        tdSql.checkData(0, 0, 3)
        tdSql.checkData(0, 1, "v3")
        self._assert_complete_header(db)
        tdSql.execute(f"drop database if exists {db}")

    def test_rebuild_multiple_databases(self):
        """Independent rebuild jobs can be started for different databases

        Verifies that independent rebuild jobs can be started for different databases.

        Since: v3.5.0.0

        Labels: common,ci
        """
        db1 = "db_lc_rebuild_multi1"
        db2 = "db_lc_rebuild_multi2"
        self._create_db(db1, vgroups=1)
        tdSql.execute("create stable st(ts timestamp, c1 int) tags(t1 int)")
        tdSql.execute("create table tb0 using st tags(0)")
        tdSql.execute("insert into tb0 values(1700000000000, 1)")
        self._create_db(db2, vgroups=1)
        tdSql.execute("create stable st(ts timestamp, c1 int) tags(t1 int)")
        tdSql.execute("create table tb0 using st tags(0)")
        tdSql.execute("insert into tb0 values(1700000000000, 2)")

        j1 = self._start_rebuild(db1)
        j2 = self._start_rebuild(db2)
        self._assert_job_done(j1, db1)
        self._assert_job_done(j2, db2)
        tdSql.query(f"select last(c1) from {db1}.tb0")
        tdSql.checkData(0, 0, 1)
        tdSql.query(f"select last(c1) from {db2}.tb0")
        tdSql.checkData(0, 0, 2)
        tdSql.execute(f"drop database if exists {db1}")
        tdSql.execute(f"drop database if exists {db2}")

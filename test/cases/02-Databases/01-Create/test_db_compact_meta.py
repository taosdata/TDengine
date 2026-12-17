# Copyright (c) 2025 TAOS Data, Inc. <jhtao@taosdata.com>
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
import inspect
import random
import time


class TestCompactMeta:
    def setup_class(cls):
        tdLog.debug(f'start to execute {__file__}')

    def _compact_ids(self, db_name):
        """Ids of the running compacts of one database: show compacts is global and may still list other dbs."""
        tdSql.query('show compacts')
        return [tdSql.getData(r, 0) for r in range(tdSql.queryRows) if tdSql.getData(r, 1) == db_name]

    def test_compact_meta(self):
        """Database compact meta: alter child table tags

        1. Create a database, a super table and 10000 child tables
        2. Insert data, alter the tags of every child table and query to verify
        3. Compact meta only, insert more data and query to verify again
        4. Alter the super table schema many times, then compact meta only and verify
        5. Compact meta only is asynchronous, shows per-vgroup detail and does not lose concurrent writes
        6. Repeated compacts while queries and writes run concurrently do not break the meta

        Since: v3.0.0.0

        Labels: common,ci,integration,functional

        Jira: None

        History:
            - 2025-11-04 Alex Duan Migrated from cases/uncatalog/test_new/storage/compact/test_compact_meta.py
            - 2026-12-04 Split out of the single long case to shorten the run time
        """
        self.run_case1()
        self.run_case2()
        self.run_case3()
        self.run_case4()

    def run_case1(self):
        # Description:
        #     1. Alter child table tags
        #     2. Make sure compact meta works
        tdLog.info(f'case {inspect.currentframe().f_code.co_name} start')

        db_name = 'db1'
        stb_name = 'stb1'
        ctb = 'ctb'
        num_child_tables = 3000
        batch = 1000

        def insert_all():
            for start in range(1, num_child_tables + 1, batch):
                items = ' '.join(f'{db_name}.{ctb}{i} values(now, 1, 2)'
                                 for i in range(start, min(start + batch, num_child_tables + 1)))
                tdSql.execute(f'insert into {items}')

        tdSql.execute(f'drop database if exists {db_name}')
        tdSql.execute(f'create database {db_name} vgroups 1')
        tdSql.execute(f'create table {db_name}.{stb_name} (ts timestamp, c1 int, c2 int) tags(t1 int)')

        # create child tables and insert data in batches
        for start in range(1, num_child_tables + 1, batch):
            items = ' '.join(f'{db_name}.{ctb}{i} using {db_name}.{stb_name} tags({i})'
                             for i in range(start, min(start + batch, num_child_tables + 1)))
            tdSql.execute(f'create table {items}')
        insert_all()

        # Alter child table tags, one statement per table: this is what fills the meta with updates
        tdLog.info(f'case {inspect.currentframe().f_code.co_name}: alter child table tags')
        for i in range(1, num_child_tables + 1):
            tdSql.execute(f'alter table {db_name}.{ctb}{i} set tag t1 = {i + 1}')

        selected_tables = random.sample(range(1, num_child_tables + 1), 100)
        selected_tables.extend([1, num_child_tables])
        for table_idx in selected_tables:
            tdSql.query(f'select count(*) from {db_name}.{stb_name} where t1 = {table_idx + 1}')
            tdSql.checkData(0, 0, 1)

        tdLog.info(f'case {inspect.currentframe().f_code.co_name}: start to compact meta')
        tdSql.execute(f'compact database {db_name} meta_only')
        while tdSql.query('show compacts') > 0:
            time.sleep(1)

        insert_all()
        for table_idx in selected_tables:
            tdSql.query(f'select count(*) from {db_name}.{stb_name} where t1 = {table_idx + 1}')
            tdSql.checkData(0, 0, 2)

    def run_case2(self):
        """
        Description:
            1. Alter super table schema
            2. Make sure compact meta works
        """
        tdLog.info(f'case {inspect.currentframe().f_code.co_name} start')

        db_name = 'db2'
        stb_name = 'stb2'
        ctb_name_prefix = 'ctb'
        num_child_tables = 1000

        # Drop database
        sql = f'drop database if exists {db_name}'
        tdSql.execute(sql)

        # Create database
        sql = f'create database {db_name} vgroups 1'
        tdSql.execute(sql)

        # Create super table
        sql = f'create table {db_name}.{stb_name} (ts timestamp, c1 int, c2 int) tags(t1 int)'
        tdSql.execute(sql)

        # Create child tables
        tdLog.info(
            f'case {inspect.currentframe().f_code.co_name}: create {num_child_tables} child tables')
        for i in range(1, num_child_tables+1):
            if i % 100 == 0:
                tdLog.info(
                    f'case {inspect.currentframe().f_code.co_name}: create {i} child tables')
            sql = f'create table {db_name}.{ctb_name_prefix}{i} using {db_name}.{stb_name} tags({i})'
            tdSql.execute(sql)

        # Insert some data
        tdLog.info(
            f'case {inspect.currentframe().f_code.co_name}: insert data to child tables')
        for i in range(1, num_child_tables+1):
            if i % 100 == 0:
                tdLog.info(
                    f'case {inspect.currentframe().f_code.co_name}: insert data to {i} child tables')
            sql = f'insert into {db_name}.{ctb_name_prefix}{i} (ts, c1) values (now, 1)'
            tdSql.execute(sql)

        # Alter super table schema
        tdLog.info(
            f'case {inspect.currentframe().f_code.co_name}: alter super table schema')
        for i in range(3, 2000):
            if i % 100 == 0:
                tdLog.info(
                    f'case {inspect.currentframe().f_code.co_name}: altered {i} times of super table schema')
            # Add a column
            sql = f'alter table {db_name}.{stb_name} add column c{i} int'
            tdSql.execute(sql)

            # Drop a column
            sql = f'alter table {db_name}.{stb_name} drop column c{i}'
            tdSql.execute(sql)

        # Randomly select 100 child tables to do query
        tdLog.info(
            f'case {inspect.currentframe().f_code.co_name}: randomly select 100 child tables to query')
        selected_tables = random.sample(range(1, num_child_tables + 1), 100)
        selected_tables.extend([1, num_child_tables])
        for i, table_idx in enumerate(selected_tables):
            # Query data from the child table
            sql = f'select count(*) from {db_name}.{stb_name} where t1 = {table_idx}'
            tdSql.query(sql)
            tdSql.checkData(0, 0, 1)  # Check c2 column value

        # Compact meta
        tdLog.info(
            f'case {inspect.currentframe().f_code.co_name}: start to compact meta')
        sql = f'compact database {db_name} meta_only'
        tdSql.execute(sql)

        # Wait for the compact is done
        tdLog.info(
            f'case {inspect.currentframe().f_code.co_name}: wait compact is done')
        while True:
            sql = 'show compacts'
            rows = tdSql.query(sql)
            if rows == 0:
                break
            time.sleep(1)

        # Write more data
        tdLog.info(
            f'case {inspect.currentframe().f_code.co_name}: insert more data to child tables')
        for i in range(1, num_child_tables+1):
            if i % 100 == 0:
                tdLog.info(
                    f'case {inspect.currentframe().f_code.co_name}: insert data to {i} child tables')
            sql = f'insert into {db_name}.{ctb_name_prefix}{i} values(now, 1, 2)'
            tdSql.execute(sql)

        # Randomly select 100 child tables to do query
        tdLog.info(
            f'case {inspect.currentframe().f_code.co_name}: query data again to verify')
        for i, table_idx in enumerate(selected_tables):
            # Query data from the child table
            sql = f'select count(*) from {db_name}.{stb_name} where t1 = {table_idx}'
            tdSql.query(sql)
            tdSql.checkData(0, 0, 2)  # Check c2 column value

    def run_case3(self):
        """
        Description:
            1. "compact ... meta_only" is asynchronous: the statement returns before the compact finishes
            2. "show compact <id>" lists one row per vgroup while it is running
            3. Writes issued while the meta is being rebuilt are not lost
            4. A JSON tag condition is answered while the meta is replaced in place
            5. The same compact can be started again once the previous one is gone
        """
        tdLog.info(f'case {inspect.currentframe().f_code.co_name} start')

        db_name = 'db3'
        stb_name = 'stb3'
        num_vgroups = 2
        # Keep the table count small: this case only checks the async return, the per-vgroup detail and that no write
        # is lost. Progress is a percentage and is covered by the same code path regardless of the table count, so a
        # large table set would only slow the CI run down.
        num_child_tables = 2000

        tdSql.execute(f'drop database if exists {db_name}')
        tdSql.execute(f'create database {db_name} vgroups {num_vgroups}')
        tdSql.execute(f'create table {db_name}.{stb_name} (ts timestamp, c1 int) tags(t1 int)')

        batch = 1000
        for start in range(1, num_child_tables + 1, batch):
            items = ' '.join(
                f'{db_name}.ctb{i} using {db_name}.{stb_name} tags({i})'
                for i in range(start, min(start + batch, num_child_tables + 1)))
            tdSql.execute(f'create table {items}')
        # A super table with a JSON tag: metaOpen() opens the JSON tag inverted index for it automatically (no
        # "create index" needed), and a query with a JSON tag condition searches it through metaJsonIndexSearch(),
        # which takes the meta lock. The index belongs to the meta storage, so running these queries while the meta is
        # replaced in place is the case that lock is for.
        json_stb = 'stb3_json'
        num_json_tables = 200
        json_written = 0
        tdSql.execute(f'create table {db_name}.{json_stb} (ts timestamp, c1 int) tags(j1 json)')
        for start in range(1, num_json_tables + 1, 100):
            items = ' '.join(
                f'{db_name}.jctb{i} using {db_name}.{json_stb} tags(\'{{"k":{i % 10}}}\')'
                for i in range(start, min(start + 100, num_json_tables + 1)))
            tdSql.execute(f'create table {items}')
        for i in range(1, 21):
            tdSql.execute(f'insert into {db_name}.jctb{i} values(1700000000000, {i})')
            if i % 10 == 3:
                json_written += 1
        tdSql.query(f"select count(*) from {db_name}.{json_stb} where j1->'k' = 3")
        tdSql.checkData(0, 0, json_written)

        tdSql.execute(f'flush database {db_name}')

        # 1. the statement must not wait for the rebuild of the meta
        begin = time.time()
        tdSql.execute(f'compact database {db_name} meta_only')
        elapsed = time.time() - begin
        tdLog.info(f'compact statement returned in {elapsed:.2f}s')
        if elapsed > 30:
            tdLog.exit(f'compact meta_only did not return asynchronously, took {elapsed:.2f}s')

        # 2. detail of the running compact is visible, one row per vgroup
        ids = self._compact_ids(db_name)
        assert len(ids) == 1, f'expected one compact of {db_name}, got {ids}'
        compact_id = ids[0]
        tdSql.query(f'show compact {compact_id}')
        tdSql.checkRows(num_vgroups)

        # 3. keep writing until the compact is gone; every accepted write must be readable afterwards.
        #    While it runs, the detail must report a progress in [0, 100] that keeps growing.
        written = 0
        max_progress = 0
        begin = time.time()
        deadline = begin + 300
        next_sample = begin
        while tdSql.query('show compacts') > 0:
            if time.time() > deadline:
                tdLog.exit('compact meta_only did not finish in time')
            written += 1
            tdSql.execute(f'insert into {db_name}.ctb{written % num_child_tables + 1} values({1700000000000 + written}, {written})')
            if time.time() >= next_sample:
                next_sample = time.time() + 2
                rows = tdSql.query(f'show compact {compact_id}')
                for r in range(rows):
                    progress = tdSql.getData(r, 6)
                    if progress < 0 or progress > 100:
                        tdLog.exit(f'invalid progress {progress} for vg {tdSql.getData(r, 1)}')
                    max_progress = max(max_progress, progress)
                # JSON tag index search against the storage that is being replaced right now
                tdSql.query(f"select count(*) from {db_name}.{json_stb} where j1->'k' = 3")
                if tdSql.getData(0, 0) != json_written:
                    tdLog.exit(f"JSON tag query returned {tdSql.getData(0, 0)} rows, expected {json_written}")
        compact_secs = time.time() - begin
        tdLog.info(f'{written} rows written in {compact_secs:.1f}s while compacting, max progress {max_progress}%')
        # the mnode refreshes the detail every 10s, so a short compact may legitimately never show a sample
        if compact_secs > 15 and max_progress == 0:
            tdLog.exit(f'compact ran {compact_secs:.1f}s but never reported a progress')

        tdSql.query(f'select count(*) from {db_name}.{stb_name}')
        tdSql.checkData(0, 0, written)
        tdSql.query(f'select count(*) from information_schema.ins_tables where db_name="{db_name}"')
        tdSql.checkData(0, 0, num_child_tables + num_json_tables)
        # the JSON tag index still answers correctly from the reopened storage
        tdSql.query(f"select count(*) from {db_name}.{json_stb} where j1->'k' = 3")
        tdSql.checkData(0, 0, json_written)

        # 4. compact again, no leftover state may make it fail with "already exist"
        tdSql.execute(f'compact database {db_name} meta_only')
        while tdSql.query('show compacts') > 0:
            time.sleep(1)
        tdSql.query(f'select count(*) from {db_name}.{stb_name}')
        tdSql.checkData(0, 0, written)

    def run_case4(self):
        """
        Description:
            Stress: run data access (queries and writes) concurrently with repeated "compact ... meta_only".
            The meta is replaced under metaRWLock while fetch and background tasks read it; this case keeps
            hammering those paths so a broken locking or a use-after-free shows up as a crash or a failed query.
            A crash here is not guaranteed: the deterministic repro is done with gdb on the unfixed build.
        """
        tdLog.info(f'case {inspect.currentframe().f_code.co_name} start')

        db_name = 'db4'
        stb_name = 'stb4'
        num_child_tables = 5000
        rounds = 2

        tdSql.execute(f'drop database if exists {db_name}')
        tdSql.execute(f'create database {db_name} vgroups 2 stt_trigger 2')
        tdSql.execute(f'create table {db_name}.{stb_name} (ts timestamp, c1 int) tags(t1 int)')

        tdLog.info(f'case {inspect.currentframe().f_code.co_name}: creating {num_child_tables} child tables')
        batch = 1000
        for start in range(1, num_child_tables + 1, batch):
            items = ' '.join(
                f'{db_name}.ctb{i} using {db_name}.{stb_name} tags({i})'
                for i in range(start, min(start + batch, num_child_tables + 1)))
            tdSql.execute(f'create table {items}')

        # Seed data so the fetch paths have something to read.
        tdLog.info(f'case {inspect.currentframe().f_code.co_name}: seeding data')
        # stt_trigger 2 makes every second flush schedule a background file-set merge (tsdbMergeFileSet), which reads
        # the stb schema from pMeta. That is the reader that raced with the meta swap.
        for i in range(1, 101):
            tdSql.execute(f'insert into {db_name}.ctb{i} values(1700000000000, {i})')
        for k in range(3):
            tdSql.execute(f'insert into {db_name}.ctb{k + 1} values({1700000000000 + (k + 1) * 86400000 * 40}, 0)')
            tdSql.execute(f'flush database {db_name}')

        written = 0
        extra = 3
        for r in range(rounds):
            tdLog.info(f'case {inspect.currentframe().f_code.co_name}: round {r + 1}/{rounds}, start compact')
            # fresh stt files right before the compact, so merges are pending/running while the meta is swapped
            for k in range(3):
                tdSql.execute(f'insert into {db_name}.ctb{k + 1} values({1600000000000 + (r * 3 + k) * 1000}, 0)')
                extra += 1
                tdSql.execute(f'flush database {db_name}')
            begin = time.time()
            tdSql.execute(f'compact database {db_name} meta_only')
            if time.time() - begin > 30:
                tdLog.exit(f'compact meta_only did not return asynchronously, took {time.time() - begin:.1f}s')

            # Hammer reads and writes while the meta is being rebuilt, so the fetch path and the write path run
            # against pMeta at the moment it is swapped.
            next_progress_sample = time.time() + 2
            deadline = time.time() + 60
            while tdSql.query('show compacts') > 0:
                if time.time() > deadline:
                    tdLog.exit('compact meta_only did not finish in time')
                idx = (written % 100) + 1  # seeded tables, so a count of 0 means lost data
                tdSql.query(f'select count(*) from {db_name}.ctb{idx}')
                if tdSql.getData(0, 0) < 1:
                    tdLog.exit(f'data lost in {db_name}.ctb{idx} during meta compact')
                written += 1
                tdSql.execute(f'insert into {db_name}.ctb{idx} values({1700000000000 + written}, {written})')
                if time.time() >= next_progress_sample:
                    next_progress_sample = time.time() + 2
                    compacts = tdSql.query('show compacts')
                    compact_id = tdSql.getData(0, 0) if compacts > 0 else 0
                    if compact_id:
                        rows = tdSql.query(f'show compact {compact_id}')
                        if rows != 2:
                            tdLog.exit(f'show compact {compact_id} returned {rows} rows, expected 2')
                        for i in range(rows):
                            progress = tdSql.getData(i, 6)
                            if progress < 0 or progress > 100:
                                tdLog.exit(f'invalid progress {progress} for vg {tdSql.getData(i, 1)}')

            tdSql.query(f'select count(*) from {db_name}.{stb_name}')
            got = tdSql.getData(0, 0)
            if got != 100 + extra + written:
                tdLog.exit(f'row count mismatch after round {r + 1}: expected {100 + extra + written}, got {got}')
            tdLog.info(f'case {inspect.currentframe().f_code.co_name}: round {r + 1} done, {written} rows written')

        tdSql.query(f'select count(*) from {db_name}.{stb_name}')
        tdSql.checkData(0, 0, 100 + extra + written)
        tdLog.info(f'case {inspect.currentframe().f_code.co_name}: done, {written} rows written during compacts')

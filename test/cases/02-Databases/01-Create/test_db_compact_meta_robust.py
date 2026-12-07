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



import glob
import inspect
import time

from new_test_framework.utils import tdLog, tdSql, tdDnodes, cluster, clusterComCheck


class TestCompactMetaRobust:
    def setup_class(cls):
        tdLog.debug(f"start to execute {__file__}")
        cls.dnodes = cluster.dnodes

    def _compact_ids(self, db_name):
        """Ids of the running compacts of one database: show compacts is global and may still list other dbs."""
        tdSql.query('show compacts')
        return [tdSql.getData(r, 0) for r in range(tdSql.queryRows) if tdSql.getData(r, 1) == db_name]

    def _count_log(self, text):
        """Count the lines containing text in the taosd logs of all dnodes."""
        total = 0
        for dnode in self.dnodes:
            for path in glob.glob(f'{dnode.logDir}/taosdlog.*'):
                with open(path, 'r', errors='ignore') as f:
                    total += sum(1 for line in f if text in line)
        return total

    def _wait_dnode_status(self, index, status, timeout=60):
        deadline = time.monotonic() + timeout
        last = None
        while time.monotonic() < deadline:
            tdSql.query('show dnodes', queryTimes=1)
            last = next((row[4] for row in tdSql.queryResult if str(row[0]) == str(index)), None)
            if last == status:
                return
            time.sleep(0.5)
        raise TimeoutError(f'dnode {index} did not become {status}, last status: {last}')

    def _roles(self, db_name):
        """Return {dnode_id: role} of the only vgroup of the db."""
        tdSql.query(f'show {db_name}.vgroups', queryTimes=1)
        row = tdSql.queryResult[0]
        roles = {}
        # columns 4.. are (v1_dnode, v1_status, v1_role-ish) triples, see restore_basic.check_status_corrent
        for j in range(3):
            status = row[4 + j * 3]
            dnode_id = row[3 + j * 3]
            if dnode_id in (None, '') or status in (None, ''):
                continue
            roles[dnode_id] = status
        return roles

    def test_compact_meta_robust(self):
        """Database compact meta: drop, kill, crash and vnode snapshot (3 dnodes)

        1. Drop the database while compact meta only is running
        2. Kill compact right after it starts, writes are enabled again and a new compact works
        3. Force-kill taosd (kill -9) during compact, the vnode recovers with consistent meta
        4. Compact meta only while a replica catches up by a vnode snapshot

        Since: v3.0.0.0

        Labels: common,ci,integration,functional

        Jira: None

        History:
            - 2026-12-04 Merged into fewer cases to shorten the run time
        """
        self.run_case5()
        self.run_case6()
        self.run_case7()
        self.run_case8()

    def run_case5(self):
        """
        Description:
            Drop the database while a "compact ... meta_only" is running. The vnode close has to wait for the compact
            task: the task still uses pMeta and pTsdb, so closing them under it leaves it running on freed memory.
        """
        tdLog.info(f'case {inspect.currentframe().f_code.co_name} start')

        db_name = 'db5'
        stb_name = 'stb5'
        num_child_tables = 2000

        tdSql.execute(f'drop database if exists {db_name}')
        tdSql.execute(f'create database {db_name} vgroups 2')
        tdSql.execute(f'create table {db_name}.{stb_name} (ts timestamp, c1 int) tags(t1 int)')

        batch = 1000
        for start in range(1, num_child_tables + 1, batch):
            items = ' '.join(
                f'{db_name}.ctb{i} using {db_name}.{stb_name} tags({i})'
                for i in range(start, min(start + batch, num_child_tables + 1)))
            tdSql.execute(f'create table {items}')
        for i in range(1, 101):
            tdSql.execute(f'insert into {db_name}.ctb{i} values(1700000000000, {i})')
        tdSql.execute(f'flush database {db_name}')

        # Start the compact and drop the database without waiting for it, so the two overlap inside the vnode.
        tdSql.execute(f'compact database {db_name} meta_only')
        tdSql.execute(f'drop database {db_name}')

        # The node must still be alive and able to serve DDL and DML after the overlap.
        tdSql.query(f"select count(*) from information_schema.ins_databases where name = '{db_name}'")
        tdSql.checkData(0, 0, 0)
        tdSql.execute('create database db5_check')
        tdSql.execute('create table db5_check.t (ts timestamp, c1 int)')
        tdSql.execute('insert into db5_check.t values(1700000000000, 1)')
        tdSql.query('select count(*) from db5_check.t')
        tdSql.checkData(0, 0, 1)
        tdSql.execute('drop database db5_check')
        tdSql.query('show databases')
        tdLog.info(f'case {inspect.currentframe().f_code.co_name}: done')

    def run_case6(self):
        """
        Description:
            Kill a "compact ... meta_only" right after it starts. The kill is a write msg: it reaches a vgroup either
            before its task claims disableWrite (the queued task is cancelled, or the waiting task sees the killed
            flag and gives up) or after it (the kill is retried until the task has finished). Either way every vgroup
            must end with writes enabled again and a new meta compact must be accepted afterwards.
        """
        tdLog.info(f'case {inspect.currentframe().f_code.co_name} start')

        db_name = 'db6'
        stb_name = 'stb6'
        num_vgroups = 6
        num_child_tables = 3000

        tdSql.execute(f'drop database if exists {db_name}')
        tdSql.execute(f'create database {db_name} vgroups {num_vgroups}')
        tdSql.execute(f'create table {db_name}.{stb_name} (ts timestamp, c1 int) tags(t1 int)')

        batch = 1000
        for start in range(1, num_child_tables + 1, batch):
            items = ' '.join(
                f'{db_name}.ctb{i} using {db_name}.{stb_name} tags({i})'
                for i in range(start, min(start + batch, num_child_tables + 1)))
            tdSql.execute(f'create table {items}')
        tdSql.execute(f'flush database {db_name}')

        tdSql.execute(f'compact database {db_name} meta_only')
        ids = self._compact_ids(db_name)
        assert len(ids) == 1, f'expected one compact of {db_name}, got {ids}'
        compact_id = ids[0]
        tdSql.execute(f'kill compact {compact_id}')

        # Tasks that were already running finish by themselves; wait until the compact is gone.
        deadline = time.time() + 180
        while tdSql.query('show compacts') > 0:
            if time.time() > deadline:
                tdLog.exit('compact meta_only did not disappear after kill compact')
            time.sleep(1)

        # Every vgroup must accept writes again, including those whose queued task was cancelled. Tables are spread over
        # all vgroups, so writing to many of them touches each one.
        written = 0
        for i in range(1, 301):
            tdSql.execute(f'insert into {db_name}.ctb{i} values(1700000000000, {i})')
            written += 1
        tdSql.query(f'select count(*) from {db_name}.{stb_name}')
        tdSql.checkData(0, 0, written)

        # and a new meta compact must be accepted, not skipped because a leaked flag is still set
        tdSql.execute(f'compact database {db_name} meta_only')
        deadline = time.time() + 300
        while tdSql.query('show compacts') > 0:
            if time.time() > deadline:
                tdLog.exit('second compact meta_only did not finish in time')
            time.sleep(1)
        for i in range(301, 401):
            tdSql.execute(f'insert into {db_name}.ctb{i} values(1700000000000, {i})')
            written += 1
        tdSql.query(f'select count(*) from {db_name}.{stb_name}')
        tdSql.checkData(0, 0, written)
        tdLog.info(f'case {inspect.currentframe().f_code.co_name}: done')

    def run_case7(self):
        """
        Description:
            Force-kill taosd (SIGKILL) at different points of a "compact ... meta_only", then restart. The vnode must
            come back with the old or the compacted meta (never a half-swapped directory), no table or row may be
            lost, the compact record must converge, and a new meta compact must work afterwards.
        """
        tdLog.info(f'case {inspect.currentframe().f_code.co_name} start')

        db_name = 'db7'
        stb_name = 'stb7'
        num_child_tables = 3000

        tdSql.execute(f'drop database if exists {db_name}')
        tdSql.execute(f'create database {db_name} vgroups 1 stt_trigger 1')
        tdSql.execute(f'create table {db_name}.{stb_name} (ts timestamp, c1 int) tags(t1 int)')
        for s in range(0, num_child_tables, 1000):
            items = ' '.join(f'{db_name}.ctb{i} using {db_name}.{stb_name} tags({i})' for i in range(s + 1, s + 1001))
            tdSql.execute(f'create table {items}')
        written = 0
        for i in range(1, 201):
            written += 1
            tdSql.execute(f'insert into {db_name}.ctb{i} values({1700000000000 + written}, {written})')
        tdSql.execute(f'flush database {db_name}')

        for delay in (0.3, 3):
            tdSql.execute(f'compact database {db_name} meta_only')
            time.sleep(delay)
            tdLog.info(f'kill -9 taosd {delay}s after compact meta_only started')
            tdDnodes.forcestop(1)
            # tdDnodes.start() waits for "from offline to online", which only the mnode leader
            # prints; dnode1 rejoins as a follower so that marker never shows up in its own log.
            # Readiness is polled via "show dnodes" below instead.
            tdDnodes.startWithoutSleep(1)

            deadline = time.time() + 180
            while True:
                try:
                    tdSql.query('show dnodes', queryTimes=1)
                    if tdSql.queryResult and tdSql.queryResult[0][4] == 'ready':
                        break
                except Exception:
                    pass
                if time.time() > deadline:
                    tdLog.exit('dnode did not become ready after kill -9')
                time.sleep(1)

            tdSql.query(f'select count(*) from information_schema.ins_tables where db_name="{db_name}"')
            tdSql.checkData(0, 0, num_child_tables)
            tdSql.query(f'select count(*) from {db_name}.{stb_name}')
            tdSql.checkData(0, 0, written)

            deadline = time.time() + 180
            while tdSql.query('show compacts') > 0:
                if time.time() > deadline:
                    tdLog.exit('compact record did not converge after restart')
                time.sleep(1)

            for i in range(5):
                written += 1
                tdSql.execute(f'insert into {db_name}.ctb{written % num_child_tables + 1} values({1700000500000 + written}, {written})')

        # a new meta compact must be accepted and finish
        tdSql.execute(f'compact database {db_name} meta_only')
        deadline = time.time() + 300
        while tdSql.query('show compacts') > 0:
            if time.time() > deadline:
                tdLog.exit('compact meta_only after crash recovery did not finish in time')
            time.sleep(1)
        tdSql.query(f'select count(*) from {db_name}.{stb_name}')
        tdSql.checkData(0, 0, written)
        tdLog.info(f'case {inspect.currentframe().f_code.co_name}: done')

    def run_case8(self):
        # compact meta while a replica catches up by a vnode snapshot (needs 3 dnodes)
        db_name = 'db_snap'
        stb_name = 'stb'
        num_child_tables = 1000

        tdSql.execute(f'drop database if exists {db_name}')
        tdSql.execute(f'create database {db_name} vgroups 1 replica 3 wal_retention_period 0 wal_retention_size 0 wal_segment_size 1 stt_trigger 1')
        clusterComCheck.checkDbReady(db_name)
        tdSql.execute(f'create table {db_name}.{stb_name} (ts timestamp, c1 int) tags(t1 int)')

        items = ' '.join(f'{db_name}.ctb{i} using {db_name}.{stb_name} tags({i})' for i in range(1, num_child_tables + 1))
        tdSql.execute(f'create table {items}')

        # Shrink to one replica, then write more than the WAL retention (257 entries) with a tiny segment size and
        # flush, so the leader trims the head of its WAL. A replica added afterwards starts from matchIndex -1 which
        # is no longer in the log, so the leader can only bring it up to date with a vnode snapshot.
        tdSql.execute(f'alter database {db_name} replica 1')
        deadline = time.time() + 120
        while len(self._roles(db_name)) != 1 or 'leader' not in self._roles(db_name).values():
            if time.time() > deadline:
                tdLog.exit('db did not shrink to 1 replica')
            time.sleep(1)

        written = 0
        for i in range(1, 701):
            written += 1
            tdSql.execute(f'insert into {db_name}.ctb{(i % 200) + 1} values({1700000000000 + written}, {written})')
            if i % 100 == 0:
                tdSql.execute(f'flush database {db_name}')
        tdSql.execute(f'flush database {db_name}')

        # grow back to 3 replicas and run compact meta_only at the same time: the snapshot writer on the new
        # replicas meets the meta compact
        tdSql.execute(f'alter database {db_name} replica 3')
        # mnode rejects compact while the replica change transaction is still running, so retry until it is accepted
        deadline = time.time() + 120
        while True:
            try:
                tdSql.execute(f'compact database {db_name} meta_only')
                break
            except Exception as e:
                if 'Conflict transaction not completed' not in str(e) or time.time() > deadline:
                    raise
                time.sleep(1)

        deadline = time.time() + 300
        while tdSql.query('show compacts') > 0:
            if time.time() > deadline:
                tdLog.exit('compact meta_only did not finish in time')
            time.sleep(1)

        # all 3 replicas must be back as leader/follower
        deadline = time.time() + 120
        while True:
            roles = self._roles(db_name)
            if len(roles) == 3 and all(r in ('leader', 'follower') for r in roles.values()):
                break
            if time.time() > deadline:
                tdLog.exit(f'replicas did not recover: {roles}')
            time.sleep(1)

        # writes are accepted again on every replica path, and no data was lost
        for i in range(1, 101):
            written += 1
            tdSql.execute(f'insert into {db_name}.ctb{i} values({1700000000000 + written}, {written})')
        tdSql.query(f'select count(*) from {db_name}.{stb_name}')
        tdSql.checkData(0, 0, written)
        tdSql.query(f'select count(*) from information_schema.ins_tables where db_name="{db_name}"')
        tdSql.checkData(0, 0, num_child_tables)

        # The case must really have gone through vnode snapshots, and every snapshot reader that was opened must have
        # been closed again: an open reader keeps pMeta cursors and blocks later meta compacts (snapReaders count).
        opened = self._count_log('vnode snapshot reader opened')
        assert opened > 0, 'no vnode snapshot reader was opened, the case did not reach the snapshot path'
        deadline = time.time() + 60
        while True:
            closed = self._count_log('close vnode snapshot reader')
            if closed >= opened or time.time() > deadline:
                break
            time.sleep(1)
        tdLog.info(f'snapshot readers opened:{opened} closed:{closed}')
        assert closed >= opened, f'snapshot readers leaked: opened {opened}, closed {closed}'

        # Whether the snapshot writer of a new replica really met the running meta compact is a race (the compact is
        # only accepted after the replica change transaction is done), so it is reported but not asserted. When it
        # did, the writer is refused at once (it runs in the vnode-sync thread and must not wait), the sender restarts
        # the snapshot with the next replication heartbeat, and the replicas-converge check above is what proves it.
        refused = self._count_log('refuse to open the snapshot writer')
        tdLog.info(f'snapshot writers refused by a running meta compact:{refused}')

        # a meta compact after the snapshots are gone must run: it would wait forever if a reader count had leaked
        tdSql.execute(f'compact database {db_name} meta_only')
        deadline = time.time() + 300
        while tdSql.query('show compacts') > 0:
            if time.time() > deadline:
                tdLog.exit('compact meta_only after the snapshots did not finish in time')
            time.sleep(1)
        tdSql.query(f'select count(*) from {db_name}.{stb_name}')
        tdSql.checkData(0, 0, written)

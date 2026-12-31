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
import os
import re
import subprocess
import time
import pytest
import taos
from new_test_framework.utils import tdLog, tdSql, tdCb, tdCom, tdDnodes


class TestTrimRetentionDetailsLeaderSwitch:
    '''Retention progress stays in retention details, and leaked compact details of an old version are cleaned.

    Old versions write the progress of every trim into compact details (ins_compact_details) and never drop
    it, and ins_retention_details was not replicated to followers. Run with -N 3 -M 3: the framework only
    provides the three dnode directories and configs (host and ports); the test wipes their data and manages the
    cluster lifecycle itself (old version first, then the version under test).
    '''

    BASE_VERSION = '3.4.3.0'  # newest downloadable baseline that still leaks compact details
    # the old package runs without asan, the version under test with asan when the CI run is an asan run
    DB = 'test_rdl'
    STB = 'meters'
    PORTS = {1: 6030, 2: 6130, 3: 6230}

    def setup_class(cls):
        tdLog.debug(f'start to execute {__file__}')

    # ------------------------------------------------------------------
    # cluster helpers
    # ------------------------------------------------------------------

    def _dnode_paths(self):
        build = tdCom.getBuildPath()
        return [f'{build}/../sim/dnode{i}/' for i in (1, 2, 3)]

    def _stop_all_taosd(self):
        tdDnodes.stopAll()
        os.system('pkill -x taosd >/dev/null 2>&1')
        for retry in range(10):
            if os.system('pgrep -x taosd >/dev/null 2>&1') != 0:
                return
            if retry == 4:
                os.system('pkill -9 -x taosd >/dev/null 2>&1')
            time.sleep(1)
        raise AssertionError('taosd did not stop within 10s')

    def _stop_dnode(self, dnode_path):
        # [t] keeps the pattern from matching the shell that runs this very command
        pattern = f'[t]aosd -c {dnode_path}cfg/'
        os.system(f"pkill -f '{pattern}' >/dev/null 2>&1")
        for _ in range(30):
            if os.system(f"pgrep -f '{pattern}' >/dev/null 2>&1") != 0:
                return
            time.sleep(1)
        os.system(f"pkill -9 -f '{pattern}' >/dev/null 2>&1")

    def _start_new(self, dnode_path):
        # the version under test inherits LD_PRELOAD from pytest.sh, so it runs with asan when CI is an asan run;
        # its stderr goes to sim/asan/dnodeN.asan, where checkAsan.sh collects the reports.
        # pytest.sh globally disables LSan for the Python tree, so native taosd must
        # restore it here or this case silently loses its leak reports.
        build = tdCom.getBuildPath()
        index = dnode_path.rstrip('/')[-1]
        err = '2>&1'
        if 'libasan' in os.environ.get('LD_PRELOAD', ''):
            asan_dir = f'{build}/../sim/asan'
            os.makedirs(asan_dir, exist_ok=True)
            err = f'2>{asan_dir}/dnode{index}.asan'
        asan_options = '${TD_TAOSD_ASAN_OPTIONS:-detect_odr_violation=0:malloc_context_size=10:quarantine_size_mb=64:detect_leaks=1}'
        os.system(
            f'ASAN_OPTIONS="{asan_options}" LD_LIBRARY_PATH={build}/build/lib '
            f'{build}/build/bin/taosd -c {dnode_path}cfg/ > /dev/null {err} &'
        )

    def _connect(self, ports, timeout=120):
        deadline = time.time() + timeout
        last = None
        while time.time() < deadline:
            for port in ports:
                try:
                    conn = taos.connect(host=self.host, port=port, user='root', password='taosdata')
                    tdSql.init(conn.cursor())
                    return port
                except Exception as e:
                    last = e
            time.sleep(2)
        raise AssertionError(f'cannot connect to any of {ports}: {last}')

    def _wait_dnodes_ready(self, expected, timeout=180):
        deadline = time.time() + timeout
        while time.time() < deadline:
            try:
                tdSql.query('show dnodes')
                if sum(1 for r in tdSql.queryResult if str(r[4]).lower() == 'ready') >= expected:
                    return
            except Exception:
                pass
            time.sleep(2)
        raise AssertionError(f'{expected} dnodes are not ready within {timeout}s')

    def _leader(self, exclude=None, timeout=90):
        deadline = time.time() + timeout
        while time.time() < deadline:
            try:
                tdSql.query('show mnodes')
                for r in tdSql.queryResult:
                    if 'leader' in str(r[2]).lower() and int(r[0]) != exclude:
                        return int(r[0])
            except Exception:
                pass
            time.sleep(1)
        raise AssertionError('no mnode leader elected in time')

    # ------------------------------------------------------------------
    # old version helpers (CLI of the extracted old package)
    # ------------------------------------------------------------------

    def _cli(self, old, sql, port=6030, check=True):
        bin_dir, lib_dir = old
        env = os.environ.copy()
        env['LD_LIBRARY_PATH'] = lib_dir
        env.pop('LD_PRELOAD', None)  # the released old package is not an asan build
        proc = subprocess.run([os.path.join(bin_dir, 'taos'), '-h', self.host, '-P', str(port), '-s', sql],
                              env=env, capture_output=True, encoding='utf-8', errors='replace', timeout=60)
        output = proc.stdout + proc.stderr
        if check and (proc.returncode or 'DB error:' in output):
            raise RuntimeError(f'CLI failed ({proc.returncode}): {sql}\n{output}')
        return output

    def _cli_count(self, old, sql):
        output = self._cli(old, sql, check=False)
        for line in output.splitlines():
            m = re.match(r'^\s*(\d+)\s*\|?\s*$', line)
            if m:
                return int(m.group(1))
        return None

    def _cli_wait_dnodes(self, old, expected, timeout=90):
        deadline = time.time() + timeout
        while time.time() < deadline:
            if self._cli(old, 'show dnodes', check=False).count('ready') >= expected:
                return
            time.sleep(2)
        raise AssertionError(f'{expected} dnodes are not ready on the old version within {timeout}s')

    def _leak_on_old_version(self, old, values):
        '''Trim several databases several times on the old version, so that it leaks many rows into
        ins_compact_details (no compact is ever run, so none of those rows should exist).'''
        self._cli(old, "alter all dnodes 'queryTrimIntervalSec 1'")
        dbs = [self.DB, 'test_rdl2', 'test_rdl3']
        for db in dbs[1:]:
            self._cli(old, f'create database if not exists {db} replica 3 vgroups 2 duration 1d keep 3650d')
        time.sleep(10)
        for db in dbs[1:]:
            self._cli(old, f'create stable {db}.{self.STB} (ts timestamp, v double) tags (tid int)')
            for i in range(5):
                self._cli(old, f'create table {db}.t{i} using {db}.{self.STB} tags({i})')
                self._cli(old, f'insert into {db}.t{i} values {values}')
            self._cli(old, f'flush database {db}')
        leaked = 0
        for rnd in range(3):
            for db in dbs:
                self._cli(old, f'trim database {db}')
                deadline = time.time() + 120
                while time.time() < deadline:
                    running = self._cli_count(old, 'select count(*) from information_schema.ins_retentions')
                    if running is None or running == 0:
                        break
                    time.sleep(1)
                leaked = self._cli_count(old, 'select count(*) from information_schema.ins_compact_details') or 0
                compacts = self._cli_count(old, 'select count(*) from information_schema.ins_compacts') or 0
                tdLog.info(f'[old {self.BASE_VERSION}] trim round {rnd + 1} on {db}: '
                           f'ins_compact_details rows = {leaked} (must be 0, no compact ran), ins_compacts rows = {compacts}')
        if leaked == 0:
            raise AssertionError(f'{self.BASE_VERSION} did not leak compact details, the cleanup cannot be checked')
        tdLog.info(f'====== [old {self.BASE_VERSION}] {leaked} ins_compact_details rows leaked by {3 * len(dbs)} trims on {len(dbs)} databases')
        return leaked

    # ------------------------------------------------------------------
    # detail checks
    # ------------------------------------------------------------------

    def _details_rows(self):
        # served by the mnode leader
        tdSql.query('select count(*) from information_schema.ins_compact_details')
        rows = int(tdSql.queryResult[0][0])
        return rows

    def _wait_details_zero(self, tag, timeout=90):
        rows = -1
        deadline = time.time() + timeout
        while time.time() < deadline:
            try:
                rows = self._details_rows()
                if rows == 0:
                    return
            except Exception:
                pass
            time.sleep(2)
        raise AssertionError(f'[{tag}] {rows} leaked rows remain in ins_compact_details')

    def _stay_zero(self, tag, rounds=5):
        for i in range(rounds):
            rows = self._details_rows()
            tdLog.info(f'[{tag}] check {i + 1}/{rounds}: ins_compact_details rows = {rows} (must be 0)')
            assert rows == 0, f'[{tag}] ins_compact_details has {rows} rows again'
            time.sleep(3)

    def _wait_empty(self, sql, timeout=120):
        for _ in range(timeout):
            if tdSql.query(sql) == 0:
                return
            time.sleep(1)
        raise AssertionError(f'{sql} is still not empty after {timeout}s')

    def _orphan_compact_details(self):
        '''compact_ids present in ins_compact_details but absent from show compacts.'''
        tdSql.query('select distinct compact_id from information_schema.ins_compact_details')
        detail_ids = {int(r[0]) for r in tdSql.queryResult}
        tdSql.query('show compacts')
        compact_ids = {int(r[0]) for r in tdSql.queryResult}
        return detail_ids - compact_ids

    def _assert_no_orphans(self, tag):
        orphans = self._orphan_compact_details()
        assert not orphans, f'[{tag}] retention rows leaked into ins_compact_details: {sorted(orphans)}'

    def _check_details_valid(self, sql, tag):
        # columns: id, vgroup_id, dnode_id, number_fileset, finished, start_time, progress, remain_time
        rows = tdSql.query(sql)
        for r in tdSql.queryResult:
            assert 0 <= int(r[6]) <= 100, f'[{tag}] bad progress in {sql}: {r}'
            assert int(r[7]) >= 0, f'[{tag}] bad remain time in {sql}: {r}'
        return rows

    def _run_trim_and_check(self, tag):
        tdSql.execute(f'trim database {self.DB}')
        seen = 0
        deadline = time.time() + 120
        while time.time() < deadline:
            seen = max(seen, self._check_details_valid('select * from information_schema.ins_retention_details', tag))
            if tdSql.query('select * from information_schema.ins_retentions') == 0:
                break
            time.sleep(0.2)
        else:
            raise AssertionError(f'[{tag}] trim did not finish in 120s')
        tdLog.info(f'[{tag}] max retention detail rows observed: {seen}')
        self._wait_empty('select * from information_schema.ins_retention_details', timeout=30)
        self._assert_no_orphans(tag)

    def _run_compact_and_check(self, tag):
        tdSql.execute(f'compact database {self.DB}')
        deadline = time.time() + 300
        while time.time() < deadline:
            self._check_details_valid('select * from information_schema.ins_compact_details', tag)
            if tdSql.query('show compacts') == 0:
                break
            time.sleep(0.5)
        else:
            raise AssertionError(f'[{tag}] compact did not finish in 300s')
        self._wait_empty('select * from information_schema.ins_compact_details', timeout=30)
        self._assert_no_orphans(tag)

    def _switch_leader_and_check(self, paths, tag, during_trim):
        '''Stop the mnode leader and check the details on the new leader, then let the node rejoin.'''
        old_leader = self._leader()
        if during_trim:
            tdSql.execute(f'trim database {self.DB}')
        tdLog.info(f'====== [{tag}] stop mnode leader dnode {old_leader}, trim running: {during_trim}')
        self._stop_dnode(paths[old_leader - 1])
        others = [self.PORTS[i] for i in (1, 2, 3) if i != old_leader]
        self._connect(others)
        new_leader = self._leader(exclude=old_leader)
        assert new_leader != old_leader, f'[{tag}] leader did not change: {new_leader}'
        tdLog.info(f'====== [{tag}] new leader is dnode {new_leader}, '
                   f'ins_compact_details rows on the new leader = {self._details_rows()} (must be 0)')
        self._check_details_valid('select * from information_schema.ins_retention_details', f'{tag}-new-leader')
        self._stay_zero(f'{tag}-new-leader')
        self._assert_no_orphans(f'{tag}-new-leader')

        self._start_new(paths[old_leader - 1])
        self._connect(others + [self.PORTS[old_leader]])
        self._wait_dnodes_ready(3)
        self._wait_empty('select * from information_schema.ins_retentions', timeout=180)
        self._wait_empty('select * from information_schema.ins_retention_details', timeout=60)
        self._stay_zero(f'{tag}-rejoin')
        self._run_trim_and_check(f'{tag}-trim')
        return new_leader

    # ------------------------------------------------------------------
    # test
    # ------------------------------------------------------------------

    def test_trim_retention_details_leader_switch(self):
        '''Leaked compact details of an old version are cleaned on upgrade and stay clean across leader switches

        1. Install the old version (3.4.3.0), create 3 dnodes with 3 mnodes and a replica 3 database with data.
        2. Run trim database 3 times on each of 3 databases on the old version and log the ins_compact_details
           row count after every trim; it must be 0 because no compact ran, but it is not (the old version
           writes the retention progress there and never drops it).
        3. Cold upgrade all dnodes to the new version; the leaked rows must be gone and stay gone.
        4. Steady state on the new version: trim and compact; retention/compact details are valid and nothing
           is left in ins_compact_details that does not belong to a compact.
        5. Stop the mnode leader twice in a row (the first time while a trim is running); on each new leader
           ins_compact_details stays empty, retention details are valid, and trim
           works after the stopped dnode rejoined.
        6. Restart all dnodes (sdb reloaded from disk) and repeat the checks.

        Since: v3.4.4.1

        Labels: cluster,upgrade

        Jira: TS-7181921655

        History:
            - 2026-11-26 Created

        '''
        if os.name == 'nt':
            pytest.skip('the upgrade lifecycle is not implemented on Windows')

        paths = self._dnode_paths()
        try:
            tdSql.close()
        except Exception:
            pass
        self._stop_all_taosd()
        # the released old package has no asan: start it without the libasan preload (os.system inherits os.environ)
        preload = os.environ.pop('LD_PRELOAD', None)
        try:
            installed = tdCb.installTaosdForRollingUpgrade(paths, self.BASE_VERSION)
        finally:
            if preload is not None:
                os.environ['LD_PRELOAD'] = preload
        if not installed:
            pytest.skip(f'base version {self.BASE_VERSION} is not available')
        old = (tdCb.old_bin_dir, tdCb.old_lib_dir)

        # ---- old version: cluster, data, leaked compact details ----
        for i in (2, 3):
            out = self._cli(old, f"CREATE DNODE '{self.host}:{self.PORTS[i]}'")
            assert 'Create OK' in out, f'create dnode {i} failed: {out}'
        self._cli_wait_dnodes(old, 3)
        for i in (2, 3):
            out = self._cli(old, f'CREATE MNODE ON DNODE {i}')
            assert 'Create OK' in out, f'create mnode on dnode {i} failed: {out}'
        time.sleep(3)

        self._cli(old, f'create database {self.DB} replica 3 vgroups 4 duration 1d keep 3650d')
        time.sleep(10)
        self._cli(old, f'create stable {self.DB}.{self.STB} (ts timestamp, v double) tags (tid int)')
        base_ts = (int(time.time()) // 86400 - 2) * 86_400_000 + 43_200_000
        values = f'({base_ts}, 1) ({base_ts + 60_000}, 2) ({base_ts + 120_000}, 3)'
        for i in range(10):
            self._cli(old, f'create table {self.DB}.t{i} using {self.DB}.{self.STB} tags({i})')
            self._cli(old, f'insert into {self.DB}.t{i} values {values}')
        self._cli(old, f'flush database {self.DB}')
        leaked = self._leak_on_old_version(old, values)
        tdLog.info(f'====== {leaked} leaked compact detail rows on {self.BASE_VERSION}')

        # ---- cold upgrade: the leaked rows must be dropped once the mnode finished restoring ----
        self._stop_all_taosd()
        for p in paths:
            self._start_new(p)
        self._connect(list(self.PORTS.values()))
        self._wait_dnodes_ready(3)
        self._leader()
        try:
            first_rows = self._details_rows()
        except Exception as e:
            first_rows = f'unknown ({e})'
        tdLog.info(f'====== [new version] ins_compact_details rows right after the upgrade = {first_rows}, '
                   f'before the upgrade (old version) = {leaked}')
        self._wait_details_zero('after-upgrade')
        tdLog.info(f'====== [new version] leaked rows {leaked} -> {self._details_rows()} after the upgrade')
        self._stay_zero('after-upgrade')

        # ---- steady state on the new version ----
        tdSql.execute("alter all dnodes 'queryTrimIntervalSec 1'")
        for i in range(2):
            self._run_trim_and_check(f'steady-trim-{i}')
        self._run_compact_and_check('steady-compact')

        # ---- leader switch, twice: at least two different nodes serve as leader after the upgrade ----
        first = self._switch_leader_and_check(paths, 'switch-1', during_trim=True)
        second = self._switch_leader_and_check(paths, 'switch-2', during_trim=False)
        tdLog.info(f'====== leaders after the upgrade: dnode {first}, then dnode {second}, '
                   f'ins_compact_details rows now = {self._details_rows()} (must be 0)')
        self._run_compact_and_check('after-switch-compact')

        # ---- restart everything: sdb is reloaded from disk ----
        self._stop_all_taosd()
        for p in paths:
            self._start_new(p)
        self._connect(list(self.PORTS.values()))
        self._wait_dnodes_ready(3)
        self._leader()
        self._stay_zero('after-full-restart')
        self._run_trim_and_check('after-full-restart-trim')
        self._run_compact_and_check('after-full-restart-compact')
        tdLog.info('====== leaked compact details are cleaned after the upgrade and stay clean')

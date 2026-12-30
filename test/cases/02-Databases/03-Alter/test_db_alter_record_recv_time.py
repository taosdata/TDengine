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

import os
import shutil
import subprocess
import tempfile
import time

import requests
import taos

from new_test_framework.utils import clusterComCheck, etool, sc, tdLog, tdSql


class TestDbAlterRecordRecvTime:
    """RECORD_RECV_TIME: hidden receive-time column, table options and the _recv_time pseudo column."""

    def setup_class(cls):
        tdLog.debug(f"start to execute {__file__}")

    def _create_db(self, name, opt=''):
        tdSql.execute(f'drop database if exists {name}')
        tdSql.execute(f'create database {name} vgroups 1 {opt}')

    def test_stable_enabled(self):
        """Stable-level RECORD_RECV_TIME 1: _recv_time readable, hidden column never exposed

        1. Create a stable with record_recv_time 1 and insert a row
        2. _recv_time is readable on the stable and its child tables, and usable in where/order by
        3. The hidden column never shows up in SELECT * / DESCRIBE / ins_columns

        Catalog:
            - Database:Alter

        Since: v3.5.0.0

        Labels: common,ci

        Jira: None

        History:
            - 2026-11-28 kailixu Created for RECORD_RECV_TIME hidden receive-time column feature

        """
        self._create_db('rrt_s')
        tdSql.execute('create stable rrt_s.s1 (ts timestamp, v int) tags (t int) record_recv_time 1')
        tdSql.execute('create table rrt_s.c1 using rrt_s.s1 tags(1)')
        tdSql.execute('insert into rrt_s.c1 values(now, 1)')
        tdSql.query('select ts, v, _recv_time from rrt_s.s1')
        tdSql.checkRows(1)
        assert tdSql.getData(0, 2) is not None
        # the hidden column never shows up in SELECT * / DESCRIBE / ins_columns
        tdSql.query('select * from rrt_s.s1')
        tdSql.checkCols(3)
        tdSql.query('describe rrt_s.s1')
        tdSql.checkRows(3)
        tdSql.query("select col_name from information_schema.ins_columns where db_name='rrt_s' and table_name='s1'")
        tdSql.checkRows(2)
        # child table and where/order by usage
        tdSql.query('select _recv_time from rrt_s.c1 where _recv_time > 0 order by _recv_time')
        tdSql.checkRows(1)

    def test_default_off_and_errors(self):
        """RECORD_RECV_TIME off by default: _recv_time errors, invalid values and targets rejected

        1. Without the option, selecting _recv_time fails on stables and normal tables
        2. Invalid values (-1, 2) and unsupported targets (child table, database level option) are rejected
        3. The pseudo column name is a keyword: it cannot name a new column (backquoted form works)
        4. Setting 0 is idempotent

        Catalog:
            - Database:Alter

        Since: v3.5.0.0

        Labels: common,ci

        Jira: None

        History:
            - 2026-11-28 kailixu Created for RECORD_RECV_TIME hidden receive-time column feature

        """
        self._create_db('rrt_e')
        tdSql.execute('create stable rrt_e.s2 (ts timestamp, v int) tags (t int)')
        tdSql.execute('create table rrt_e.n2 (ts timestamp, v int)')
        tdSql.error('select _recv_time from rrt_e.s2')
        tdSql.error('select _recv_time from rrt_e.n2')
        tdSql.execute('create table rrt_e.c2 using rrt_e.s2 tags(1)')
        # invalid values and unsupported targets
        tdSql.error('alter stable rrt_e.s2 record_recv_time 2')
        tdSql.error('alter stable rrt_e.s2 record_recv_time -1')
        tdSql.error('alter stable rrt_e.s2 record_recv_time -2')
        tdSql.error('alter table rrt_e.c2 record_recv_time 1')
        tdSql.error('create database rrt_bad record_recv_time 2')
        # there is no database level option
        tdSql.error('create database rrt_bad record_recv_time 1')
        tdSql.error('alter database rrt_e record_recv_time 1')
        # the pseudo column name is a keyword: it cannot name a new column
        tdSql.error('create table rrt_e.n3 (ts timestamp, _recv_time int)')
        tdSql.execute('create table rrt_e.n4 (ts timestamp, `_recv_time` int)')
        # idempotent set
        tdSql.execute('alter stable rrt_e.s2 record_recv_time 0')
        tdSql.execute('alter stable rrt_e.s2 record_recv_time 0')

    def test_normal_table(self):
        """Table-level RECORD_RECV_TIME on a normal table

        1. Enable at CREATE TABLE: _recv_time readable, hidden column absent from SELECT *
        2. Enable on an existing table: rows written before the alter are NULL

        Catalog:
            - Database:Alter

        Since: v3.5.0.0

        Labels: common,ci

        Jira: None

        History:
            - 2026-11-28 kailixu Created for RECORD_RECV_TIME hidden receive-time column feature

        """
        self._create_db('rrt_n')
        tdSql.execute('create table rrt_n.n1 (ts timestamp, v int) record_recv_time 1')
        tdSql.execute('insert into rrt_n.n1 values(now, 1)')
        tdSql.query('select ts, _recv_time from rrt_n.n1')
        tdSql.checkRows(1)
        assert tdSql.getData(0, 1) is not None
        tdSql.query('select * from rrt_n.n1')
        tdSql.checkCols(2)
        # enable on an existing table: rows written before are NULL
        tdSql.execute('create table rrt_n.n2 (ts timestamp, v int)')
        tdSql.execute('insert into rrt_n.n2 values(now - 1s, 1)')
        tdSql.execute('alter table rrt_n.n2 record_recv_time 1')
        tdSql.execute('insert into rrt_n.n2 values(now, 2)')
        tdSql.query('select v, _recv_time from rrt_n.n2 order by ts')
        tdSql.checkRows(2)
        tdSql.checkData(0, 1, None)
        assert tdSql.getData(1, 1) is not None

    def test_hidden_column_not_in_ins_columns(self):
        """The hidden column is invisible in information_schema.ins_columns and DESCRIBE for every table type

        1. Stable, child table and normal table with record_recv_time 1 list only the user columns
        2. The hidden column stays invisible after ADD / RENAME / DROP COLUMN on the normal table
        3. Only SHOW CREATE shows RECORD_RECV_TIME 1

        Catalog:
            - Database:Alter

        Since: v3.5.0.0

        Labels: common,ci

        Jira: None

        History:
            - 2026-12-01 kailixu Added to cover the hidden column never listed in ins_columns

        """
        self._create_db('rrt_ic')
        tdSql.execute('create stable rrt_ic.s1 (ts timestamp, v int) tags (t int) record_recv_time 1')
        tdSql.execute('create table rrt_ic.c1 using rrt_ic.s1 tags(1)')
        tdSql.execute('create table rrt_ic.n1 (ts timestamp, v int) record_recv_time 1')
        tdSql.execute('insert into rrt_ic.c1 values(now, 1)')
        tdSql.execute('insert into rrt_ic.n1 values(now, 1)')

        def cols(tb):
            tdSql.query(
                "select col_name from information_schema.ins_columns "
                f"where db_name='rrt_ic' and table_name='{tb}'"
            )
            return [str(tdSql.getData(i, 0)) for i in range(tdSql.queryRows)]

        def check_no_hidden(tb, expect):
            got = cols(tb)
            assert got == expect, (tb, got)
            assert not any('__taos_recv_time' in c for c in got), (tb, got)

        check_no_hidden('s1', ['ts', 'v'])
        check_no_hidden('c1', ['ts', 'v'])
        check_no_hidden('n1', ['ts', 'v'])
        # ins_tables / ins_stables report the user column count only
        tdSql.query("select table_name, columns from information_schema.ins_tables where db_name='rrt_ic' order by table_name")
        tdSql.checkData(0, 1, 2)
        tdSql.checkData(1, 1, 2)
        tdSql.query("select columns from information_schema.ins_stables where db_name='rrt_ic' and stable_name='s1'")
        tdSql.checkData(0, 0, 2)
        tdSql.query('describe rrt_ic.n1')
        tdSql.checkRows(2)

        # column changes on the normal table keep the hidden column invisible
        tdSql.execute('alter table rrt_ic.n1 add column w double')
        check_no_hidden('n1', ['ts', 'v', 'w'])
        tdSql.execute('alter table rrt_ic.n1 add column s varchar(8)')
        check_no_hidden('n1', ['ts', 'v', 'w', 's'])
        tdSql.execute('alter table rrt_ic.n1 rename column w w2')
        check_no_hidden('n1', ['ts', 'v', 'w2', 's'])
        tdSql.execute('alter table rrt_ic.n1 modify column s varchar(16)')
        check_no_hidden('n1', ['ts', 'v', 'w2', 's'])
        # the hidden column stays last after ADD COLUMN: its internal name is never a user column
        tdSql.error('alter table rrt_ic.n1 drop column `__taos_recv_time_col`')
        tdSql.query('select ts, v, _recv_time from rrt_ic.n1')
        tdSql.checkRows(1)
        assert tdSql.getData(0, 2) is not None
        tdSql.execute('alter table rrt_ic.n1 drop column s')
        tdSql.execute('alter table rrt_ic.n1 drop column w2')
        check_no_hidden('n1', ['ts', 'v'])
        tdSql.query("select columns from information_schema.ins_tables where db_name='rrt_ic' and table_name='n1'")
        tdSql.checkData(0, 0, 2)
        tdSql.query('select ts, v, _recv_time from rrt_ic.n1')
        tdSql.checkRows(1)
        assert tdSql.getData(0, 2) is not None

        # only SHOW CREATE exposes the option
        for stmt, tb in (('show create stable', 's1'), ('show create table', 'n1')):
            tdSql.query(f'{stmt} rrt_ic.{tb}')
            ddl = str(tdSql.getData(0, 1))
            assert 'RECORD_RECV_TIME 1' in ddl, ddl
            assert '__taos_recv_time' not in ddl, ddl

    def test_show_create_stable_table_level(self):
        """SHOW CREATE STABLE round-trips stable-level record_recv_time 0/1

        1. The default 0, then 1 and 0 are each shown explicitly and replayable
        2. The hidden column never appears in the replayable statement

        Catalog:
            - Database:Alter

        Since: v3.5.0.0

        Labels: common,ci

        Jira: None

        History:
            - 2026-11-28 kailixu Created for RECORD_RECV_TIME hidden receive-time column feature

        """
        self._create_db('rrt_c')
        tdSql.execute('create stable rrt_c.s1 (ts timestamp, v int) tags (t int)')
        # the default (off) is shown explicitly, and the output still replays
        tdSql.query('show create stable rrt_c.s1')
        assert 'RECORD_RECV_TIME 0' in str(tdSql.getData(0, 1))
        tdSql.execute('alter stable rrt_c.s1 record_recv_time 1')
        tdSql.query('show create stable rrt_c.s1')
        assert 'RECORD_RECV_TIME 1' in str(tdSql.getData(0, 1))
        tdSql.execute('alter stable rrt_c.s1 record_recv_time 0')
        tdSql.query('show create stable rrt_c.s1')
        assert 'RECORD_RECV_TIME 0' in str(tdSql.getData(0, 1))
        # the hidden column never appears in the replayable statement
        tdSql.execute('alter stable rrt_c.s1 record_recv_time 1')
        tdSql.query('show create stable rrt_c.s1')
        assert '_recv_time' not in str(tdSql.getData(0, 1)).lower().replace('record_recv_time', '')

    def test_topic_schema_hides_column(self):
        """Topic schema built from a stable hides the hidden receive-time column

        1. Create a topic over an enabled stable
        2. The topic schema in information_schema.ins_topics does not expose the recv column

        Catalog:
            - Database:Alter

        Since: v3.5.0.0

        Labels: common,ci

        Jira: None

        History:
            - 2026-11-28 kailixu Created for RECORD_RECV_TIME hidden receive-time column feature

        """
        self._create_db('rrt_t')
        tdSql.execute('create stable rrt_t.s1 (ts timestamp, v int) tags (t int) record_recv_time 1')
        tdSql.execute('create table rrt_t.c1 using rrt_t.s1 tags(1)')
        tdSql.execute('create topic rrt_tp1 as stable rrt_t.s1')
        tdSql.query("select * from information_schema.ins_topics where topic_name='rrt_tp1'")
        tdSql.checkRows(1)
        assert 'recv' not in str(tdSql.getData(0, 4)).lower()
        tdSql.execute('drop topic rrt_tp1')

    def test_schemaless_existing_and_auto_created(self):
        """Schemaless: an existing enabled stable keeps the hidden column, an auto-created stable is off

        1. Schemaless insert into a pre-created stable with record_recv_time 1: _recv_time is readable
        2. An auto-created stable has no _recv_time until ALTER STABLE ... record_recv_time 1

        Catalog:
            - Database:Alter

        Since: v3.5.0.0

        Labels: common,ci

        Jira: None

        History:
            - 2026-11-30 kailixu Rewritten: there is no database level option, so schemaless needs the stable enabled first

        """
        import taos
        self._create_db('rrt_sml')
        tdSql.execute('create stable rrt_sml.sml_on (_ts timestamp, v bigint) tags (t1 nchar(16)) record_recv_time 1')
        conn = taos.connect(host='localhost', port=6030, database='rrt_sml')
        conn.schemaless_insert(['sml_on,t1=a v=1i 1700000000000'], taos.SmlProtocol.LINE_PROTOCOL, taos.SmlPrecision.MILLI_SECONDS)
        conn.schemaless_insert(['sml_off,t1=a v=1i 1700000000000'], taos.SmlProtocol.LINE_PROTOCOL, taos.SmlPrecision.MILLI_SECONDS)
        conn.close()
        tdSql.query('select _ts, v, _recv_time from rrt_sml.sml_on')
        tdSql.checkRows(1)
        assert tdSql.getData(0, 2) is not None
        tdSql.query('select * from rrt_sml.sml_on')
        tdSql.checkCols(3)
        # an auto-created stable is off by default; enabling it later leaves the old row NULL
        tdSql.error('select _recv_time from rrt_sml.sml_off')
        tdSql.execute('alter stable rrt_sml.sml_off record_recv_time 1')
        tdSql.query('select _ts, v, _recv_time from rrt_sml.sml_off')
        tdSql.checkRows(1)
        tdSql.checkData(0, 2, None)

    def test_show_create_normal_table(self):
        """SHOW CREATE TABLE shows the option for an enabled normal table, never the hidden column

        1. The option is shown for an enabled normal table and the hidden column never appears
        2. A normal table without the option shows no RECORD_RECV_TIME

        Catalog:
            - Database:Alter

        Since: v3.5.0.0

        Labels: common,ci

        Jira: None

        History:
            - 2026-11-28 kailixu Created for RECORD_RECV_TIME hidden receive-time column feature

        """
        self._create_db('rrt_nt')
        tdSql.execute('create table rrt_nt.n1 (ts timestamp, v int) record_recv_time 1')
        tdSql.execute('create table rrt_nt.n2 (ts timestamp, v int)')
        # the option is shown for an enabled normal table, the hidden column never is
        tdSql.query('show create table rrt_nt.n1')
        text = str(tdSql.getData(0, 1))
        assert 'RECORD_RECV_TIME 1' in text
        assert '_recv_time' not in text.lower().replace('record_recv_time', '')
        tdSql.query('show create table rrt_nt.n2')
        assert 'RECORD_RECV_TIME' not in str(tdSql.getData(0, 1))

    def test_virtual_table_unsupported(self):
        """RECORD_RECV_TIME is not supported on virtual tables

        1. CREATE with record_recv_time 1 and ALTER with 0/1 of a virtual super table are rejected, not specifying it is accepted
        2. A virtual super table and a virtual normal table never get the hidden column
        3. _recv_time cannot be selected from them

        Catalog:
            - Database:Alter

        Since: v3.5.0.0

        Labels: common,ci

        Jira: None

        History:
            - 2026-11-29 kailixu Added virtual table coverage for RECORD_RECV_TIME

        """
        self._create_db('rrt_v')
        tdSql.execute('create table rrt_v.src (ts timestamp, v int)')
        tdSql.error('create stable rrt_v.vs0 (ts timestamp, v int) tags (t int) virtual 1 record_recv_time 1')
        tdSql.execute('create stable rrt_v.vs1 (ts timestamp, v int) tags (t int) virtual 1')
        tdSql.error('alter stable rrt_v.vs1 record_recv_time 1')
        tdSql.error('alter stable rrt_v.vs1 record_recv_time 0')
        tdSql.execute('create vtable rrt_v.vn1 (ts timestamp, v int from rrt_v.src.v)')
        tdSql.error('alter table rrt_v.vn1 record_recv_time 1')
        for t in ('vs1', 'vn1'):
            tdSql.error(f'select _recv_time from rrt_v.{t}')
            tdSql.query(f'describe rrt_v.{t}')
            tdSql.checkRows(3 if t != 'vn1' else 2)

    def test_add_column_keeps_hidden_column_last(self):
        """Adding columns (ALTER and schemaless) to an enabled stable keeps _recv_time readable

        1. ALTER STABLE ADD COLUMN on a stable with record_recv_time 1: the new column is visible, _recv_time still works
        2. Rows written before the ADD COLUMN keep their _recv_time and read NULL for the new column
        3. Schemaless auto add column and widen on the enabled stable keep _recv_time readable
        4. DROP COLUMN keeps the hidden column as well

        Catalog:
            - Database:Alter

        Since: v3.5.0.0

        Labels: common,ci

        Jira: None

        History:
            - 2026-11-30 kailixu Added to cover the hidden column staying last after column changes

        """
        import taos
        self._create_db('rrt_ac')
        tdSql.execute('create stable rrt_ac.s1 (ts timestamp, v int) tags (t int) record_recv_time 1')
        tdSql.execute('create table rrt_ac.c1 using rrt_ac.s1 tags(1)')
        tdSql.execute('insert into rrt_ac.c1 values(now - 1s, 1)')
        tdSql.execute('alter stable rrt_ac.s1 add column w double')
        tdSql.execute('insert into rrt_ac.c1 values(now, 2, 2.5)')
        tdSql.query('select v, w, _recv_time from rrt_ac.s1 order by ts')
        tdSql.checkRows(2)
        tdSql.checkData(0, 1, None)
        assert tdSql.getData(0, 2) is not None
        assert tdSql.getData(1, 2) is not None
        tdSql.query('describe rrt_ac.s1')
        tdSql.checkRows(4)
        tdSql.query('select * from rrt_ac.s1')
        tdSql.checkCols(4)
        # schemaless adds a column and widens a tag on the same enabled stable
        conn = taos.connect(host='localhost', port=6030, database='rrt_ac')
        tdSql.execute('create stable rrt_ac.sml_m (_ts timestamp, v bigint) tags (t1 nchar(8)) record_recv_time 1')
        conn.schemaless_insert(['sml_m,t1=a v=1i 1700000000000'], taos.SmlProtocol.LINE_PROTOCOL, taos.SmlPrecision.MILLI_SECONDS)
        conn.schemaless_insert(['sml_m,t1=a v=2i,extra=3i 1700000001000'], taos.SmlProtocol.LINE_PROTOCOL, taos.SmlPrecision.MILLI_SECONDS)
        conn.schemaless_insert(['sml_m,t1=abcdefghijkl v=3i,extra=4i 1700000002000'], taos.SmlProtocol.LINE_PROTOCOL, taos.SmlPrecision.MILLI_SECONDS)
        conn.close()
        tdSql.query('select _ts, v, extra, _recv_time from rrt_ac.sml_m order by _ts')
        tdSql.checkRows(3)
        for i in range(3):
            assert tdSql.getData(i, 3) is not None, i
        # user columns _ts, v, extra plus the tag t1; the hidden column is not part of SELECT *
        tdSql.query('select * from rrt_ac.sml_m')
        tdSql.checkCols(4)
        tdSql.query("select col_name from information_schema.ins_columns where db_name='rrt_ac' and table_name='sml_m'")
        got = [str(tdSql.getData(i, 0)) for i in range(tdSql.queryRows)]
        assert got == ['_ts', 'v', 'extra'], got
        # drop a user column: the hidden column survives
        tdSql.execute('alter stable rrt_ac.s1 drop column w')
        tdSql.query('select v, _recv_time from rrt_ac.s1 order by ts')
        tdSql.checkRows(2)
        assert tdSql.getData(1, 1) is not None

    def test_row_length_counts_hidden_column(self):
        """The hidden column takes 8 bytes of the row length limit of a table that has it

        1. User columns summing to exactly the limit (65531) can be created without the option
        2. The same columns with record_recv_time 1 exceed the limit by 8 bytes and are rejected, stable and normal table
        3. ALTER ... record_recv_time 1 on a table that is already at the limit is rejected
        4. ADD COLUMN and widening on an enabled table count the hidden column

        Catalog:
            - Database:Alter

        Since: v3.5.0.0

        Labels: common,ci

        Jira: None

        History:
            - 2026-11-30 kailixu Added to cover the row length limit with the hidden column

        """
        self._create_db('rrt_len')
        # ts (8) + 4 * varchar(16000) (16002 each) + varchar(1513) (1515) = 65531, exactly the row length limit
        cols = 'ts timestamp, ' + ', '.join(f'c{i} varchar(16000)' for i in range(4)) + ', c4 varchar(1513)'
        tdSql.execute(f'create stable rrt_len.s_full ({cols}) tags (t int)')
        tdSql.execute(f'create table rrt_len.n_full ({cols})')
        tdSql.error(f'create stable rrt_len.s_over ({cols}) tags (t int) record_recv_time 1')
        tdSql.error(f'create table rrt_len.n_over ({cols}) record_recv_time 1')
        # enabling on a table that is already at the limit needs 8 more bytes
        tdSql.error('alter stable rrt_len.s_full record_recv_time 1')
        tdSql.error('alter table rrt_len.n_full record_recv_time 1')
        # one column shorter leaves room: enabling works, then the table is at the limit again
        cols2 = 'ts timestamp, ' + ', '.join(f'c{i} varchar(16000)' for i in range(4)) + ', c4 varchar(1505)'
        tdSql.execute(f'create stable rrt_len.s_ok ({cols2}) tags (t int) record_recv_time 1')
        tdSql.execute(f'create table rrt_len.n_ok ({cols2}) record_recv_time 1')
        # c4 is 1507 bytes, ts 8, hidden 8: total 65531. Any further column or widening must fail.
        tdSql.error('alter stable rrt_len.s_ok add column x tinyint')
        tdSql.error('alter table rrt_len.n_ok add column x tinyint')
        tdSql.error('alter stable rrt_len.s_ok modify column c4 varchar(1506)')
        tdSql.error('alter table rrt_len.n_ok modify column c4 varchar(1506)')

    def test_hidden_column_name_never_conflicts(self):
        """The internal name of the hidden column never conflicts with user columns

        1. A user column named like the internal name can exist before and after enabling the option
        2. ADD COLUMN, RENAME COLUMN, MODIFY COLUMN and DROP COLUMN with that name act on the user column
        3. _recv_time stays readable

        Catalog:
            - Database:Alter

        Since: v3.5.0.0

        Labels: common,ci

        Jira: None

        History:
            - 2026-11-30 kailixu Added to cover name lookups skipping the hidden column

        """
        self._create_db('rrt_nm')
        tdSql.execute('create stable rrt_nm.s1 (ts timestamp, `__taos_recv_time_col` varchar(8)) tags (t int)')
        tdSql.execute('create table rrt_nm.n1 (ts timestamp, `__taos_recv_time_col` varchar(8))')
        tdSql.execute('alter stable rrt_nm.s1 record_recv_time 1')
        tdSql.execute('alter table rrt_nm.n1 record_recv_time 1')
        tdSql.execute('create table rrt_nm.c1 using rrt_nm.s1 tags(1)')
        tdSql.execute("insert into rrt_nm.c1 values(now, 'a')")
        tdSql.execute("insert into rrt_nm.n1 values(now, 'b')")
        tdSql.execute('alter stable rrt_nm.s1 modify column `__taos_recv_time_col` varchar(16)')
        tdSql.execute('alter table rrt_nm.n1 modify column `__taos_recv_time_col` varchar(16)')
        tdSql.execute('alter stable rrt_nm.s1 rename column `__taos_recv_time_col` u1')
        tdSql.execute('alter table rrt_nm.n1 rename column `__taos_recv_time_col` u1')
        tdSql.execute('alter stable rrt_nm.s1 add column `__taos_recv_time_col` int')
        tdSql.execute('alter table rrt_nm.n1 add column `__taos_recv_time_col` int')
        tdSql.execute('alter stable rrt_nm.s1 drop column `__taos_recv_time_col`')
        tdSql.execute('alter table rrt_nm.n1 drop column `__taos_recv_time_col`')
        for tb in ('rrt_nm.s1', 'rrt_nm.n1'):
            tdSql.query(f'select u1, _recv_time from {tb}')
            tdSql.checkRows(1)
            assert tdSql.getData(0, 1) is not None

    # ---------------------------------------------------------------- BLOB, overwrite and protocol write paths

    # a fixed timestamp keeps every check independent of how long the statements take
    BASE_TS = 1735660800000

    @staticmethod
    def _recv_ms(tb, where=''):
        """_recv_time of the first matching row as a raw value, so two receive times can be compared."""
        tdSql.query(f'select cast(_recv_time as bigint) from {tb} {where} limit 1')
        assert tdSql.queryRows == 1, f'{tb}: no row for {where}'
        return tdSql.getData(0, 0)

    @staticmethod
    def _check_blob_rows(tb, expected):
        """expected is a list of blob values in timestamp order; _recv_time must exist for every row."""
        tdSql.query(f'select b1, _recv_time from {tb} order by ts')
        tdSql.checkRows(len(expected))
        for i, b1 in enumerate(expected):
            tdSql.checkData(i, 0, None if b1 is None else b1.encode())
            assert tdSql.getData(i, 1) is not None, (tb, i)

    def test_blob_row_and_column_format(self):
        """RECORD_RECV_TIME on tables with a BLOB column: row format and column format writes

        1. A stable and a normal table with one blob column and record_recv_time 1
        2. Row format writes (INSERT INTO <table> VALUES) keep the blob and record _recv_time
        3. Column format writes (INSERT INTO <child> USING <stable> TAGS ... VALUES with several rows, including an
           empty and a NULL blob) keep the blob and record _recv_time
        4. The values survive FLUSH, and an overwrite of the same timestamp replaces the blob and the receive time

        Catalog:
            - Database:Alter

        Since: v3.5.0.0

        Labels: common,ci

        Jira: None

        History:
            - 2026-12-03 kailixu Added to cover blob columns on the hidden column fill path

        """
        self._create_db('rrt_blob')
        tdSql.execute('create stable rrt_blob.s1 (ts timestamp, b1 blob, v int) tags (t int) record_recv_time 1')
        tdSql.execute('create table rrt_blob.n1 (ts timestamp, b1 blob) record_recv_time 1')
        tdSql.execute('create table rrt_blob.c1 using rrt_blob.s1 tags(1)')
        # keep the blob below the 4KB sort page size: a bigger single blob row trips an unrelated pre-existing
        # out-of-bounds read in the block merge sort (tsort.c), which hides the case under test
        big = 'B' * 1024
        ts1, ts2, ts3 = self.BASE_TS + 1000, self.BASE_TS + 2000, self.BASE_TS + 3000
        # row format: the child table is already known to the client, so no USING clause is involved
        tdSql.execute(f"insert into rrt_blob.c1 values({self.BASE_TS}, '{big}', 1)")
        tdSql.execute(f"insert into rrt_blob.n1 values({self.BASE_TS}, '{big}')")
        # column format: INSERT INTO <child> USING <stable> TAGS (...) VALUES ..., several rows in one statement
        tdSql.execute(f"insert into rrt_blob.c2 using rrt_blob.s1 tags(2) values "
                      f"({ts1}, 'c2a', 2) ({ts2}, '', 3) ({ts3}, NULL, 4)")
        tdSql.execute(f"insert into rrt_blob.n1 values({ts1}, '')")

        stable_rows = [big, 'c2a', '', None]
        self._check_blob_rows('rrt_blob.s1', stable_rows)
        self._check_blob_rows('rrt_blob.n1', [big, ''])
        # the value column is still readable next to the blob
        tdSql.query('select v from rrt_blob.s1 order by ts')
        assert [tdSql.getData(i, 0) for i in range(4)] == [1, 2, 3, 4]

        # a blob table reads back the same values from the data files
        tdSql.flushDb('rrt_blob')
        self._check_blob_rows('rrt_blob.s1', stable_rows)
        self._check_blob_rows('rrt_blob.n1', [big, ''])

        # overwrite the first row: the blob and the receive time are replaced together
        first = self._recv_ms('rrt_blob.c1', f'where ts = {self.BASE_TS}')
        time.sleep(1.1)
        tdSql.execute(f"insert into rrt_blob.c1 values({self.BASE_TS}, 'a1_new', 9)")
        tdSql.query(f'select b1, v from rrt_blob.c1 where ts = {self.BASE_TS}')
        tdSql.checkData(0, 0, b'a1_new')
        tdSql.checkData(0, 1, 9)
        assert self._recv_ms('rrt_blob.c1', f'where ts = {self.BASE_TS}') > first

    def test_overwrite_updates_recv_time(self):
        """Overwriting a row replaces its _recv_time

        1. Insert a row and remember its _recv_time
        2. After a delay, insert the same timestamp again
        3. _recv_time is the later value, the data column is the new one, and FLUSH does not change it
        4. Both a child table and a normal table behave the same

        Catalog:
            - Database:Alter

        Since: v3.5.0.0

        Labels: common,ci

        Jira: None

        History:
            - 2026-12-03 kailixu Added to cover overwrite of the hidden receive time

        """
        self._create_db('rrt_ow')
        tdSql.execute('create stable rrt_ow.s1 (ts timestamp, v int) tags (t int) record_recv_time 1')
        tdSql.execute('create table rrt_ow.c1 using rrt_ow.s1 tags(1)')
        tdSql.execute('create table rrt_ow.n1 (ts timestamp, v int) record_recv_time 1')
        for tb in ('rrt_ow.c1', 'rrt_ow.n1'):
            tdSql.execute(f'insert into {tb} values({self.BASE_TS}, 1)')
            first = self._recv_ms(tb)
            time.sleep(1.1)
            tdSql.execute(f'insert into {tb} values({self.BASE_TS}, 2)')
            second = self._recv_ms(tb)
            assert second > first, (tb, first, second)
            tdSql.query(f'select v from {tb}')
            tdSql.checkRows(1)
            tdSql.checkData(0, 0, 2)
            tdSql.flushDb('rrt_ow')
            assert self._recv_ms(tb) == second, tb

    def test_stmt_and_stmt2_write(self):
        """STMT and STMT2 writes record _recv_time

        1. Insert through STMT2 (the python cursor binds parameters through statement2)
        2. Insert through STMT (statement 1) into a child table
        3. Both rows have their own _recv_time and the written value

        Catalog:
            - Database:Alter

        Since: v3.5.0.0

        Labels: common,ci

        Jira: None

        History:
            - 2026-12-03 kailixu Added to cover the prepared statement write paths

        """
        self._create_db('rrt_stmt')
        tdSql.execute('create stable rrt_stmt.s1 (ts timestamp, v int) tags (t int) record_recv_time 1')
        tdSql.execute('create table rrt_stmt.c1 using rrt_stmt.s1 tags(1)')
        tdSql.execute('create table rrt_stmt.n1 (ts timestamp, v int) record_recv_time 1')
        conn = tdSql.cursor._connection

        # STMT2: one table, one value per bound column
        stmt2 = conn.statement2('insert into rrt_stmt.n1 values(?, ?)')
        stmt2.bind_param(None, None, [[[self.BASE_TS], [10]]])
        assert stmt2.execute() == 1
        stmt2.close()

        # STMT: statement 1 with an explicit bind parameter list
        stmt = conn.statement('insert into rrt_stmt.c1 values(?, ?)')
        params = taos.new_bind_params(2)
        params[0].timestamp(self.BASE_TS)
        params[1].int(20)
        stmt.bind_param(params)
        stmt.execute()
        stmt.close()

        tdSql.query('select v, _recv_time from rrt_stmt.n1')
        tdSql.checkRows(1)
        tdSql.checkData(0, 0, 10)
        assert tdSql.getData(0, 1) is not None
        tdSql.query('select v, _recv_time from rrt_stmt.c1')
        tdSql.checkRows(1)
        tdSql.checkData(0, 0, 20)
        assert tdSql.getData(0, 1) is not None

    def test_rest_write(self):
        """REST writes record _recv_time

        1. Insert through the REST interface of taosAdapter
        2. The row is stored with the written value and a _recv_time

        Catalog:
            - Database:Alter

        Since: v3.5.0.0

        Labels: common,ci

        Jira: None

        History:
            - 2026-12-03 kailixu Added to cover the REST write path

        """
        self._create_db('rrt_rest')
        tdSql.execute('create table rrt_rest.n1 (ts timestamp, v int) record_recv_time 1')
        host = getattr(tdSql.cursor._connection, '_host', None) or 'localhost'
        port = os.getenv('TAOS_ADAPTER_TEST_PORT', '6041')
        url = f'http://{host}:{port}/rest/sql'
        sql = f'insert into rrt_rest.n1 values({self.BASE_TS}, 7)'
        rsp = requests.post(url, data=sql.encode('utf-8'), auth=('root', 'taosdata'), timeout=30)
        rsp.raise_for_status()
        payload = rsp.json()
        assert payload.get('code', 0) == 0, payload

        tdSql.query('select v, _recv_time from rrt_rest.n1')
        tdSql.checkRows(1)
        tdSql.checkData(0, 0, 7)
        assert tdSql.getData(0, 1) is not None

    def test_drop_last_user_column(self):
        """The hidden column does not let DROP COLUMN remove the last user column

        1. A stable and a normal table with ts + one user column cannot drop that column
        2. With two user columns the first drop succeeds and the second one is rejected
        3. The hidden column stays last and _recv_time remains readable

        Catalog:
            - Database:Alter

        Since: v3.5.0.0

        Labels: common,ci

        Jira: None

        History:
            - 2026-12-03 kailixu Added to cover the drop column minimum with the hidden column

        """
        self._create_db('rrt_drop')

        # stable: the mnode counts the hidden column, so this used to drop the last user column
        tdSql.execute('create stable rrt_drop.s1 (ts timestamp, v int) tags (t int) record_recv_time 1')
        tdSql.execute('create table rrt_drop.c1 using rrt_drop.s1 tags(1)')
        tdSql.error('alter stable rrt_drop.s1 drop column v')

        tdSql.execute('create stable rrt_drop.s2 (ts timestamp, v int, w int) tags (t int) record_recv_time 1')
        tdSql.execute('create table rrt_drop.c2 using rrt_drop.s2 tags(1)')
        tdSql.execute(f'insert into rrt_drop.c2 values({self.BASE_TS}, 1, 2)')
        tdSql.execute('alter stable rrt_drop.s2 drop column w')
        tdSql.error('alter stable rrt_drop.s2 drop column v')
        tdSql.query('select v, _recv_time from rrt_drop.s2')
        tdSql.checkRows(1)
        tdSql.checkData(0, 0, 1)
        assert tdSql.getData(0, 1) is not None

        # normal table: the client side schema does not contain the hidden column, the parser guard applies
        tdSql.execute('create table rrt_drop.n1 (ts timestamp, v int) record_recv_time 1')
        tdSql.error('alter table rrt_drop.n1 drop column v')
        tdSql.execute('create table rrt_drop.n2 (ts timestamp, v int, w int) record_recv_time 1')
        tdSql.execute('alter table rrt_drop.n2 drop column w')
        tdSql.error('alter table rrt_drop.n2 drop column v')
        tdSql.execute(f'insert into rrt_drop.n2 values({self.BASE_TS}, 5)')
        tdSql.query('select v, _recv_time from rrt_drop.n2')
        tdSql.checkRows(1)
        tdSql.checkData(0, 0, 5)
        assert tdSql.getData(0, 1) is not None

    def test_taosdump_keeps_option(self):
        """taosdump export and import keep the RECORD_RECV_TIME option

        1. Export a database that has an enabled stable and an enabled normal table
        2. Drop it and import the dump into the same name
        3. SHOW CREATE of both tables still carries RECORD_RECV_TIME 1, the rows are there and their _recv_time is
           readable, and a new write still records it

        Catalog:
            - Database:Alter

        Since: v3.5.0.0

        Labels: common,ci

        Jira: None

        History:
            - 2026-12-03 kailixu Added to cover taosdump round trip of the table option

        """
        self._create_db('rrt_dump')
        tdSql.execute('create stable rrt_dump.s1 (ts timestamp, v int) tags (t int) record_recv_time 1')
        tdSql.execute('create table rrt_dump.c1 using rrt_dump.s1 tags(1)')
        tdSql.execute('create table rrt_dump.n1 (ts timestamp, v int) record_recv_time 1')
        tdSql.execute(f'insert into rrt_dump.c1 values({self.BASE_TS}, 1)')
        tdSql.execute(f'insert into rrt_dump.n1 values({self.BASE_TS}, 2)')

        tmpdir = tempfile.mkdtemp(prefix='rrt_dump_')
        outdir = os.path.join(tmpdir, 'out')
        dump = etool.taosDumpFile()
        try:
            assert subprocess.run([dump, '-D', 'rrt_dump', '-o', outdir]).returncode == 0
            tdSql.execute('drop database rrt_dump')
            assert subprocess.run([dump, '-i', outdir]).returncode == 0

            tdSql.query('show create stable rrt_dump.s1')
            assert 'RECORD_RECV_TIME 1' in str(tdSql.getData(0, 1))
            tdSql.query('show create table rrt_dump.n1')
            assert 'RECORD_RECV_TIME 1' in str(tdSql.getData(0, 1))

            for tb, value in (('rrt_dump.s1', 1), ('rrt_dump.n1', 2)):
                tdSql.query(f'select v, _recv_time from {tb}')
                tdSql.checkRows(1)
                tdSql.checkData(0, 0, value)
                assert tdSql.getData(0, 1) is not None

            tdSql.execute(f'insert into rrt_dump.n1 values({self.BASE_TS + 1000}, 3)')
            tdSql.query(f'select v, _recv_time from rrt_dump.n1 where ts = {self.BASE_TS + 1000}')
            tdSql.checkRows(1)
            assert tdSql.getData(0, 1) is not None
        finally:
            tdSql.execute('drop database if exists rrt_dump')
            shutil.rmtree(tmpdir, ignore_errors=True)

    # ---------------------------------------------------------------- replica cases, need a 3 dnode cluster (-N 3)

    def test_replica3_consistent(self):
        """RECORD_RECV_TIME on a 3-replica database: receive time fixed in the leader preprocess stage

        1. Create a 3-replica database with record_recv_time 1 and write rows
        2. _recv_time must exist for every row and be identical after FLUSH DATABASE (replicated through the WAL)

        Catalog:
            - Database:Alter

        Since: v3.5.0.0

        Labels: common,ci

        Jira: None

        History:
            - 2026-11-28 kailixu Created for RECORD_RECV_TIME on a 3-replica database
            - 2026-12-04 kailixu Merged into this file, run with -N 3 -B

        """
        clusterComCheck.checkDnodes(3)
        tdSql.execute('drop database if exists rrt_r3')
        tdSql.execute('create database rrt_r3 vgroups 1 replica 3')
        clusterComCheck.checkDbReady('rrt_r3') if hasattr(clusterComCheck, 'checkDbReady') else None
        tdSql.execute('create stable rrt_r3.s1 (ts timestamp, v int) tags (t int) record_recv_time 1')
        tdSql.execute('create table rrt_r3.c1 using rrt_r3.s1 tags(1)')
        tdSql.execute('create table rrt_r3.n1 (ts timestamp, v int) record_recv_time 1')
        for i in range(10):
            tdSql.execute(f'insert into rrt_r3.c1 values(now + {i}s, {i})')
            tdSql.execute(f'insert into rrt_r3.n1 values(now + {i}s, {i})')

        for tb in ('rrt_r3.s1', 'rrt_r3.n1'):
            tdSql.query(f'select ts, _recv_time from {tb} order by ts')
            tdSql.checkRows(10)
            before = [str(tdSql.getData(i, 1)) for i in range(10)]
            assert all(x != 'None' for x in before), before
            tdSql.execute('flush database rrt_r3')
            tdSql.query(f'select ts, _recv_time from {tb} order by ts')
            tdSql.checkRows(10)
            after = [str(tdSql.getData(i, 1)) for i in range(10)]
            assert before == after, (before, after)

    # ---------------------------------------------------------------- helpers for the 1 -> 3 case
    # `show <db>.vgroups` lists every replica as a (dnode id, status, role time) triple starting at column 3
    REPLICA_COLS = ((3, 4), (6, 7), (9, 10))

    def _vgroup_layout(self, db):
        """{vgroup id: [(dnode id, status), ...]} of the present replicas, plus {vgroup id: number of tables}."""
        tdSql.query(f'show {db}.vgroups')
        layout, tables = {}, {}
        for row in tdSql.queryResult:
            layout[row[0]] = [(row[d], row[s]) for d, s in self.REPLICA_COLS
                              if len(row) > s and row[s] not in (None, '')]
            tables[row[0]] = row[2]
        return layout, tables

    def _wait_replicas_healthy(self, db, replicas, timeout=300):
        """Wait until every vgroup has `replicas` replicas with exactly one leader and the rest followers."""
        layout = {}
        for _ in range(timeout):
            layout, _ = self._vgroup_layout(db)
            if layout and all(
                    len(reps) == replicas
                    and sum(1 for _, st in reps if st == 'leader') == 1
                    and sum(1 for _, st in reps if st == 'follower') == replicas - 1
                    for reps in layout.values()):
                return layout
            time.sleep(1)
        assert False, f'{db} replicas are not healthy after {timeout}s: {layout}'

    def _query_retry(self, sql, timeout=180):
        """Run a query that may fail while a new leader is being elected; return the rows as lists of str."""
        for _ in range(timeout):
            if tdSql.query(sql, exit=False) is not False:
                return [tuple(str(c) for c in row) for row in tdSql.queryResult]
            time.sleep(1)
        assert False, f'query kept failing for {timeout}s: {sql}'

    def _read_recv_times(self, db, n_normal):
        """_recv_time of every row of the super table and of every normal table, keyed by table."""
        res = {'s1': self._query_retry(f'select tbname, ts, _recv_time from {db}.s1 order by tbname, ts')}
        for i in range(n_normal):
            res[f'n{i}'] = self._query_retry(f'select ts, _recv_time from {db}.n{i} order by ts')
        return res

    @staticmethod
    def _assert_rows_kept(current, before):
        """Every row read before the replicas were added is still there with the same _recv_time (rows written
        afterwards may exist in addition)."""
        for key, rows in before.items():
            missing = [r for r in rows if r not in current[key]]
            assert not missing, f'{key}: rows lost or _recv_time changed: {missing[:5]}'

    def test_replica_1_to_3_keeps_recv_time(self):
        """RECORD_RECV_TIME survives ALTER DATABASE REPLICA 1 -> 3: the hidden column must exist on the new replicas

        1. Create a 1-replica database with 3 vgroups, a super table and normal tables with record_recv_time 1,
           write rows and FLUSH so the data is in files, and remember the _recv_time of every row
        2. ALTER DATABASE REPLICA 3 and wait until every vgroup has 3 healthy replicas
        3. For each dnode that held an original vnode: stop it so the vgroup is served by a new replica only, and
           check that _recv_time still exists with the very same values, and that new writes still record it
        4. Restart the dnode and check the replicas become healthy again

        Catalog:
            - Database:Alter

        Since: v3.5.0.0

        Labels: common,ci

        Jira: None

        History:
            - 2026-12-02 kailixu Added the 1 -> 3 replica case (meta and data are rebuilt on the new replicas)
            - 2026-12-04 kailixu Merged into this file, run with -N 3 -B

        """
        db, n_child, n_normal = 'rrt_13', 30, 6
        clusterComCheck.checkDnodes(3)
        tdSql.execute(f'drop database if exists {db}')
        tdSql.execute(f'create database {db} vgroups 3 replica 1')
        tdSql.execute(f'create stable {db}.s1 (ts timestamp, v int) tags (t int) record_recv_time 1')
        for i in range(n_child):
            tdSql.execute(f'create table {db}.c{i} using {db}.s1 tags({i})')
        for i in range(n_normal):
            tdSql.execute(f'create table {db}.n{i} (ts timestamp, v int) record_recv_time 1')
        for j in range(5):
            for i in range(n_child):
                tdSql.execute(f'insert into {db}.c{i} values(now + {j}s, {j})')
            for i in range(n_normal):
                tdSql.execute(f'insert into {db}.n{i} values(now + {j}s, {j})')
        tdSql.execute(f'flush database {db}')

        # where the original (single) vnode of every vgroup lives; the dnodes other than 1 (the mnode) can be stopped
        layout, _ = self._vgroup_layout(db)
        # the TABLES column of SHOW VGROUPS is reported by the vnodes periodically and can lag behind, count live
        tdSql.query(f"select vgroup_id, count(*) from information_schema.ins_tables where db_name='{db}' group by vgroup_id")
        tables = {row[0]: row[1] for row in tdSql.queryResult}
        origin = {vg: reps[0][0] for vg, reps in layout.items()}
        tdLog.info(f'original layout: {layout}, tables per vgroup: {tables}')
        assert all(len(reps) == 1 for reps in layout.values()), layout
        assert all(tables.get(vg, 0) > 0 for vg in layout), f'a vgroup has no table, nothing to check there: {tables}'
        stoppable = sorted(set(origin.values()) - {1})
        assert stoppable, f'all vnodes landed on dnode 1, cannot serve a vgroup from a new replica only: {origin}'

        before = self._read_recv_times(db, n_normal)
        for key, rows in before.items():
            assert len(rows) == (n_child * 5 if key == 's1' else 5), (key, rows)
            assert all(r[-1] != 'None' for r in rows), (key, rows)

        tdSql.execute(f'alter database {db} replica 3')
        clusterComCheck.checkTransactions(300)
        clusterComCheck.checkDbReady(db)
        self._wait_replicas_healthy(db, 3)
        assert self._read_recv_times(db, n_normal) == before

        for dnode in stoppable:
            tdLog.info(f'stop dnode {dnode}: its vgroups are now served by new replicas only')
            sc.dnodeForceStop(dnode)
            clusterComCheck.checkDnodes(2)

            # the column must still exist, and the values must be the ones fixed before the replicas were added
            self._assert_rows_kept(self._read_recv_times(db, n_normal), before)

            # a write handled by the new leader keeps recording the receive time
            for i in range(n_normal):
                for attempt in range(120):
                    if tdSql.execute_ignore_error(f'insert into {db}.n{i} values(now + 1h, 100)') is not None:
                        break
                    time.sleep(1)
                else:
                    assert False, f'insert into {db}.n{i} kept failing while a new leader is elected'
            rows = self._query_retry(f'select ts, _recv_time from {db}.n0 order by ts desc limit 1')
            assert rows and rows[0][1] != 'None', rows

            sc.dnodeStart(dnode)
            clusterComCheck.checkDnodes(3)
            self._wait_replicas_healthy(db, 3)

            # rows written on the new leader were replicated: still no row without a receive time
            for key, rows in self._read_recv_times(db, n_normal).items():
                assert all(r[-1] != 'None' for r in rows), (key, rows)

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

import taos

from new_test_framework.utils import tdLog, tdSql


class TestWriteInsertSelectArchive:
    DB = "archive_insert"
    BASE_TS = 1700000000000

    def setup_class(cls):
        tdLog.debug(f"start to execute {__file__}")

    def _prepare(self):
        tdSql.execute(f"drop database if exists {self.DB}")
        tdSql.execute(f"create database {self.DB} vgroups 1")
        tdSql.execute(f"use {self.DB}")
        tdSql.execute(
            "create stable meters (ts timestamp, current float, voltage int, phase float) "
            "tags (groupid int, location varchar(24), gid int)"
        )
        tdSql.execute("create table d1001 using meters tags (1, 'California.LosAngeles', 1)")
        tdSql.execute("create table src_d1001 using meters tags (1, 'California.LosAngeles', 1)")
        tdSql.execute("create table t_normal (ts timestamp, current float, voltage int, phase float)")
        rows = " ".join(
            f"({self.BASE_TS + i * 60000}, {10 + i}, {220 + i}, {0.1 * i})" for i in range(5)
        )
        tdSql.execute(f"insert into src_d1001 values {rows}")

    def do_legal_syntax(self):
        self._prepare()
        tdSql.execute("insert into d1001 archive select * from src_d1001")
        tdSql.query("select * from d1001 order by ts")
        tdSql.checkRows(5)

        tdSql.execute(f"delete from {self.DB}.d1001")
        tdSql.execute("insert into d1001 Archive select * from src_d1001")
        tdSql.query("select count(*) from d1001")
        tdSql.checkData(0, 0, 5)

        tdSql.execute(f"delete from {self.DB}.d1001")
        tdSql.execute(
            "insert into d1001 (ts, current, phase) ARCHIVE select ts, current, phase from src_d1001"
        )
        tdSql.query("select ts, current, voltage, phase from d1001 order by ts")
        tdSql.checkRows(5)
        tdSql.checkData(0, 2, None)

        tdSql.execute(f"delete from {self.DB}.d1001")
        tdSql.execute(f"insert into {self.DB}.d1001 archive select * from {self.DB}.src_d1001")
        tdSql.query("select count(*) from d1001")
        tdSql.checkData(0, 0, 5)

        tdSql.error("insert into d1001 (current, voltage) archive select current, voltage from src_d1001")
        print("legal syntax ......................... [ passed ]")

    def do_reject_unsupported(self):
        self._prepare()
        tdSql.error("insert into t_normal archive select * from src_d1001")
        tdSql.query("select count(*) from t_normal")
        tdSql.checkData(0, 0, 0)

        tdSql.error("insert into meters (tbname, ts, current) archive select tbname, ts, current from meters")
        tdSql.error(
            "insert into d1002 using meters tags (2, 'x', 2) archive select * from src_d1001"
        )
        tdSql.query("show tables like 'd1002'")
        tdSql.checkRows(0)

        tdSql.error(f"insert into d1001 archive values ({self.BASE_TS}, 1, 220, 0.1)")
        tdSql.error("insert into d1001 archive file 'nosuch.csv'")
        tdSql.error("insert into d_not_exist archive select * from src_d1001")
        tdSql.query("show tables like 'd_not_exist'")
        tdSql.checkRows(0)

        tdSql.execute("create table src_nt (ts timestamp, v int)")
        tdSql.execute(f"insert into src_nt values ({self.BASE_TS}, 1)")
        tdSql.execute("create vtable vt_dst (ts timestamp, v int from src_nt.v)")
        tdSql.error("insert into vt_dst archive select ts, v from src_nt")

        tdSql.error("insert into information_schema.ins_dnodes archive select * from src_d1001")
        print("reject unsupported .................... [ passed ]")

    def do_write_and_query(self):
        self._prepare()
        tdSql.execute("insert into d1001 archive select * from src_d1001")
        tdSql.query("select ts, current, voltage, phase from d1001 order by ts")
        tdSql.checkRows(5)
        tdSql.checkData(0, 1, 10)

        tdSql.query("select last(current), last_row(voltage) from d1001")
        tdSql.checkRows(1)

        tdSql.execute("create table d_plain using meters tags (1, 'California.LosAngeles', 1)")
        tdSql.execute("insert into d_plain select * from src_d1001")
        tdSql.query("select ts, current, voltage, phase from d_plain order by ts")
        plain = [tuple(row) for row in tdSql.queryResult]
        tdSql.query("select ts, current, voltage, phase from d1001 order by ts")
        archive = [tuple(row) for row in tdSql.queryResult]
        tdSql.checkEqual(archive, plain)

        tdSql.error("insert into d1001 archive select ts, current from src_d1001")
        tdSql.query("select count(*) from d1001")
        tdSql.checkData(0, 0, 5)

        tdSql.query(f"show {self.DB}.tables")
        tables_before = tdSql.queryRows
        tdSql.execute("insert into d1001 archive select * from src_d1001")
        tdSql.query(f"show {self.DB}.tables")
        tdSql.checkRows(tables_before)
        print("write and query ....................... [ passed ]")

    def do_error_handling(self):
        self._prepare()
        tdSql.error("insert into d1001 archive select ts, current, voltage, phase, groupid from src_d1001")
        tdSql.query("select count(*) from d1001")
        tdSql.checkData(0, 0, 0)

        tdSql.execute("create user archive_ro pass 'Archive_ro_1'")
        tdSql.execute(f"grant read on {self.DB} to archive_ro")
        tdSql.connect("archive_ro", "Archive_ro_1")
        tdSql.error(f"insert into {self.DB}.d1001 archive select * from {self.DB}.src_d1001")
        tdSql.connect("root", "taosdata")
        tdSql.execute(f"use {self.DB}")
        tdSql.query("select count(*) from d1001")
        tdSql.checkData(0, 0, 0)
        print("error handling ........................ [ passed ]")

    def do_stmt2_reject_archive(self):
        self._prepare()
        conn = taos.connect(database=self.DB)
        try:
            failed = False
            try:
                stmt = conn.statement2("insert into d1001 archive select * from src_d1001")
                stmt.execute()
                stmt.close()
            except Exception:
                failed = True
            tdSql.checkEqual(failed, True)
            tdSql.query("select count(*) from d1001")
            tdSql.checkData(0, 0, 0)

            stmt = conn.statement2("insert into d1001 select * from src_d1001")
            stmt.execute()
            stmt.close()
            tdSql.query("select count(*) from d1001")
            tdSql.checkData(0, 0, 5)
        finally:
            conn.close()
        print("stmt2 reject archive .................. [ passed ]")

    def test_write_insert_select_archive(self):
        """INSERT INTO SELECT ARCHIVE syntax, write and query

        1. Accept legal ARCHIVE INSERT INTO SELECT forms
        2. Reject unsupported targets and statement forms
        3. Archive writes are immediately queryable and match ordinary INSERT SELECT
        4. Privilege and column mismatch fail without writing
        5. STMT2 rejects ARCHIVE INSERT SELECT and still accepts ordinary INSERT SELECT

        Catalog:
            - DataIngestion

        Since: v3.5.0.0

        Labels: common,ci

        Jira: None

        History:
            - 2026-12-18 Simon Guan Created

        """
        self.do_legal_syntax()
        self.do_reject_unsupported()
        self.do_write_and_query()
        self.do_error_handling()
        self.do_stmt2_reject_archive()

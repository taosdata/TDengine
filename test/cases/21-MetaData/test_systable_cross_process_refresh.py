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
import subprocess
import sys

from new_test_framework.utils import tdLog, tdSql


class TestSysTableCrossProcessRefresh:

    def _full_scan_tables(self):
        tdSql.query("select db_name, table_name from information_schema.ins_tables")
        return {(row[0], row[1]) for row in tdSql.queryResult}

    def _run_sql_in_new_process(self, statements):
        conn = tdSql.cursor._connection
        kwargs = {
            "host": conn._host,
            "port": conn._port,
            "user": conn._user,
            "password": conn._password,
        }
        config = getattr(conn, "_config", None)
        if config:
            kwargs["config"] = config

        script = (
            "import sys\n"
            "import taos\n"
            f"conn = taos.connect(**{kwargs!r})\n"
            "cur = conn.cursor()\n"
            "for sql in sys.argv[1:]:\n"
            "    cur.execute(sql)\n"
            "cur.close()\n"
            "conn.close()\n"
        )
        # The ASan CI runner exports LD_PRELOAD/ASAN_OPTIONS to every process.
        # This helper only submits SQL; at interpreter exit LSan reports the
        # Python runtime's own allocations as leaks and exits non-zero. Disable
        # leak detection for the helper, as run_case.sh does for its probe.
        env = os.environ.copy()
        asan_opts = env.get("ASAN_OPTIONS", "")
        env["ASAN_OPTIONS"] = f"{asan_opts}:detect_leaks=0" if asan_opts else "detect_leaks=0"

        subprocess.run(
            [sys.executable, "-c", script, *statements],
            check=True,
            timeout=120,
            env=env,
            stdout=subprocess.PIPE,
            stderr=subprocess.PIPE,
            text=True,
        )

    def test_systable_cross_process_db_refresh(self):
        """ Fun: full ins_tables scans see cross-process created/dropped databases

        Another client process creates a database with a normal table and a
        virtual normal table after this process has already cached the system
        database vgroup list. A full ins_tables scan in this process must see
        the new tables immediately, and after the database is dropped by the
        other process a full scan must stop returning them.

        Since: v3.4.4.0

        Labels: common,ci,integration,functional

        Jira: 7227713206

        History:
            - 2026-12-21 Yihao Deng add regression test for cross-process ins_tables refresh
        """
        db_old = "sysref_old"
        db_new = "sysref_new"
        for db in (db_old, db_new):
            tdSql.execute(f"drop database if exists {db}")

        try:
            tdSql.execute(f"create database {db_old} vgroups 1")
            tdSql.execute(f"use {db_old}")
            tdSql.execute("create table src (ts timestamp, val int)")
            tdSql.execute("create vtable virt (ts timestamp, reading int from src.val)")

            # First full scan populates this client process's catalog cache for
            # information_schema.
            rows = self._full_scan_tables()
            assert (db_old, "src") in rows and (db_old, "virt") in rows, rows

            self._run_sql_in_new_process([
                f"create database {db_new} vgroups 1",
                f"use {db_new}",
                "create table src (ts timestamp, val int)",
                "create vtable virt (ts timestamp, reading int from src.val)",
            ])

            rows = self._full_scan_tables()
            assert (db_new, "src") in rows and (db_new, "virt") in rows, rows

            tdSql.query(
                f"select db_name, table_name from information_schema.ins_tables where db_name = '{db_new}'"
            )
            where_rows = {(row[0], row[1]) for row in tdSql.queryResult}
            assert (db_new, "src") in where_rows and (db_new, "virt") in where_rows, where_rows

            tdSql.query("select db_name, table_name from information_schema.ins_columns")
            col_rows = {(row[0], row[1]) for row in tdSql.queryResult}
            assert (db_new, "src") in col_rows and (db_new, "virt") in col_rows, col_rows

            self._run_sql_in_new_process([f"drop database {db_new}"])

            rows = self._full_scan_tables()
            assert not any(db == db_new for db, _ in rows), rows

            # Dropping the remaining user database can leave the system database
            # with an empty vgroup list; the next full scan must still succeed
            # and drop stale rows immediately.
            self._run_sql_in_new_process([f"drop database {db_old}"])

            rows = self._full_scan_tables()
            assert not any(db in (db_old, db_new) for db, _ in rows), rows
        finally:
            tdSql.execute(f"drop database if exists {db_new}")
            tdSql.execute(f"drop database if exists {db_old}")

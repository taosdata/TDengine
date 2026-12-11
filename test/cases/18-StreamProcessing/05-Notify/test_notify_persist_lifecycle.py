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

import os
import re
import shutil
import time

import pytest

import time

from new_test_framework.utils import tdLog, tdSql, tdStream


PERSIST_TABLE = "stream_notifications"
STREAM_DDL = (
    "create stream {db}.{name} count_window(2) from {db}.src "
    "notify () on(window_close) notify_persist('{notify_db}') "
    "into {db}.res as select _twstart as ts, count(*) as cnt from {db}.src "
    "where ts >= _twstart and ts <= _twend"
)


class TestNotifyPersistLifecycle:
    """Persistence across the stream lifecycle.

    A paused task drains what it already has and keeps its notifications; a task that
    is dropped for good must discard what it has not committed and must never bring an
    old object back to life.
    """

    @classmethod
    def setup_class(cls):
        tdLog.debug(f"start to execute {__file__}")
        tdStream.createSnode()

    def setup_method(self):
        tdStream.dropAllStreamsAndDbs()

    def teardown_method(self):
        tdStream.dropAllStreamsAndDbs()

    def _prepare(self):
        tdSql.execute("create database np_src vgroups 1 precision 'us'")
        tdSql.execute("create table np_src.src (ts timestamp, v int)")
        tdSql.execute("create database np_db vgroups 1 precision 'us'")

    def _create_stream(self, name="s_life", notify_db="np_db"):
        tdSql.execute(STREAM_DDL.format(db="np_src", name=name, notify_db=notify_db))
        tdStream.checkStreamStatus(name)

    def _insert(self, start_minute, rows=2):
        values = " ".join(f"('2025-12-01 00:0{start_minute}:0{i}',{i + 1})" for i in range(rows))
        tdSql.execute(f"insert into np_src.src values {values}")

    def _count(self, notify_db="np_db"):
        tdSql.query(f"select count(*) from {notify_db}.{PERSIST_TABLE}")
        return tdSql.getData(0, 0)

    def _notify_child_tables(self, notify_db="np_db"):
        tdSql.query(
            "select table_name from information_schema.ins_tables "
            f"where db_name = '{notify_db}' and stable_name = '{PERSIST_TABLE}'"
        )
        return {row[0] for row in tdSql.queryResult}

    def _wait_count(self, expected, timeout=60, notify_db="np_db"):
        deadline = time.time() + timeout
        count = self._count(notify_db)
        while time.time() < deadline:
            count = self._count(notify_db)
            if count >= expected:
                time.sleep(1)
                count = self._count(notify_db)
                if count >= expected:
                    return count
            time.sleep(1)
        raise AssertionError(f"expected at least {expected} persisted notifications, got {count}")

    def _wait_stream_status(self, name, status, timeout=60):
        tdStream.waitStreamStatus("np_src", name, status, waitSeconds=timeout)

    def test_pause_and_resume_keeps_persisting(self):
        """A stopped stream persists nothing new and resumes persisting afterwards.

        Validate stop and start keeps persisting behavior.

        Catalog:
            - Streams:05-Notify:Persist

        Since: v3.5.0.0

        Labels: common,ci,integration,functional

        Feishu: None

        History:
            - 2026-12-01 Copilot Added persistence across pause and resume
        """
        self._prepare()
        self._create_stream()

        self._insert(0)
        self._wait_count(1)

        tdSql.execute("stop stream np_src.s_life")
        self._wait_stream_status("s_life", "Stopped")

        # Rows that arrive while the task is stopped are not processed, so no new
        # notification is persisted.
        self._insert(1)
        time.sleep(5)
        assert self._count() == 1, self._count()

        tdSql.execute("start stream np_src.s_life")
        self._wait_stream_status("s_life", "Running")

        # New rows after the start are persisted again, and the identity of the first
        # notification is not reused.
        self._insert(2)
        self._wait_count(2)
        tdSql.query(f"select `messageId` from np_db.{PERSIST_TABLE}")
        ids = [row[0] for row in tdSql.queryResult]
        assert len(ids) == len(set(ids)) == 2, ids

    @pytest.mark.parametrize("notify_db", ["np_src", "np_db"])
    def test_drop_stream_preserves_notifications(self, notify_db):
        """Dropping a stream preserves notification history in either database.

        Check that the retained child receives no new rows and a recreated stream uses its own child.

        Catalog:
            - Streams:05-Notify:Persist

        Since: v3.5.0.0

        Labels: common,ci,integration,functional

        Feishu: None

        History:
            - 2026-12-01 Copilot Added persistence across drop
        """
        self.do_drop_stream_preserves_notifications(notify_db)

    def do_drop_stream_preserves_notifications(self, notify_db):
        self._prepare()
        self._create_stream(notify_db=notify_db)

        self._insert(0)
        self._wait_count(1, notify_db=notify_db)
        old_tables = self._notify_child_tables(notify_db)
        assert len(old_tables) == 1, old_tables

        tdSql.execute("drop stream np_src.s_life")
        deadline = time.time() + 60
        while time.time() < deadline:
            tdSql.query("show np_src.streams")
            if tdSql.queryRows == 0 or (tdSql.queryResult and tdSql.queryResult[0][0] != "s_life"):
                break
            time.sleep(1)

        tdSql.checkRows(0)
        assert self._notify_child_tables(notify_db) == old_tables
        tdSql.query(f"show {notify_db}.stables")
        assert PERSIST_TABLE in [row[0] for row in tdSql.queryResult]

        self._insert(3)
        time.sleep(5)
        assert self._count(notify_db) == 1

        self._create_stream(notify_db=notify_db)
        self._insert(4)
        self._wait_count(2, notify_db=notify_db)
        new_tables = self._notify_child_tables(notify_db)
        assert old_tables < new_tables and len(new_tables) == 2, (old_tables, new_tables)
        for child in new_tables:
            tdSql.query(f"select count(*) from {notify_db}.{child}")
            tdSql.checkData(0, 0, 1)
        tdLog.debug(f"Retained the original notification table: {old_tables}")

    def test_drop_source_database_preserves_external_notify_rows(self):
        """Dropping the stream database retains notifications in another database.

        Verify that cascading stream deletion preserves the external child and its rows.

        Catalog:
            - Streams:05-Notify:Persist

        Since: v3.5.0.0

        Labels: common,ci,integration,functional

        Feishu: None

        History:
            - 2026-12-01 Copilot Added external notify cleanup coverage
        """
        self.do_drop_source_database_preserves_external_notify_rows()

    def do_drop_source_database_preserves_external_notify_rows(self):
        self._prepare()
        self._create_stream()

        self._insert(0)
        self._wait_count(1)
        old_tables = self._notify_child_tables()
        assert len(old_tables) == 1, old_tables

        tdSql.execute("drop database np_src")

        deadline = time.time() + 60
        while time.time() < deadline:
            tdSql.query("show databases")
            dbs = [row[0] for row in tdSql.queryResult]
            if "np_src" not in dbs:
                break
            time.sleep(1)
        tdSql.query("show databases")
        dbs = [row[0] for row in tdSql.queryResult]
        assert "np_src" not in dbs and "np_db" in dbs, dbs
        assert self._notify_child_tables() == old_tables
        assert self._count() == 1, self._count()
        tdLog.debug(f"Retained external notification tables after database drop: {old_tables}")

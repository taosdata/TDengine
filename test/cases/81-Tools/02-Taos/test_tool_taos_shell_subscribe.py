# -*- coding: utf-8 -*-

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

import time

from new_test_framework.utils import tdLog, tdSql, etool


class TestTaosShellSubscribe:
    """Integration tests for taos CLI subscribe command.

    SQL operations (CREATE, INSERT, DROP) use tdSql (framework connection).
    The subscribe command uses self.taos() (conftest-injected CLI wrapper).
    """

    DB_NAME = "test_sub_db"
    STABLE_NAME = "meters"
    TOPIC_NAME = "test_sub_topic"

    def _subscribe(self, args, timeout=10):
        """Run subscribe command via taos CLI and return output lines."""
        rlist = self.taos(f'-s "subscribe {args};"')
        return rlist

    def _exec_sql(self, sql):
        """Execute SQL via tdSql (framework connection)."""
        tdSql.execute(sql)

    def _insert_rows(self, table="d0", count=5, start_ts=1700000000000):
        """Insert rows into specified child table (batched)."""
        values = " ".join(
            f"({start_ts + i}, {10.0 + i}, {220 + i}, {0.5 + i * 0.1})"
            for i in range(count)
        )
        self._exec_sql(f"INSERT INTO {self.DB_NAME}.{table} VALUES {values}")

    def _create_topic(self, select_sql=None):
        """Create topic via tdSql."""
        if select_sql is None:
            select_sql = f"SELECT ts, current, voltage, phase FROM {self.DB_NAME}.{self.STABLE_NAME}"
        self._exec_sql(f"CREATE TOPIC IF NOT EXISTS {self.TOPIC_NAME} AS {select_sql}")

    ALL_GROUPS = [
        "grp_earliest", "grp_limit", "grp_offset", "grp_a", "grp_b",
        "grp_timeout", "grp_clientid", "grp_content", "grp_header",
        "grp_tbname", "grp_multi", "grp_unk", "grp1"
    ]

    def setup_class(self):
        """One-time setup: create database and tables."""
        tdSql.execute(f"DROP TOPIC IF EXISTS {self.TOPIC_NAME}")
        tdSql.execute(f"DROP DATABASE IF EXISTS {self.DB_NAME}")
        tdSql.execute(f"CREATE DATABASE {self.DB_NAME} PRECISION 'ms'")
        tdSql.execute(
            f"CREATE STABLE {self.DB_NAME}.{self.STABLE_NAME} "
            f"(ts TIMESTAMP, current FLOAT, voltage INT, phase FLOAT) "
            f"TAGS (groupid INT, location BINARY(24))"
        )
        tdSql.execute(f"CREATE TABLE {self.DB_NAME}.d0 USING {self.DB_NAME}.{self.STABLE_NAME} TAGS(1, 'Beijing')")
        tdSql.execute(f"CREATE TABLE {self.DB_NAME}.d1 USING {self.DB_NAME}.{self.STABLE_NAME} TAGS(2, 'Shanghai')")

    def teardown_class(self):
        """One-time teardown: drop everything."""
        for g in self.ALL_GROUPS:
            try:
                tdSql.execute(f"DROP CONSUMER GROUP FORCE `{g}` ON {self.TOPIC_NAME}", queryTimes=1)
            except Exception:
                pass
        try:
            tdSql.execute(f"DROP TOPIC IF EXISTS {self.TOPIC_NAME}", queryTimes=1)
        except Exception:
            pass
        tdSql.execute(f"DROP DATABASE IF EXISTS {self.DB_NAME}")

    def setup_method(self):
        """Per-test: drop topic and recreate tables for clean WAL state."""
        try:
            tdSql.execute(f"DROP TOPIC IF EXISTS {self.TOPIC_NAME}")
        except Exception:
            pass
        tdSql.execute(f"DROP TABLE IF EXISTS {self.DB_NAME}.d0")
        tdSql.execute(f"DROP TABLE IF EXISTS {self.DB_NAME}.d1")
        tdSql.execute(f"CREATE TABLE {self.DB_NAME}.d0 USING {self.DB_NAME}.{self.STABLE_NAME} TAGS(1, 'Beijing')")
        tdSql.execute(f"CREATE TABLE {self.DB_NAME}.d1 USING {self.DB_NAME}.{self.STABLE_NAME} TAGS(2, 'Shanghai')")

    def _check_output(self, rlist, expected):
        """Check that expected string exists in output."""
        for line in rlist:
            if expected in line:
                tdLog.info(f'found "{expected}" in: {line}')
                return
        for i, line in enumerate(rlist):
            print(f"  {i}: {line}")
        tdLog.exit(f'not found "{expected}" in output')

    # -----------------------------------------------------------------------
    # Tests
    # -----------------------------------------------------------------------

    def test_subscribe_help(self):
        """subscribe -h shows usage help.

        Check that subscribe -h prints the usage text.

        Since: v3.4.2.0

        Labels: common,ci,integration,functional

        Jira: None

        History:
            - 2026-05-25 Initial subscribe help test

        """
        tdLog.debug(f"start to execute {__file__}")
        rlist = self._subscribe("-h")
        self._check_output(rlist, "Usage: subscribe <topic> -g <group_id> [options];")
        self._check_output(rlist, "-o <offset>")
        self._check_output(rlist, "Press Ctrl+C to stop")

    def test_subscribe_no_topic(self):
        """subscribe with no arguments shows usage help.

        Check that subscribe without a topic prints usage instead of consuming.

        Since: v3.4.2.0

        Labels: common,ci,integration,functional

        Jira: None

        History:
            - 2026-05-25 Initial test

        """
        tdLog.debug(f"start to execute {__file__}")
        rlist = self._subscribe("")
        self._check_output(rlist, "Usage: subscribe <topic> -g <group_id> [options];")

    def test_subscribe_no_group(self):
        """subscribe without -g shows error.

        Check that subscribe without -g reports the missing consumer group.

        Since: v3.4.2.0

        Labels: common,ci,integration,functional

        Jira: None

        History:
            - 2026-05-25 Initial test

        """
        tdLog.debug(f"start to execute {__file__}")
        self._create_topic()
        rlist = self._subscribe(f"{self.TOPIC_NAME}")
        self._check_output(rlist, "group_id is required")

    def test_subscribe_unknown_option(self):
        """subscribe with unknown option shows warning.

        Check that an unknown subscribe option is reported as a warning.

        Since: v3.4.2.0

        Labels: common,ci,integration,functional

        Jira: None

        History:
            - 2026-05-25 Initial test

        """
        tdLog.debug(f"start to execute {__file__}")
        self._insert_rows("d0", 1, 1700000000000)
        self._create_topic()
        time.sleep(0.5)
        rlist = self._subscribe(f"{self.TOPIC_NAME} -g grp_unk -z foo -o earliest -n 1")
        self._check_output(rlist, "Warning: unknown option")

    def test_subscribe_nonexist_topic(self):
        """subscribe to non-existent topic shows error.

        Check that subscribing to a missing topic returns an error.

        Since: v3.4.2.0

        Labels: common,ci,integration,functional

        Jira: None

        History:
            - 2026-05-25 Initial test

        """
        tdLog.debug(f"start to execute {__file__}")
        rlist = self._subscribe("no_such_topic_xyz -g grp1 -n 1")
        found = any("not exist" in line.lower() or "error" in line.lower() for line in rlist)
        if not found:
            for i, line in enumerate(rlist):
                print(f"  {i}: {line}")
            tdLog.exit("Expected error for non-existent topic")

    def test_subscribe_earliest(self):
        """subscribe with -o earliest receives pre-existing data.

        Check that -o earliest returns rows written before the subscription starts.

        Since: v3.4.2.0

        Labels: common,ci,integration,functional

        Jira: None

        History:
            - 2026-05-25 Initial test

        """
        tdLog.debug(f"start to execute {__file__}")
        self._insert_rows("d0", 5, 1700000000000)
        self._create_topic()
        time.sleep(0.5)
        rlist = self._subscribe(f"{self.TOPIC_NAME} -g grp_earliest -o earliest -n 5")
        self._check_output(rlist, "Total rows received: 5")

    def test_subscribe_row_limit(self):
        """subscribe -n limits the number of rows received.

        Check that -n stops consumption after the requested number of rows.

        Since: v3.4.2.0

        Labels: common,ci,integration,functional

        Jira: None

        History:
            - 2026-05-25 Initial test

        """
        tdLog.debug(f"start to execute {__file__}")
        self._insert_rows("d0", 20, 1700000000000)
        self._create_topic()
        time.sleep(0.5)
        rlist = self._subscribe(f"{self.TOPIC_NAME} -g grp_limit -o earliest -n 8")
        self._check_output(rlist, "Total rows received: 8")

    def test_subscribe_offset_persistence(self):
        """Same consumer group resumes from committed offset.

        Check that a later subscribe in the same group continues after the committed offset.

        Since: v3.4.2.0

        Labels: common,ci,integration,functional

        Jira: None

        History:
            - 2026-05-25 Initial test

        """
        tdLog.debug(f"start to execute {__file__}")
        self._insert_rows("d0", 10, 1700000000000)
        self._create_topic()
        time.sleep(0.5)

        # first consume: 5 rows
        rlist = self._subscribe(f"{self.TOPIC_NAME} -g grp_offset -o earliest -n 5")
        self._check_output(rlist, "Total rows received: 5")

        # wait for auto-commit to persist offset
        time.sleep(2)

        # insert new data
        self._insert_rows("d0", 3, 1700000100000)
        time.sleep(0.5)

        # second consume with same group: gets new + remaining data, not from beginning
        rlist = self._subscribe(f"{self.TOPIC_NAME} -g grp_offset -n 3")
        self._check_output(rlist, "Total rows received: 3")

    def test_subscribe_group_independence(self):
        """Different consumer groups maintain independent offsets.

        Check that two groups keep separate offsets for the same topic.

        Since: v3.4.2.0

        Labels: common,ci,integration,functional

        Jira: None

        History:
            - 2026-05-25 Initial test

        """
        tdLog.debug(f"start to execute {__file__}")
        self._insert_rows("d0", 5, 1700000000000)
        self._create_topic()
        time.sleep(0.5)

        rlist = self._subscribe(f"{self.TOPIC_NAME} -g grp_a -o earliest -n 5")
        self._check_output(rlist, "Total rows received: 5")

        rlist = self._subscribe(f"{self.TOPIC_NAME} -g grp_b -o earliest -n 5")
        self._check_output(rlist, "Total rows received: 5")

    def test_subscribe_custom_timeout(self):
        """subscribe with -t custom timeout works normally.

        Check that -t accepts a custom timeout and still consumes data.

        Since: v3.4.2.0

        Labels: common,ci,integration,functional

        Jira: None

        History:
            - 2026-05-25 Initial test

        """
        tdLog.debug(f"start to execute {__file__}")
        self._insert_rows("d0", 3, 1700000000000)
        self._create_topic()
        time.sleep(0.5)
        rlist = self._subscribe(f"{self.TOPIC_NAME} -g grp_timeout -o earliest -n 3 -t 500")
        self._check_output(rlist, "Total rows received: 3")

    def test_subscribe_data_content(self):
        """subscribe output contains actual column values.

        Check that subscribe output includes the inserted column values.

        Since: v3.4.2.0

        Labels: common,ci,integration,functional

        Jira: None

        History:
            - 2026-05-25 Initial test

        """
        tdLog.debug(f"start to execute {__file__}")
        self._exec_sql(f"INSERT INTO {self.DB_NAME}.d0 VALUES(1700000000000, 12.5, 220, 0.31)")
        self._create_topic()
        time.sleep(0.5)
        rlist = self._subscribe(f"{self.TOPIC_NAME} -g grp_content -o earliest -n 1")
        self._check_output(rlist, "12.5")
        self._check_output(rlist, "220")

    def test_subscribe_header_display(self):
        """subscribe output includes column header.

        Check that subscribe output prints the column header.

        Since: v3.4.2.0

        Labels: common,ci,integration,functional

        Jira: None

        History:
            - 2026-05-25 Initial test

        """
        tdLog.debug(f"start to execute {__file__}")
        self._insert_rows("d0", 1, 1700000000000)
        self._create_topic()
        time.sleep(0.5)
        rlist = self._subscribe(f"{self.TOPIC_NAME} -g grp_header -o earliest -n 1")
        self._check_output(rlist, "ts")
        self._check_output(rlist, "current")
        self._check_output(rlist, "voltage")
        self._check_output(rlist, "phase")

    def test_subscribe_with_tbname(self):
        """subscribe topic that includes tbname column shows table names.

        Check that a topic with tbname includes the child table name.

        Since: v3.4.2.0

        Labels: common,ci,integration,functional

        Jira: None

        History:
            - 2026-05-25 Initial test

        """
        tdLog.debug(f"start to execute {__file__}")
        self._insert_rows("d0", 2, 1700000000000)
        self._insert_rows("d1", 2, 1700000002000)
        self._exec_sql(
            f"CREATE TOPIC {self.TOPIC_NAME} AS "
            f"SELECT tbname, ts, current FROM {self.DB_NAME}.{self.STABLE_NAME}"
        )
        time.sleep(0.5)
        rlist = self._subscribe(f"{self.TOPIC_NAME} -g grp_tbname -o earliest -n 4")
        self._check_output(rlist, "tbname")
        found_d0 = any("d0" in line for line in rlist)
        found_d1 = any("d1" in line for line in rlist)
        if not found_d0:
            tdLog.exit("Expected 'd0' in subscribe output but not found")
        if not found_d1:
            tdLog.exit("Expected 'd1' in subscribe output but not found")

    def test_subscribe_multi_table(self):
        """subscribe receives data from multiple child tables.

        Check that subscribe returns rows from more than one child table.

        Since: v3.4.2.0

        Labels: common,ci,integration,functional

        Jira: None

        History:
            - 2026-05-25 Initial test

        """
        tdLog.debug(f"start to execute {__file__}")
        self._insert_rows("d0", 3, 1700000000000)
        self._insert_rows("d1", 3, 1700000001000)
        self._create_topic()
        time.sleep(0.5)
        rlist = self._subscribe(f"{self.TOPIC_NAME} -g grp_multi -o earliest -n 6")
        self._check_output(rlist, "Total rows received: 6")

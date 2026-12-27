# Copyright (c) 2019 TAOS Data, Inc. <jhtao@taosdata.com>
#
# SPDX-License-Identifier: AGPL-3.0-or-later
#
# This program is free software: you can redistribute it and/or modify
# it under the terms of the GNU Affero General Public License, version 3
# or later ("AGPLv3"), as published by the Free Software Foundation.
#
# This program is distributed in the hope that it will be useful, but
# WITHOUT ANY WARRANTY; without even the implied warranty of MERCHANTABILITY
# or FITNESS FOR A PARTICULAR PURPOSE. See the GNU Affero General Public License
# for more details.
#
# You should have received a copy of the GNU Affero General Public License
# along with this program. If not, see <http://www.gnu.org/licenses/>.

"""
test_fq_26_no_timeline_external.py

External tables without a timeline column reject window queries at parse time.

Defect 7210770042: a MySQL table without any timestamp column was accepted by
INTERVAL queries because parser column resolution fell back to the first
column (an INT column).  The window operator then read the 4-byte INT data as
8-byte timestamps and produced unstable window counts.

Expected behavior:
  * Non-timeline queries such as COUNT(*) / COUNT(1) / SELECT columns keep
    working.
  * Window queries (INTERVAL / COUNT_WINDOW / STATE_WINDOW / ...) fail in the
    parser with a deterministic error instead of executing with a bogus time
    axis.
  * Explicit reference to the primary timestamp pseudo-column (_rowts) fails
    because the external table has no timestamp primary key column.

Catalog: - Query:FederatedLocal
Since: v3.5.0.0
Labels: common,ci
"""

from new_test_framework.utils import tdLog, tdSql

from federated_query_common import (
    ExtSrcEnv,
    FederatedQueryCaseHelper,
    FederatedQueryTestMixin,
    _code,
)

TSDB_CODE_PAR_NOT_ALLOWED_WIN_QUERY = _code('TSDB_CODE_PAR_NOT_ALLOWED_WIN_QUERY')
TSDB_CODE_EXT_NO_TS_PRIMARY_KEY = _code('TSDB_CODE_EXT_NO_TS_PRIMARY_KEY')


class TestFq26NoTimelineExternal(FederatedQueryTestMixin):
    """FQ-26: external tables without a timestamp column reject window queries."""

    SRC = "fq26_src_m"
    DB = "fq26_m"

    def setup_class(self):
        tdLog.debug(f"start to execute {__file__}")
        self.helper = FederatedQueryCaseHelper(__file__)
        self.helper.require_external_source_feature()
        ExtSrcEnv.ensure_env()

    def test_fq26_no_timeline_window_rejected(self):
        """A no-timestamp external table keeps row queries and rejects windows.

        1. Create a MySQL table with no TIMESTAMP column (three rows).
        2. Verify COUNT(*) / COUNT(1) / SELECT columns / SUM / MIN / MAX /
           AVG / GROUP BY / WHERE / ORDER BY queries still succeed without
           triggering primary-key checks, and COUNT(*) counts rows rather than
           non-NULL values of a column.
        3. Verify INTERVAL / COUNT_WINDOW / STATE_WINDOW are rejected during
           parsing with TSDB_CODE_PAR_NOT_ALLOWED_WIN_QUERY.
        4. Verify SELECT _rowts is rejected with TSDB_CODE_EXT_NO_TS_PRIMARY_KEY.
        5. Verify a table with multiple timestamp primary-key columns keeps
           non-timeline queries working, while timeline queries are rejected
           with TSDB_CODE_EXT_NO_TS_PRIMARY_KEY.

        Catalog: - Query:FederatedLocal

        Since: v3.5.0.0

        Labels: common,ci
        """
        src = self.SRC
        ext_db = self.DB
        table = f"{src}.{ext_db}.devices"
        self._cleanup_src(src)
        ExtSrcEnv.mysql_create_db_cfg(self._mysql_cfg(), ext_db)
        ExtSrcEnv.mysql_exec_cfg(self._mysql_cfg(), ext_db, [
            "DROP TABLE IF EXISTS devices",
            "CREATE TABLE devices (id INT PRIMARY KEY, name VARCHAR(50), model VARCHAR(50))",
            "INSERT INTO devices VALUES (1, 'a', 'M1'), (2, 'b', 'M2'), (3, 'c', 'M3')",
            "DROP TABLE IF EXISTS devices_null",
            "CREATE TABLE devices_null (val INT, name VARCHAR(50))",
            "INSERT INTO devices_null VALUES (1, 'a'), (NULL, 'b'), (3, 'c')",
            "DROP TABLE IF EXISTS devices_ts",
            "CREATE TABLE devices_ts (id INT, ts DATETIME PRIMARY KEY, model VARCHAR(50))",
            "INSERT INTO devices_ts VALUES "
            "(1, '2024-01-01 00:00:00', 'M1'), "
            "(2, '2024-01-01 00:30:00', 'M2'), "
            "(3, '2024-01-01 01:30:00', 'M3')",
            "DROP TABLE IF EXISTS devices_multi_pk",
            "CREATE TABLE devices_multi_pk (ts1 DATETIME NOT NULL, ts2 DATETIME NOT NULL, "
            "model VARCHAR(50), val INT, PRIMARY KEY (ts1, ts2))",
            "INSERT INTO devices_multi_pk VALUES "
            "('2024-01-01 00:00:00', '2024-01-01 00:10:00', 'M1', 10), "
            "('2024-01-01 00:20:00', '2024-01-01 00:30:00', 'M2', 20)",
        ])
        try:
            self._mk_mysql_real(src, database=ext_db)

            # Non-timeline queries remain supported.
            tdSql.query(f"SELECT COUNT(*) FROM {table}")
            tdSql.checkData(0, 0, 3)
            tdSql.query(f"SELECT COUNT(1) FROM {table}")
            tdSql.checkData(0, 0, 3)
            tdSql.query(f"SELECT id, name, model FROM {table} ORDER BY id")
            tdSql.checkRows(3)
            tdSql.checkData(0, 0, 1)
            tdSql.checkData(2, 2, "M3")

            # COUNT(*) counts rows, not non-NULL values of the first column,
            # even when the table has no primary key or timestamp column.
            nullable_table = f"{src}.{ext_db}.devices_null"
            tdSql.query(f"SELECT COUNT(*) FROM {nullable_table}")
            tdSql.checkData(0, 0, 3)
            tdSql.query(f"SELECT COUNT(val) FROM {nullable_table}")
            tdSql.checkData(0, 0, 2)

            # Ordinary aggregates, GROUP BY, filtering and sorting do not
            # require a timeline column and must not trigger primary-key checks.
            tdSql.query(f"SELECT COUNT(name), SUM(id), MIN(id), MAX(id), AVG(id) FROM {table}")
            tdSql.checkData(0, 0, 3)
            tdSql.checkData(0, 1, 6)
            tdSql.checkData(0, 2, 1)
            tdSql.checkData(0, 3, 3)
            tdSql.checkData(0, 4, 2.0)
            tdSql.query(f"SELECT name, SUM(id) AS total FROM {table} GROUP BY name ORDER BY name")
            tdSql.checkRows(3)
            tdSql.checkData(0, 1, 1)
            tdSql.checkData(2, 1, 3)
            tdSql.query(f"SELECT id FROM {table} WHERE id > 1 ORDER BY id DESC LIMIT 2")
            tdSql.checkRows(2)
            tdSql.checkData(0, 0, 3)
            tdSql.checkData(1, 0, 2)

            # Positive control: a table whose primary key is a timestamp column
            # (not at raw schema index 0) still supports INTERVAL windows.
            tdSql.query(
                f"SELECT _wstart, COUNT(*) FROM {src}.{ext_db}.devices_ts INTERVAL(1h)")
            tdSql.checkRows(2)
            tdSql.checkData(0, 1, 2)
            tdSql.checkData(1, 1, 1)

            # Window queries must fail deterministically at parse time.
            window_sqls = [
                f"SELECT COUNT(*) FROM {table} INTERVAL(1h)",
                f"SELECT _wstart, COUNT(*) FROM {table} INTERVAL(1h)",
                f"EXPLAIN VERBOSE true SELECT _wstart, COUNT(*) FROM {table} INTERVAL(1h)",
                f"SELECT _wstart, COUNT(*) FROM {table} COUNT_WINDOW(2)",
                f"SELECT _wstart, COUNT(*) FROM {table} STATE_WINDOW(name)",
            ]
            for sql in window_sqls:
                for _ in range(3):
                    tdSql.error(sql, expectedErrno=TSDB_CODE_PAR_NOT_ALLOWED_WIN_QUERY)

            # The primary timestamp pseudo-column has no valid source column.
            tdSql.error(f"SELECT _rowts FROM {table}",
                        expectedErrno=TSDB_CODE_EXT_NO_TS_PRIMARY_KEY)

            # Multiple timestamp primary-key columns are allowed for ordinary
            # row queries (no timeline column is needed), but timeline queries
            # must fail instead of silently picking the first one.
            multi_pk_table = f"{src}.{ext_db}.devices_multi_pk"
            tdSql.query(f"SELECT COUNT(*) FROM {multi_pk_table}")
            tdSql.checkData(0, 0, 2)
            tdSql.query(f"SELECT model FROM {multi_pk_table} ORDER BY model")
            tdSql.checkRows(2)
            tdSql.query(f"SELECT COUNT(*), SUM(val), MIN(val), MAX(val), AVG(val) FROM {multi_pk_table}")
            tdSql.checkData(0, 0, 2)
            tdSql.checkData(0, 1, 30)
            tdSql.checkData(0, 2, 10)
            tdSql.checkData(0, 3, 20)
            tdSql.checkData(0, 4, 15.0)
            tdSql.query(f"SELECT model, SUM(val) AS total FROM {multi_pk_table} GROUP BY model ORDER BY model")
            tdSql.checkRows(2)
            tdSql.checkData(0, 1, 10)
            tdSql.checkData(1, 1, 20)
            tdSql.query(f"SELECT val FROM {multi_pk_table} WHERE val > 10 ORDER BY val")
            tdSql.checkRows(1)
            tdSql.checkData(0, 0, 20)
            tdSql.error(f"SELECT _rowts FROM {multi_pk_table}",
                        expectedErrno=TSDB_CODE_EXT_NO_TS_PRIMARY_KEY)
            tdSql.error(
                f"SELECT _wstart, COUNT(*) FROM {multi_pk_table} INTERVAL(1h)",
                expectedErrno=TSDB_CODE_EXT_NO_TS_PRIMARY_KEY)
        finally:
            self._cleanup_src(src)
            try:
                ExtSrcEnv.mysql_drop_db_cfg(self._mysql_cfg(), ext_db)
            except Exception:  # noqa: BLE001 - cleanup must not mask test result
                pass

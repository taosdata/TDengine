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
test_fq_27_missing_db_source_message.py

Error messages for a missing database / external source (Defect 7227862657).

When federated query is enabled, a 2-segment reference whose first segment is
neither a local database nor an external source (for example a typo of
information_schema such as ``select * from information.ins_databases``) must
not report a bare "External source not found".  The client-visible message
names both possibilities:

    Database '<name>' does not exist, and external source '<name>' was not found

A 3/4-segment external path naming an unknown source reports
``External source '<name>' not found``.  When federated query is disabled the
original local-database and federated-disabled messages are unchanged.

These cases need no external database service (FQ_REQUIRED_SERVICES=none).

Catalog: - Query:FederatedPushdown
Since: v3.5.0.0
Labels: common,ci
"""

import time

from new_test_framework.utils import tdLog, tdSql

from federated_query_common import (
    FederatedQueryCaseHelper,
    FederatedQueryTestMixin,
    TSDB_CODE_EXT_FEDERATED_DISABLED,
    TSDB_CODE_EXT_SOURCE_NOT_FOUND,
    TSDB_CODE_MND_DB_NOT_EXIST,
    TSDB_CODE_PAR_TABLE_NOT_EXIST,
)

_DB_AND_SOURCE_MISSING = (
    "Database '{name}' does not exist, "
    "and external source '{name}' was not found"
)
_SOURCE_MISSING = "External source '{name}' not found"
_FEDERATED_DISABLED_MSG = (
    "Multi-segment table path requires federated query to be enabled"
)


def _norm_quotes(text):
    """Strip quoting/escaping introduced by tdSql.error_info's repr handling."""
    return text.replace("'", "").replace('"', "").replace("\\", "")


class TestFq27MissingDbSourceMessage(FederatedQueryTestMixin):
    """FQ-27: missing database / external source error messages."""

    def setup_class(self):
        tdLog.debug(f"start to execute {__file__}")
        self.helper = FederatedQueryCaseHelper(__file__)
        self.helper.require_external_source_feature()

    def teardown_class(self):
        try:
            self._apply_federated_flag(True)
        except Exception as e:
            tdLog.info(f"[FQ27] restore federatedQueryEnable ignored: {e}")

    # ------------------------------------------------------------------
    # Helpers
    # ------------------------------------------------------------------

    @staticmethod
    def _wait_var(sql, col, expected, timeout=30.0):
        deadline = time.monotonic() + timeout
        while True:
            tdSql.query(sql, queryTimes=1)
            tdSql.checkRows(1)
            got = str(tdSql.getData(0, col))
            if got == str(expected):
                return
            if time.monotonic() >= deadline:
                raise AssertionError(
                    f"{sql} did not report {expected} within {timeout:.0f}s "
                    f"(got {got})")
            time.sleep(0.2)

    @staticmethod
    def _apply_federated_flag(enabled):
        """Set federatedQueryEnable on this client and on all dnodes."""
        val = "1" if enabled else "0"
        tdSql.execute(f"ALTER LOCAL 'federatedQueryEnable' '{val}'", queryTimes=1)
        TestFq27MissingDbSourceMessage._wait_var(
            "SHOW LOCAL VARIABLES LIKE 'federatedQueryEnable'", 1, val)
        tdSql.execute(
            f"ALTER ALL DNODES 'federatedQueryEnable' '{val}'", queryTimes=1)
        TestFq27MissingDbSourceMessage._wait_var(
            "SHOW DNODE 1 VARIABLES LIKE 'federatedQueryEnable'", 2, val)

    def _expect_error(self, sql, expected_errno, expected_msg=None):
        assert expected_errno is not None, f"unresolved error code for {sql!r}"
        tdSql.error(sql, expectedErrno=expected_errno)
        info = tdSql.error_info or ""
        tdLog.info(
            f"[FQ27] sql={sql!r} errno={tdSql.errno:#x} error_info={info}")
        if expected_msg is not None:
            assert _norm_quotes(expected_msg) in _norm_quotes(info), (
                f"sql={sql!r}: expected error text {expected_msg!r}, "
                f"got {info!r}")
        return info

    def _expect_queries_ok(self):
        tdSql.query("select count(*) from information_schema.ins_databases")
        tdSql.checkRows(1)
        assert tdSql.getData(0, 0) >= 1

    # ------------------------------------------------------------------
    # Cases
    # ------------------------------------------------------------------

    def test_fq_27_001_federated_enabled_error_messages(self):
        """FQ27-001: missing database/source messages while federated query is enabled.

        1. Enable federated query (ALTER LOCAL + ALTER ALL DNODES).
        2. A 2-segment reference whose first segment is neither a local
           database nor an external source (including the common
           information_schema typo ``information`` and a backtick-quoted
           form) reports ``Database '<name>' does not exist, and external
           source '<name>' was not found`` with TSDB_CODE_EXT_SOURCE_NOT_FOUND.
        3. EXPLAIN uses the same message, and a selected local database does
           not hide it.
        4. A 3-segment SELECT / DESCRIBE path naming an unknown source
           reports ``External source '<name>' not found``.
        5. Local system-database queries keep working.

        Catalog: - Query:FederatedPushdown

        Since: v3.5.0.0

        Labels: common,ci
        """
        self._apply_federated_flag(True)
        try:
            self._expect_queries_ok()

            for name in ("information", "nonexist_src"):
                sqls = [
                    f"select * from {name}.t",
                    f"select * from `{name}`.ins_databases",
                    f"select * from {name}.ins_databases where 1 = 1",
                ]
                for sql in sqls:
                    self._expect_error(
                        sql,
                        TSDB_CODE_EXT_SOURCE_NOT_FOUND,
                        _DB_AND_SOURCE_MISSING.format(name=name),
                    )

            self._expect_error(
                "explain select * from information.ins_databases",
                TSDB_CODE_EXT_SOURCE_NOT_FOUND,
                _DB_AND_SOURCE_MISSING.format(name="information"),
            )

            # A selected local database does not change the 2-segment lookup.
            tdSql.execute("use information_schema", queryTimes=1)
            self._expect_error(
                "select * from information.ins_databases",
                TSDB_CODE_EXT_SOURCE_NOT_FOUND,
                _DB_AND_SOURCE_MISSING.format(name="information"),
            )

            # 3/4-segment external paths name the missing source.
            for sql in (
                "select * from nonexist_src.db.t limit 1",
                "select * from nonexist_src.some_ns.path_t limit 1",
                "describe nonexist_src.db.t",
                "describe nonexist_src.some_ns.path_t",
            ):
                self._expect_error(
                    sql,
                    TSDB_CODE_EXT_SOURCE_NOT_FOUND,
                    _SOURCE_MISSING.format(name="nonexist_src"),
                )

            self._expect_queries_ok()
        finally:
            self._apply_federated_flag(True)

    def test_fq_27_002_federated_disabled_keeps_original_messages(self):
        """FQ27-002: federated query disabled keeps the original error messages.

        1. Disable federated query on this client and on all dnodes.
        2. Missing local database references keep the original
           ``Database does not exist`` error with TSDB_CODE_MND_DB_NOT_EXIST.
        3. Multi-segment paths keep the federated-disabled error with
           TSDB_CODE_EXT_FEDERATED_DISABLED.
        4. Re-enabling federated query restores the new message.

        Catalog: - Query:FederatedPushdown

        Since: v3.5.0.0

        Labels: common,ci
        """
        self._apply_federated_flag(False)
        try:
            for sql in (
                "select * from information.ins_databases",
                "select * from information.t",
                "select * from nonexist_src.t",
                "use information",
                "use nonexist_src",
                "describe information.ins_databases",
            ):
                self._expect_error(
                    sql, TSDB_CODE_MND_DB_NOT_EXIST, "Database does not exist")

            for sql in (
                "select * from nonexist_src.db.t",
                "select * from nonexist_src.db.t limit 1",
                "select * from nonexist_src.some_ns.path_t limit 1",
            ):
                self._expect_error(
                    sql,
                    TSDB_CODE_EXT_FEDERATED_DISABLED,
                    _FEDERATED_DISABLED_MSG,
                )

            self._expect_queries_ok()

            self._apply_federated_flag(True)
            self._expect_error(
                "select * from information.ins_databases",
                TSDB_CODE_EXT_SOURCE_NOT_FOUND,
                _DB_AND_SOURCE_MISSING.format(name="information"),
            )
        finally:
            self._apply_federated_flag(True)

    def test_fq_27_003_local_paths_not_misreported_as_external(self):
        """FQ27-003: existing local paths keep their own error and behavior.

        With federated query enabled:
        1. A missing local database queried through USE/DESCRIBE keeps
           TSDB_CODE_MND_DB_NOT_EXIST.
        2. A missing table inside an existing local database reports
           TSDB_CODE_PAR_TABLE_NOT_EXIST and is not turned into an
           external-source lookup failure.
        3. Local system-database queries keep working.

        Catalog: - Query:FederatedPushdown

        Since: v3.5.0.0

        Labels: common,ci
        """
        self._apply_federated_flag(True)
        try:
            self._expect_error(
                "use information",
                TSDB_CODE_MND_DB_NOT_EXIST,
                "Database does not exist",
            )
            self._expect_error(
                "describe information.ins_databases",
                TSDB_CODE_MND_DB_NOT_EXIST,
                "Database does not exist",
            )

            info = self._expect_error(
                "select * from information_schema.no_such_table_fq27",
                TSDB_CODE_PAR_TABLE_NOT_EXIST,
            )
            assert "external source" not in _norm_quotes(info).lower(), info

            self._expect_queries_ok()
        finally:
            self._apply_federated_flag(True)

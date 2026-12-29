# Copyright (c) 2019 TAOS Data, Inc. <jhtao@taosdata.com>
#
# SPDX-License-Identifier: AGPL-3.0-or-later
#
# This program is free software: you can use, redistribute, and/or modify
# it under the terms of the GNU Affero General Public License, version 3
# or later ("AGPL-3.0"), as published by the Free Software Foundation.
#
# This program is distributed in the hope that it will be useful, but WITHOUT
# ANY WARRANTY; without even the implied warranty of MERCHANTABILITY or
# FITNESS FOR A PARTICULAR PURPOSE. See the GNU Affero General Public License
# for more details.
#
# You should have received a copy of the GNU Affero General Public License
# along with this program. If not, see <http://www.gnu.org/licenses/>.

"""
test_fq_25_error_detail.py

Remote-side error detail in client-visible federated query errors
(Feature 7158663716: "联邦查询错误信息优化").

The client error text must carry the external source's own diagnostics in the
same shape as the executor-side scan errors:

    <TDengine error> [source=<name>, type=<type>, remote_code=<n>,
                      remote_sqlstate=<state>, remote_message=<text>]

Covered flows
-------------
1. External source management lifecycle (CREATE / SHOW / ALTER / REFRESH /
   DROP).  These DDLs do not contact the remote source in the current design;
   the remote detail therefore appears on the first query that does connect,
   including after ALTER re-points the credentials.
2. Connect-stage failures: MySQL wrong password (1045), unknown database
   (1049), plus PG / SQL Server / Oracle authentication failures.
3. Metadata-stage failures: resolving a missing external table for SELECT and
   DESCRIBE.  MySQL reports "not found" as an empty INFORMATION_SCHEMA result,
   so the detail there names the external source and its type.
4. Scan-stage failures: a metadata-valid view raises MySQL 1644 when the
   pushed-down SELECT runs; the remote code and original message must reach
   the client.
5. USE <source>.<namespace> validation failures.
6. Virtual table full flow: CREATE VTABLE over an external source, SELECT,
   DESCRIBE, SHOW VTABLE VALIDATE, and missing-table CREATE failures.
7. Virtual table runtime failures: the referenced remote table disappears;
   SELECT / DESCRIBE / SHOW VTABLE VALIDATE must report the remote detail.
8. Statement matrix for the client-side commands: SHOW / DESCRIBE EXTERNAL
   SOURCE, capability SHOW/ENABLE/DISABLE for FUNCTION/TYPE/CLAUSE/OPERATOR,
   RESET QUERY CACHE, the IF [NOT] EXISTS forms, local metadata statements
   while the remote is down, and the local rejection of external/virtual
   table writes.
9. EXPLAIN planning failures and EXPLAIN ANALYZE scan failures (client plan
   construction vs server-side execution).
10. Virtual stable with a REFERENCE child: SELECT / EXPLAIN over the child,
    SELECT over the stable, SHOW VTABLE VALIDATE FOR the stable, and the
    no-timestamp-primary-key constraint on CREATE VTABLE.
11. InfluxDB HTTP connect failures redact the token when a server or proxy
    echoes it in the HTTP error body, for both the options api_token and the
    password fallback credential sources.

Catalog: - Query:FederatedPushdown
Since: v3.5.0.0
Labels: common,ci
"""

import pytest

from new_test_framework.utils import tdLog, tdSql

from federated_query_common import (
    ExtSrcEnv,
    FederatedQueryCaseHelper,
    FederatedQueryTestMixin,
    TSDB_CODE_EXT_AUTH_FAILED,
    TSDB_CODE_EXT_DB_NOT_EXIST,
    TSDB_CODE_EXT_REMOTE_INTERNAL,
    TSDB_CODE_EXT_SOURCE_NOT_FOUND,
    TSDB_CODE_EXT_TABLE_NOT_EXIST,
    _code,
)

# Codes asserted by the statement-coverage cases below.  Resolved from
# taoserror.h at import time so a renumbering does not silently weaken them.
TSDB_CODE_EXT_SOURCE_WRITE_NOT_SUPPORTED = _code('TSDB_CODE_EXT_SOURCE_WRITE_NOT_SUPPORTED')
TSDB_CODE_TSC_INVALID_OPERATION = _code('TSDB_CODE_TSC_INVALID_OPERATION')
TSDB_CODE_EXT_NO_TS_PRIMARY_KEY = _code('TSDB_CODE_EXT_NO_TS_PRIMARY_KEY')


class TestFq25ErrorDetail(FederatedQueryTestMixin):
    """FQ-25: federated query errors carry the external source's diagnostics."""

    def setup_class(self):
        tdLog.debug(f"start to execute {__file__}")
        self.helper = FederatedQueryCaseHelper(__file__)
        self.helper.require_external_source_feature()
        ExtSrcEnv.ensure_env()

    # ------------------------------------------------------------------
    # Helpers
    # ------------------------------------------------------------------

    def _error_info(self):
        """Return the client-visible error text of the last tdSql.error()."""
        return tdSql.error_info or ""

    def _expect_remote_detail(self, sql, errno, required=()):
        """Run *sql* expecting *errno* and assert the remote detail suffix."""
        tdSql.error(sql, expectedErrno=errno)
        msg = self._error_info()
        tdLog.info(f"[FQ25] sql={sql} code={code_hex(errno)} error_info={msg}")
        for token in required:
            assert token in msg, f"expected '{token}' in error text: {msg}"
        return msg

    def _mysql_table(self, db, table="err_t", rows=3):
        values = ",".join(
            f"('2024-01-01 00:00:0{i}', {i + 1}, {(i + 1) * 1.5})" for i in range(rows)
        )
        ExtSrcEnv.mysql_exec_cfg(self._mysql_cfg(), db, [
            f"DROP TABLE IF EXISTS {table}",
            f"CREATE TABLE {table} (ts TIMESTAMP PRIMARY KEY, val INT, score DOUBLE)",
            f"INSERT INTO {table} VALUES {values}",
        ])

    def _mysql_rename_table(self, db, old, new):
        ExtSrcEnv.mysql_exec_cfg(self._mysql_cfg(), db, [
            f"RENAME TABLE {old} TO {new}",
        ])

    def _mysql_signal_view(self, db, table="err_t", view="err_bv", func="fq25_boom"):
        """Create a view whose column evaluation raises a remote SQL error.

        The view is a valid INFORMATION_SCHEMA object, so the metadata fetch
        succeeds; the error is raised only when the federated scan executes the
        remote SELECT.  This is how the scan-stage error text is exercised
        deterministically.
        """
        ExtSrcEnv.mysql_exec_cfg(self._mysql_cfg(), db, [
            f"DROP VIEW IF EXISTS {view}",
            f"DROP FUNCTION IF EXISTS {func}",
            (
                f"CREATE FUNCTION {func}() RETURNS INT DETERMINISTIC "
                f"BEGIN SIGNAL SQLSTATE '45000' SET MESSAGE_TEXT = 'fq25 boom'; RETURN 1; END"
            ),
            f"CREATE VIEW {view} AS SELECT ts, {func}() AS val FROM {table}",
        ])

    def _mysql_drop_signal_view(self, db, view="err_bv", func="fq25_boom"):
        ExtSrcEnv.mysql_exec_cfg(self._mysql_cfg(), db, [
            f"DROP VIEW IF EXISTS {view}",
            f"DROP FUNCTION IF EXISTS {func}",
        ])

    # ------------------------------------------------------------------
    # 1. External source management lifecycle
    # ------------------------------------------------------------------

    def test_fq25_01_external_source_lifecycle(self):
        """FQ25-001: management commands keep working and errors carry detail.

        CREATE/SHOW/ALTER/REFRESH/DROP EXTERNAL SOURCE do not contact the
        remote source by design, so no remote error can occur there.  The
        first query after each management change must surface the remote
        detail: wrong credentials after ALTER, success after ALTER back and
        REFRESH, and "source not found" after DROP.

        Catalog: - Query:FederatedPushdown

        Since: v3.5.0.0

        Labels: common,ci
        """
        src = "fq25_src_mgmt"
        ext_db = "fq25_mgmt_db"
        self._cleanup_src(src)
        ExtSrcEnv.mysql_drop_db_cfg(self._mysql_cfg(), ext_db)
        try:
            ExtSrcEnv.mysql_create_db_cfg(self._mysql_cfg(), ext_db)
            self._mysql_table(ext_db)
            cfg = self._mysql_cfg()
            self._mk_mysql_real(src, database=ext_db)

            # SHOW / information_schema reflect the created source
            tdSql.query("show external sources")
            assert any(row[0] == src for row in tdSql.queryResult), tdSql.queryResult
            tdSql.query(
                f"select source_name,type from information_schema.ins_ext_sources "
                f"where source_name = '{src}'")
            tdSql.checkRows(1)

            # Baseline query works and caches the schema in this client.
            tdSql.query(f"select count(*) from {src}.{ext_db}.err_t")
            tdSql.checkData(0, 0, 3)

            # ALTER to wrong credentials: the next query is an auth failure and
            # must carry MySQL's own errno / message.
            tdSql.execute(f"alter external source {src} set password='WRONG_FQ25_PW'")
            self._expect_remote_detail(
                f"select count(*) from {src}.{ext_db}.err_t",
                TSDB_CODE_EXT_AUTH_FAILED,
                required=("remote_code=1045", "Access denied"),
            )
            # DESCRIBE resolves metadata through the same path and must carry
            # the same detail.
            self._expect_remote_detail(
                f"describe {src}.{ext_db}.err_t",
                TSDB_CODE_EXT_AUTH_FAILED,
                required=("remote_code=1045", "Access denied"),
            )

            # ALTER back, then REFRESH: the source is usable again.
            tdSql.execute(
                f"alter external source {src} set user='{cfg.user}', password='{cfg.password}'")
            tdSql.query(f"select count(*) from {src}.{ext_db}.err_t")
            tdSql.checkData(0, 0, 3)
            tdSql.execute(f"refresh external source {src}")
            tdSql.query(f"select count(*) from {src}.{ext_db}.err_t")
            tdSql.checkData(0, 0, 3)

            # DROP: the source disappears from the catalog.
            tdSql.execute(f"drop external source {src}")
            tdSql.query(
                f"select source_name from information_schema.ins_ext_sources "
                f"where source_name = '{src}'")
            tdSql.checkRows(0)
            tdSql.error(f"select count(*) from {src}.{ext_db}.err_t",
                        expectedErrno=TSDB_CODE_EXT_SOURCE_NOT_FOUND)
        finally:
            self._cleanup_src(src)
            try:
                ExtSrcEnv.mysql_drop_db_cfg(self._mysql_cfg(), ext_db)
            except Exception:
                pass

    # ------------------------------------------------------------------
    # 2. Connect-stage failures
    # ------------------------------------------------------------------

    def test_fq25_02_connect_stage_detail(self):
        """FQ25-002: connect/auth failures expose the remote code and message.

        a) Wrong password -> MySQL 1045 Access denied
        b) Unknown database -> MySQL 1049 Unknown database (classified as
           EXT_TABLE_NOT_EXIST by the connector)

        Catalog: - Query:FederatedPushdown

        Since: v3.5.0.0

        Labels: common,ci
        """
        src = "fq25_src_conn"
        ext_db = "fq25_conn_db"
        missing_db = "fq25_no_such_db"
        self._cleanup_src(src)
        try:
            ExtSrcEnv.mysql_drop_db_cfg(self._mysql_cfg(), missing_db)
            ExtSrcEnv.mysql_create_db_cfg(self._mysql_cfg(), ext_db)
            self._mysql_table(ext_db)

            # a) wrong password
            self._mk_mysql_real(src, database=ext_db, password="WRONG_FQ25_PW")
            self._expect_remote_detail(
                f"select * from {src}.{ext_db}.err_t limit 1",
                TSDB_CODE_EXT_AUTH_FAILED,
                required=("source=fq25_src_conn", "type=mysql", "remote_code=1045",
                          "Access denied"),
            )

            # b) unknown database
            self._mk_mysql_real(src, database=missing_db)
            self._expect_remote_detail(
                f"select * from {src}.{missing_db}.t limit 1",
                TSDB_CODE_EXT_TABLE_NOT_EXIST,
                required=(f"source={src}", "type=mysql", "remote_code=1049", "Unknown database"),
            )
        finally:
            self._cleanup_src(src)
            try:
                ExtSrcEnv.mysql_drop_db_cfg(self._mysql_cfg(), ext_db)
            except Exception:
                pass

    # ------------------------------------------------------------------
    # 3. Metadata-stage failures
    # ------------------------------------------------------------------

    def test_fq25_03_metadata_stage_detail(self):
        """FQ25-003: schema resolution failures expose the remote detail.

        A missing external table is resolved through the catalog/connector
        path (not the scan path).  MySQL's metadata query returns an empty
        INFORMATION_SCHEMA result for a missing table rather than an error, so
        there is no remote code/message to carry; the error must still name the
        external source and its type.  Both SELECT and DESCRIBE follow it.

        Catalog: - Query:FederatedPushdown

        Since: v3.5.0.0

        Labels: common,ci
        """
        src = "fq25_src_meta"
        ext_db = "fq25_meta_db"
        self._cleanup_src(src)
        try:
            ExtSrcEnv.mysql_create_db_cfg(self._mysql_cfg(), ext_db)
            self._mysql_table(ext_db)
            self._mk_mysql_real(src, database=ext_db)

            # MySQL answers a metadata lookup for a missing table with an empty
            # INFORMATION_SCHEMA result, not with an error.  The remote source
            # therefore has no code/message to report; the detail must at least
            # identify the source and its type.
            self._expect_remote_detail(
                f"select * from {src}.{ext_db}.no_such_table limit 1",
                TSDB_CODE_EXT_TABLE_NOT_EXIST,
                required=(f"source={src}", "type=mysql"),
            )
            self._expect_remote_detail(
                f"describe {src}.{ext_db}.no_such_table",
                TSDB_CODE_EXT_TABLE_NOT_EXIST,
                required=(f"source={src}", "type=mysql"),
            )

            # The existing table still resolves normally afterwards.
            tdSql.query(f"select count(*) from {src}.{ext_db}.err_t")
            tdSql.checkData(0, 0, 3)
        finally:
            self._cleanup_src(src)
            try:
                ExtSrcEnv.mysql_drop_db_cfg(self._mysql_cfg(), ext_db)
            except Exception:
                pass

    # ------------------------------------------------------------------
    # 4. Scan-stage failures
    # ------------------------------------------------------------------

    def test_fq25_04_scan_stage_detail(self):
        """FQ25-004: query-time remote failures expose the remote detail.

        The view passed to the federated scan is metadata-valid but raises
        MySQL error 1644 ("fq25 boom") when the pushed-down SELECT runs, so the
        failure happens at the scan stage.  The client-visible text must carry
        the remote code and original message, not only the TDengine code.

        Catalog: - Query:FederatedPushdown

        Since: v3.5.0.0

        Labels: common,ci
        """
        src = "fq25_src_scan"
        ext_db = "fq25_scan_db"
        self._cleanup_src(src)
        try:
            ExtSrcEnv.mysql_create_db_cfg(self._mysql_cfg(), ext_db)
            self._mysql_table(ext_db)
            self._mysql_signal_view(ext_db)
            self._mk_mysql_real(src, database=ext_db)

            self._expect_remote_detail(
                f"select * from {src}.{ext_db}.err_bv limit 1",
                TSDB_CODE_EXT_REMOTE_INTERNAL,
                required=(f"source={src}", "type=mysql", "remote_code=1644", "fq25 boom"),
            )
        finally:
            self._cleanup_src(src)
            try:
                self._mysql_drop_signal_view(ext_db)
            except Exception:
                pass
            try:
                ExtSrcEnv.mysql_drop_db_cfg(self._mysql_cfg(), ext_db)
            except Exception:
                pass

    # ------------------------------------------------------------------
    # 5. USE <source>.<namespace>
    # ------------------------------------------------------------------

    def test_fq25_05_use_namespace_error(self):
        """FQ25-005: USE namespace validation reports the external namespace.

        MySQL's existence check succeeds with an empty result set for a
        missing schema, so the remote source returns no error; the client must
        still report the dedicated EXT_DB_NOT_EXIST code instead of a generic
        syntax error.

        Catalog: - Query:FederatedLocal

        Since: v3.5.0.0

        Labels: common,ci
        """
        src = "fq25_src_use"
        ext_db = "fq25_use_db"
        local_db = "fq25_use_local"
        self._cleanup_src(src)
        try:
            tdSql.execute(f"create database if not exists {local_db}")
            ExtSrcEnv.mysql_create_db_cfg(self._mysql_cfg(), ext_db)
            self._mysql_table(ext_db)
            self._mk_mysql_real(src, database=ext_db)

            # Valid namespace: USE succeeds and the source becomes active.
            tdSql.execute(f"use {src}.{ext_db}")
            tdSql.query(f"select count(*) from err_t")
            tdSql.checkData(0, 0, 3)
            tdSql.execute(f"use {local_db}")

            # Unknown namespace: dedicated code, not a generic parser error.
            tdSql.error(f"use {src}.fq25_no_such_ns",
                        expectedErrno=TSDB_CODE_EXT_DB_NOT_EXIST)
            msg = self._error_info()
            tdLog.info(f"[FQ25] USE unknown namespace error_info={msg}")
            assert "database or schema not found" in msg, msg
            assert f"source={src}" in msg, msg
            assert "type=mysql" in msg, msg
            tdSql.execute(f"use {local_db}")
        finally:
            tdSql.execute(f"use {local_db}")
            self._cleanup_src(src)
            try:
                ExtSrcEnv.mysql_drop_db_cfg(self._mysql_cfg(), ext_db)
            except Exception:
                pass
            tdSql.execute(f"drop database if exists {local_db}")

    # ------------------------------------------------------------------
    # 6. Virtual table flow
    # ------------------------------------------------------------------

    def _prepare_virtual_table(self, vdb, src, ext_db, vtable="vt_err"):
        tdSql.execute(f"drop database if exists {vdb}")
        tdSql.execute(f"create database {vdb}")
        tdSql.execute(
            f"create stable {vdb}.vstb (ts timestamp, v_val int, v_score double) "
            f"tags(vg int) virtual 1")
        tdSql.execute(
            f"create vtable {vdb}.{vtable} ("
            f"v_val from {src}.{ext_db}.err_t.val, "
            f"v_score from {src}.{ext_db}.err_t.score"
            f") using {vdb}.vstb tags(1)")

    def _prepare_reference_vtable(self, vdb, src, ext_db, vtable="vt_ref", remote_table="err_t"):
        """Create a vtable whose external source is declared with REFERENCE.

        The REFERENCE form is the one resolved at runtime and validated by
        SHOW VTABLE VALIDATE, so it exercises the external metadata fetch in
        both the planner and the system-table scan.
        """
        tdSql.execute(f"drop vtable if exists {vdb}.{vtable}")
        tdSql.execute(
            f"create vtable {vdb}.{vtable} ("
            f"ts timestamp, "
            f"v_val int from r.val, "
            f"v_score double from r.score"
            f") reference r as {src}.{ext_db}.{remote_table} timestamp ts")

    def _validation_rows(self, table):
        tdSql.query(f"show vtable validate for {table}")
        names = [column[0].lower() for column in tdSql.cursor.description]
        return [dict(zip(names, row)) for row in tdSql.queryResult]

    def test_fq25_06_virtual_table_flow(self):
        """FQ25-006: virtual table lifecycle over an external source.

        CREATE VTABLE resolves the external schema, SELECT / DESCRIBE read it,
        SHOW VTABLE VALIDATE reports no failure, and CREATE VTABLE against a
        missing external table reports the remote detail.

        Catalog: - Query:FederatedPushdown

        Since: v3.5.0.0

        Labels: common,ci
        """
        vdb = "fq25_vt_db"
        src = "fq25_vt_src"
        ext_db = "fq25_vt_ext"
        self._cleanup_src(src)
        try:
            ExtSrcEnv.mysql_create_db_cfg(self._mysql_cfg(), ext_db)
            self._mysql_table(ext_db)
            self._mk_mysql_real(src, database=ext_db)
            self._prepare_virtual_table(vdb, src, ext_db)

            tdSql.query(f"select v_val, v_score from {vdb}.vt_err order by ts")
            tdSql.checkRows(3)
            tdSql.checkData(0, 0, 1)
            tdSql.checkData(2, 0, 3)

            tdSql.query(f"describe {vdb}.vt_err")
            cols = [row[0] for row in tdSql.queryResult]
            assert "v_val" in cols and "v_score" in cols, cols

            rows = self._validation_rows(f"{vdb}.vt_err")
            assert rows, "SHOW VTABLE VALIDATE returned no rows"
            assert all(row["err_code"] == 0 for row in rows), rows

            # The REFERENCE declaration form is the runtime-resolved one; its
            # creation, query and validation must work the same way.
            self._prepare_reference_vtable(vdb, src, ext_db)
            tdSql.query(f"select v_val from {vdb}.vt_ref order by ts")
            tdSql.checkRows(3)
            ref_rows = self._validation_rows(f"{vdb}.vt_ref")
            assert ref_rows, "SHOW VTABLE VALIDATE returned no rows for vt_ref"
            assert all(row["err_code"] == 0 for row in ref_rows), ref_rows

            # CREATE VTABLE against a missing external table: the metadata
            # lookup fails and the error must at least name the external source
            # and its type (MySQL reports "not found" as an empty result, so it
            # has no remote code/message of its own).
            self._expect_remote_detail(
                f"create vtable {vdb}.vt_missing ("
                f"v_val from {src}.{ext_db}.no_such_table.val"
                f") using {vdb}.vstb tags(9)",
                TSDB_CODE_EXT_TABLE_NOT_EXIST,
                required=(f"source={src}", "type=mysql"),
            )
        finally:
            tdSql.execute(f"drop database if exists {vdb}")
            self._cleanup_src(src)
            try:
                ExtSrcEnv.mysql_drop_db_cfg(self._mysql_cfg(), ext_db)
            except Exception:
                pass

    def test_fq25_07_virtual_table_break_detail(self):
        """FQ25-007: virtual table failures report the external source detail.

        Uses the REFERENCE declaration form, which is resolved at runtime and
        validated by SHOW VTABLE VALIDATE.  After the referenced remote table
        disappears:
          a) SELECT on the vtable carries the external source detail;
          b) DESCRIBE still works (local metadata) and must not be broken by
             the remote failure;
          c) SHOW VTABLE VALIDATE reports the detail in err_msg, not only a
             bare error code;
          d) ALTER VTABLE ADD REFERENCE records the declaration without
             contacting the remote source, and the validation path keeps
             reporting the detail afterwards.
        MySQL reports the missing table as an empty metadata result, so the
        detail names the source/type; when the failure happens on the scan path
        its 1146 code/message is carried as well.

        Catalog: - Query:FederatedPushdown

        Since: v3.5.0.0

        Labels: common,ci
        """
        vdb = "fq25_vtb_db"
        src = "fq25_vtb_src"
        ext_db = "fq25_vtb_ext"
        self._cleanup_src(src)
        tdSql.execute(f"drop database if exists {vdb}")
        try:
            ExtSrcEnv.mysql_create_db_cfg(self._mysql_cfg(), ext_db)
            self._mysql_table(ext_db)
            self._mk_mysql_real(src, database=ext_db)
            tdSql.execute(f"create database {vdb}")
            self._prepare_reference_vtable(vdb, src, ext_db)
            tdSql.query(f"select v_val from {vdb}.vt_ref order by ts")
            tdSql.checkRows(3)

            self._mysql_rename_table(ext_db, "err_t", "err_t_bak")
            try:
                # MySQL reports the missing table as an empty metadata result,
                # so the detail names the source/type; if the scan path is the
                # one that fails, its 1146 code/message is carried instead.
                select_msg = self._expect_remote_detail(
                    f"select count(*) from {vdb}.vt_ref",
                    TSDB_CODE_EXT_TABLE_NOT_EXIST,
                    required=(f"source={src}", "type=mysql"),
                )
                assert "remote_code=" not in select_msg or "remote_code=1146" in select_msg, select_msg

                # DESCRIBE is a local metadata operation: it must keep working
                # while the remote source is unavailable.
                tdSql.query(f"describe {vdb}.vt_ref")
                cols = [row[0] for row in tdSql.queryResult]
                assert "v_val" in cols and "v_score" in cols, cols

                # ALTER VTABLE ADD REFERENCE only records the declaration; it
                # does not contact the remote source.  The command must still
                # succeed and leave the validation path reporting the detail.
                tdSql.execute(
                    f"alter vtable {vdb}.vt_ref add reference bad "
                    f"as {src}.{ext_db}.err_t timestamp ts")
                rows = self._validation_rows(f"{vdb}.vt_ref")
                failures = [row for row in rows if row["err_code"] != 0]
                assert failures, rows
                details = " ".join(str(row["err_msg"]) for row in failures)
                assert f"source={src}" in details, details

                # SHOW VTABLE VALIDATE keeps its row-based contract: the
                # failure is reported in err_code / err_msg.
                rows = self._validation_rows(f"{vdb}.vt_ref")
                failures = [row for row in rows if row["err_code"] != 0]
                assert failures, rows
                details = " ".join(str(row["err_msg"]) for row in failures)
                tdLog.info(f"[FQ25] SHOW VTABLE VALIDATE err_msg={details}")
                assert f"source={src}" in details, details
                assert "type=mysql" in details, details
                assert "remote_code=" not in details or "remote_code=1146" in details, details
            finally:
                self._mysql_rename_table(ext_db, "err_t_bak", "err_t")

            tdSql.query(f"select v_val from {vdb}.vt_ref order by ts")
            tdSql.checkRows(3)
        finally:
            tdSql.execute(f"drop database if exists {vdb}")
            self._cleanup_src(src)
            try:
                ExtSrcEnv.mysql_drop_db_cfg(self._mysql_cfg(), ext_db)
            except Exception:
                pass

    # ------------------------------------------------------------------
    # 7. Other source types: connect-stage detail
    # ------------------------------------------------------------------

    def _require_service(self, service):
        if service not in ExtSrcEnv.required_services():
            pytest.skip(f"{service} is not in FQ_REQUIRED_SERVICES")

    def test_fq25_08_pg_auth_detail(self):
        """FQ25-008: a PostgreSQL auth failure carries its detail.

        A non-existent role is rejected at connect time.  The exact libpq
        message depends on pg_hba.conf: trust authentication reports
        FATAL "role ... does not exist", while password authentication
        reports FATAL "password authentication failed for user ...".  Both
        name the role; SQLSTATE 28000 is not available at connect time.

        Catalog: - Query:FederatedPushdown

        Since: v3.5.0.0

        Labels: common,ci
        """
        self._require_service("pg")
        p_src = "fq25_conn_p"
        p_db = "fq25_conn_p_db"
        self._cleanup_src(p_src)
        try:
            ExtSrcEnv.pg_create_db_cfg(self._pg_cfg(), p_db)
            cfg = self._pg_cfg()
            tdSql.execute(
                f"create external source {p_src} "
                f"type='postgresql' host='{cfg.host}' port={cfg.port} "
                f"user='fq25_no_such_role' password='irrelevant' "
                f"database={p_db} schema=public")
            self._expect_remote_detail(
                f"select 1 from {p_src}.t",
                TSDB_CODE_EXT_AUTH_FAILED,
                required=("type=postgresql", "fq25_no_such_role"),
            )
        finally:
            self._cleanup_src(p_src)
            try:
                ExtSrcEnv.pg_drop_db_cfg(self._pg_cfg(), p_db)
            except Exception:
                pass

    def test_fq25_09_sqlserver_auth_detail(self):
        """FQ25-009: a SQL Server login failure carries native error 18456.

        The login error is raised by the driver before any statement runs; the
        driver's diagnostic record is captured at connect time and reaches the
        client together with the TDengine code.

        Catalog: - Query:FederatedPushdown

        Since: v3.5.0.0

        Labels: common,ci
        """
        self._require_service("sqlserver")
        s_src = "fq25_conn_s"
        s_db = "fq25_conn_s_db"
        self._cleanup_src(s_src)
        try:
            ExtSrcEnv.sqlserver_create_db(s_db)
            self._mk_sqlserver_real(s_src, database=s_db, schema="dbo",
                                    password="WRONG_FQ25_PW")
            self._expect_remote_detail(
                f"select 1 from {s_src}.t",
                TSDB_CODE_EXT_AUTH_FAILED,
                required=("type=sqlserver", "remote_code=18456"),
            )
        finally:
            self._cleanup_src(s_src)
            try:
                ExtSrcEnv.sqlserver_drop_db(s_db)
            except Exception:
                pass

    def test_fq25_10_oracle_auth_detail(self):
        """FQ25-010: an Oracle login failure carries ORA-01017.

        The login error is raised by the driver before any statement runs; the
        driver's diagnostic record is now captured at connect time and reaches
        the client together with the TDengine code.

        Catalog: - Query:FederatedPushdown

        Since: v3.5.0.0

        Labels: common,ci
        """
        self._require_service("oracle")
        o_src = "fq25_conn_o"
        o_cfg = self._oracle_cfg()
        self._cleanup_src(o_src)
        try:
            self._mk_oracle_real(o_src, database=o_cfg.service,
                                 schema=o_cfg.user.upper(),
                                 password="WRONG_FQ25_PW")
            self._expect_remote_detail(
                f"select 1 from {o_src}.t",
                TSDB_CODE_EXT_AUTH_FAILED,
                required=("type=oracle", "remote_code=1017", "ORA-01017"),
            )
        finally:
            self._cleanup_src(o_src)

    def test_fq25_11_influx_auth_detail(self):
        """FQ25-011: an InfluxDB authentication failure carries the remote detail.

        InfluxDB reports an invalid API token through the Flight SQL status.
        The connector maps that to the authentication-failed TDengine code and
        the client error must include the source identity and the remote
        message, without echoing the token itself.

        Catalog: - Query:FederatedPushdown

        Since: v3.5.0.0

        Labels: common,ci
        """
        self._require_service("influx")
        src = "fq25_influx_src"
        ext_db = "fq25_influx_db"
        table = "fq25_cpu"
        cfg = self._influx_cfg()
        self._cleanup_src(src)
        try:
            ExtSrcEnv.influx_create_db_cfg(cfg, ext_db)
            ExtSrcEnv.influx_write_cfg(
                cfg, ext_db, [f"{table},host=h1 value=1i 1704067200000000000"])
            bad_token = "fq25_invalid_token"
            tdSql.execute(
                self._mk_influx_source_sql(
                    src, cfg.host, cfg.port, bad_token, database=ext_db))
            msg = self._expect_remote_detail(
                f"select * from {src}.{table}",
                TSDB_CODE_EXT_AUTH_FAILED,
                required=(f"source={src}", "type=influxdb"),
            )
            assert bad_token not in msg, f"api token leaked in error text: {msg}"
            assert "remote_message=" in msg, f"missing remote message: {msg}"
        finally:
            self._cleanup_src(src)
            try:
                ExtSrcEnv.influx_drop_db_cfg(cfg, ext_db)
            except Exception:
                pass

    def test_fq25_15_influx_http_token_redaction(self):
        """FQ25-015: HTTP connect errors redact an echoed InfluxDB token.

        An InfluxDB server or an authentication proxy may echo the Authorization
        bearer token in a short HTTP 401/403 body. The connect-stage error detail
        must keep the diagnostic text while replacing every token occurrence with
        the redaction marker. Covers both credential sources: options api_token
        and the password fallback.

        Catalog: - Query:FederatedPushdown

        Since: v3.5.0.0

        Labels: common,ci
        """
        from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
        import threading

        for src, use_api_token in (("fq25_influx_red_opt", True),
                                   ("fq25_influx_red_pwd", False)):
            token = "fq25_echo_api_token" if use_api_token else "fq25_echo_pwd_token"

            class Handler(BaseHTTPRequestHandler):
                def log_message(self, *args):
                    pass

                def do_POST(self):
                    length = int(self.headers.get("Content-Length") or 0)
                    if length:
                        self.rfile.read(length)
                    body = f'{{"error":"invalid token {token} (Bearer {token})"}}'.encode()
                    self.send_response(401)
                    self.send_header("Content-Type", "application/json")
                    self.send_header("Content-Length", str(len(body)))
                    self.end_headers()
                    self.wfile.write(body)

            self._cleanup_src(src)
            server = ThreadingHTTPServer(("127.0.0.1", 0), Handler)
            server.daemon_threads = True
            thread = threading.Thread(target=server.serve_forever, daemon=True)
            thread.start()
            try:
                port = server.server_port
                if use_api_token:
                    options = f"'api_token'='{token}','protocol'='http'"
                    password = ""
                else:
                    options = "'protocol'='http'"
                    password = token
                tdSql.execute(
                    f"create external source {src} type='influxdb' "
                    f"host='127.0.0.1' port={port} user='u' password='{password}' "
                    f"database=fq25_redact_db options({options})")
                msg = self._expect_remote_detail(
                    f"select * from {src}.t",
                    TSDB_CODE_EXT_AUTH_FAILED,
                    required=(f"source={src}", "type=influxdb", "remote_message="),
                )
                assert token not in msg, f"api token leaked in error text: {msg}"
                assert "***" in msg, f"expected redacted token marker: {msg}"
                assert "invalid token" in msg, f"diagnostic text lost: {msg}"
            finally:
                self._cleanup_src(src)
                server.shutdown()
                server.server_close()
                thread.join(timeout=5)
                assert not thread.is_alive(), "mock HTTP server did not stop"


    # ------------------------------------------------------------------
    # 8. Statement matrix: client-local commands and local write denials
    # ------------------------------------------------------------------

    def _cap_rows(self, src):
        tdSql.query(f"show external source {src} capability")
        return [tuple(row) for row in tdSql.queryResult]

    def _has_cap(self, src, kind, value):
        return any(row[0] == kind and row[1] == value for row in self._cap_rows(src))

    def _expect_message(self, sql, errno, required=()):
        tdSql.error(sql, expectedErrno=errno)
        msg = self._error_info()
        tdLog.info(f"[FQ25] sql={sql} code={code_hex(errno)} error_info={msg}")
        for token in required:
            assert token in msg, f"expected '{token}' in error text: {msg}"
        return msg

    def test_fq25_12_client_statement_matrix(self):
        """FQ25-012: external-source statements that run on the client.

        Covers the client-local catalog commands and the local rejection of
        writes against external/virtual tables.  None of these statements
        contacts the remote source, so the assertions check command success,
        the catalog capability state, and that a rejected write leaves the
        remote table untouched.  Local metadata statements must keep working
        while the remote table is unavailable.

        Catalog: - Query:FederatedPushdown

        Since: v3.5.0.0

        Labels: common,ci
        """
        src = "fq25_stmt_src"
        tmp_src = "fq25_stmt_tmp"
        missing_src = "fq25_stmt_missing"
        ext_db = "fq25_stmt_db"
        vdb = "fq25_stmt_vdb"
        mysql_cfg = self._mysql_cfg()
        self._cleanup_src(src, tmp_src)
        tdSql.execute(f"drop database if exists {vdb}")
        try:
            ExtSrcEnv.mysql_create_db_cfg(mysql_cfg, ext_db)
            self._mysql_table(ext_db)
            self._mk_mysql_real(src, database=ext_db)

            # Server-side (mnode) management statements.
            tdSql.query("show external sources")
            assert any(row[0] == src for row in tdSql.queryResult), tdSql.queryResult
            tdSql.query(f"describe external source {src}")
            tdSql.checkRows(1)
            tdSql.execute(
                f"create external source if not exists {tmp_src} type='mysql' "
                f"host='{mysql_cfg.host}' port={mysql_cfg.port} user='{mysql_cfg.user}' "
                f"password='{mysql_cfg.password}' database='{ext_db}'")
            tdSql.execute(
                f"create external source if not exists {tmp_src} type='mysql' "
                f"host='{mysql_cfg.host}' port={mysql_cfg.port} user='{mysql_cfg.user}' "
                f"password='{mysql_cfg.password}' database='{ext_db}'")
            tdSql.execute(f"drop external source if exists {tmp_src}")
            tdSql.execute(f"drop external source if exists {tmp_src}")

            # Client-local capability commands: DISABLE adds a row, ENABLE and
            # RESET QUERY CACHE remove it.  Values are normalized by the client
            # ('=' -> EQUAL, 'INT' stays upper case).
            assert self._cap_rows(src) == [], self._cap_rows(src)
            tdSql.execute(f"alter external source {src} disable clause 'ORDER'")
            assert self._has_cap(src, "CLAUSE", "ORDER"), self._cap_rows(src)
            tdSql.execute(f"alter external source {src} enable clause 'ORDER'")
            assert not self._has_cap(src, "CLAUSE", "ORDER"), self._cap_rows(src)

            tdSql.execute(f"alter external source {src} disable function upper")
            assert self._has_cap(src, "FUNCTION", "upper"), self._cap_rows(src)
            tdSql.execute(f"alter external source {src} enable function upper")
            assert not self._has_cap(src, "FUNCTION", "upper"), self._cap_rows(src)

            tdSql.execute(f"alter external source {src} disable type 'INT'")
            assert self._has_cap(src, "TYPE", "INT"), self._cap_rows(src)
            tdSql.execute(f"alter external source {src} enable type 'INT'")
            assert not self._has_cap(src, "TYPE", "INT"), self._cap_rows(src)

            tdSql.execute(f"alter external source {src} disable operator '='")
            assert self._has_cap(src, "OPERATOR", "EQUAL"), self._cap_rows(src)
            tdSql.execute(f"alter external source {src} enable operator '='")
            assert not self._has_cap(src, "OPERATOR", "EQUAL"), self._cap_rows(src)

            # IF EXISTS on a missing source is a successful no-op in the client.
            tdSql.execute(f"alter external source if exists {missing_src} disable clause 'ORDER'")

            tdSql.execute(f"alter external source {src} disable clause 'ORDER'")
            tdSql.execute(f"reset query cache for external source {src}")
            assert self._cap_rows(src) == [], self._cap_rows(src)
            tdSql.execute("reset query cache")

            # Virtual-table fixture for the local metadata statements.
            tdSql.execute(f"create database {vdb}")
            tdSql.execute(
                f"create stable {vdb}.vst (ts timestamp, v_val int) tags(vg int) virtual 1")
            tdSql.execute(
                f"create vtable {vdb}.vt (v_val from {src}.{ext_db}.err_t.val) "
                f"using {vdb}.vst tags(1)")
            tdSql.query(f"select v_val from {vdb}.vt order by ts")
            tdSql.checkRows(3)

            # The remote table disappears: local metadata statements must keep
            # working because they never dial the remote source.
            self._mysql_rename_table(ext_db, "err_t", "err_t_bak")
            try:
                tdSql.query(f"describe external source {src}")
                tdSql.checkRows(1)
                tdSql.query(f"show create vtable {vdb}.vt")
                tdSql.checkRows(1)
                tdSql.query(f"show {vdb}.vtables")
                assert any(row[0] == "vt" for row in tdSql.queryResult), tdSql.queryResult
                tdSql.query(f"describe {vdb}.vt")
                cols = [row[0] for row in tdSql.queryResult]
                assert "v_val" in cols, cols
                tdSql.query("show vtable inherits")
            finally:
                self._mysql_rename_table(ext_db, "err_t_bak", "err_t")

            # Writes and DDL against an external namespace are rejected by the
            # parser before any remote call.  The remote table must be intact
            # afterwards.
            for sql in (
                f"insert into {src}.{ext_db}.err_t values (1704067200000, 9, 9.0)",
                f"create table {src}.{ext_db}.new_t (ts timestamp, v int)",
                f"create stable {src}.{ext_db}.new_st (ts timestamp, v int) tags(t int)",
                f"drop table {src}.{ext_db}.err_t",
                f"alter table {src}.{ext_db}.err_t add column c int",
            ):
                self._expect_message(
                    sql, TSDB_CODE_EXT_SOURCE_WRITE_NOT_SUPPORTED,
                    required=("not supported on external source table",))

            # DELETE currently fails before the external write guard; assert it
            # is rejected and, more importantly, that the remote table survives.
            tdSql.error(f"delete from {src}.{ext_db}.err_t where val = 1")
            tdSql.query(f"select count(*) from {src}.{ext_db}.err_t")
            tdSql.checkData(0, 0, 3)

            # A virtual table is read-only; the rejection is local and explicit.
            self._expect_message(
                f"insert into {vdb}.vt (ts, v_val) values (1704067200000, 1)",
                TSDB_CODE_TSC_INVALID_OPERATION,
                required=("Virtual table cannot be written",))
        finally:
            tdSql.execute(f"drop database if exists {vdb}")
            self._cleanup_src(src, tmp_src)
            try:
                ExtSrcEnv.mysql_drop_db_cfg(mysql_cfg, ext_db)
            except Exception:
                pass

    # ------------------------------------------------------------------
    # 9. EXPLAIN: client planning vs server-side execution
    # ------------------------------------------------------------------

    def test_fq25_13_explain_flow(self):
        """FQ25-013: EXPLAIN covers both planning and execution failures.

        a) EXPLAIN on a missing external table fails while the client builds
           the plan and carries the metadata-stage detail.
        b) EXPLAIN on a metadata-valid view succeeds without executing it.
        c) EXPLAIN ANALYZE executes the pushed-down SQL on the server; the
           scan-stage error must carry MySQL's 1644 text.

        Catalog: - Query:FederatedPushdown

        Since: v3.5.0.0

        Labels: common,ci
        """
        src = "fq25_explain_src"
        ext_db = "fq25_explain_db"
        self._cleanup_src(src)
        try:
            ExtSrcEnv.mysql_create_db_cfg(self._mysql_cfg(), ext_db)
            self._mysql_table(ext_db)
            self._mysql_signal_view(ext_db)
            self._mk_mysql_real(src, database=ext_db)

            self._expect_remote_detail(
                f"explain select * from {src}.{ext_db}.no_such_table",
                TSDB_CODE_EXT_TABLE_NOT_EXIST,
                required=(f"source={src}", "type=mysql"),
            )

            tdSql.query(f"explain select * from {src}.{ext_db}.err_bv")
            assert tdSql.queryRows > 0, "EXPLAIN returned no plan rows"

            self._expect_remote_detail(
                f"explain analyze select * from {src}.{ext_db}.err_bv",
                TSDB_CODE_EXT_REMOTE_INTERNAL,
                required=(f"source={src}", "type=mysql", "remote_code=1644", "fq25 boom"),
            )
        finally:
            self._cleanup_src(src)
            try:
                self._mysql_drop_signal_view(ext_db)
            except Exception:
                pass
            try:
                ExtSrcEnv.mysql_drop_db_cfg(self._mysql_cfg(), ext_db)
            except Exception:
                pass

    # ------------------------------------------------------------------
    # 10. Virtual stable flow and vtable DDL constraints
    # ------------------------------------------------------------------

    def test_fq25_14_vstable_flow(self):
        """FQ25-014: virtual-stable queries and validation report the detail.

        The virtual stable has a REFERENCE child, which is resolved at runtime:
          a) SELECT over the virtual stable carries the external detail when
             the remote table disappears;
          b) SHOW VTABLE VALIDATE FOR <vstable> reports the same detail in
             err_code/err_msg (server-side system scan);
          c) EXPLAIN over the virtual stable fails during planning with the
             detail;
          d) DESCRIBE and SHOW CREATE VTABLE remain local and keep working;
          e) CREATE VTABLE over a remote view without a timestamp primary key
             is rejected with the dedicated constraint code.
        The remote table is restored and the query succeeds again.

        Catalog: - Query:FederatedPushdown

        Since: v3.5.0.0

        Labels: common,ci
        """
        src = "fq25_vst_src"
        ext_db = "fq25_vst_db"
        vdb = "fq25_vst_vdb"
        self._cleanup_src(src)
        tdSql.execute(f"drop database if exists {vdb}")
        try:
            ExtSrcEnv.mysql_create_db_cfg(self._mysql_cfg(), ext_db)
            self._mysql_table(ext_db)
            ExtSrcEnv.mysql_exec_cfg(self._mysql_cfg(), ext_db, [
                "DROP VIEW IF EXISTS err_v",
                "CREATE VIEW err_v AS SELECT ts, val FROM err_t",
            ])
            self._mk_mysql_real(src, database=ext_db)

            tdSql.execute(f"create database {vdb}")
            tdSql.execute(
                f"create stable {vdb}.vst (ts timestamp, v_val int) tags(vg int) virtual 1")
            tdSql.execute(
                f"create vtable {vdb}.vtr (v_val from r.val) "
                f"using {vdb}.vst tags(1) "
                f"reference r as {src}.{ext_db}.err_t timestamp ts")
            tdSql.query(f"select v_val from {vdb}.vst order by ts")
            tdSql.checkRows(3)
            tdSql.query(f"show {vdb}.vtables")
            assert any(row[0] == "vtr" for row in tdSql.queryResult), tdSql.queryResult
            rows = self._validation_rows(f"{vdb}.vst")
            assert rows and all(row["err_code"] == 0 for row in rows), rows

            # A view has no timestamp primary key: the vtable declaration is
            # rejected with the dedicated constraint code.
            self._expect_message(
                f"create vtable {vdb}.vt_nopk (v_val from {src}.{ext_db}.err_v.val) "
                f"using {vdb}.vst tags(2)",
                TSDB_CODE_EXT_NO_TS_PRIMARY_KEY,
                required=("timestamp primary key",))

            self._mysql_rename_table(ext_db, "err_t", "err_t_bak")
            try:
                self._expect_remote_detail(
                    f"select v_val from {vdb}.vst",
                    TSDB_CODE_EXT_TABLE_NOT_EXIST,
                    required=(f"source={src}", "type=mysql"),
                )
                self._expect_remote_detail(
                    f"explain select v_val from {vdb}.vtr",
                    TSDB_CODE_EXT_TABLE_NOT_EXIST,
                    required=(f"source={src}", "type=mysql"),
                )
                # EXPLAIN over the virtual stable itself only builds the plan;
                # the external metadata is resolved when the query executes.
                tdSql.query(f"explain select v_val from {vdb}.vst")
                assert tdSql.queryRows > 0, "EXPLAIN over the virtual stable returned no plan rows"

                rows = self._validation_rows(f"{vdb}.vst")
                failures = [row for row in rows if row["err_code"] != 0]
                assert failures, rows
                details = " ".join(str(row["err_msg"]) for row in failures)
                tdLog.info(f"[FQ25] vstable SHOW VTABLE VALIDATE err_msg={details}")
                assert f"source={src}" in details, details
                assert "type=mysql" in details, details

                tdSql.query(f"describe {vdb}.vtr")
                cols = [row[0] for row in tdSql.queryResult]
                assert "v_val" in cols, cols
                tdSql.query(f"show create vtable {vdb}.vtr")
                tdSql.checkRows(1)
            finally:
                self._mysql_rename_table(ext_db, "err_t_bak", "err_t")

            tdSql.query(f"select v_val from {vdb}.vst order by ts")
            tdSql.checkRows(3)
        finally:
            tdSql.execute(f"drop database if exists {vdb}")
            self._cleanup_src(src)
            try:
                ExtSrcEnv.mysql_exec_cfg(self._mysql_cfg(), ext_db, ["DROP VIEW IF EXISTS err_v"])
                ExtSrcEnv.mysql_drop_db_cfg(self._mysql_cfg(), ext_db)
            except Exception:
                pass


def code_hex(code):
    """Render a TDengine error code the same way the client prints it."""
    return f"0x{code:08x}"

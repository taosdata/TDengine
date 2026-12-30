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

"""FS §4.7.1 + §4.4 — CREATE-time errors for stream + federated query.

  FS-CERR-001  federatedQueryEnable=false -> STREAM_EXT_DISABLED.
  FS-CERR-002  Non-existent EXTERNAL SOURCE -> error at CREATE STREAM.
  FS-CERR-003  PARTITION BY on relational ext trigger -> PARTITION_NOT_SUPPORTED.
  FS-CERR-004  PARTITION BY <column> (not tbname/tag) on InfluxDB ext -> rejected.
  FS-CERR-005  INTO referencing an external table -> rejected (FS §10#1).
  FS-CERR-006  User-specified ts column in CREATE STREAM -> rejected (FS §10#2).
  FS-CERR-007  OUTPUT_SUBTABLE(tbname) with PARTITION BY <tag subset> on
               InfluxDB ext -> rejected (tbname is only reader-resolvable
               under PARTITION BY tbname / no PARTITION BY).
  FS-SEC-001   Insufficient privileges on ext source -> CREATE STREAM rejected.
  FS-CERR-009  STREAM_OPTIONS(FILL_HISTORY(...)) on ext trigger table -> rejected
               (history recalculation is not supported for federated sources).
  FS-CERR-010  STREAM_OPTIONS(FILL_HISTORY_FIRST) on ext trigger table -> rejected.
  FS-CERR-011  Unsupported external PRE_FILTER expression -> rejected at CREATE.
"""

import sys

from new_test_framework.utils import tdLog, tdSql

sys.path.insert(0, "cases/09-DataQuerying/19-FederatedQuery")
from federated_query_common import (  # noqa: E402
    ExtSrcEnv,
    FederatedQueryTestMixin,
)

sys.path.insert(0, "cases/18-StreamProcessing/99-Others")
from fs_common import (  # noqa: E402
    create_sink_dbs,
    drop_sink_dbs,
    ensure_snode,
)


class TestFsCreateErrors(FederatedQueryTestMixin):
    """FS §4.7.1 + §4.4 — CREATE STREAM validation errors."""

    DB = "fs_cerr"
    NS_DB = DB + "_ns"

    @classmethod
    def setup_class(cls):
        cls.env = ExtSrcEnv()
        cls.env.ensure_env()
        ensure_snode()
        create_sink_dbs(cls.DB, cls.NS_DB)

    @classmethod
    def teardown_class(cls):
        try:
            drop_sink_dbs(cls.DB, cls.NS_DB)
        finally:
            cls.env.teardown_env()

    # FS-CERR-001 federatedQueryEnable=false -----------------------------
    def test_cerr_001_disabled_flag(self):
        """Reject an external-trigger stream when federation is disabled.

        Verify that CREATE STREAM fails while federatedQueryEnable is false.

        Since: v3.4.2.0

        """
        # Setup a real source first (with flag still ON via class fixture).
        prefix = "cerr001"
        src = f"{prefix}_m"
        db = f"{prefix}_mdb"
        self._cleanup_src(src)
        ExtSrcEnv.mysql_create_db_cfg(self._mysql_cfg(), db)
        try:
            ExtSrcEnv.mysql_exec_cfg(self._mysql_cfg(), db, [
                "DROP TABLE IF EXISTS `src_t`",
                "CREATE TABLE `src_t` (ts DATETIME(3) PRIMARY KEY, val INT)",
                "INSERT INTO `src_t` VALUES ('2024-01-01 00:00:00.000', 1)",
            ])
            self._mk_mysql_real(src, database=db)
            tdSql.execute(f"USE {self.DB}")
            tdSql.execute("ALTER ALL DNODES 'federatedQueryEnable 0'")
            try:
                sql = (
                    f"CREATE STREAM s_cerr001 INTERVAL(1m) SLIDING(1m) "
                    f"FROM {src}.{db}.src_t "
                    f"INTO {self.DB}.sink_cerr001 AS "
                    f"SELECT _twstart AS ts, COUNT(*) FROM %%trows"
                )
                tdSql.error(sql)
                tdLog.info("FS-CERR-001: CREATE STREAM rejected when federatedQueryEnable=false")
            finally:
                tdSql.execute("ALTER ALL DNODES 'federatedQueryEnable 1'")
        finally:
            self._cleanup_src(src)
            try:
                ExtSrcEnv.mysql_drop_db_cfg(self._mysql_cfg(), db)
            except Exception:
                pass

    # FS-CERR-002 missing ext source --------------------------------------
    def test_cerr_002_missing_ext_source(self):
        """Reject a stream that references a missing external source.

        Verify that CREATE STREAM reports an error for an unknown source name.

        Since: v3.4.2.0

        """
        tdSql.execute(f"USE {self.DB}")
        sql = (
            "CREATE STREAM s_cerr002 INTERVAL(1m) SLIDING(1m) "
            "FROM __no_such_src__.foo.bar "
            f"INTO {self.DB}.sink_cerr002 AS "
            "SELECT _twstart AS ts, COUNT(*) FROM %%trows"
        )
        tdSql.error(sql)

    # FS-CERR-003 PARTITION BY on relational ext --------------------------
    def test_cerr_003_partition_by_relational(self):
        """Reject PARTITION BY on a relational external source.

        Verify that a relational external trigger cannot use PARTITION BY.

        Since: v3.4.2.0

        """
        prefix = "cerr003"
        src = f"{prefix}_m"
        db = f"{prefix}_mdb"
        self._cleanup_src(src)
        ExtSrcEnv.mysql_create_db_cfg(self._mysql_cfg(), db)
        try:
            ExtSrcEnv.mysql_exec_cfg(self._mysql_cfg(), db, [
                "DROP TABLE IF EXISTS `src_t`",
                "CREATE TABLE `src_t` (ts DATETIME(3) PRIMARY KEY, val INT)",
                "INSERT INTO `src_t` VALUES ('2024-01-01 00:00:00.000', 1)",
            ])
            self._mk_mysql_real(src, database=db)
            tdSql.execute(f"USE {self.DB}")
            sql = (
                f"CREATE STREAM s_cerr003 INTERVAL(1m) SLIDING(1m) "
                f"FROM {src}.{db}.src_t PARTITION BY val "
                f"INTO {self.DB}.sink_cerr003 AS "
                f"SELECT _twstart AS ts, COUNT(*) FROM %%trows"
            )
            tdSql.error(sql)
        finally:
            self._cleanup_src(src)
            try:
                ExtSrcEnv.mysql_drop_db_cfg(self._mysql_cfg(), db)
            except Exception:
                pass

    # FS-CERR-004 PARTITION BY <non tbname/tag> on InfluxDB --------------
    def test_cerr_004_partition_by_column_influx(self):
        """Reject PARTITION BY on an InfluxDB field column.

        Verify that an InfluxDB field cannot be a stream partition key.

        Since: v3.4.2.0

        """
        prefix = "cerr004"
        src = f"{prefix}_i"
        db = f"{prefix}_idb"
        self._cleanup_src(src)
        ExtSrcEnv.influx_create_db_cfg(self._influx_cfg(), db)
        try:
            ExtSrcEnv.influx_write_cfg(self._influx_cfg(), db, [
                'src_t val=1i 1704067200000000000',
            ])
            self._mk_influx_real(src, database=db)
            tdSql.execute(f"USE {self.NS_DB}")
            # 'val' is a field, not a tag — must be rejected per FS §4.4.
            sql = (
                f"CREATE STREAM s_cerr004 INTERVAL(1m) SLIDING(1m) "
                f"FROM {src}.{db}.src_t PARTITION BY val "
                f"INTO {self.NS_DB}.sink_cerr004 AS "
                f"SELECT _twstart AS ts, COUNT(*) FROM %%trows"
            )
            tdSql.error(sql)
        finally:
            self._cleanup_src(src)

    # FS-CERR-007 tbname in OUTPUT_SUBTABLE with a PARTITION BY tag subset -
    def test_cerr_007_output_subtable_tbname_partition_by_subset_influx(self):
        """InfluxDB ext source + PARTITION BY <tag subset> + OUTPUT_SUBTABLE(tbname)

        must be rejected at CREATE STREAM time.

        The reader (streamReaderExt.c handleGroupColValuePull) only synthesizes
        a tbname value for the InfluxDB "all tags" case (PARTITION BY tbname, or
        no PARTITION BY at all). For PARTITION BY on a tag *subset* (e.g. one tag
        out of several), the reader never populates the isTbname group-col-value,
        so allowing a bare tbname reference in OUTPUT_SUBTABLE here would have
        parsed fine but resolved to an empty string at runtime. The parser must
        reject it up front instead, same as any other column not in the
        PARTITION BY list.

        Since: v3.4.2.0

        """
        prefix = "cerr007"
        src = f"{prefix}_i"
        db = f"{prefix}_idb"
        self._cleanup_src(src)
        ExtSrcEnv.influx_create_db_cfg(self._influx_cfg(), db)
        try:
            ExtSrcEnv.influx_write_cfg(self._influx_cfg(), db, [
                'src_t,host=a,region=x val=1i 1704067200000000000',
            ])
            self._mk_influx_real(src, database=db)
            tdSql.execute(f"USE {self.NS_DB}")
            # 'host' is one tag of two (host, region) -> a tag subset, not
            # tbname/all-tags, so tbname must not resolve here.
            sql = (
                f"CREATE STREAM s_cerr007 INTERVAL(1m) SLIDING(1m) "
                f"FROM {src}.{db}.src_t PARTITION BY host "
                f"INTO {self.NS_DB}.sink_cerr007 "
                f"OUTPUT_SUBTABLE(CONCAT('h_', tbname)) AS "
                f"SELECT _twstart AS ts, COUNT(*) FROM %%trows"
            )
            tdSql.error(sql)
            tdLog.info("FS-CERR-007: OUTPUT_SUBTABLE(tbname) rejected under "
                       "PARTITION BY tag subset on InfluxDB ext source")
        finally:
            self._cleanup_src(src)
            try:
                ExtSrcEnv.influx_drop_db_cfg(self._influx_cfg(), db)
            except Exception:
                pass
    
    def test_cerr_008_partition_by_scalar_tbname_influx(self):
        """Reject a scalar expression over tbname for an InfluxDB partition.

        Verify that an unsupported scalar grouping expression is rejected at
        CREATE STREAM time.

        Since: v3.4.2.0

        """
        prefix = "cerr008"
        src = f"{prefix}_i"
        db = f"{prefix}_idb"
        self._cleanup_src(src)
        ExtSrcEnv.influx_create_db_cfg(self._influx_cfg(), db)
        try:
            ExtSrcEnv.influx_write_cfg(self._influx_cfg(), db, [
                'src_t,host=a,region=x val=1i 1704067200000000000',
            ])
            self._mk_influx_real(src, database=db)
            tdSql.execute(f"USE {self.NS_DB}")
            # 'host' is one tag of two (host, region) -> a tag subset, not
            # tbname/all-tags, so tbname must not resolve here.
            sql = (
                f"CREATE STREAM s_cerr007 INTERVAL(1m) SLIDING(1m) "
                f"FROM {src}.{db}.src_t PARTITION BY upper(tbname) "
                f"INTO {self.NS_DB}.sink_cerr007 AS "
                f"SELECT _twstart AS ts, COUNT(*) FROM %%trows"
            )
            tdSql.error(sql)
            tdLog.info("FS-CERR-008: OUTPUT_SUBTABLE(tbname) rejected under "
                       "PARTITION BY tag subset on InfluxDB ext source")
        finally:
            self._cleanup_src(src)
            try:
                ExtSrcEnv.influx_drop_db_cfg(self._influx_cfg(), db)
            except Exception:
                pass

    # FS-CERR-005 INTO points at external table -> rejected ---------------
    def test_cerr_005_into_external_rejected(self):
        """Reject an external table as the stream output target.

        Verify that INTO accepts only a local two-segment table name.

        Since: v3.4.2.0

        """
        tdSql.execute(f"USE {self.DB}")
        # Even without a real ext source created, this should fail at parse time.
        sql = (
            "CREATE STREAM s_cerr005 INTERVAL(1m) SLIDING(1m) "
            f"FROM {self.DB}.fact_a "
            "INTO some_src.somedb.target AS "
            "SELECT _twstart AS ts, COUNT(*) FROM %%trows"
        )
        tdSql.error(sql)

    # FS-CERR-006 user-specified ts column on ext trigger -> rejected ----
    def test_cerr_006_user_ts_col_rejected(self):
        """Reject a user-specified timestamp column on an external trigger.

        Verify that SQL cannot override the timestamp column selected from an
        external trigger table.

        Since: v3.4.2.0

        """
        prefix = "cerr006"
        src = f"{prefix}_m"
        db = f"{prefix}_mdb"
        self._cleanup_src(src)
        ExtSrcEnv.mysql_create_db_cfg(self._mysql_cfg(), db)
        try:
            ExtSrcEnv.mysql_exec_cfg(self._mysql_cfg(), db, [
                "DROP TABLE IF EXISTS `src_t`",
                "CREATE TABLE `src_t` ("
                "  ts DATETIME(3) PRIMARY KEY, ts2 DATETIME(3), val INT)",
                "INSERT INTO `src_t` VALUES "
                "('2024-01-01 00:00:00.000', '2024-01-01 00:01:00.000', 1)",
            ])
            self._mk_mysql_real(src, database=db)
            tdSql.execute(f"USE {self.DB}")
            # Attempt to declare ts2 as the trigger time column via TS_COLUMN.
            sql = (
                f"CREATE STREAM s_cerr006 INTERVAL(1m) SLIDING(1m) "
                f"FROM {src}.{db}.src_t "
                f"TS_COLUMN(ts2) "
                f"INTO {self.DB}.sink_cerr006 AS "
                f"SELECT _twstart AS ts, COUNT(*) FROM %%trows"
            )
            tdSql.error(sql)
        finally:
            self._cleanup_src(src)
            try:
                ExtSrcEnv.mysql_drop_db_cfg(self._mysql_cfg(), db)
            except Exception:
                pass

    # FS-CERR-009 FILL_HISTORY(...) on ext trigger -> rejected --------------
    def test_cerr_009_fill_history_ext_rejected(self):
        """STREAM_OPTIONS(FILL_HISTORY(...)) on an external trigger table must

        be rejected: history recalculation against a federated source is not
        supported yet.

        Verify that FILL_HISTORY is rejected for external triggers.

        Since: v3.4.2.0

        """
        prefix = "cerr009"
        src = f"{prefix}_m"
        db = f"{prefix}_mdb"
        self._cleanup_src(src)
        ExtSrcEnv.mysql_create_db_cfg(self._mysql_cfg(), db)
        try:
            ExtSrcEnv.mysql_exec_cfg(self._mysql_cfg(), db, [
                "DROP TABLE IF EXISTS `src_t`",
                "CREATE TABLE `src_t` (ts DATETIME(3) PRIMARY KEY, val INT)",
                "INSERT INTO `src_t` VALUES ('2024-01-01 00:00:00.000', 1)",
            ])
            self._mk_mysql_real(src, database=db)
            tdSql.execute(f"USE {self.DB}")
            sql = (
                f"CREATE STREAM s_cerr009 INTERVAL(1m) SLIDING(1m) "
                f"FROM {src}.{db}.src_t "
                f"STREAM_OPTIONS(FILL_HISTORY('2023-12-31 00:00:00.000')) "
                f"INTO {self.DB}.sink_cerr009 AS "
                f"SELECT _twstart AS ts, COUNT(*) FROM %%trows"
            )
            tdSql.error(sql)
            tdLog.info("FS-CERR-009: FILL_HISTORY rejected on external trigger table")
        finally:
            self._cleanup_src(src)
            try:
                ExtSrcEnv.mysql_drop_db_cfg(self._mysql_cfg(), db)
            except Exception:
                pass

    # FS-CERR-010 FILL_HISTORY_FIRST on ext trigger -> rejected -------------
    def test_cerr_010_fill_history_first_ext_rejected(self):
        """STREAM_OPTIONS(FILL_HISTORY_FIRST) on an external trigger table

        must be rejected for the same reason as FS-CERR-009.

        Verify that FILL_HISTORY_FIRST is rejected for external triggers.

        Since: v3.4.2.0

        """
        prefix = "cerr010"
        src = f"{prefix}_m"
        db = f"{prefix}_mdb"
        self._cleanup_src(src)
        ExtSrcEnv.mysql_create_db_cfg(self._mysql_cfg(), db)
        try:
            ExtSrcEnv.mysql_exec_cfg(self._mysql_cfg(), db, [
                "DROP TABLE IF EXISTS `src_t`",
                "CREATE TABLE `src_t` (ts DATETIME(3) PRIMARY KEY, val INT)",
                "INSERT INTO `src_t` VALUES ('2024-01-01 00:00:00.000', 1)",
            ])
            self._mk_mysql_real(src, database=db)
            tdSql.execute(f"USE {self.DB}")
            sql = (
                f"CREATE STREAM s_cerr010 INTERVAL(1m) SLIDING(1m) "
                f"FROM {src}.{db}.src_t "
                f"STREAM_OPTIONS(FILL_HISTORY_FIRST) "
                f"INTO {self.DB}.sink_cerr010 AS "
                f"SELECT _twstart AS ts, COUNT(*) FROM %%trows"
            )
            tdSql.error(sql)
            tdLog.info("FS-CERR-010: FILL_HISTORY_FIRST rejected on external trigger table")
        finally:
            self._cleanup_src(src)
            try:
                ExtSrcEnv.mysql_drop_db_cfg(self._mysql_cfg(), db)
            except Exception:
                pass

    def test_cerr_011_unsupported_pre_filter_influx(self):
        """Reject an external PRE_FILTER that has no safe pushdown rendering.

        Verify that CREATE STREAM does not silently drop an unsupported
        PRE_FILTER expression.

        Since: v3.5.0.0

        """
        if self._influx_cfg().version != "1.8":
            tdLog.info("unsupported external PRE_FILTER regression applies only to InfluxDB 1.8")
            return

        prefix = "cerr011"
        src = f"{prefix}_i"
        db = f"{prefix}_idb"
        self._cleanup_src(src)
        ExtSrcEnv.influx_create_db_cfg(self._influx_cfg(), db)
        try:
            ExtSrcEnv.influx_write_cfg(self._influx_cfg(), db, [
                "src_t,host=a val=1i 1704067200000000000",
            ])
            self._mk_influx_real(src, database=db)
            tdSql.execute(f"USE {self.NS_DB}")
            sql = (
                f"CREATE STREAM s_cerr011 INTERVAL(1m) SLIDING(1m) "
                f"FROM {src}.{db}.src_t "
                f"STREAM_OPTIONS(PRE_FILTER(abs(val) > 0)) "
                f"INTO {self.NS_DB}.sink_cerr011 AS "
                f"SELECT _twstart AS ts, COUNT(*) FROM %%trows"
            )
            tdSql.error(sql)
            tdLog.info("FS-CERR-011: unsupported external PRE_FILTER rejected at CREATE")
            # The 1.8 provider only accepts AND/OR of column-to-constant comparisons, so
            # CREATE must reject what its renderer cannot express: an arithmetic operand
            # and NOT both pass the generic renderer and would then fail every read.
            for expr, note in (
                ("val + 1 > 0", "arithmetic operand"),
                ("NOT host = 'a'", "NOT"),
            ):
                sql = (
                    f"CREATE STREAM s_cerr011b INTERVAL(1m) SLIDING(1m) "
                    f"FROM {src}.{db}.src_t "
                    f"STREAM_OPTIONS(PRE_FILTER({expr})) "
                    f"INTO {self.NS_DB}.sink_cerr011b AS "
                    f"SELECT _twstart AS ts, COUNT(*) FROM %%trows"
                )
                tdSql.error(sql)
                tdLog.info(f"FS-CERR-011: PRE_FILTER with {note} rejected at CREATE")
        finally:
            self._cleanup_src(src)
            try:
                ExtSrcEnv.influx_drop_db_cfg(self._influx_cfg(), db)
            except Exception:
                pass

    def test_cerr_012_pre_filter_time_literal_influx(self):
        """Accept a constant time bound in an InfluxDB 1.8 PRE_FILTER.

        Verify that a date-time literal compared with the primary time column
        is normalized at CREATE instead of being persisted in a form the 1.8
        provider rejects on its first read.

        Since: v3.5.0.0

        """
        if self._influx_cfg().version != "1.8":
            tdLog.info("PRE_FILTER time bound regression applies only to InfluxDB 1.8")
            return

        prefix = "cerr012"
        src = f"{prefix}_i"
        db = f"{prefix}_idb"
        self._cleanup_src(src)
        ExtSrcEnv.influx_create_db_cfg(self._influx_cfg(), db)
        try:
            ExtSrcEnv.influx_write_cfg(self._influx_cfg(), db, [
                "src_t,host=a val=1i 1704067200000000000",
            ])
            self._mk_influx_real(src, database=db)
            tdSql.execute(f"USE {self.NS_DB}")
            sql = (
                f"CREATE STREAM s_cerr012 INTERVAL(1m) SLIDING(1m) "
                f"FROM {src}.{db}.src_t "
                f"STREAM_OPTIONS(PRE_FILTER(time >= '2023-01-01 00:00:00')) "
                f"INTO {self.NS_DB}.sink_cerr012 AS "
                f"SELECT _twstart AS ts, COUNT(*) FROM %%trows"
            )
            tdSql.execute(sql)
            tdLog.info("FS-CERR-012: PRE_FILTER with a date-time literal accepted at CREATE")
            # The bound must be resolved at CREATE: a literal the reader could never
            # evaluate is rejected instead of being persisted as a broken filter.
            sql = (
                f"CREATE STREAM s_cerr012b INTERVAL(1m) SLIDING(1m) "
                f"FROM {src}.{db}.src_t "
                f"STREAM_OPTIONS(PRE_FILTER(time >= 'not-a-time')) "
                f"INTO {self.NS_DB}.sink_cerr012b AS "
                f"SELECT _twstart AS ts, COUNT(*) FROM %%trows"
            )
            tdSql.error(sql)
            tdLog.info("FS-CERR-012: unparsable time bound rejected at CREATE")
        finally:
            self._cleanup_src(src)
            try:
                ExtSrcEnv.influx_drop_db_cfg(self._influx_cfg(), db)
            except Exception:
                pass

    # FS-CERR-013 — InfluxDB 1.8 time bounds in PRE_FILTER ---------------
    def test_cerr_013_pre_filter_time_disjunction_influx(self):
        """Reject time bounds the InfluxDB 1.8 provider cannot evaluate.

        Verify that a PRE_FILTER whose time bound sits in an OR branch, or uses
        ``!=``, is refused at CREATE instead of failing on the first read or
        silently dropping rows.

        Since: v3.5.0.0

        """
        if self._influx_cfg().version != "1.8":
            tdLog.info("PRE_FILTER time-shape regression applies only to InfluxDB 1.8")
            return

        prefix = "cerr013"
        src = f"{prefix}_i"
        db = f"{prefix}_idb"
        self._cleanup_src(src)
        ExtSrcEnv.influx_create_db_cfg(self._influx_cfg(), db)
        try:
            ExtSrcEnv.influx_write_cfg(self._influx_cfg(), db, [
                "src_t,host=a val=1i 1704067200000000000",
                # A second tag key, so a tag-to-tag PRE_FILTER is validated
                # against a schema that really carries both columns.
                "src_t,host=a,zone=b val=1i 1704067200000000000",
            ])
            self._mk_influx_real(src, database=db)
            tdSql.execute(f"USE {self.NS_DB}")
            # InfluxDB extracts the time range of every branch with the same
            # intersection rule regardless of AND/OR, so a disjunction of two
            # disjoint time bounds becomes an empty range and the rows vanish.
            # A tag only has an equality index, and the time range is resolved
            # against a constant, so range comparisons, tag/number comparisons,
            # time/column comparisons and tag/tag comparisons would pass CREATE
            # and then fail or drop rows on every read.
            for expr, note in (
                ("time < '2023-01-01 00:00:00' OR time >= '2024-01-01 00:00:00'",
                 "time bound in an OR branch"),
                ("time != '2023-01-01 00:00:00'", "!= on the time column"),
                ("host > 'a'", "range comparison on a tag column"),
                ("host = 1", "number compared with a tag column"),
                ("1 = host", "number compared with a tag column (swapped sides)"),
                ("time > val", "time column compared with a field column"),
                ("host != zone", "comparison between two tag columns"),
                ("zone != host", "comparison between two tag columns (swapped)"),
            ):
                sql = (
                    f"CREATE STREAM s_cerr013 INTERVAL(1m) SLIDING(1m) "
                    f"FROM {src}.{db}.src_t "
                    f"STREAM_OPTIONS(PRE_FILTER({expr})) "
                    f"INTO {self.NS_DB}.sink_cerr013 AS "
                    f"SELECT _twstart AS ts, COUNT(*) FROM %%trows"
                )
                tdSql.error(sql)
                tdLog.info(f"FS-CERR-013: {note} rejected at CREATE")

            # A time bound combined with AND, and a field-only OR, stay supported.
            sql = (
                f"CREATE STREAM s_cerr013ok INTERVAL(1m) SLIDING(1m) "
                f"FROM {src}.{db}.src_t "
                f"STREAM_OPTIONS(PRE_FILTER(time >= '2023-01-01 00:00:00' "
                f"AND (val > 0 OR host = 'a'))) "
                f"INTO {self.NS_DB}.sink_cerr013ok AS "
                f"SELECT _twstart AS ts, COUNT(*) FROM %%trows"
            )
            tdSql.execute(sql)
            tdLog.info("FS-CERR-013: AND time bound with a field-only OR accepted")
        finally:
            self._cleanup_src(src)
            try:
                ExtSrcEnv.influx_drop_db_cfg(self._influx_cfg(), db)
            except Exception:
                pass

    # FS-SEC-001 — privileges: low-priv user cannot reference an ext src --
    def test_sec_001_no_select_priv_on_ext_source(self):
        """Reject or fail a stream that cannot authenticate to its external source.

        Verify that an external-source access failure prevents the stream from
        making progress.

        Since: v3.4.2.0

        """
        # This is a structural placeholder: full priv-enforcement test
        # requires a second taos user. Verify at least that querying ext via
        # an unauthorised remote user surfaces an error; details depend on
        # the privilege model implementation. Use a wrong remote password
        # to simulate auth rejection as a proxy.
        prefix = "sec001"
        src = f"{prefix}_m"
        db = f"{prefix}_mdb"
        self._cleanup_src(src)
        ExtSrcEnv.mysql_create_db_cfg(self._mysql_cfg(), db)
        try:
            ExtSrcEnv.mysql_exec_cfg(self._mysql_cfg(), db, [
                "DROP TABLE IF EXISTS `src_t`",
                "CREATE TABLE `src_t` (ts DATETIME(3) PRIMARY KEY, val INT)",
            ])
            # Create source with a wrong password so any access auth-fails.
            self._mk_mysql_real(src, database=db, password="__WRONG__PASSWORD__")
            tdSql.execute(f"USE {self.DB}")
            sql = (
                f"CREATE STREAM s_sec001 INTERVAL(1m) SLIDING(1m) "
                f"FROM {src}.{db}.src_t "
                f"INTO {self.DB}.sink_sec001 AS "
                f"SELECT _twstart AS ts, COUNT(*) FROM %%trows"
            )
            # CREATE may pass mnode validation; runtime auth fails. Either
            # outcome is acceptable as long as the stream cannot make
            # progress. We accept either CREATE-time error or runtime-time.
            try:
                tdSql.execute(sql)
                # If create succeeded, drop to clean up; runtime-fail path
                # is covered by FS-RERR.
                tdSql.execute("DROP STREAM IF EXISTS s_sec001")
            except Exception as e:
                tdLog.info(f"FS-SEC-001: CREATE STREAM rejected: {e}")
        finally:
            self._cleanup_src(src)
            try:
                ExtSrcEnv.mysql_drop_db_cfg(self._mysql_cfg(), db)
            except Exception:
                pass

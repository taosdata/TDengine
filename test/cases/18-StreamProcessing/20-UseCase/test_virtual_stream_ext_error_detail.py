# Copyright (c) 2019 TAOS Data, Inc. <jhtao@taosdata.com>
#
# SPDX-License-Identifier: AGPL-3.0-or-later
#
# This program is free software: you can redistribute it and/or modify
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

"""Stream over an external-backed virtual table: runtime errors carry remote detail.

When the external reader of a running stream cannot fetch the remote schema the
stream stops with the connector error.  ``information_schema.ins_streams`` must
show the external source's own diagnostics next to that error, in the same shape
the query paths use:

    Last error: <TDengine error>, [source=<name>, type=<type>,
                remote_code=<n>, remote_message=<text>], Failed times: <n>
"""

import os
import sys
import time

from new_test_framework.utils import tdLog, tdSql, tdStream

_CASE_DIR = os.path.dirname(os.path.abspath(__file__))
_EXT_HELPER_DIR = os.path.abspath(
    os.path.join(
        _CASE_DIR,
        "..",
        "..",
        "05-VirtualTables",
        "01-DDL",
        "03-ExtSource",
    )
)
_FS_DIR = os.path.abspath(os.path.join(_CASE_DIR, "..", "99-Others"))

for helper_dir in (_EXT_HELPER_DIR, _FS_DIR):
    if helper_dir not in sys.path:
        sys.path.insert(0, helper_dir)

from ext_source_helpers import (  # noqa: E402
    ExtSrcEnv,
    create_ext_source,
    create_mysql_table,
    create_remote_db,
)
from fs_common import ensure_snode  # noqa: E402


class TestVirtualStreamExtErrorDetail:
    DB = "vs_ext_err"
    MYSQL_DB = "vs_ext_err_mysql"
    MYSQL_SOURCE = "vs_ext_err_src"
    REMOTE_TABLE = "err_t"
    VSTB = "err_vstb"
    VTABLE = "err_vt"
    STREAM = "err_stream"
    SINK = "err_sink"

    @classmethod
    def setup_class(cls):
        tdLog.info(f"start to execute {__file__}")
        cls.env = ExtSrcEnv()
        cls.env.ensure_env()
        ensure_snode()
        tdSql.execute("set timezone 'UTC'")

    @classmethod
    def teardown_class(cls):
        try:
            cls._cleanup_fixture()
        finally:
            cls.env.teardown_env()

    @classmethod
    def _cleanup_fixture(cls):
        tdLog.info("cleaning external stream error-detail fixture")
        try:
            tdSql.execute(f"DROP STREAM IF EXISTS {cls.DB}.{cls.STREAM}", queryTimes=30)
            tdSql.execute(f"DROP DATABASE IF EXISTS {cls.DB} FORCE")
            tdSql.execute(f"DROP EXTERNAL SOURCE IF EXISTS {cls.MYSQL_SOURCE}")
        finally:
            try:
                ExtSrcEnv.mysql_drop_db(cls.MYSQL_DB)
            except Exception as error:
                tdLog.info(f"remote database cleanup skipped: error={error}")

    @classmethod
    def _prepare_fixture(cls):
        cls._cleanup_fixture()
        create_remote_db("mysql", cls.MYSQL_DB)
        create_mysql_table(
            cls.MYSQL_DB,
            cls.REMOTE_TABLE,
            "ts DATETIME(3) NOT NULL PRIMARY KEY, value_a INT",
        )
        create_ext_source(cls.MYSQL_SOURCE, "mysql", cls.MYSQL_DB)

        tdSql.execute(f"CREATE DATABASE {cls.DB} VGROUPS 1 PRECISION 'ms'")
        tdSql.execute(
            f"CREATE STABLE {cls.DB}.{cls.VSTB} "
            "(ts TIMESTAMP, remote_a INT) TAGS (site INT) VIRTUAL 1"
        )
        tdSql.execute(
            f"CREATE VTABLE {cls.DB}.{cls.VTABLE} ("
            f"remote_a FROM {cls.MYSQL_SOURCE}.{cls.MYSQL_DB}."
            f"{cls.REMOTE_TABLE}.value_a) "
            f"USING {cls.DB}.{cls.VSTB} TAGS(1)"
        )

    @classmethod
    def _stream_status(cls):
        result = tdSql.getResult(
            "SELECT status, message FROM information_schema.ins_streams "
            f"WHERE db_name='{cls.DB}' AND stream_name='{cls.STREAM}'"
        )
        return result or []

    @classmethod
    def _wait_stream_failed_message(cls, timeout=120):
        deadline = time.time() + timeout
        last = None
        while time.time() < deadline:
            try:
                rows = cls._stream_status()
                last = rows
                for row in rows:
                    status = str(row[0])
                    message = str(row[1])
                    if status.lower() == "failed" or "last error" in message.lower():
                        tdLog.info(f"stream status row: status={status}, message={message}")
                        return status, message
            except Exception as error:
                tdLog.info(f"stream status query failed: {error}")
            time.sleep(1)
        raise AssertionError(f"stream did not report a failure within {timeout}s: {last}")

    def test_virtual_stream_ext_schema_error_detail(self):
        """Externally-backed stream failure carries the remote source detail

        1. Build a virtual table whose only column comes from MySQL and create a
           stream on the virtual stable.
        2. Rename the remote table so the stream's external reader schema fetch
           fails with the external-table error.
        3. information_schema.ins_streams must report the failure together with
           the structured external source detail (source name and type).
        4. Restore the remote table name and confirm a new stream deploys.

        Catalog:
            - Stream

        Since: v3.5.0.0

        Labels: common,ci

        Feishu: https://project.feishu.cn/taosdata_td/feature/detail/7158663716
        """
        self._prepare_fixture()
        try:
            # The vtable resolves against the live remote table before the break.
            tdSql.query(f"SELECT count(*) FROM {self.DB}.{self.VTABLE}")
            tdSql.checkData(0, 0, 0)

            # Remove the remote table behind the virtual table, then create the
            # stream.  Stream deployment starts the external reader, whose
            # schema fetch now fails with the remote table missing.
            ExtSrcEnv.mysql_exec(
                self.MYSQL_DB, [f"RENAME TABLE {self.REMOTE_TABLE} TO {self.REMOTE_TABLE}_bak"]
            )

            tdSql.execute(
                f"CREATE STREAM {self.DB}.{self.STREAM} COUNT_WINDOW(1) "
                f"FROM {self.DB}.{self.VSTB} PARTITION BY tbname "
                f"INTO {self.DB}.{self.SINK} "
                "(first_ts, last_ts, row_count, remote_sum) AS SELECT "
                "first(_c0), last_row(_c0), count(*), sum(remote_a) FROM %%trows"
            )

            status, message = self._wait_stream_failed_message()
            assert status.lower() == "failed", (status, message)
            assert f"source={self.MYSQL_SOURCE}" in message, message
            assert "type=mysql" in message, message
            tdLog.info(f"external stream error detail verified: {message}")

            # Restore the remote table: a newly created stream must deploy again
            # (the failed stream itself stays stopped until it is restarted).
            ExtSrcEnv.mysql_exec(
                self.MYSQL_DB, [f"RENAME TABLE {self.REMOTE_TABLE}_bak TO {self.REMOTE_TABLE}"]
            )
            tdSql.execute(f"DROP STREAM IF EXISTS {self.DB}.{self.STREAM}", queryTimes=30)

            tdSql.execute(
                f"CREATE STREAM {self.DB}.{self.STREAM} COUNT_WINDOW(1) "
                f"FROM {self.DB}.{self.VSTB} PARTITION BY tbname "
                f"INTO {self.DB}.{self.SINK} "
                "(first_ts, last_ts, row_count, remote_sum) AS SELECT "
                "first(_c0), last_row(_c0), count(*), sum(remote_a) FROM %%trows"
            )
            tdStream.checkStreamStatus(self.STREAM)
            rows = self._stream_status()
            assert rows and all(str(row[0]).lower() != "failed" for row in rows), rows
            tdLog.info(f"stream redeployed after remote recovery: {rows}")

            # STOP/START are the remaining stream management statements for an
            # external reader; the redeployed stream must survive a restart.
            tdSql.execute(f"STOP STREAM {self.DB}.{self.STREAM}")
            tdSql.execute(f"START STREAM {self.DB}.{self.STREAM}")
            tdStream.checkStreamStatus(self.STREAM)
            rows = self._stream_status()
            assert rows and all(str(row[0]).lower() != "failed" for row in rows), rows
            tdLog.info(f"stream restarted after STOP/START: {rows}")
        finally:
            self._cleanup_fixture()

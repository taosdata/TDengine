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

import os
import struct
import time

import pytest
from new_test_framework.utils import tdDnodes, tdLog, tdSql


class TestDeleteSecureDelete:

    def _prepare_database(self, db_name: str, secure_delete: int):
        tdSql.execute(f"DROP DATABASE IF EXISTS {db_name}")
        tdSql.execute(
            f"CREATE DATABASE {db_name} KEEP 365 DURATION 10 SECURE_DELETE {secure_delete}"
        )
        tdSql.execute(f"USE {db_name}")

    def _prepare_stable(self, stb_name: str, secure_delete: int = None):
        option = f" SECURE_DELETE {secure_delete}" if secure_delete is not None else ""
        tdSql.execute(
            f"CREATE STABLE {stb_name} (ts TIMESTAMP, v INT) TAGS (t INT){option}"
        )
        tdSql.execute(f"CREATE TABLE {stb_name}_1 USING {stb_name} TAGS(1)")
        tdSql.execute(f"INSERT INTO {stb_name}_1 VALUES (now-10s, 10)")
        tdSql.execute(f"INSERT INTO {stb_name}_1 VALUES (now-5s, 20)")
        tdSql.execute(f"INSERT INTO {stb_name}_1 VALUES (now, 30)")

    def _check_show_create_database_secure_delete(self, db_name: str, expected: int, timeout: int = 10):
        deadline = time.time() + timeout
        while True:
            tdSql.query(f"SHOW CREATE DATABASE {db_name}")
            create_sql = tdSql.getData(0, 1)
            tdLog.info(f"SHOW CREATE DATABASE output: {create_sql}")
            if f"SECURE_DELETE {expected}" in create_sql:
                return
            if time.time() >= deadline:
                assert 0, f"SECURE_DELETE {expected} not found in: {create_sql}"
            time.sleep(1)

    def _check_show_create_stable_secure_delete(self, stb_name: str, expected: int):
        tdSql.query(f"SHOW CREATE TABLE {stb_name}")
        create_sql = tdSql.getData(0, 1)
        tdSql.checkEqual(f"SECURE_DELETE {expected}" in create_sql, True)

    def test_database_secure_delete_enable(self):
        """Database secure delete enable

        1. Create database with `SECURE_DELETE 1`
        2. Verify database option via SHOW CREATE DATABASE

        Since: v3.4.0.0

        Labels: common,ci,integration,functional

        Jira: None

        History:
            - 2026-03-04 Codex Created
        """
        tdLog.info("=== test database secure_delete enable ===")
        self._prepare_database("test_db_secure_delete_on", 1)
        self._check_show_create_database_secure_delete("test_db_secure_delete_on", 1)

    def test_database_secure_delete_disable(self):
        """Database secure delete disable

        1. Create database with `SECURE_DELETE 1`
        2. Alter database to `SECURE_DELETE 0`
        3. Verify database option via SHOW CREATE DATABASE

        Since: v3.4.0.0

        Labels: common,ci,integration,functional

        Jira: None

        History:
            - 2026-03-04 Codex Created
        """
        tdLog.info("=== test database secure_delete disable ===")
        db_name = "test_db_secure_delete_off"
        self._prepare_database(db_name, 1)
        tdSql.execute(f"ALTER DATABASE {db_name} SECURE_DELETE 0")
        self._check_show_create_database_secure_delete(db_name, 0)

    def test_stable_secure_delete_enable(self):
        """Super table secure delete enable

        1. Create database with `SECURE_DELETE 0`
        2. Create super table with `SECURE_DELETE 1`
        3. Verify super table option via SHOW CREATE TABLE

        Since: v3.4.0.0

        Labels: common,ci,integration,functional

        Jira: None

        History:
            - 2026-03-04 Codex Created
        """
        tdLog.info("=== test stable secure_delete enable ===")
        self._prepare_database("test_stb_secure_delete_on", 0)
        self._prepare_stable("stb_secure_delete_on", secure_delete=1)
        self._check_show_create_stable_secure_delete("stb_secure_delete_on", 1)

    def test_stable_secure_delete_disable(self):
        """Super table secure delete disable

        1. Create database with `SECURE_DELETE 0`
        2. Create super table with `SECURE_DELETE 1`
        3. Alter super table to `SECURE_DELETE 0`
        4. Verify super table option via SHOW CREATE TABLE

        Since: v3.4.0.0

        Labels: common,ci,integration,functional

        Jira: None

        History:
            - 2026-03-04 Codex Created
        """
        tdLog.info("=== test stable secure_delete disable ===")
        self._prepare_database("test_stb_secure_delete_off", 0)
        self._prepare_stable("stb_secure_delete_off", secure_delete=1)
        tdSql.execute("ALTER STABLE stb_secure_delete_off SECURE_DELETE 0")
        self._check_show_create_stable_secure_delete("stb_secure_delete_off", 0)

    def test_delete_statement_with_secure_delete_option(self):
        """Delete statement secure delete option

        1. Create database and super table with secure delete disabled
        2. Execute DELETE statement with explicit `SECURE_DELETE`
        3. Verify delete effect by row count

        Since: v3.4.0.0

        Labels: common,ci,integration,functional

        Jira: None

        History:
            - 2026-03-04 Codex Created
        """
        tdLog.info("=== test delete statement with SECURE_DELETE option ===")
        self._prepare_database("test_delete_stmt_secure_delete", 0)
        self._prepare_stable("stb_delete_stmt_secure_delete", secure_delete=0)

        tdSql.query("SELECT COUNT(*) FROM stb_delete_stmt_secure_delete")
        tdSql.checkData(0, 0, 3)

        tdSql.execute(
            "DELETE FROM stb_delete_stmt_secure_delete WHERE ts <= now-5s SECURE_DELETE"
        )
        tdSql.query("SELECT COUNT(*) FROM stb_delete_stmt_secure_delete")
        tdSql.checkData(0, 0, 1)


# ---------------------------------------------------------------------------
# Regression: secure-erase on a corrupt .stt block must not crash taosd.
#
# Binary layout constants – keep in sync with tsdbSttFileRW.h / tsdb.h.
#
#  SSttFooter (80 bytes, last chunk of the .stt file):
#    [0..15]  sttBlkPtr    { int64_t offset; int64_t size; }
#    [16..31] statisBlkPtr { int64_t offset; int64_t size; }
#    [32..47] tombBlkPtr   { int64_t offset; int64_t size; }
#    [48..79] rsrvd[2]
#
#  SSttBlk (80 bytes each, stored as a raw array at sttBlkPtr.offset):
#    [0..7]   int64_t  suid
#    [8..15]  int64_t  minUid
#    [16..23] int64_t  maxUid
#    [24..31] TSKEY    minKey
#    [32..39] TSKEY    maxKey
#    [40..47] int64_t  minVer
#    [48..55] int64_t  maxVer
#    [56..59] int32_t  nRow
#    [60..63] pad
#    [64..71] int64_t  bInfo.offset   (block data offset in file)
#    [72..75] int32_t  bInfo.szBlock  (block payload length)
#    [76..79] int32_t  bInfo.szKey
# ---------------------------------------------------------------------------
_FOOTER_SIZE = 80
_STT_BLK_SIZE = 80
_FOOTER_STTBLK_OFFSET_OFF = 0
_FOOTER_STTBLK_SIZE_OFF = 8
_STTBLK_MINKEY_OFF = 24
_STTBLK_MAXKEY_OFF = 32
_STTBLK_BINFO_OFFSET_OFF = 64
_STTBLK_BINFO_SZBLOCK_OFF = 72

# How many leading bytes of the block payload to clobber. Overwriting the
# SDiskDataHdr is enough to make tBlockDataDecompress fail before column decode.
_CLOBBER_LEN = 64


class TestSecureEraseCorruptBlock:
    """Regression tests – corrupt block + DELETE SECURE_DELETE must not crash taosd."""

    # ------------------------------------------------------------------
    # Helpers
    # ------------------------------------------------------------------

    def _primary_data_dir(self):
        data_dir = tdDnodes.dnodes[0].dataDir
        if isinstance(data_dir, list):
            return data_dir[0].split(" ")[0]
        return data_dir

    def _tsdb_dir(self, vnode_id):
        return os.path.join(self._primary_data_dir(), "vnode", f"vnode{vnode_id}", "tsdb")

    def _find_stt_file(self, vnode_id):
        for root, _, files in os.walk(self._tsdb_dir(vnode_id)):
            for name in sorted(files):
                if name.endswith(".stt"):
                    return os.path.join(root, name)
        return None

    def _resolve_vnode_id(self, dbname, table_name="d0"):
        tdSql.query(
            f"select vgroup_id from information_schema.ins_tables "
            f"where db_name='{dbname}' and table_name='{table_name}'"
        )
        if tdSql.queryRows > 0:
            return tdSql.queryResult[0][0]
        tdSql.query(f"show {dbname}.vgroups")
        if tdSql.queryRows > 0:
            for v in tdSql.queryResult[0]:
                if isinstance(v, int) and v > 0:
                    return v
        return None

    def _wait_for_stt_file(self, dbname, vnode_id, timeout_sec=60):
        deadline = time.time() + timeout_sec
        while time.time() < deadline:
            path = self._find_stt_file(vnode_id)
            if path and os.path.getsize(path) > _FOOTER_SIZE:
                return path
            tdSql.execute(f"flush database {dbname}")
            time.sleep(2)
        return None

    def _corrupt_first_data_block(self, stt_path):
        """Clobber the payload of the first SSttBlk data block.

        Returns (min_key, max_key) of the corrupted block so the DELETE can be
        scoped to overlap only part of it (forcing the surgical path).
        """
        file_size = os.path.getsize(stt_path)
        if file_size < _FOOTER_SIZE:
            raise ValueError(f"{stt_path}: too small ({file_size} B) for a footer")

        with open(stt_path, "rb") as fp:
            fp.seek(file_size - _FOOTER_SIZE)
            footer = fp.read(_FOOTER_SIZE)

        sttblk_offset = struct.unpack_from("<q", footer, _FOOTER_STTBLK_OFFSET_OFF)[0]
        sttblk_size = struct.unpack_from("<q", footer, _FOOTER_STTBLK_SIZE_OFF)[0]

        tdLog.info(
            f"stt={stt_path} sttBlkPtr.offset={sttblk_offset} sttBlkPtr.size={sttblk_size}"
        )

        if sttblk_size < _STT_BLK_SIZE:
            raise ValueError(
                f"{stt_path}: sttBlkPtr.size={sttblk_size} < {_STT_BLK_SIZE} (no SSttBlk)"
            )

        with open(stt_path, "rb") as fp:
            fp.seek(sttblk_offset)
            stt_blk = fp.read(_STT_BLK_SIZE)

        block_offset = struct.unpack_from("<q", stt_blk, _STTBLK_BINFO_OFFSET_OFF)[0]
        block_size = struct.unpack_from("<i", stt_blk, _STTBLK_BINFO_SZBLOCK_OFF)[0]
        min_key = struct.unpack_from("<q", stt_blk, _STTBLK_MINKEY_OFF)[0]
        max_key = struct.unpack_from("<q", stt_blk, _STTBLK_MAXKEY_OFF)[0]

        tdLog.info(
            f"block payload: offset={block_offset} size={block_size} "
            f"minKey={min_key} maxKey={max_key}"
        )

        if block_size <= 0:
            raise ValueError(f"{stt_path}: block size {block_size} is not positive")

        clobber = min(block_size, _CLOBBER_LEN)
        with open(stt_path, "r+b") as fp:
            fp.seek(block_offset)
            fp.write(b"\xff" * clobber)

        tdLog.info(
            f"clobbered {clobber} bytes of block payload at absolute offset {block_offset}"
        )
        return min_key, max_key

    def _restart_and_wait(self, timeout_sec=30):
        try:
            tdDnodes.stop(1)
        except Exception:
            pass
        time.sleep(2)
        tdDnodes.startWithoutSleep(1)

        deadline = time.time() + timeout_sec
        last_exc = None
        while time.time() < deadline:
            try:
                tdSql.query("select * from information_schema.ins_databases")
                return
            except Exception as exc:
                last_exc = exc
                time.sleep(1)

        if last_exc:
            raise last_exc

    # ------------------------------------------------------------------
    # Test cases
    # ------------------------------------------------------------------

    def test_secure_erase_corrupt_block_does_not_crash(self):
        """tsdbSecureEraseBlockSurgical must return an error, not SIGSEGV, on a corrupt block.

        Prior to the fix, the surgical decompress→zero→recompress path declared
        `SColCompressInfo cmprInfo` after the `TAOS_CHECK_GOTO` that could jump to
        `_exit`, so a decompression failure made `_exit` read an uninitialized
        stack pointer (cmprInfo.pColCmpr) and crash.

        Fix: initialize cmprInfo at the top of the function.

        Test steps:
        1. Create a table with SECURE_DELETE enabled, insert rows, flush to .stt.
        2. Stop taosd.
        3. Clobber the payload of the first data block in the .stt file.
        4. Restart taosd.
        5. Run a DELETE ... SECURE_DELETE whose range overlaps only part of the
           damaged block (forcing the surgical decompress path).
        6. Verify taosd is still reachable.

        Since: v3.4.2.0

        Labels: common,ci,integration,functional
        """
        dbname = f"tsdb_secure_erase_sec_{int(time.time())}"
        tdSql.execute(f"drop database if exists {dbname}")
        tdSql.execute(
            f"create database {dbname} vgroups 1 "
            f"stt_trigger 1 minrows 10 maxrows 200 SECURE_DELETE 1"
        )
        tdSql.execute(
            f"create table {dbname}.meters "
            f"(ts timestamp, c1 int, c2 float) tags(t1 int)"
        )
        tdSql.execute(f"create table {dbname}.d0 using {dbname}.meters tags(1)")

        ts0 = 1700000000000
        values = ",".join(f"({ts0 + i}, {i}, {i * 0.1:.1f})" for i in range(50))
        tdSql.execute(f"insert into {dbname}.d0 values {values}")
        tdSql.execute(f"flush database {dbname}")
        time.sleep(2)

        vnode_id = self._resolve_vnode_id(dbname)
        if vnode_id is None:
            pytest.skip("Could not resolve vnode_id")

        stt_path = self._wait_for_stt_file(dbname, vnode_id, timeout_sec=60)
        if stt_path is None:
            pytest.skip("No .stt file materialized within the timeout")

        tdDnodes.stop(1)
        time.sleep(2)

        try:
            min_key, max_key = self._corrupt_first_data_block(stt_path)
        except ValueError as exc:
            pytest.skip(f"Could not corrupt .stt data block: {exc}")

        tdLog.info(
            f"Corrupted first .stt data block payload in {stt_path} "
            f"(key range {min_key}..{max_key})"
        )

        self._restart_and_wait()

        # Scope the DELETE to the lower half of the damaged block so the block is
        # only partially contained → the surgical decompress path runs.
        mid_key = (min_key + max_key) // 2
        try:
            tdSql.execute(
                f"delete from {dbname}.d0 "
                f"where ts >= {min_key} and ts <= {mid_key} SECURE_DELETE"
            )
        except Exception as delete_exc:
            tdLog.info(f"DELETE returned an error as expected on a corrupt block: {delete_exc}")

        # taosd must still be reachable – this is the key assertion.
        tdSql.query("select * from information_schema.ins_databases")
        tdLog.info("taosd is still reachable after secure-erase on a corrupt block – fix confirmed")
        tdSql.checkEqual(True, True)

        tdSql.execute(f"drop database if exists {dbname}")

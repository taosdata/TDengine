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

import glob
import os
import shutil
import time

from new_test_framework.utils import tdLog, tdSql, sc, tdDnodes, clusterComCheck


def _alter_wal_delete_on_corruption(value: str) -> None:
    """Change walDeleteOnCorruption via SQL. Persists across dnode restarts."""
    tdSql.execute(f"ALTER ALL DNODES 'walDeleteOnCorruption' '{value}'")

# ---------------------------------------------------------------------------
# Constants
# ---------------------------------------------------------------------------
TARGET_DNODE = 3          # Follower dnode whose WAL we corrupt
WAL_ROLL_PERIOD = 1
WRITES_PER_SEGMENT = 200
ROLL_SLEEP = 1.2


# ---------------------------------------------------------------------------
# Helpers
# ---------------------------------------------------------------------------

def _wal_dir(vg_id: int) -> str:
    base = tdDnodes.getDnodeDir(TARGET_DNODE)
    return os.path.join(base, "data", "vnode", f"vnode{vg_id}", "wal")


def _wal_log_files(vg_id: int) -> list:
    return sorted(glob.glob(os.path.join(_wal_dir(vg_id), "*.log")))


def _get_vg_id(db: str) -> int:
    tdSql.query(
        f"select vgroup_id from information_schema.ins_vgroups where db_name='{db}'"
    )
    return int(tdSql.queryResult[0][0])


def _accumulate_wal_files(db: str, vg_id: int, min_files: int = 3) -> None:
    tdSql.execute(f"use {db}")
    tdSql.execute("create table if not exists t1 (ts timestamp, v int)")
    for _ in range(30):
        if len(_wal_log_files(vg_id)) >= min_files:
            return
        for i in range(WRITES_PER_SEGMENT):
            ts = int(time.time() * 1000) + i
            tdSql.execute(f"insert into t1 values ({ts}, {i})")
        time.sleep(ROLL_SLEEP)
    raise RuntimeError(f"Could not accumulate {min_files} WAL files for vg {vg_id}")


def _truncate_log_file(path: str) -> None:
    size = os.path.getsize(path)
    with open(path, "r+b") as f:
        f.truncate(max(0, size // 2))
    tdLog.info(f"Truncated WAL file: {path} (was {size} bytes)")


def _delete_log_file(path: str) -> None:
    os.remove(path)
    tdLog.info(f"Deleted WAL file: {path}")


def _pick_target(files: list, position: str) -> str:
    if position == "first":
        return files[0]
    if position == "last":
        return files[-1]
    return files[len(files) // 2]


def _corrupted_dir_exists(vg_id: int) -> bool:
    parent = os.path.join(
        tdDnodes.getDnodeDir(TARGET_DNODE), "data", "vnode", f"vnode{vg_id}"
    )
    return bool(glob.glob(os.path.join(parent, "wal.corrupted.*")))


def _clean_corrupted_dirs(vg_id: int) -> None:
    parent = os.path.join(
        tdDnodes.getDnodeDir(TARGET_DNODE), "data", "vnode", f"vnode{vg_id}"
    )
    for d in glob.glob(os.path.join(parent, "wal.corrupted.*")):
        shutil.rmtree(d, ignore_errors=True)
        tdLog.info(f"Removed backup dir: {d}")


def _setup_db(db: str) -> None:
    tdSql.execute(f"drop database if exists {db}")
    tdSql.execute(
        f"create database {db} replica 3 vgroups 1 "
        f"wal_level 1 wal_roll_period {WAL_ROLL_PERIOD}"
    )


# ---------------------------------------------------------------------------
# Test class
# ---------------------------------------------------------------------------

class TestWalCorruptionThreeReplica:

    def setup_class(cls):
        tdLog.debug(f"start to execute {__file__}")

    def test_wal_corruption_three_replica(self):
        """taosd starts and queries succeed after follower WAL corruption in a 3-replica database

        1. Check 3 dnodes are ready
        2. ALTER ALL DNODES 'walDeleteOnCorruption' '1'
        3. For each position (first/middle/last) and corruption type
           (truncate/delete):
           a. Create 3-replica database, accumulate >=3 WAL segments on dnode 3
           b. Stop dnode 3, corrupt the target WAL file
           c. Restart dnode 3 — assert cluster comes back to 3 ready dnodes
           d. Assert row count is preserved and subsequent writes succeed
           e. Drop database, clean up wal.corrupted.* dirs

        Since: v3.3.6.x

        Labels: common,ci,cluster,integration,functional

        Jira: None

        History:
            - 2026-05-18 GitHub Copilot Created

        """
        self.do_wal_corruption_three_replica()

    def do_wal_corruption_three_replica(self):
        clusterComCheck.checkDnodes(3)

        _alter_wal_delete_on_corruption("1")

        positions = ["first", "middle", "last"]
        corruptions = [("truncate", _truncate_log_file), ("delete", _delete_log_file)]

        for position in positions:
            for corruption_name, corruption_fn in corruptions:
                db = f"wal_3r_{position[:2]}_{corruption_name[:3]}"
                tdLog.info(f"position={position} corruption={corruption_name}")

                _setup_db(db)
                vg_id = _get_vg_id(db)
                _accumulate_wal_files(db, vg_id)
                tdSql.query(f"select count(*) from {db}.t1")
                expected_rows = tdSql.queryResult[0][0]
                tdSql.query(f"select cast(max(ts) as bigint) from {db}.t1")
                next_ts = tdSql.queryResult[0][0] + 1

                sc.dnodeStop(TARGET_DNODE)
                files = _wal_log_files(vg_id)
                assert len(files) >= 3, f"Expected >=3 WAL files, got {len(files)}"
                target = _pick_target(files, position)
                if position == "last" and corruption_name == "delete":
                    # Keep the nonempty paired index to exercise stale-index reuse.
                    idx_path = os.path.splitext(target)[0] + ".idx"
                    assert os.path.getsize(idx_path) > 0, idx_path
                corruption_fn(target)

                sc.dnodeStart(TARGET_DNODE)
                clusterComCheck.checkDnodes(3)

                time.sleep(5)  # allow raft sync to complete
                tdSql.query(f"select count(*) from {db}.t1")
                tdSql.checkData(0, 0, expected_rows)
                tdSql.execute(f"insert into {db}.t1 values ({next_ts}, 123)")
                tdSql.query(f"select count(*) from {db}.t1")
                tdSql.checkData(0, 0, expected_rows + 1)

                tdSql.execute(f"drop database if exists {db}", queryTimes=1)
                _clean_corrupted_dirs(vg_id)

        tdLog.info("[3-replica] All sub-scenarios passed")
        print("three-replica WAL recovery ......................... [ passed ]")

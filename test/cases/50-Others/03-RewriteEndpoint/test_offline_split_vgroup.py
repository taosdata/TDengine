from new_test_framework.utils import tdLog

import os
from pathlib import Path
import subprocess
import tempfile

import pytest
import test_rewrite_endpoint_apply as apply_case


class TestOfflineSplitVgroup:
    def setup_class(self):
        self.case = apply_case.TestRewriteEndpointApply()
        self.case.setup_class()
        tdLog.debug(f"start to execute {__file__}")

    def do_offline_split(self):
        with tempfile.TemporaryDirectory(prefix="offline-split-") as tmp:
            root = Path(tmp)
            with self.case.native_ports() as holders:
                port = holders[0].getsockname()[1]
                holders[0].close()
                cfg = self.case.write_instance_cfg(root, 1, port, port)
                process = None
                try:
                    process, cfg = self.case.start_instance(root, 1, port)
                    self.case.wait_cluster(root, cfg, port, 1)
                    statements = [
                        "create database splitdb vgroups 1 replica 1",
                        "create database keepdb vgroups 1 replica 1",
                        "create stable splitdb.st (ts timestamp, value int) tags (tagval int)",
                    ]
                    for index in range(20):
                        statements.append(
                            f"create table splitdb.ct{index} using splitdb.st tags ({index})"
                        )
                        statements.append(
                            f"insert into splitdb.ct{index} values (1700000000000, {index})"
                        )
                    statements.extend([
                        "create table keepdb.t (ts timestamp, value int)",
                        "insert into keepdb.t values (1700000000000, 42)",
                    ])
                    self.case.native_sql(root, cfg, port, statements)
                    query = self.case.native_query
                    old = query(root, cfg, port,
                                "select vgroup_id from information_schema.ins_vgroups "
                                "where db_name='splitdb'")
                    assert len(old) == 1, old
                    old_id = old[0][0]
                    keep = query(root, cfg, port,
                                 "select vgroup_id from information_schema.ins_vgroups "
                                 "where db_name='keepdb'")
                    assert len(keep) == 1, keep
                    before = query(root, cfg, port,
                                   "select tbname, value from splitdb.st order by tbname")
                    assert len(before) == 20, before
                    self.case.stop_instances([process])
                    process = None

                    result = subprocess.run(
                        [self.case.binary, "-c", str(cfg), "--split", "vgroup", str(old_id)],
                        cwd=root, env=self.case.native_environment(), capture_output=True,
                        text=True, timeout=180,
                    )
                    assert result.returncode == 0, result.stdout + result.stderr

                    process, cfg = self.case.start_instance(root, 1, port)
                    self.case.wait_cluster(root, cfg, port, 1)
                    groups = query(root, cfg, port,
                                   "select vgroup_id from information_schema.ins_vgroups "
                                   "where db_name='splitdb'")
                    assert len(groups) == 2 and old_id not in [row[0] for row in groups], groups
                    assert query(root, cfg, port,
                                 "select vgroup_id from information_schema.ins_vgroups "
                                 "where db_name='keepdb'") == keep
                    assert query(root, cfg, port,
                                 "select tbname, value from splitdb.st order by tbname") == before
                    assert query(root, cfg, port, "select value from keepdb.t") == [[42]]
                    self.case.native_sql(root, cfg, port, [
                        "insert into splitdb.ct0 values (1700000001000, 100)",
                        "create table splitdb.newtable using splitdb.st tags (100)",
                        "insert into splitdb.newtable values (1700000001000, 101)",
                    ])
                    assert query(root, cfg, port, "select count(*) from splitdb.st") == [[22]]
                    self.case.stop_instances([process])
                    process = None
                    process, cfg = self.case.start_instance(root, 1, port)
                    self.case.wait_cluster(root, cfg, port, 1)
                    assert query(root, cfg, port, "select count(*) from splitdb.st") == [[22]]
                    self.case.stop_instances([process])
                    process = None
                    data = root / "d1/data"
                    failed = subprocess.run(
                        [self.case.binary, "-c", str(cfg), "--split", "vgroup", "2147483647"],
                        cwd=root, env=self.case.native_environment(), capture_output=True,
                        text=True, timeout=180,
                    )
                    assert failed.returncode != 0, failed.stdout + failed.stderr
                    assert "restore the complete backup" in failed.stdout.lower()
                    marker = data / ".offline-split-in-progress"
                    assert marker.is_file()
                    startup = subprocess.run(
                        [self.case.binary, "-c", str(cfg)], cwd=root,
                        env=self.case.native_environment(), capture_output=True,
                        text=True, timeout=30,
                    )
                    assert startup.returncode != 0
                    assert "restore the complete backup" in startup.stdout.lower()
                    assert marker.is_file()
                finally:
                    if process is not None:
                        self.case.stop_instances([process])
        print("offline vgroup split and restart ..................... [passed]")

    @pytest.mark.skipif(os.name != "posix", reason="requires isolated POSIX daemon")
    def test_offline_split_vgroup(self):
        """Split one vgroup while a single dnode is stopped

        1. Create source and unrelated vgroups with data on an isolated instance.
        2. Split offline, restart and verify data, routing, and subsequent writes.

        Catalog:
            - Database:Sync

        Since: v3.4.4.2

        Labels: common,ci,integration,functional

        Jira: None

        History:
            - 2026-12-07 Codex Add offline vgroup split coverage
        """
        self.do_offline_split()

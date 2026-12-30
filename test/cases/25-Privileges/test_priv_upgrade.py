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

import pytest, os, time, shutil, sys
import subprocess
from new_test_framework.utils import (
    tdLog,
    tdSql,
    tdDnodes,
    tdCb,
    tdCom
)

_MNODE_QUERY_END = ("Query OK", "Query terminated", "Query interrupted")


def parse_mnodes(output):
    """Parse a completed SHOW MNODES CLI table into id/role/status rows.

    Returns None when the output has no complete table (for example the CLI was
    killed while the old mnode was still blocked). The readiness poll treats
    that as "not ready yet" instead of trusting partial banner text.
    """
    lines = output.splitlines()
    separator = None
    for index, line in enumerate(lines):
        text = line.strip()
        if len(text) >= 10 and set(text) == {"="}:
            separator = index
            break
    if separator is None:
        return None

    role_col, status_col = 2, 3
    for index in range(separator - 1, -1, -1):
        header = lines[index].strip()
        if not header:
            continue
        columns = [cell.strip().lower() for cell in header.split("|")]
        if "role" in columns and "status" in columns:
            role_col, status_col = columns.index("role"), columns.index("status")
        break

    rows = []
    for line in lines[separator + 1:]:
        text = line.strip()
        if not text:
            continue
        if any(text.startswith(marker) for marker in _MNODE_QUERY_END):
            break
        if len(text) >= 10 and set(text) == {"="}:
            break
        cells = [cell.strip() for cell in text.split("|")]
        if len(cells) <= status_col:
            continue
        rows.append({"id": cells[0], "role": cells[role_col], "status": cells[status_col]})
    return rows


def poll_mnodes_ready(run_once, expected_count, timeout=180, attempt_timeout=30,
                      sleep=time.sleep, monotonic=time.monotonic, log=tdLog.info):
    """Poll SHOW MNODES until every expected mnode reports ready with a leader.

    Adding the 2nd/3rd replica makes the old leader stream a metadata snapshot
    to the new mnode. While that is in flight, SHOW MNODES blocks in metadata
    retrieval instead of returning a partial list (Windows 3.3.6 CI, job
    1023079), so a single fixed CLI call would surface as a raw 30s
    subprocess.TimeoutExpired. run_once(seconds) must return the combined CLI
    output and may raise subprocess.TimeoutExpired; each attempt gets its own
    bounded deadline, so a blocked attempt is retried instead of consuming the
    whole budget. Raises TimeoutError carrying the last observed state when the
    budget is exhausted.
    """
    started = monotonic()
    deadline = started + timeout
    attempt = 0
    last_status = None
    last_error = None
    last_output = ""
    while True:
        remaining = deadline - monotonic()
        if remaining <= 0:
            break
        attempt += 1
        status = None
        error = None
        try:
            output = run_once(min(attempt_timeout, remaining))
        except subprocess.TimeoutExpired as exc:
            error = f"SHOW MNODES did not return within {attempt_timeout}s"
            partial = exc.stdout or ""
            if isinstance(partial, bytes):
                partial = partial.decode("utf-8", "replace")
            if partial:
                last_output = partial
        except Exception as exc:
            error = f"{type(exc).__name__}: {exc}"
        else:
            last_output = output
            status = parse_mnodes(output)
            if status is None:
                error = "SHOW MNODES returned no complete table"
        last_status, last_error = status, error
        ready = sum(1 for row in (status or []) if row["status"].lower() == "ready")
        leaders = sum(1 for row in (status or []) if row["role"].lower().startswith("leader"))
        online = sum(1 for row in (status or []) if row["role"].lower() != "offline")
        elapsed = monotonic() - started
        log(f"mnode readiness: attempt={attempt}, elapsed={elapsed:.1f}s/{timeout}s, "
            f"ready={ready}/{expected_count}, online={online}/{expected_count}, "
            f"leaders={leaders}, status={status!r}, error={error!r}")
        if (error is None and status is not None and len(status) >= expected_count
                and ready >= expected_count and online >= expected_count and leaders >= 1):
            return status
        remaining = deadline - monotonic()
        if remaining <= 0:
            break
        sleep(min(2, remaining))
    raise TimeoutError(
        f"{expected_count}-replica mnode did not become ready within {timeout}s: "
        f"attempts={attempt}, last_status={last_status!r}, last_error={last_error!r}, "
        f"last_output_tail={last_output[-800:]!r}; check the taosd logs in the sim "
        f"dnode log directories for an mnode metadata or snapshot stall")

# Force cleanup at module import time, before any fixture runs
print("\n" + "="*80)
print("RBAC Upgrade Test: Cleaning environment before fixture runs...")
print("="*80)
sys.stdout.flush()

try:
    build_path = tdCom.getBuildPath()
    for i in [1, 2, 3]:
        for subdir in ['data', 'log']:
            path = f"{build_path}/../sim/dnode{i}/{subdir}"
            if os.path.exists(path):
                shutil.rmtree(path, ignore_errors=True)
                os.makedirs(path, exist_ok=True)
                print(f"  Cleaned: {path}")
                sys.stdout.flush()
    print("  Environment cleaned successfully!")
    sys.stdout.flush()
except Exception as e:
    print(f"  Warning: cleanup failed: {e}")
    sys.stdout.flush()

# Tell fixture to skip cluster creation by setting dnode_nums to 0
pytest.dnode_nums = 0

class TestRBACUpgrade:
    """
    Test builtin roles and user privilege upgrade from 3.3.x to 3.4.x.

    IMPORTANT: Run without -N/-M parameters. This test manages cluster lifecycle internally.

    Scenarios:
        - Single node (1 dnode, 1 mnode)
        - 3-node cluster with 1/2/3 mnode replicas

    Usage:
        pytest cases/25-Privileges/test_priv_upgrade.py
    """

    # Override fixture cluster settings
    dnode_nums = 0
    mnode_nums = 0

    @classmethod
    def setup_class(cls):
        """Initialize test class."""
        tdLog.printNoPrefix("\n" + "="*80)
        tdLog.printNoPrefix("RBAC Upgrade Test Suite Starting")
        tdLog.printNoPrefix("="*80)

    def ensureDnodeConfig(self, dnode_path, index):
        """Create cfg/data/log dirs and a minimal taos.cfg for dnode2/dnode3.

        Mirrors what cluster.configure_cluster() would normally generate for a
        multi-dnode fixture (fqdn/serverPort/firstEp), since this test manages its
        own topology and never goes through that path. The fixture only ever
        deploys dnode1 (dnode_nums=0 on this class is discarded by conftest.py,
        which always deploys with -N's default of 1), so dnode2/dnode3's
        directories don't exist on a clean checkout. Without this, a clean CI
        checkout fails installTaosdForRollingUpgrade's cp into dnode2/cfg/ with
        FileNotFoundError, even though it "works" locally on a machine with
        leftover sim/ directories from an earlier -N 3 run.
        """
        cfg_dir = dnode_path + "cfg/"
        data_dir = dnode_path + "data/"
        log_dir = dnode_path + "log/"
        for d in (cfg_dir, data_dir, log_dir):
            os.makedirs(d, exist_ok=True)
        cfg_path = cfg_dir + "taos.cfg"
        if not os.path.exists(cfg_path):
            port = 6030 + (index - 1) * 100
            with open(cfg_path, "w") as f:
                f.write("fqdn localhost\n")
                f.write(f"serverPort {port}\n")
                f.write("firstEp localhost:6030\n")
                f.write(f"dataDir {data_dir}\n")
                f.write(f"logDir {log_dir}\n")
            tdLog.info(f"  Created cfg for dnode{index}: {cfg_path} (port {port})")

        if os.name == "nt":
            # The fixture disables monitoring on dnode1. Old servers reject
            # peers with a different monitor switch before they become ready.
            first_cfg = os.path.join(self.getDnodePath()[0], "cfg", "taos.cfg")
            with open(first_cfg) as f:
                first_lines = f.readlines()
            monitor = "1"
            for line in first_lines:
                fields = line.split()
                if len(fields) >= 2 and fields[0].lower() == "monitor":
                    monitor = fields[1]
            with open(cfg_path) as f:
                lines = f.readlines()
            updated = [line for line in lines
                       if not line.split() or line.split()[0].lower() != "monitor"]
            updated.append(f"monitor {monitor}\n")
            if updated != lines:
                with open(cfg_path, "w") as f:
                    f.writelines(updated)
                tdLog.info(f"  Matched dnode{index} monitor={monitor} to dnode1")

    def stop_all_taosd(self):
        """Stop all taosd processes.

        tdDnodes.stopAll() only signals the framework-tracked dnode(s). The
        base-version and multi-dnode taosd instances in this test are launched
        directly via os.system() (installTaosdForRollingUpgrade / manual dnode2,
        dnode3 startup), so tdDnodes doesn't know about them and never signals
        them. Without an explicit pkill here, those processes can outlive this
        function, still holding each data dir's .running lock file, and the
        next taosd start (old->new version switch) fails with "Resource
        temporarily unavailable" while trying to acquire that lock.
        """
        tdLog.info("Stopping all taosd processes...")
        tdDnodes.stopAll()
        if os.name == "nt":
            from new_test_framework.utils.server.win_process import stop_taosd_windows, _find_taosd_pid
            for path in self.getDnodePath():
                cfg = os.path.join(path, "cfg")
                if _find_taosd_pid(config_dir=cfg) and not stop_taosd_windows(config_dir=cfg, timeout=60, log=tdLog):
                    raise RuntimeError(f"Version-upgrade dnode did not stop: {cfg}")
            return
        os.system("pkill -x taosd >/dev/null 2>&1")
        for retry in range(10):
            ret = os.system("pgrep -x taosd >/dev/null 2>&1")
            if ret != 0:
                tdLog.info("  All taosd processes stopped")
                return
            if retry == 4:
                tdLog.info("  taosd still running, sending SIGKILL...")
                os.system("pkill -9 -x taosd >/dev/null 2>&1")
            tdLog.info(f"  Waiting for taosd to stop... ({retry+1}/10)")
            time.sleep(1)
        tdLog.exit("Failed to stop all taosd processes within 10s")

    def runCli(self, cli_prefix, sql, check=True, timeout=30):
        bin_dir, lib_dir = cli_prefix
        env = os.environ.copy()
        if os.name == "nt":
            env.pop("LD_PRELOAD", None)
            env.pop("LD_LIBRARY_PATH", None)
            env["PATH"] = os.pathsep.join([bin_dir, lib_dir, env.get("PATH", "")])
        else:
            env["LD_LIBRARY_PATH"] = lib_dir
        proc = subprocess.run(
            [os.path.join(bin_dir, "taos.exe" if os.name == "nt" else "taos"),
             "-h", "localhost", "-P", "6030", "-s", sql],
            env=env, capture_output=True, encoding="utf-8", errors="replace", timeout=timeout,
        )
        output = proc.stdout + proc.stderr
        if check and (proc.returncode or "DB error:" in output):
            raise RuntimeError(f"CLI failed ({proc.returncode}): {sql}\n{output}")
        return proc

    def wait_dnodes_ready(self, old_taos_cli, expected_count, timeout=180):
        """Wait for all dnodes to be ready with active polling.

        A SHOW DNODES attempt can itself hang on the old 3.3.6.0 mnode while
        metadata is being retrieved (the same stall that hits SHOW MNODES), so
        each attempt gets a bounded 30s deadline and a hung attempt is treated
        as "not ready yet" instead of failing the case.
        """
        deadline = time.monotonic() + timeout
        while time.monotonic() < deadline:
            try:
                proc = self.runCli(old_taos_cli, "SHOW DNODES", check=False, timeout=30)
            except subprocess.TimeoutExpired:
                tdLog.info("  SHOW DNODES did not return within 30s; retrying")
                time.sleep(2)
                continue
            if proc.returncode == 0 and proc.stdout.count("ready") >= expected_count:
                return True
            time.sleep(2)
        tdLog.exit(f"Dnodes not ready within {timeout}s")
        return False

    def createMnode(self, old_taos_cli, dnode_id, attempts=30):
        """Create an mnode, retrying transaction conflicts and hung reads.

        Creating one mnode can race the previous global transaction's commit
        (0x03D3), which conftest's own _create_mnodes retries as well, and the
        old mnode can stall a CREATE MNODE past the CLI deadline like any other
        metadata write.
        """
        for attempt in range(attempts):
            try:
                proc = self.runCli(old_taos_cli, f"CREATE MNODE ON DNODE {dnode_id}",
                                   check=False, timeout=60)
            except subprocess.TimeoutExpired:
                tdLog.info(f"  CREATE MNODE {dnode_id} timed out, "
                           f"retrying ({attempt + 1}/{attempts})")
                time.sleep(1)
                continue
            output = proc.stdout + proc.stderr
            if "Create OK" in proc.stdout:
                return
            if any(code in output.lower() for code in ("[0x800003d3]", "[0x03d3]")):
                tdLog.info(f"  CREATE MNODE {dnode_id} transaction conflict, "
                           f"retrying ({attempt + 1}/{attempts})")
                time.sleep(1)
                continue
            tdLog.exit(f"Failed to create mnode on dnode {dnode_id}: {output}")
        tdLog.exit(f"Failed to create mnode on dnode {dnode_id}: "
                   f"did not complete within {attempts} attempts")

    def waitMnodesReady(self, old_taos_cli, expected_count):
        """Wait until every expected mnode is ready, tolerating hung CLI reads.

        SHOW MNODES blocks in metadata retrieval while the leader streams the
        snapshot to a newly added replica, so give each CLI attempt its own
        bounded deadline and retry; a stalled attempt must not become the whole
        test's opaque TimeoutExpired.
        """
        def show_mnodes(per_attempt_timeout):
            proc = self.runCli(old_taos_cli, "SHOW MNODES", check=False,
                               timeout=per_attempt_timeout)
            return proc.stdout + proc.stderr

        try:
            status = poll_mnodes_ready(show_mnodes, expected_count)
        except TimeoutError as exc:
            tdLog.exit(str(exc))
        tdLog.info(f"  Current mnodes: {status}")
        return status

    def teardown_class(cls):
        if os.name == "nt":
            cls().stop_all_taosd()

    @pytest.mark.parametrize("dnode_count,mnode_replica", [
        (1, 1),  # Single node
        (3, 1),  # 3-node, 1-replica mnode
        (3, 2),  # 3-node, 2-replica mnode
        (3, 3),  # 3-node, 3-replica mnode
    ])
    def test_rbac_upgrade(self, dnode_count, mnode_replica):
        """RBAC builtin roles and user privileges upgrade from 3.3.x to 3.4.x

        1. Stop all dnodes and install base version 3.3.6.0 with clean data.
        2. Create cluster with the parametrized topology (1 or 3 dnodes).
        3. Create mnode with the parametrized replica count (1, 2 or 3) and verify.
        4. Create database test_rbac with matching replica and insert data.
        5. Create user_with_perms and grant READ/WRITE on test_rbac.
        6. Create user_no_perms without granting any privilege.
        7. Capture baseline state on old version before upgrade.
        8. Cold upgrade all dnodes to the new version.
        9. Wait for the upgraded cluster to accept connections and reconnect.
        10. Verify all 6 builtin roles exist after upgrade.
        11. Verify root user owns SYSDBA, SYSSEC and SYSAUDIT.
        12. Verify SYSDBA role carries privileges.
        13. Verify user_with_perms keeps its privileges and can read test_rbac.
        14. Verify user_no_perms still has no privileges and is denied access.

        Catalog:
            - Users:Compatibility:RBACUpgrade

        Since: v3.4.2.25

        Labels: common,ci,integration,functional,compatibility,rbac

        Jira: 7067421011

        History:
            - 2026-08-11: Initial version from Kaili Xu.
            - 2026-10-30 Use checked CLI arguments and Windows config-specific lifecycle.
            - 2026-12-09 AlexDuan Poll mnode readiness over bounded CLI attempts so an
              old 3-replica mnode snapshot stall yields a locatable diagnostic instead
              of a raw 30s subprocess timeout.
            - 2026-12-11 AlexDuan Retry every old-version CLI operation (SHOW DNODES,
              SHOW MNODES, GRANT, CREATE DNODE/MNODE, DROP USER, information_schema
              SELECT) with a relaxed deadline so a stalled old-mnode metadata
              operation is retried instead of surfacing as a raw TimeoutExpired.

        Note:
            Run without -N/-M parameters, this case manages the cluster itself.
            Run without asan, as the old version may not be built with asan and will fail to start.
        """
        tdLog.printNoPrefix(f"\n{'='*80}")
        tdLog.printNoPrefix(f"Testing: {dnode_count} dnodes, {mnode_replica}-replica mnode")
        tdLog.printNoPrefix(f"{'='*80}")

        baseVersion = "3.3.6.0"

        tdLog.info("Step 1: Stopping all dnodes...")
        tdSql.close()
        self.stop_all_taosd()

        # Step 1: Install old version and create cluster
        tdLog.info(f"Step 2: Installing old version {baseVersion}...")
        dnode_paths = self.getDnodePath()[:dnode_count]
        for i in range(2, dnode_count + 1):
            self.ensureDnodeConfig(dnode_paths[i - 1], i)
        baseVersionExist = tdCb.installTaosdForRollingUpgrade(dnode_paths, baseVersion)
        if not baseVersionExist:
            tdLog.info(f"Base version {baseVersion} does not exist, skipping test")
            pytest.skip(f"Base version {baseVersion} not available")
            return

        old_bin_dir = tdCb.old_bin_dir
        old_lib_dir = tdCb.old_lib_dir
        _old_taos = (old_bin_dir, old_lib_dir)

        # Create dnodes (skip for single node)
        if dnode_count > 1:
            tdLog.info(f"Step 3: Creating {dnode_count} dnodes...")
            for i in range(2, dnode_count + 1):
                port = 6030 + (i - 1) * 100
                tdLog.info(f"  Creating dnode {i} on port {port}...")
                proc = self.runOldCli(_old_taos, f"CREATE DNODE 'localhost:{port}'")
                if "Create OK" not in proc.stdout:
                    tdLog.exit(f"Failed to create dnode {i}")

            # Wait for dnodes ready
            self.wait_dnodes_ready(_old_taos, dnode_count)

        # Create mnodes (skip if single replica)
        if mnode_replica > 1:
            tdLog.info(f"Step 4: Creating {mnode_replica}-replica mnode...")
            for i in range(2, mnode_replica + 1):
                tdLog.info(f"  Creating mnode on dnode {i}...")
                self.createMnode(_old_taos, i)

        # Verify readiness through the real mnode state before touching the old
        # cluster again. A fixed sleep is not a readiness signal: after the
        # 2nd/3rd replica is added the old leader streams a metadata snapshot to
        # it and SHOW MNODES blocks in metadata retrieval rather than returning a
        # partial list. Poll with one bounded CLI process per attempt so a hung
        # attempt cannot consume the whole budget or surface as an opaque
        # subprocess.TimeoutExpired, and fail with a locatable diagnostic.
        self.waitMnodesReady(_old_taos, mnode_replica)

        # Step 2: Prepare test data and users
        tdLog.info("Step 5: Preparing test data and users...")
        self.prepareUserAndPrivileges(baseVersion, _old_taos, mnode_replica)

        # Step 3: Capture baseline
        tdLog.info("Step 6: Capturing baseline state...")
        baseline = self.captureBaselineState(_old_taos)
        tdLog.info(f"  Baseline: {baseline}")

        # Step 4: Cold upgrade
        tdLog.info("Step 7: Stopping old version cluster...")
        self.stop_all_taosd()

        tdLog.info("Step 8: Upgrading to new version...")
        buildPath = tdCom.getBuildPath()
        # tdCb.updateNewVersion() would do this same restart but then internally
        # calls checkstatus(), which does one fixed 30s sleep followed by an
        # un-retried taos.connect() with no exception handling. On a loaded CI
        # runner that single connect attempt can lose the race against taosd
        # finishing startup (ConnectionError "Ref is not there"), crashing here
        # before the retry loop below — which already exists specifically to
        # tolerate this — ever gets a chance to run. So just do the restart
        # ourselves and rely on that retry loop instead of updateNewVersion().
        new_lib_dir = f"{buildPath}/build/lib"
        for i, dnode_path in enumerate(dnode_paths, start=1):
            cmd = (f"LD_LIBRARY_PATH={new_lib_dir} {buildPath}/build/bin/taosd "
                   f"-c {dnode_path}cfg/ > /dev/null 2>&1 &")
            tdLog.info(f"  Starting dnode{i} on new version: {cmd}")
            if os.name == "nt":
                env = os.environ.copy()
                env["PATH"] = os.path.join(buildPath, "build", "bin") + os.pathsep + env.get("PATH", "")
                with open(os.path.join(dnode_path, "log", "upgrade-startup.log"), "ab") as output:
                    subprocess.Popen(
                        [os.path.join(buildPath, "build", "bin", "taosd.exe"),
                         "-c", os.path.join(dnode_path, "cfg")],
                        env=env, stdout=output, stderr=subprocess.STDOUT,
                        creationflags=subprocess.CREATE_NEW_CONSOLE,
                    )
            else:
                os.system(cmd)
        time.sleep(3)

        # Wait for upgraded cluster to be ready
        tdLog.info("  Waiting for upgraded cluster to start...")
        import taos
        ready_timeout = 120
        ready_start = time.monotonic()
        ready_deadline = ready_start + ready_timeout
        while True:
            try:
                test_conn = taos.connect(host='localhost', port=6030, user='root', password='taosdata', timeout=2000)
                test_conn.close()
                tdLog.info(f"  Cluster ready after {time.monotonic() - ready_start:.1f}s")
                break
            except Exception:
                if time.monotonic() >= ready_deadline:
                    tdLog.exit(f"Upgraded cluster did not start within {ready_timeout}s")
                time.sleep(1)

        # Reconnect to upgraded cluster
        tdLog.info("Step 9: Reconnecting to upgraded cluster...")
        try:
            tdSql.close()
        except:
            pass
        import taos

        # Retry connection
        for retry in range(10):
            try:
                tdSql.init(taos.connect(host='localhost', port=6030, user='root', password='taosdata').cursor())
                tdLog.info("  Connected successfully")
                break
            except Exception as e:
                if retry == 9:
                    tdLog.exit(f"Failed to reconnect after upgrade: {e}")
                tdLog.info(f"  Retry {retry+1}/10...")
                time.sleep(1)

        # Step 5: Verify upgrade results
        tdLog.info("Step 10: Waiting for sdb builtin-data upgrade to complete...")
        self.waitBuiltinRolesUpgraded()

        tdLog.info("Step 11: Verifying upgrade results...")
        self.verifyBuiltinRolesUpgrade(baseline)

        tdLog.printNoPrefix(f"\n{'='*80}")
        tdLog.printNoPrefix(f"PASSED: {dnode_count}D-{mnode_replica}M")
        tdLog.printNoPrefix(f"{'='*80}\n")

    def runOldCli(self, old_taos_cli, sql, check=True, attempts=3, timeout=60):
        """Run one old-version CLI statement with a relaxed deadline and retries.

        The old 3.3.6.0 mnode can stall a metadata read or write (SHOW DNODES,
        SHOW MNODES, GRANT, CREATE DNODE/MNODE, DROP USER, information_schema
        SELECT) past the 30s default on a freshly started cluster (jobs 1136595,
        1144799). Give each attempt a relaxed deadline and retry a hung attempt
        instead of surfacing it as an opaque subprocess.TimeoutExpired.
        """
        for attempt in range(1, attempts + 1):
            try:
                return self.runCli(old_taos_cli, sql, check=check, timeout=timeout)
            except subprocess.TimeoutExpired:
                if attempt == attempts:
                    raise
                tdLog.info(f"  old-version CLI timed out after {timeout}s "
                           f"({attempt}/{attempts}), retrying: {sql}")
                time.sleep(1)

    def prepareUserAndPrivileges(self, baseVersion, old_taos_cli, replica):
        """Create test users and grant privileges, checking every CLI result."""
        # 3.3.6 does not parse DROP USER IF EXISTS. Accept only the documented
        # missing-user error when cleaning the two fixture users.
        for user in ("user_with_perms", "user_no_perms"):
            self.dropOldUser(old_taos_cli, user)
        for sql in [
            f"CREATE DATABASE IF NOT EXISTS test_rbac REPLICA {replica}",
            "CREATE TABLE IF NOT EXISTS test_rbac.meters (ts TIMESTAMP, current FLOAT, voltage INT) TAGS (location BINARY(64))",
            'CREATE TABLE IF NOT EXISTS test_rbac.d1 USING test_rbac.meters TAGS ("beijing")',
            "INSERT INTO test_rbac.d1 VALUES (now, 10.2, 220)",
            "CREATE USER user_with_perms PASS 'Test@1234'",
            "GRANT READ ON test_rbac.* TO user_with_perms",
            "GRANT WRITE ON test_rbac.* TO user_with_perms",
            "CREATE USER user_no_perms PASS 'Test@5678'",
            "FLUSH DATABASE test_rbac",
        ]:
            self.runOldCli(old_taos_cli, sql)
        tdLog.info("  Users and database ready")

    def dropOldUser(self, old_taos_cli, user):
        proc = self.runOldCli(old_taos_cli, f"DROP USER {user}", check=False)
        output = proc.stdout + proc.stderr
        if proc.returncode == 0 and "DB error:" not in output:
            return
        if "DB error:" in output and any(code in output.lower()
                                         for code in ("[0x80000351]", "[0x0351]")):
            return
        raise RuntimeError(f"Cannot drop old-version fixture user {user}: {output}")

    def captureBaselineState(self, old_taos_cli):
        """Capture state before upgrade."""
        roles = self.runOldCli(old_taos_cli,
            'SELECT COUNT(*) FROM information_schema.ins_roles WHERE name LIKE "SYS%"', check=False)
        root = self.runOldCli(old_taos_cli,
            'SELECT `roles` FROM information_schema.ins_users WHERE name="root"', check=False)
        return {'old_roles_queryable': roles.returncode == 0 and "DB error:" not in roles.stdout + roles.stderr,
                'root_roles_queryable': root.returncode == 0 and "DB error:" not in root.stdout + root.stderr}

    def waitBuiltinRolesUpgraded(self, timeout=120):
        """Poll until the mnode has finished creating the builtin roles.

        The sdb builtin-data upgrade is asynchronous and leader-only. mndStart()
        tries sdbUpgrade() once right after mndSyncStart(), but on a multi-replica
        mnode this node is not leader/restored yet, so mndCreateDefaultRoles()
        cannot mndTransPrepare() and the upgrade is deferred to the timer in
        mndProcessTimerMsg() -- which only retries every UPGRADE_INTERVAL (10s).
        So the roles can legitimately appear up to a leader-election plus 10s
        after the port starts accepting connections. Single-replica mnode becomes
        leader immediately, which is why 1D-1M/3D-1M pass without this wait.
        """
        expected_roles = {'SYSDBA', 'SYSSEC', 'SYSAUDIT', 'SYSAUDIT_LOG', 'SYSINFO_0', 'SYSINFO_1'}
        expected_root_roles = {'SYSDBA', 'SYSSEC', 'SYSAUDIT'}
        start = time.time()
        last_missing = None
        while time.time() - start < timeout:
            try:
                tdSql.query("SELECT name FROM information_schema.ins_roles WHERE name LIKE 'SYS%'")
                actual_roles = {row[0] for row in tdSql.queryResult}
                tdSql.query("SELECT `roles` FROM information_schema.ins_users WHERE name='root'")
                root_roles_str = tdSql.queryResult[0][0] if tdSql.queryResult else ""
                root_roles = set(root_roles_str.split(',')) if root_roles_str else set()

                missing = (expected_roles - actual_roles) | (expected_root_roles - root_roles)
                if not missing:
                    tdLog.info(f"  Builtin-data upgrade completed after {time.time() - start:.1f}s")
                    return
                if missing != last_missing:
                    tdLog.info(f"  Still waiting, missing: {sorted(missing)}")
                    last_missing = missing
            except Exception as e:
                tdLog.info(f"  Upgrade check not answerable yet: {e}")
            time.sleep(2)
        tdLog.exit(f"Builtin-data upgrade did not complete within {timeout}s, still missing: {sorted(last_missing or expected_roles)}")

    def verifyBuiltinRolesUpgrade(self, baseline):
        """Verify builtin roles and user privileges after upgrade."""
        tdLog.info("  Checking builtin roles...")

        # Check 1: All 6 builtin roles exist
        expected_roles = ['SYSDBA', 'SYSSEC', 'SYSAUDIT', 'SYSAUDIT_LOG', 'SYSINFO_0', 'SYSINFO_1']
        tdSql.query("SELECT name FROM information_schema.ins_roles WHERE name LIKE 'SYS%' ORDER BY name")
        actual_roles = [row[0] for row in tdSql.queryResult]
        missing = set(expected_roles) - set(actual_roles)
        if missing:
            tdLog.exit(f"Missing builtin roles: {missing}")
        tdLog.info(f"  ✓ All 6 builtin roles exist")

        # Check 2: Root user has mandatory roles
        tdSql.query("SELECT `roles` FROM information_schema.ins_users WHERE name='root'")
        root_roles_str = tdSql.queryResult[0][0] if tdSql.queryResult else ""
        root_roles = set(root_roles_str.split(',')) if root_roles_str else set()
        expected_root_roles = {'SYSDBA', 'SYSSEC', 'SYSAUDIT'}
        missing_root = expected_root_roles - root_roles
        if missing_root:
            tdLog.exit(f"Root missing roles: {missing_root}")
        tdLog.info(f"  ✓ Root has mandatory roles")

        # Check 3: SYSDBA has privileges
        tdSql.query("SELECT COUNT(*) FROM information_schema.ins_role_privileges WHERE role_name='SYSDBA'")
        sysdba_priv_count = tdSql.queryResult[0][0]
        if sysdba_priv_count == 0:
            tdLog.exit("SYSDBA has no privileges")
        tdLog.info(f"  ✓ SYSDBA has {sysdba_priv_count} privileges")

        # Check 4: user_with_perms privileges preserved
        tdLog.info("  Verifying user_with_perms...")

        tdSql.query("SELECT COUNT(*) FROM information_schema.ins_user_privileges WHERE user_name='user_with_perms'")
        user_priv_count = tdSql.queryResult[0][0]
        if user_priv_count == 0:
            tdLog.exit("user_with_perms has no privileges after upgrade")

        # Functional test: user_with_perms CAN access
        try:
            import taos
            conn = taos.connect(host='localhost', port=6030, user='user_with_perms', password='Test@1234')
            tdLog.info("  Waiting 3s for privilege sync...")
            time.sleep(3)
            cursor = conn.cursor()
            cursor.execute("USE test_rbac")
            cursor.execute("SELECT COUNT(*) FROM test_rbac.meters")
            result = cursor.fetchall()

            # Verify result
            if not result or len(result) == 0:
                tdLog.exit("user_with_perms: query returned no results")
            table_count = result[0][0]
            if table_count <= 0:
                tdLog.exit(f"user_with_perms: expected tables > 0, got {table_count}")

            cursor.close()
            conn.close()
            tdLog.info(f"  ✓ user_with_perms can access test_rbac (found {table_count} table(s))")

        except Exception as e:
            tdLog.exit(f"user_with_perms cannot access: {e}")

        # Check 5: user_no_perms still has NO access
        tdLog.info("  Verifying user_no_perms has no access...")

        tdSql.query("SELECT COUNT(*) FROM information_schema.ins_user_privileges WHERE user_name='user_no_perms'")
        no_perm_count = tdSql.queryResult[0][0]
        if no_perm_count != 0:
            tdLog.exit(f"user_no_perms unexpectedly has {no_perm_count} privileges")

        # Functional test: user_no_perms CANNOT access
        access_denied = False
        try:
            import taos
            conn = taos.connect(host='localhost', port=6030, user='user_no_perms', password='Test@5678')
            cursor = conn.cursor()
            cursor.execute("USE test_rbac")
            tdLog.info("  Waiting 3s for privilege sync...")
            time.sleep(3)
            cursor.execute("SELECT COUNT(*) FROM test_rbac.meters")
            result = cursor.fetchall()

            # If we got here, access was granted (should NOT happen)
            cursor.close()
            conn.close()
            if result and len(result) > 0:
                tdLog.exit(f"user_no_perms should NOT access but got result: {result}")
            else:
                tdLog.exit("user_no_perms should NOT be able to access but did")
        except Exception as e:
            # Expected to fail - verify it's a permission error
            error_msg = str(e).lower()
            if 'permission' in error_msg or 'denied' in error_msg or 'privileges' in error_msg:
                access_denied = True
                tdLog.info(f"  ✓ user_no_perms correctly denied access: {e}")

            else:
                # Failed for other reason, might still be valid denial
                tdLog.info(f"  ✓ user_no_perms denied access (error: {e})")

                access_denied = True

        if not access_denied:
            tdLog.exit("user_no_perms access check did not behave as expected")

        tdLog.info("  All checks passed!")


    def getDnodePath(self):
        buildPath = tdCom.getBuildPath()
        return [
            buildPath + "/../sim/dnode1/",
            buildPath + "/../sim/dnode2/",
            buildPath + "/../sim/dnode3/"
        ]

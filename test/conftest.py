# Copyright (c) 2025 TAOS Data, Inc. <jhtao@taosdata.com>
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

import copy
import json
import os
from pathlib import Path
import random
import shutil
import subprocess
import sys
import tempfile
import time
import uuid

import pytest


_WINDOWS_DLL_DIR = None
_POSIX_TAOS_LIB_SENTINEL = "_TAOS_TEST_LIB_DIR"


def _create_mnodes(cursor, mnode_count, timeout=180):
    for dnode_id in range(2, mnode_count + 1):
        deadline = time.monotonic() + timeout
        statement = f"create mnode on dnode {dnode_id}"
        while True:
            try:
                cursor.execute(statement)
                break
            except Exception as exc:
                errno = getattr(exc, "errno", None)
                # A previous global transaction can still be committing.
                if errno is None or (errno & 0xFFFF) != 0x03D3:
                    raise
                if time.monotonic() >= deadline:
                    raise TimeoutError(f"{statement}: transaction conflict after {timeout}s") from exc
                time.sleep(1)

        while True:
            cursor.execute("select `id`, `role`, `status` from information_schema.ins_mnodes")
            rows = cursor.fetchall()
            if (set(row[0] for row in rows) == set(range(1, dnode_id + 1))
                    and sum(row[1] == "leader" for row in rows) == 1
                    and all(row[1] in ("leader", "follower") and row[2] == "ready" for row in rows)):
                break
            if time.monotonic() >= deadline:
                raise TimeoutError(f"{statement}: mnodes not ready after {timeout}s: {rows!r}")
            time.sleep(1)


def _apply_runtime_exports(env, output):
    for line in output.splitlines():
        if not line.startswith('export '):
            continue
        key, value = line[len('export '):].split('=', 1)
        if key == 'DYLD_LIBRARY_PATH' and sys.platform != 'darwin':
            continue
        env[key] = value.replace(f'${key}', env.get(key, ''))


def _stage_without_interpreter_leaks(env):
    """Bash and git exit non-zero when libasan reports their own allocations."""
    if env.get('CI_ASAN_BUILD') != '1' and 'libasan' not in env.get('LD_PRELOAD', ''):
        return env
    for name in ('ASAN_OPTIONS', 'LSAN_OPTIONS'):
        options = [
            option for option in env.get(name, '').split(':')
            if option and not option.startswith('detect_leaks=')
        ]
        options.append('detect_leaks=0')
        env[name] = ':'.join(options)
    return env


def _stage_fq_runtime_libs(build_dir, env):
    script = (
        Path(__file__).resolve().parent
        / 'cases'
        / '09-DataQuerying'
        / '19-FederatedQuery'
        / 'ensure_fq_runtime_libs.sh'
    )
    if not script.exists():
        return

    run_env = _stage_without_interpreter_leaks(env.copy())
    run_env.setdefault('TD_BUILD_DIR', str(build_dir))
    run_env.setdefault('FQ_PYTHON', sys.executable)
    timeout = int(os.getenv('FQ_RUNTIME_LIBS_TIMEOUT_S', '900'))
    try:
        result = subprocess.run(
            ['bash', str(script)],
            env=run_env,
            stdout=subprocess.PIPE,
            stderr=subprocess.STDOUT,
            text=True,
            timeout=timeout,
        )
    except subprocess.TimeoutExpired as exc:
        output = exc.stdout or ''
        raise RuntimeError(
            f'failed to stage federated-query runtime libs: timed out after '
            f'{timeout}s\n{output}'
        ) from exc
    if result.returncode != 0:
        raise RuntimeError(f'failed to stage federated-query runtime libs: {result.returncode}\n{result.stdout}')
    _apply_runtime_exports(env, result.stdout)


def _setup_windows_taos_dll_dir():
    if os.name != "nt":
        return

    candidates = []
    env_bin = os.getenv("TAOS_BIN_PATH")
    if env_bin:
        candidate = Path(env_bin).resolve()
        missing = [name for name in ("taosd.exe", "taos.dll") if not (candidate / name).is_file()]
        if missing:
            raise pytest.UsageError(
                f"TAOS_BIN_PATH={candidate} is missing Windows test artifacts: "
                f"{', '.join(missing)}. Build the selected revision before running tests."
            )
        candidates.append(candidate)

    for parent in Path(__file__).resolve().parents:
        candidate = parent / "debug" / "build" / "bin"
        if (candidate / "taosd.exe").exists() and (candidate / "taos.dll").exists():
            candidates.append(candidate)

    seen = set()
    for candidate in candidates:
        candidate = candidate.resolve()
        key = str(candidate).lower()
        if key in seen:
            continue
        seen.add(key)
        if not candidate.is_dir():
            continue

        candidate_str = str(candidate)
        path_items = os.environ.get("PATH", "").split(os.pathsep)
        if not any(item.lower() == candidate_str.lower() for item in path_items if item):
            os.environ["PATH"] = candidate_str + os.pathsep + os.environ.get("PATH", "")

        global _WINDOWS_DLL_DIR
        if hasattr(os, "add_dll_directory"):
            _WINDOWS_DLL_DIR = os.add_dll_directory(candidate_str)
        break


def _raise_open_files_limit(target=1048576):
    """Raise the open-files (RLIMIT_NOFILE) limit for this pytest process.

    The test client opens many TDengine connections (every self.login()
    reconnects to each dnode) plus allure result files. A low fd ceiling causes
    two fd-exhaustion failure modes under parallel CI + ASAN:
      - client socket/fd exhaustion -> 0x012f "third party error" at connect
      - pytest/allure -> "OSError: [Errno 24] Too many open files" which aborts
        the whole session with an INTERNALERROR (not a normal test failure).

    Raising the soft limit up to the hard limit needs no privilege. Raising the
    hard limit needs CAP_SYS_RESOURCE, which the CI container has (--privileged);
    when unavailable we silently fall back to the hard limit. This only affects
    this process and its children; taosd is launched separately and manages its
    own limit in remote.py.
    """
    try:
        import resource
    except ImportError:
        return  # not POSIX (e.g. Windows); nothing to do

    soft, hard = resource.getrlimit(resource.RLIMIT_NOFILE)

    # Best effort: try to raise the hard limit too (needs CAP_SYS_RESOURCE).
    if hard != resource.RLIM_INFINITY and hard < target:
        try:
            resource.setrlimit(resource.RLIMIT_NOFILE, (target, target))
            soft, hard = resource.getrlimit(resource.RLIMIT_NOFILE)
        except (ValueError, OSError):
            pass  # not permitted; keep the existing hard limit

    desired = target if hard == resource.RLIM_INFINITY else min(target, hard)
    if soft == resource.RLIM_INFINITY or soft >= desired:
        return
    try:
        resource.setrlimit(resource.RLIMIT_NOFILE, (desired, hard))
    except (ValueError, OSError):
        pass


def _is_federated_query_pytest_invocation():
    if os.getenv("FQ_FORCE_LOCAL_LIBTAOS") == "1":
        return True

    hints = (
        "19-FederatedQuery",
        "05-VirtualTables",
        "03-ExtSource",
        "FederatedQuery",
        "federated_query",
        "test_fq_",
        # Federated-stream suites drive the same external sources (SQL Server
        # included) and need the same FQ runtime staging; without this hint an
        # fs-only CI job on a fresh worker never staged the msodbcsql
        # resources and every case failed in the first sqlcmd with
        # SQLAllocHandle(HENV).
        "test_fs_",
        # Virtual-table stream suites live under 18-StreamProcessing/20-UseCase
        # and drive the same external sources (SQL Server included), so they
        # need the same staging instead of relying on FQ_FORCE_LOCAL_LIBTAOS.
        "test_virtual_stream_",
    )
    return any(any(hint in arg for hint in hints) for arg in sys.argv[1:])


def _iter_local_taos_lib_dirs():
    candidates = []
    env_bin = os.getenv("TAOS_BIN_PATH")
    if env_bin:
        bin_path = Path(env_bin)
        if bin_path.is_file():
            bin_path = bin_path.parent
        if bin_path.name == "bin":
            candidates.append(bin_path.parent / "lib")
        else:
            candidates.append(bin_path / "lib")

    taosd_name = "taosd.exe" if os.name == "nt" else "taosd"
    if os.name == "nt":
        libtaos_name = "taos.dll"
    elif sys.platform == "darwin":
        libtaos_name = "libtaos.dylib"
    else:
        libtaos_name = "libtaos.so"
    for parent in Path(__file__).resolve().parents:
        build_dir = parent / "debug" / "build"
        bin_dir = build_dir / "bin"
        lib_dir = build_dir / "lib"
        if (bin_dir / taosd_name).exists() and (lib_dir / libtaos_name).exists():
            candidates.append(lib_dir)

    seen = set()
    for candidate in candidates:
        try:
            resolved = candidate.resolve()
        except OSError:
            continue
        key = os.path.normcase(str(resolved))
        if key in seen or not resolved.is_dir():
            continue
        seen.add(key)
        yield resolved


def _setup_posix_taos_lib_dir():
    if os.name == "nt" or not _is_federated_query_pytest_invocation():
        return

    lib_env = "DYLD_LIBRARY_PATH" if sys.platform == "darwin" else "LD_LIBRARY_PATH"
    current_marker = os.getenv(_POSIX_TAOS_LIB_SENTINEL, "")
    current_paths = [p for p in os.environ.get(lib_env, "").split(os.pathsep) if p]

    for lib_dir in _iter_local_taos_lib_dirs():
        lib_dir_str = str(lib_dir)
        if current_marker == lib_dir_str:
            return

        if current_paths and os.path.realpath(current_paths[0]) == lib_dir_str:
            _stage_fq_runtime_libs(lib_dir.parent.parent, os.environ)
            os.environ[_POSIX_TAOS_LIB_SENTINEL] = lib_dir_str
            return

        pruned = [p for p in current_paths if os.path.realpath(p) != lib_dir_str]
        os.environ[lib_env] = os.pathsep.join([lib_dir_str] + pruned)
        _stage_fq_runtime_libs(lib_dir.parent.parent, os.environ)
        os.environ[_POSIX_TAOS_LIB_SENTINEL] = lib_dir_str
        os.execv(sys.executable, [sys.executable] + sys.argv)
_raise_open_files_limit()
_setup_windows_taos_dll_dir()
_setup_posix_taos_lib_dir()

from new_test_framework.utils import (
    BeforeTest,
    eos,
    etool,
    eutil,
    tdLog,
    tdSql,
    tdStmt2,
)


def pytest_addoption(parser):
    parser.addoption(
        "--yaml_file", action="store", help="config YAML file in env directory"
    )
    parser.addoption("-N", action="store", help="start dnodes numbers in clusters")
    parser.addoption("-M", action="store", help="create mnode numbers in clusters")
    parser.addoption("-R", action="store_true", help="restful realization form")
    parser.addoption(
        "-B",
        action="store_true",
        help="start taosAdapter but not connect with taosrest",
    )
    parser.addoption("-Q", action="store", help="set queryPolicy in one dnode")
    parser.addoption(
        "-D", action="store", help="set disk number on each level. range 1 ~ 10"
    )
    parser.addoption("-K", action="store_true", help="taoskeeper realization form")
    parser.addoption(
        "-L", action="store", help="set multiple level number. range 1 ~ 3"
    )
    parser.addoption("-C", action="store", help="create Dnode Numbers in one cluster")
    parser.addoption("-I", action="store", help="independentMnode Mnode")
    parser.addoption("-A", action="store_true", help="address sanitizer mode")
    parser.addoption("--replica", action="store", help="the number of replicas")
    parser.addoption(
        "--clean",
        action="store_true",
        help="Clean test env processe and workdir before deploy",
    )
    parser.addoption("--tsim", action="store", help="tsim test file")
    parser.addoption(
        "--skip_test",
        action="store_true",
        help="Only do deploy or install without running test",
    )
    parser.addoption(
        "--skip_deploy",
        action="store_true",
        help="Only run test without start TDengine",
    )
    parser.addoption(
        "--debug_log", action="store_true", help="Enable debug log output."
    )
    parser.addoption(
        "--testlist",
        action="store",
        help="Path to file containing list of test files to run",
    )
    parser.addoption(
        "--skip_stop",
        action="store_true",
        help="Do not destroy/stop the TDengine cluster after test class execution (for debugging or keeping environment alive)",
    )
    parser.addoption(
        "--only_deploy",
        action="store_true",
        help="Only deploy the environment without running any test cases",
    )
    # parser.addoption("--setup_all", action="store_true",
    #                help="Setup environment once before all tests running")


def pytest_configure(config):
    # log_level = logging.DEBUG if config.getoption("--debug_log") else logging.INFO
    # logging.basicConfig(level=log_level, format='%(asctime)s [%(levelname)s]: %(message)s')

    config.addinivalue_line(
        "markers",
        "tsim: mark test to have its name dynamically modified based on --tsim file name",
    )


@pytest.fixture(scope="session", autouse=True)
def before_test_session(request):
    before_test = BeforeTest(request)
    request.session.before_test = before_test
    request.session.root_dir = request.config.rootdir

    # 部署参数解析，存入session变量
    if request.config.getoption("-M"):
        request.session.mnodes_num = int(request.config.getoption("-M"))
    else:
        request.session.mnodes_num = 1
    if request.config.getoption("--clean"):
        request.session.clean = True
    else:
        request.session.clean = False
    if request.config.getoption("--tsim"):
        request.session.tsim_file = request.config.getoption("--tsim")
    else:
        request.session.tsim_file = None
    if request.config.getoption("--replica"):
        request.session.replicaVar = int(request.config.getoption("--replica"))
    else:
        request.session.replicaVar = 1
    if request.config.getoption("--skip_deploy"):
        request.session.skip_deploy = True
    else:
        request.session.skip_deploy = False
    if request.config.getoption("--skip_test"):
        request.session.skip_test = True
    else:
        request.session.skip_test = False
    request.session.skip_stop = bool(request.config.getoption("--skip_stop"))
    if request.config.getoption("-A"):
        request.session.asan = True
    else:
        request.session.asan = False

    # 读取环境变量并存入 session 变量
    request.session.taos_bin_path = os.getenv('TAOS_BIN_PATH', None)
    request.session.taos_bin_path = request.session.before_test.get_taos_bin_path(request.session.taos_bin_path)
    
    request.session.work_dir = os.getenv('WORK_DIR', None)
    request.session.work_dir = request.session.before_test.get_and_mkdir_workdir(request.session.work_dir, request.session.taos_bin_path)
    if request.session.clean and os.path.exists(request.session.work_dir):
        tdLog.info(f"rm {request.session.work_dir} before deploy")
        # A taosd that is still shutting down can keep a log file mapped for a moment
        # after it is signalled.  On Windows that open handle makes rmtree() fail with
        # WinError 32 and aborts the case during setup, so retry instead of giving up on
        # the first attempt.
        last_err = None
        for attempt in range(10):
            try:
                shutil.rmtree(request.session.work_dir)
                last_err = None
                break
            except OSError as e:
                last_err = e
                tdLog.info(f"rmtree {request.session.work_dir} failed (attempt {attempt + 1}): {e}")
                time.sleep(2)
        if last_err is not None:
            raise last_err

    # 获取yaml文件，缓存到servers变量中，供cls使用
    if request.config.getoption("--yaml_file"):
        root_dir = request.config.rootdir
        request.session.yaml_file = request.config.getoption("--yaml_file")
        yaml_file = request.config.getoption("--yaml_file")
        # 构建 env 目录下的 yaml_file 路径
        yaml_file_path = os.path.join(root_dir, "env", request.session.yaml_file)

        # 检查文件是否存在
        if not os.path.isfile(yaml_file_path):
            raise pytest.UsageError(f"YAML file '{yaml_file_path}' does not exist.")

        request.session.before_test.get_config_from_yaml(request, yaml_file_path)
        tdLog.debug(f"taos_bin_path: {request.session.taos_bin_path}")
        if request.session.taos_bin_path is None:
            raise pytest.UsageError("TAOS_BIN_PATH is not set")
    # 配置参数解析，存入session变量
    else:
        tdLog.debug(f"taos_bin_path: {request.session.taos_bin_path}")
        if request.session.taos_bin_path is None:
            raise pytest.UsageError("TAOS_BIN_PATH is not set")
        if request.config.getoption("-N"):
            request.session.denodes_num = int(request.config.getoption("-N"))
        else:
            request.session.denodes_num = 1

        request.session.restful = False
        request.session.start_taosadapter = False
        if request.config.getoption("-R"):
            request.session.restful = True
            request.session.start_taosadapter = True

        if request.config.getoption("-B"):
            request.session.start_taosadapter = True

        if request.config.getoption("-K"):
            request.session.set_taoskeeper = True
        else:
            request.session.set_taoskeeper = False
        if request.config.getoption("-Q"):
            request.session.query_policy = int(request.config.getoption("-Q"))
        else:
            request.session.query_policy = 1
        if request.config.getoption("-I"):
            request.session.independentMnode = (
                True
                if request.config.getoption("-I") in ["True", "true", "1"]
                else False
            )
        else:
            request.session.independentMnode = False
        if request.config.getoption("-D"):
            request.session.disk = int(request.config.getoption("-D"))
        else:
            request.session.disk = 1
        if request.config.getoption("-L"):
            request.session.level = int(request.config.getoption("-L"))
        else:
            request.session.level = 1
        if request.config.getoption("-C"):
            request.session.create_dnode_num = int(request.config.getoption("-C"))
        else:
            request.session.create_dnode_num = request.session.denodes_num

        request.session.before_test.get_config_from_param(request)

    # Publish the validated bin path back into the environment.  A machine-wide
    # TAOS_BIN_PATH can be stale (it may name a build root that no longer
    # exists); get_taos_bin_path() already falls back to the local tree, but
    # tests and helper modules that look the client up by reading the variable
    # directly -- and every subprocess they spawn -- would otherwise keep using
    # the stale directory while the deployment itself used the fallback.
    if request.session.taos_bin_path:
        os.environ['TAOS_BIN_PATH'] = request.session.taos_bin_path

    if request.session.work_dir is None:
        raise pytest.UsageError("WORK_DIR is not set")


@pytest.fixture(scope="class", autouse=True)
def before_test_class(request):
    """
    获取session中的配置，建立连接
    测试结束后断开连接，清理环境
    """
    tdLog.debug(f"Current class name: {request.cls.__name__}")

    # 获取用例中可能需要用到的session变量
    request.cls.yaml_file = request.session.yaml_file
    request.cls.host = request.session.host
    request.cls.port = request.session.port
    request.cls.cfg_path = request.session.cfg_path
    request.cls.dnode_nums = request.session.denodes_num
    request.cls.mnode_nums = request.session.mnodes_num
    request.cls.restful = request.session.restful
    if request.session.restful:
        request.cls.taosadapter = request.session.adapter
    request.cls.set_taoskeeper = request.session.set_taoskeeper
    if request.session.set_taoskeeper:
        request.cls.taoskeeper = request.session.taoskeeper
    request.cls.query_policy = request.session.query_policy
    request.cls.replicaVar = request.session.replicaVar
    request.cls.tsim_file = request.session.tsim_file
    if request.session.tsim_file is not None:
        request.cls.tsim_path = request.session.tsim_path
    request.cls.taos_bin_path = request.session.taos_bin_path
    request.cls.lib_path = request.session.lib_path
    request.cls.work_dir = request.session.work_dir

    # 如果用例中定义了updatecfgDict，则更新配置
    if hasattr(request.cls, "updatecfgDict"):
        # Under ASAN builds taosd is significantly slower; give TTL background threads
        # more time by scaling up ttlPushInterval.  The test's own time.sleep() also
        # reads self.updatecfgDict['ttlPushInterval'], so both the daemon config and the
        # sleep duration are stretched together — no test logic change required.
        #
        # IMPORTANT: only apply the scale-up when ttlBatchDropNum is ALSO present.
        # Tests like test_table_param_ttl use a hard-coded wait timeout that does NOT
        # scale with ttlPushInterval; making the interval larger there would cause TTL
        # drops to miss the fixed deadline and fail.  ttlBatchDropNum is the key that
        # uniquely identifies the "batch-drop timing" scenario (test_subtable_ttl) where
        # the slow first batch needs more room before the next push scan fires.
        if os.environ.get("CI_ASAN_BUILD", "0") == "1" and \
                "ttlPushInterval" in request.cls.updatecfgDict and \
                "ttlBatchDropNum" in request.cls.updatecfgDict:
            _orig = request.cls.updatecfgDict['ttlPushInterval']
            request.cls.updatecfgDict['ttlPushInterval'] = _orig * 3
            tdLog.info(f"[ASAN] ttlPushInterval scaled: {_orig} -> {request.cls.updatecfgDict['ttlPushInterval']}")
        tdLog.info(f"update cfg: {request.cls.updatecfgDict}")
        request.session.before_test.update_cfg(request.cls.updatecfgDict)
    
    if hasattr(request.cls, "encryptConfig"):
        tdLog.info(f"encrypt config: {request.cls.encryptConfig}")
        request.session.before_test.update_encrypt_config(request.cls.encryptConfig)

    # 部署taosd，包括启动dnode，mnode，adapter
    if not request.session.skip_deploy:
        request.session.before_test.deploy_taos(
            request.cls.yaml_file, request.session.mnodes_num, request.session.clean
        )
    # 为老用例兼容，初始化老框架部分实例
    request.session.before_test.init_dnode_cluster(
        request,
        dnode_nums=request.cls.dnode_nums,
        mnode_nums=request.cls.mnode_nums,
        independentMnode=True,
        level=request.session.level,
        disk=request.session.disk,
    )

    # 建立连接
    request.cls.conn = request.session.before_test.get_taos_conn(request)
    tdSql.init(request.cls.conn.cursor())
    tdStmt2.init(request.cls.conn)
    tdSql.replica = request.session.replicaVar

    # 为兼容老用例，初始化原框架连接
    # tdSql_pytest.init(request.cls.conn.cursor())
    # tdSql_army.init(request.cls.conn.cursor())

    # 处理 -C 参数，如果未设置 -C 参数，create_dnode_num 和 -N 参数相同
    for i in range(1, request.session.create_dnode_num):
        tdSql.execute(f"create dnode localhost port {6030 + i * 100}")
    time.sleep(request.session.create_dnode_num)
    # check dnodes ready
    count = 0
    timeout = 60
    while count < timeout:
        tdSql.query("select * from information_schema.ins_dnodes")
        status = 0
        for i in range(len(tdSql.queryResult)):
            if tdSql.queryResult[i][4] == "ready":
                status += 1
        if status == request.session.create_dnode_num:
            tdLog.info("All dnodes are ready")
            break
        else:
            tdLog.info(
                f"{request.session.create_dnode_num} dnodes not all ready, ready number: {status}, total number: {tdSql.queryRows}"
            )
        time.sleep(1)
        count += 1
    else:
        tdLog.exit(
            f"{request.session.create_dnode_num} dnodes not all ready within {timeout}s!"
        )

    if request.session.mnodes_num:
        _create_mnodes(tdSql.cursor, request.session.mnodes_num)
        tdLog.debug(tdSql.query(f"show mnodes", row_tag=True))

    # 处理-Q参数，如果-Q参数不等于1，则创建qnode，并设置queryPolicy
    if request.session.query_policy != 1:
        try:
            tdSql.execute("create qnode on dnode 1", queryTimes=1)
        except Exception:
            pass  # Qnode may already exist in enterprise builds
        tdSql.execute(f'alter local "queryPolicy" "{request.session.query_policy}"')
        tdSql.query("show local variables")
        for i in range(len(tdSql.queryResult)):
            if tdSql.queryResult[i][0] == "queryPolicy":
                if int(tdSql.queryResult[i][1]) == int(request.session.query_policy):
                    tdLog.info(
                        f"alter queryPolicy to {request.session.query_policy} successfully"
                    )
                else:
                    tdLog.debug(tdSql.queryResult)
                    tdLog.exit(
                        f"alter queryPolicy to  {request.session.query_policy} failed"
                    )

    if request.session.skip_test:
        pytest.skip("skip test")
    # ============================
    # 兼容army 初始化caseBase
    request.cls.tmpdir = "tmp"

    # record server information
    request.cls.dnodeNum = request.session.denodes_num
    request.cls.mnodeNum = request.session.mnodes_num
    request.cls.mLevel = request.session.level
    request.cls.mLevelDisk = request.session.disk
    # test case information
    request.cls.db = "db"
    request.cls.stb = "stb"
    request.cls.checkColName = "ic"
    # sql
    request.cls.sqlSum = (
        f"select sum({request.cls.checkColName}) from {request.cls.stb}"
    )
    request.cls.sqlMax = (
        f"select max({request.cls.checkColName}) from {request.cls.stb}"
    )
    request.cls.sqlMin = (
        f"select min({request.cls.checkColName}) from {request.cls.stb}"
    )
    request.cls.sqlAvg = (
        f"select avg({request.cls.checkColName}) from {request.cls.stb}"
    )
    request.cls.sqlFirst = f"select first(ts) from {request.cls.stb}"
    request.cls.sqlLast = f"select last(ts) from {request.cls.stb}"
    # ============================

    yield

    # 测试结束后断开连接，清理环境
    if not request.session.skip_deploy:
        # tdSql.close()
        # tdSql_pytest.close()
        # tdSql_army.close()
        tdSql.close()
        request.cls.conn.close()
        if_success = True
        tdLog.debug(f"{request.session.items}")
        for item in request.session.items:
            # 检查是否属于当前类
            if item.cls is request.node.cls and (
                hasattr(item, "rep_call")
                or hasattr(item, "rep_setup")
                or hasattr(item, "rep_teardown")
            ):
                if hasattr(item, "rep_call") and item.rep_call.outcome == "failed":
                    tdLog.debug(f"    失败原因: {str(item.rep_call.longrepr)}")
                    if_success = False
                if hasattr(item, "rep_setup") and item.rep_setup.outcome == "failed":
                    tdLog.debug(f"    失败原因: {str(item.rep_setup.longrepr)}")
                    if_success = False
                if (
                    hasattr(item, "rep_teardown")
                    and item.rep_teardown.outcome == "failed"
                ):
                    tdLog.debug(f"    失败原因: {str(item.rep_teardown.longrepr)}")
                    if_success = False
                elif hasattr(item, "rep_call") and item.rep_call.outcome == "error":
                    tdLog.debug(f"    错误原因: {str(item.rep_call.longrepr)}")
                    if_success = False
                if (
                    hasattr(item, "rep_teardown")
                    and item.rep_teardown.outcome == "error"
                ):
                    tdLog.debug(f"    错误原因: {str(item.rep_teardown.longrepr)}")
                    if_success = False
                if hasattr(item, "rep_setup") and item.rep_setup.outcome == "error":
                    tdLog.debug(f"    错误原因: {str(item.rep_setup.longrepr)}")
                    if_success = False
        if if_success and not request.session.skip_stop:
            tdLog.info(f"successfully executed")
            # ci/pytest.sh greps this marker from the captured stdout.  Under
            # LD_PRELOAD=libasan the LeakSanitizer exit path can terminate the
            # interpreter before Python flushes its (block-buffered) stdout,
            # losing the marker and failing an otherwise green file.
            sys.stdout.flush()
            sys.stderr.flush()
            request.session.before_test.destroy(request.cls.yaml_file)


@pytest.fixture(scope="class", autouse=True)
def add_common_methods(request):
    # 兼容原老框架，添加CaseBase方法
    def init(cls, replicaVar=1, db="db", stb="stb", checkColName="ic"):
        # init
        cls.childtable_count = 0
        cls.insert_rows = 0
        cls.timestamp_step = 0

        # save param
        cls.replicaVar = int(replicaVar)
        cls.tmpdir = "tmp"

        # record server information
        cls.dnodeNum = 0
        cls.mnodeNum = 0
        cls.mLevel = 0
        cls.mLevelDisk = 0

        # test case information
        cls.db = db
        cls.stb = stb

        # sql
        cls.sqlSum = f"select sum({checkColName}) from {db}.{cls.stb}"
        cls.sqlMax = f"select max({checkColName}) from {db}.{cls.stb}"
        cls.sqlMin = f"select min({checkColName}) from {db}.{cls.stb}"
        cls.sqlAvg = f"select avg({checkColName}) from {db}.{cls.stb}"
        cls.sqlFirst = f"select first(ts) from {db}.{cls.stb}"
        cls.sqlLast = f"select last(ts) from {db}.{cls.stb}"

    request.cls.init = init

    def stop(self):
        tdSql.close()

    request.cls.stop = stop

    def createDb(self, options=""):
        sql = f"create database {self.db} {options}"
        tdSql.execute(sql, show=True)

    request.cls.createDb = createDb

    def trimDb(self, show=False):
        tdSql.execute(f"trim database {self.db}", show=show)

    request.cls.trimDb = trimDb

    def compactDb(self, show=False):
        tdSql.execute(f"compact database {self.db}", show=show)

    request.cls.compactDb = compactDb

    def flushDb(self, show=False):
        tdSql.execute(f"flush database {self.db}", show=show)

    request.cls.flushDb = flushDb

    def dropDb(self, show=False):
        tdSql.execute(f"drop database {self.db}", show=show)

    request.cls.dropDb = dropDb

    def dropStream(self, sname, show=False):
        tdSql.execute(f"drop stream {sname}", show=show)

    request.cls.dropStream = dropStream

    def splitVGroups(self):
        vgids = self.getVGroup(self.db)
        selid = random.choice(vgids)
        sql = f"split vgroup {selid}"
        tdSql.execute(sql, show=True)
        if self.waitTransactionZero() is False:
            tdLog.exit(f"{sql} transaction not finished")
            return False
        return True

    request.cls.splitVGroups = splitVGroups

    def alterReplica(self, replica):
        sql = f"alter database {self.db} replica {replica}"
        tdSql.execute(sql, show=True)
        if self.waitTransactionZero() is False:
            tdLog.exit(f"{sql} transaction not finished")
            return False
        return True

    request.cls.alterReplica = alterReplica

    def balanceVGroup(self):
        sql = f"balance vgroup"
        tdSql.execute(sql, show=True)
        if self.waitTransactionZero() is False:
            tdLog.exit(f"{sql} transaction not finished")
            return False
        return True

    request.cls.balanceVGroup = balanceVGroup

    def balanceVGroupLeader(self):
        for i in range(3):
            sql = f"balance vgroup leader"
            tdSql.execute(sql, show=True)

            if self.waitTransactionZero():
                break  # Success, exit retry loop

            tdLog.info(f"Attempt {i + 1} failed, trying to kill transaction before retry...")
            sql = "show transactions;"
            rows = tdSql.query(sql)
            if rows > 0:
                for _ in range(5):
                    tranId = tdSql.getData(0, 0)
                    tdLog.info(f'kill transaction {tranId}')
                    tdSql.execute(f'kill transaction {tranId}', queryTimes=1)
                    # Wait for transactions to go to zero after killing
                    if not self.waitTransactionZero():
                        tdLog.info("Transactions not drained after kill, retrying show transactions...")
                    sql = "show transactions;"
                    rows = tdSql.query(sql)
                    if rows == 0:
                        break
                else:
                    tdLog.exit("Failed to drain transactions after kill; aborting balance vgroup leader retries")
                    return False
        else:  # This block executes if the loop completes without a `break`
            tdLog.exit("balance vgroup leader failed after 3 retries")
            return False       
        return True

    request.cls.balanceVGroupLeader = balanceVGroupLeader

    def balanceVGroupLeaderOn(self, vgId):
        sql = f"balance vgroup leader on {vgId}"
        tdSql.execute(sql, show=True)
        if self.waitTransactionZero() is False:
            tdLog.exit(f"{sql} transaction not finished")
            return False
        return True

    request.cls.balanceVGroupLeaderOn = balanceVGroupLeaderOn

    def balanceVGroupLeaderOn(self, vgId):
        sql = f"balance vgroup leader on {vgId}"
        tdSql.execute(sql, show=True)
        if self.waitTransactionZero(seconds=600) is False:
            tdLog.exit(f"{sql} transaction not finished")
            return False

    request.cls.balanceVGroupLeaderOn = balanceVGroupLeaderOn
    #
    #  check db correct
    #

    # basic
    def checkInsertCorrect(self, difCnt=0):
        sql = f"select count(*) from {self.db}.{self.stb}"
        tdSql.checkAgg(sql, self.childtable_count * self.insert_rows)

        # check child table count
        sql = f" select count(*) from (select count(*) as cnt , tbname from {self.db}.{self.stb} group by tbname) where cnt = {self.insert_rows} "
        tdSql.checkAgg(sql, self.childtable_count)

        # check step
        sql = f"select count(*) from (select diff(ts) as dif from {self.db}.{self.stb} partition by tbname order by ts desc) where dif != {self.timestamp_step}"
        tdSql.checkAgg(sql, difCnt)

    request.cls.checkInsertCorrect = checkInsertCorrect

    # save agg result
    def snapshotAgg(self):
        self.sum = tdSql.getFirstValue(self.sqlSum)
        self.avg = tdSql.getFirstValue(self.sqlAvg)
        self.min = tdSql.getFirstValue(self.sqlMin)
        self.max = tdSql.getFirstValue(self.sqlMax)
        self.first = tdSql.getFirstValue(self.sqlFirst)
        self.last = tdSql.getFirstValue(self.sqlLast)

    request.cls.snapshotAgg = snapshotAgg

    # check agg
    def checkAggCorrect(self):
        tdSql.checkAgg(self.sqlSum, self.sum)
        tdSql.checkAgg(self.sqlAvg, self.avg)
        tdSql.checkAgg(self.sqlMin, self.min)
        tdSql.checkAgg(self.sqlMax, self.max)
        tdSql.checkAgg(self.sqlFirst, self.first)
        tdSql.checkAgg(self.sqlLast, self.last)

    request.cls.checkAggCorrect = checkAggCorrect

    # self check
    def checkConsistency(self, col):
        # top with max
        sql = f"select max({col}) from {self.stb}"
        expect = tdSql.getFirstValue(sql)
        sql = f"select top({col}, 5) from {self.stb}"
        tdSql.checkFirstValue(sql, expect)

        # bottom with min
        sql = f"select min({col}) from {self.stb}"
        expect = tdSql.getFirstValue(sql)
        sql = f"select bottom({col}, 5) from {self.stb}"
        tdSql.checkFirstValue(sql, expect)

        # order by asc limit 1 with first
        sql = f"select last({col}) from {self.stb}"
        expect = tdSql.getFirstValue(sql)
        sql = f"select {col} from {self.stb} order by _c0 desc limit 1"
        tdSql.checkFirstValue(sql, expect)

        # order by desc limit 1 with last
        sql = f"select first({col}) from {self.stb}"
        expect = tdSql.getFirstValue(sql)
        sql = f"select {col} from {self.stb} order by _c0 asc limit 1"
        tdSql.checkFirstValue(sql, expect)

    request.cls.checkConsistency = checkConsistency

    # check sql1 is same result with sql2
    def checkSameResult(self, sql1, sql2):
        tdLog.info(f"sql1={sql1}")
        tdLog.info(f"sql2={sql2}")
        tdLog.info("compare sql1 same with sql2 ...")

        # sql
        rows1 = tdSql.query(sql1, queryTimes=2)
        res1 = copy.deepcopy(tdSql.queryResult)

        tdSql.query(sql2, queryTimes=2)
        res2 = tdSql.queryResult

        rowlen1 = len(res1)
        rowlen2 = len(res2)
        errCnt = 0

        if rowlen1 != rowlen2:
            tdLog.error(
                f"both row count not equal. rowlen1={rowlen1} rowlen2={rowlen2} "
            )
            return False

        for i in range(rowlen1):
            row1 = res1[i]
            row2 = res2[i]
            collen1 = len(row1)
            collen2 = len(row2)
            if collen1 != collen2:
                tdLog.error(
                    f"both col count not equal. collen1={collen1} collen2={collen2}"
                )
                return False
            for j in range(collen1):
                if row1[j] != row2[j]:
                    tdLog.info(
                        f"error both column value not equal. row={i} col={j} col1={row1[j]} col2={row2[j]} ."
                    )
                    errCnt += 1

        if errCnt > 0:
            tdLog.error(
                f"sql2 column value different with sql1. different count ={errCnt} "
            )

        tdLog.info("sql1 same result with sql2.")

    request.cls.checkSameResult = checkSameResult

    # check same value
    def checkSame(self, real, expect, show=True):
        if real == expect:
            if show:
                tdLog.info(f"check same succ. real={real} expect={expect}.")
        else:
            tdLog.exit(f"check same failed. real={real} expect={expect}.")

    request.cls.checkSame = checkSame

    # check except
    def checkExcept(self, command, timeout=60):
        try:
            code = eos.exe(command, timeout=timeout)
        except subprocess.TimeoutExpired:
            tdLog.exit(f"Failed, command did not exit within {timeout}s, cmd:{command}")
            return

        if code == 0:
            tdLog.exit(f"Failed, not report error cmd:{command}")
        else:
            tdLog.info(f"Passed, report error code={code} is expect, cmd:{command}")

    request.cls.checkExcept = checkExcept
    #
    #   get db information
    #

    # get vgroups
    def getVGroup(self, dbName):
        vgidList = []
        sql = f"select vgroup_id from information_schema.ins_vgroups where db_name='{dbName}'"
        res = tdSql.getResult(sql)
        rows = len(res)
        for i in range(rows):
            vgidList.append(res[i][0])

        return vgidList

    request.cls.getVGroup = getVGroup

    # get distributed rows
    def getDistributed(self, tbName):
        sql = f"show table distributed {tbName}"
        tdSql.query(sql)
        dics = {}
        i = 0
        for i in range(tdSql.getRows()):
            row = tdSql.getData(i, 0)
            # print(row)
            row = row.replace("[", "").replace("]", "")
            # print(row)
            items = row.split(" ")
            # print(items)
            for item in items:
                # print(item)
                v = item.split("=")
                # print(v)
                if len(v) == 2:
                    dics[v[0]] = v[1]
            if i > 5:
                break
        print(dics)
        return dics

    request.cls.getDistributed = getDistributed

    def taos(self, command, show=True, checkRun=False):
        return etool.runBinFile("taos", command, show, checkRun)

    request.cls.taos = taos

    def taosdump(self, command, show=True, checkRun=True, retFail=True):
        return etool.runBinFile("taosdump", command, show, checkRun, retFail)

    request.cls.taosdump = taosdump

    def benchmark(self, command, show=True, checkRun=True, retFail=True):
        return etool.runBinFile("taosBenchmark", command, show, checkRun, retFail)

    request.cls.benchmark = benchmark

    #
    #   util
    #

    # wait transactions count to zero , return False is translation not finished
    def waitTransactionZero(self, seconds=300, interval=1):
        # wait end
        for i in range(seconds):
            sql = "show transactions;"
            rows = tdSql.query(sql)
            if rows == 0:
                tdLog.info("transaction count became zero.")
                return True
            # tdLog.info(f"i={i} wait ...")
            time.sleep(interval)

        return False

    request.cls.waitTransactionZero = waitTransactionZero

    def waitCompactsZero(self, seconds=300, interval=1):
        # wait end
        for i in range(seconds):
            sql = "show compacts;"
            rows = tdSql.query(sql)
            if rows == 0:
                tdLog.info("compacts count became zero.")
                return True
            # tdLog.info(f"i={i} wait ...")
            time.sleep(interval)

        return False

    request.cls.waitCompactsZero = waitCompactsZero

    def waitCompactsRetentionsZero(self, seconds=300, interval=1):
        # wait end
        compacts_cleared = False
        for i in range(seconds):
            sql = "show compacts;"
            rows = tdSql.query(sql)
            if rows == 0:
                tdLog.info("compacts count became zero.")
                compacts_cleared = True
                break
            time.sleep(interval)

        if not compacts_cleared:
            tdLog.warning(f"compacts did not become zero in {seconds} seconds")
            return False

        # wait for retentions
        for i in range(seconds):
            sql = "SHOW RETENTIONS;"
            rows = tdSql.query(sql)
            if rows == 0:
                tdLog.info("RETENTIONS count became zero.")
                return True
            time.sleep(interval)

        tdLog.warning(f"retentions did not become zero in {seconds} seconds")
        return False

    request.cls.waitCompactsRetentionsZero = waitCompactsRetentionsZero

    # check file exist
    def checkFileExist(self, pathFile):
        if os.path.exists(pathFile) == False:
            tdLog.error(f"file not exist {pathFile}")

    # check list not exist
    def checkListNotEmpty(self, lists, tips=""):
        if len(lists) == 0:
            tdLog.error(f"list is empty {tips}")

    request.cls.checkListNotEmpty = checkListNotEmpty

    # check list have str
    def checkListString(self, rlist, s):
        if s is None:
            return
        for i in range(len(rlist)):
            if rlist[i].find(s) != -1:
                # found
                tdLog.info(f'found "{s}" on index {i} , line={rlist[i]}')
                return

        # not found

        i = 1
        for x in rlist:
            print(f"{i} {x}")
            i += 1
        tdLog.exit(f'failed, not found "{s}" on above')

    request.cls.checkListString = checkListString

    # check many string
    def checkManyString(self, rlist, manys):
        for s in manys:
            self.checkListString(rlist, s)

    request.cls.checkManyString = checkManyString

    #
    #  str util
    #
    # covert list to sql format string
    def listSql(self, lists, sepa=","):
        strs = ""
        for ls in lists:
            if strs != "":
                strs += sepa
            strs += f"'{ls}'"
        return strs

    request.cls.listSql = listSql
    #
    #  taosBenchmark
    #

    # run taosBenchmark and check insert Result
    def insertBenchJson(self, jsonFile, options="", checkStep=False):
        # exe insert
        cmd = f"{options} -f {jsonFile}"
        etool.runBinFile("taosBenchmark", command=cmd)

        #
        # check insert result
        #
        with open(jsonFile, "r") as file:
            data = json.load(file)

        db = data["databases"][0]["dbinfo"]["name"]
        stb = data["databases"][0]["super_tables"][0]["name"]
        child_count = data["databases"][0]["super_tables"][0]["childtable_count"]
        insert_rows = data["databases"][0]["super_tables"][0]["insert_rows"]
        timestamp_step = data["databases"][0]["super_tables"][0]["timestamp_step"]

        # drop
        try:
            drop = data["databases"][0]["dbinfo"]["drop"]
        except:
            drop = "yes"

        # command is first
        if options.find("-Q") != -1:
            drop = "no"

        # cachemodel
        try:
            cachemode = data["databases"][0]["dbinfo"]["cachemodel"]
        except:
            cachemode = None

        # vgropus
        try:
            vgroups = data["databases"][0]["dbinfo"]["vgroups"]
        except:
            vgroups = None

        tdLog.info(
            f"get json info: db={db} stb={stb} child_count={child_count} insert_rows={insert_rows} \n"
        )

        # all count insert_rows * child_table_count
        sql = f"select * from {db}.{stb}"
        tdSql.query(sql)
        tdSql.checkRows(child_count * insert_rows)

        # timestamp step
        if checkStep:
            sql = f"select * from (select diff(ts) as dif from {db}.{stb} partition by tbname) where dif != {timestamp_step};"
            tdSql.query(sql)
            tdSql.checkRows(0)

        if drop.lower() == "yes":
            # check database optins
            sql = f"select `vgroups`,`cachemodel` from information_schema.ins_databases where name='{db}';"
            tdSql.query(sql)

            if cachemode != None:
                value = eutil.removeQuota(cachemode)
                tdLog.info(f" deal both origin={cachemode} after={value}")
                tdSql.checkData(0, 1, value)

            if vgroups != None:
                tdSql.checkData(0, 0, vgroups)

        return db, stb, child_count, insert_rows

    request.cls.insertBenchJson = insertBenchJson

    # insert & check
    def benchInsert(self, jsonFile, options="", results=None):
        # exe insert
        benchmark = etool.benchMarkFile()
        cmd = f"{benchmark} {options} -f {jsonFile}"
        rlist = eos.runRetList(cmd, True, True, True)
        if results != None:
            for result in results:
                self.checkListString(rlist, result)

        # open json
        with open(jsonFile, "r") as file:
            data = json.load(file)

        # read json
        dbs = data["databases"]
        for db in dbs:
            dbName = db["dbinfo"]["name"]
            stbs = db["super_tables"]
            for stb in stbs:
                stbName = stb["name"]
                child_count = stb["childtable_count"]
                insert_rows = stb["insert_rows"]
                timestamp_step = stb["timestamp_step"]

                # check result

                # count
                sql = f"select count(*) from {dbName}.{stbName}"
                tdSql.checkAgg(sql, child_count * insert_rows)
                # diff
                sql = f"select * from (select diff(ts) as dif from {dbName}.{stbName} partition by tbname) where dif != {timestamp_step};"
                tdSql.query(sql)
                tdSql.checkRows(0)
                # show
                tdLog.info(
                    f"insert check passed. db:{dbName} stb:{stbName} child_count:{child_count} insert_rows:{insert_rows}\n"
                )

    request.cls.benchInsert = benchInsert

    # tmq
    def tmqBenchJson(self, jsonFile, options="", checkStep=False):
        # exe insert
        command = f"{options} -f {jsonFile}"
        rlist = etool.runBinFile("taosBenchmark", command, checkRun=True)

        #
        # check insert result
        #
        print(rlist)

        return rlist

    request.cls.tmqBenchJson = tmqBenchJson

    # cmd
    def benchmarkCmd(self, options, childCnt, insertRows, timeStep, results):
        # set
        self.childtable_count = childCnt
        self.insert_rows = insertRows
        self.timestamp_step = timeStep

        # run
        cmd = f"{options} -t {childCnt} -n {insertRows} -S {timeStep} -y"
        rlist = self.benchmark(cmd)
        for result in results:
            self.checkListString(rlist, result)

        # check correct
        self.checkInsertCorrect()

    request.cls.benchmarkCmd = benchmarkCmd

    # generate new json file
    def genNewJson(self, jsonFile, modifyFunc=None):
        try:
            with open(jsonFile, "r", encoding="utf-8") as f:
                data = json.load(f)
        except FileNotFoundError:
            tdLog.info(f"the specified json file '{jsonFile}' was not found.")
            return None
        except Exception as e:
            tdLog.info(f"error reading the json file: {e}")
            return None

        if callable(modifyFunc):
            modifyFunc(data)

        tempDir = os.path.join(tempfile.gettempdir(), "json_templates")
        try:
            os.makedirs(tempDir, exist_ok=True)
        except PermissionError:
            tdLog.info(f"no sufficient permissions to create directory at '{tempDir}'.")
            return None
        except Exception as e:
            tdLog.info(f"error creating temporary directory: {e}")
            return None

        tempPath = os.path.join(tempDir, f"temp_{uuid.uuid4().hex}.json")

        try:
            with open(tempPath, "w", encoding="utf-8") as f:
                json.dump(data, f, indent=2, ensure_ascii=False)
        except Exception as e:
            tdLog.info(f"error writing to temporary json file: {e}")
            return None

        tdLog.info(f"create temporary json file successfully, file: {tempPath}")
        return tempPath

    request.cls.genNewJson = genNewJson

    # delete file
    def deleteFile(self, filename):
        try:
            if os.path.exists(filename):
                os.remove(filename)
        except Exception as err:
            raise Exception(err)

    request.cls.deleteFile = deleteFile

    # read file to list
    def readFileToList(self, filePath):
        try:
            with open(filePath, "r", encoding="utf-8") as file:
                lines = file.readlines()
            # Strip trailing newline characters
            return [line.rstrip("\n") for line in lines]
        except FileNotFoundError:
            tdLog.info(f"Error: File not found {filePath}")
            return []
        except Exception as e:
            tdLog.info(f"Error reading file: {e}")
            return []

    request.cls.readFileToList = readFileToList


def pytest_collection_modifyitems(config, items):
    if config.getoption("--only_deploy"):
        dummy_items = [item for item in items if "cases/dummy/" in str(item.fspath)]
        deselected = [item for item in items if item not in dummy_items]
        config.hook.pytest_deselected(items=deselected)
        items[:] = dummy_items
        return

    tsim_path = config.getoption("--tsim")
    testlist_file = config.getoption("--testlist")

    if testlist_file:
        # 读取测试列表文件
        try:
            with open(testlist_file, "r") as f:
                test_files = set()
                for line in f:
                    line = line.strip()
                    # 跳过空行和注释行
                    if not line or line.startswith("#"):
                        continue
                    # 确保路径格式正确
                    if line.endswith(".py"):
                        test_files.add(line)
                    else:
                        test_files.add(f"{line}.py")
        except FileNotFoundError:
            pytest.exit(f"Testlist file not found: {testlist_file}")
        except Exception as e:
            pytest.exit(f"Error reading testlist file: {str(e)}")

    if tsim_path:
        for item in items:
            if item.get_closest_marker("tsim"):
                tsim_name = f"{os.path.split(os.path.dirname(tsim_path))[-1]}_{os.path.splitext(os.path.basename(tsim_path))[0]}"
                item.name = f"{tsim_name}"  # 有效，名称可以修改
                item._nodeid = (
                    "::".join(item._nodeid.split("::")[:-1]) + f"::{tsim_name}"
                )  # 有效，名称可以修改
                tdLog.debug(item.name)
                tdLog.debug(item._nodeid)
                params = {"params": tsim_name}  # 你的参数组合
                param_ids = [tsim_name]  # 自定义参数ID

                # 创建参数化标记
                marker = pytest.mark.parametrize(
                    argnames="params", argvalues=[tsim_name], ids=param_ids
                )
                item.add_marker(marker)

                # 确保Allure能识别新参数
                item.callspec = type(
                    "CallSpec", (), {"params": params, "id": param_ids[0]}
                )
    else:
        name_suffix = ""
        if config.getoption("-N"):
            name_suffix += f"_N{config.getoption('-N')}"
        if config.getoption("-M"):
            name_suffix += f"_M{config.getoption('-M')}"
        if config.getoption("-R"):
            name_suffix += f"_R"
        if config.getoption("-Q"):
            name_suffix += f"_Q"
        if config.getoption("-D"):
            name_suffix += f"_D{config.getoption('-D')}"
        if config.getoption("-L"):
            name_suffix += f"_L{config.getoption('-L')}"
        if config.getoption("-C"):
            name_suffix += f"_C{config.getoption('-C')}"
        if config.getoption("-I"):
            name_suffix += f"_I"
        if config.getoption("--replica"):
            name_suffix += f"_replica{config.getoption('--replica')}"

        # 筛选测试项
        selected = []
        deselected = []
        for item in items:
            if name_suffix != "":
                item.name = f"{item.name}{name_suffix}"  # 有效，名称可以修改
                item._nodeid = (
                    "::".join(item._nodeid.split("::")[:-1]) + f"::{item.name}"
                )  # 有效，名称可以修改
                tdLog.debug(item.name)
                tdLog.debug(item._nodeid)
                # Preserve pytest's callspec for existing parametrized items.
                if not hasattr(item, "callspec"):
                    params = {"params": name_suffix}  # 你的参数组合
                    param_ids = [name_suffix]  # 自定义参数ID

                    # 创建参数化标记
                    marker = pytest.mark.parametrize(
                        argnames="params", argvalues=[name_suffix],
                        ids=param_ids
                    )
                    item.add_marker(marker)

                    # 确保Allure能识别新参数
                    item.callspec = type(
                        "CallSpec", (), {"params": params, "id": param_ids[0]}
                    )

            # 检查是否在测试列表中
            if testlist_file:
                if any(
                    os.path.relpath(str(item.fspath)).endswith(test_file)
                    for test_file in test_files
                ):
                    selected.append(item)
                else:
                    deselected.append(item)

        if testlist_file:
            # 更新测试项列表
            items[:] = selected
            config.hook.pytest_deselected(items=deselected)


@pytest.hookimpl(tryfirst=True, hookwrapper=True)
def pytest_runtest_makereport(item, call):
    outcome = yield
    rep = outcome.get_result()
    setattr(item, "rep_" + rep.when, rep)


@pytest.hookimpl(trylast=True)
def pytest_sessionfinish(session, exitstatus):
    """Record the session result before LeakSanitizer runs at shutdown."""
    path = os.environ.get("TSDB_PYTEST_STATUS")
    if path and not hasattr(session.config, "workerinput"):
        Path(path).write_text(f"{os.getpid()} {int(exitstatus)}\n")

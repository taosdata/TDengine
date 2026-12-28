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

import argparse
from contextlib import contextmanager
import hashlib
import html
import json
import os
import re
import shutil
import socket
import stat
import subprocess
import sys
import tempfile
import time
import urllib.request
import uuid
import zipfile
from pathlib import Path, PurePosixPath
from xml.etree import ElementTree

from windows_case_utils import (
    case_log_prefix,
    is_federated_query_command,
    is_fq_command,
    is_related_command,
    pytest_log_name,
    resume_task_manifest,
    selection_contains_fq,
    windows_task_manifest,
    windows_fq_task_manifest,
)
from windows_sharding import select_windows_shard


REPOSITORY_ROOT = Path(__file__).resolve().parents[4]
BUILD_BINARIES = ("taosd.exe", "taos.exe", "taosBenchmark.exe", "taosadapter.exe", "taoskeeper.exe")
# The 11g server runs from the Linux container, so the Windows driver tree
# needs the 19c Instant Client.  ext_oracle_19c treats the Windows bundle as
# optional (mirror-only artifact): a build that cannot download it completes
# with an empty source tree and no driver, which is why the stage is retried
# here once the artifact is published on the mirror.
ORACLE_19C_ARTIFACT = "oracle-instantclient-19.28.0.0.0-windows-amd64.zip"
ORACLE_19C_SHA256 = "4c32d73f19c44a33a7e4e0070f6d49be3fa14555cf35e0135e6e96408e741e04"
EXTERNALS_MIRROR_URL = "https://git.tdengine.net/api/v4/projects/70/packages/generic/externals/latest"
ORACLE_EXTERNALS_URL = EXTERNALS_MIRROR_URL
# The native Windows perl that builds OpenSSL (see ensure_openssl_perl): the
# portable Strawberry Perl release, pinned by digest and cached on the mirror
# together with the other externals.
STRAWBERRY_PERL_VERSION = "5.42.3.1"
STRAWBERRY_PERL_ARCHIVE = f"strawberry-perl-{STRAWBERRY_PERL_VERSION}-64bit-portable.zip"
STRAWBERRY_PERL_SHA256 = "6a081a811781c30aca51dbc036afd93092af91e3297901f02c17043795a10690"
STRAWBERRY_PERL_URL = f"{EXTERNALS_MIRROR_URL}/{STRAWBERRY_PERL_ARCHIVE}"
INNOEXTRACT_VERSION = "1.9"
INNOEXTRACT_ARCHIVE = f"innoextract-{INNOEXTRACT_VERSION}-windows.zip"
INNOEXTRACT_SHA256 = "6989342c9b026a00a72a38f23b62a8e6a22cc5de69805cf47d68ac2fec993065"
INNOEXTRACT_URL = (
    f"https://constexpr.org/innoextract/files/innoextract-{INNOEXTRACT_VERSION}/"
    f"{INNOEXTRACT_ARCHIVE}"
)
SERIAL_CTEST_PATTERN = "timerTest|cunit_test|pcre.*|example.*|clientTest|connectOptionsTest|tmqTest|taoscTest|cosTest|tcs_test|osFileTests|idxFstTest"
CTEST_READY_TIMEOUT_SECONDS = 300
CTEST_HOST = "localhost"
CTEST_PORT = 6030
GIT_LOCK_WAIT_SECONDS = 60
WINDOWS_CMAKE_BUILD_TYPE = "Debug"
GO_TOOLCHAIN_VERSION = "v0.0.1-go1.26.4.windows-amd64"
CARGO_GIT_MIRRORS = (
    (
        "https://github.com/taosdata/ring.git",
        "https://git.tdengine.net/taosdata/rust-deps/ring.git",
    ),
    (
        "https://github.com/taosdata/tungstenite-rs.git",
        "https://git.tdengine.net/taosdata/rust-deps/tungstenite-rs.git",
    ),
    (
        "https://github.com/taosdata/tokio-tungstenite.git",
        "https://git.tdengine.net/taosdata/rust-deps/tokio-tungstenite.git",
    ),
    (
        "https://github.com/acerDebugman/multi_index_map.git",
        "https://git.tdengine.net/taosdata/rust-deps/multi_index_map.git",
    ),
    (
        "https://github.com/polarsignals/rust-jemalloc-pprof.git",
        "https://git.tdengine.net/taosdata/rust-deps/rust-jemalloc-pprof.git",
    ),
    (
        "https://github.com/bitcapybara/TinyTemplate.git",
        "https://git.tdengine.net/taosdata/rust-deps/TinyTemplate.git",
    ),
    (
        "https://github.com/georust/geos.git",
        "https://git.tdengine.net/taosdata/rust-deps/geos.git",
    ),
    (
        "https://github.com/georust/geos",
        "https://git.tdengine.net/taosdata/rust-deps/geos.git",
    ),
)

# The runner console uses a legacy code page (GBK on a Chinese-locale
# host) while parts of the harness relay text decoded with
# errors="replace" (the external-engine setup log is written by
# PowerShell in that code page).  An unencodable character must not
# abort the run, so push such characters through a backslash escape.
for _stream in (sys.stdout, sys.stderr):
    if _stream is not None and hasattr(_stream, "reconfigure"):
        _stream.reconfigure(errors="backslashreplace")


def print_host_identity():
    print(f"[windows-ci] hostname: {socket.gethostname()}", flush=True)
    command = (
        "$ErrorActionPreference = 'Stop'; "
        "Get-NetIPAddress -AddressFamily IPv4 | "
        "Where-Object { $_.IPAddress -notlike '127.*' } | "
        "ForEach-Object { '[windows-ci] IPv4: {0} ({1})' -f $_.IPAddress, $_.InterfaceAlias }"
    )
    try:
        result = subprocess.run(
            ["powershell.exe", "-NoProfile", "-NonInteractive", "-Command", command],
            stdout=subprocess.PIPE,
            stderr=subprocess.STDOUT,
            text=True,
            errors="replace",
            timeout=30,
            check=False,
        )
        if result.stdout:
            print(result.stdout.strip(), flush=True)
        if result.returncode or not result.stdout.strip():
            print("[windows-ci] unable to determine local IPv4 addresses; continuing", flush=True)
    except (OSError, subprocess.TimeoutExpired) as error:
        print(f"[windows-ci] unable to determine local IPv4 addresses: {error}; continuing", flush=True)


def run(command, *, cwd=None, env=None, stdout=None, stderr=None):
    # Windows CreateProcess does not search the child's env PATH. Tools added
    # by vcvarsall (notably VS-bundled CMake) need an explicit executable path.
    if os.name == "nt" and env is not None:
        executable = shutil.which(str(command[0]), path=env.get("PATH"))
        if executable:
            command = [executable, *command[1:]]
    print("+ " + " ".join(str(part) for part in command), flush=True)
    return subprocess.run(command, cwd=cwd, env=env, stdout=stdout, stderr=stderr, check=False)


def fail(message):
    raise RuntimeError(message)


def require_env(name):
    if os.environ.get(name):
        print(f"[windows-ci] {name} is set")
        return
    fail(
        f"required CI/CD variable {name} is not set. "
        "Configure it in GitLab Settings > CI/CD > Variables as a masked secret."
    )


def tail(path, lines=200):
    if not path.exists():
        return
    print(f"[windows-ci] tail of {path}:")
    print("\n".join(path.read_text(encoding="utf-8", errors="replace").splitlines()[-lines:]))


def stop_process_images(names):
    errors = []
    for name in names:
        print(f"[windows-ci] stopping {name}.exe (timeout=15s)", flush=True)
        try:
            result = subprocess.run(
                ["taskkill", "/f", "/t", "/im", f"{name}.exe"],
                stdout=subprocess.PIPE, stderr=subprocess.STDOUT,
                text=True, errors="replace", timeout=15, check=False,
            )
        except subprocess.TimeoutExpired:
            message = f"cleanup timed out stopping {name}.exe after 15s"
            print(f"[windows-ci] {message}", flush=True)
            errors.append(message)
            continue
        # taskkill returns 128 when no matching process is running.
        print(f"[windows-ci] stop {name}.exe: exit={result.returncode}; {result.stdout.strip()}", flush=True)
        if result.returncode not in (0, 128):
            import psutil

            remaining = []
            try:
                expected = f"{name}.exe".lower()
                for process in psutil.process_iter(["name"]):
                    if (process.info.get("name") or "").lower() != expected:
                        continue
                    try:
                        if not process.is_running():
                            continue
                    except psutil.NoSuchProcess:
                        continue
                    except psutil.Error:
                        # Keep ambiguous entries so wait_procs can decide; never
                        # silently drop a process that may still be alive.
                        pass
                    remaining.append(process)
                # At most 15 additional seconds per image, only after taskkill fails.
                _, alive = psutil.wait_procs(remaining, timeout=15)
            except psutil.Error as error:
                errors.append(f"cannot verify {name}.exe cleanup: {error}")
                continue
            if alive:
                errors.append(f"cleanup failed stopping {name}.exe: exit={result.returncode}; "
                              f"remaining PIDs: {', '.join(str(process.pid) for process in alive)}")
            else:
                print(f"[windows-ci] stop {name}.exe: exit={result.returncode} but no matching "
                      "process remains; continuing", flush=True)
    if errors:
        raise RuntimeError("; ".join(errors))


WINDOWS_SERVICE_STOPPED = 1
WINDOWS_SERVICE_NOT_FOUND = 1060


def _query_windows_service(name):
    result = subprocess.run(
        ["sc.exe", "queryex", name],
        stdout=subprocess.PIPE, stderr=subprocess.STDOUT,
        text=True, errors="replace", timeout=15, check=False,
    )
    if result.returncode != 0:
        return result.returncode, None, 0
    state_match = re.search(r"STATE\s*:\s*(\d+)", result.stdout)
    pid_match = re.search(r"^\s*PID\s*:\s*(\d+)\s*$", result.stdout, re.MULTILINE)
    state = int(state_match.group(1)) if state_match else None
    pid = int(pid_match.group(1)) if pid_match else 0
    return 0, state, pid


def _wait_for_windows_process_exit(name, pid, timeout):
    """Return True when the process has exited, False if it is still alive."""
    try:
        import psutil
    except ImportError as error:
        print(f"[windows-ci] cannot verify {name}.exe pid {pid} exit: {error}", flush=True)
        return False
    try:
        process = psutil.Process(pid)
    except psutil.NoSuchProcess:
        return True
    except psutil.Error as error:
        print(f"[windows-ci] unable to open {name}.exe pid {pid}: {error}", flush=True)
        return False
    try:
        _, alive = psutil.wait_procs([process], timeout=max(0.0, timeout))
    except psutil.Error as error:
        print(f"[windows-ci] unable to wait for {name}.exe pid {pid}: {error}", flush=True)
        return False
    return not alive


def stop_windows_service(name, timeout=60):
    """Stop a Windows service cleanly so SCM does not restart it mid-run.

    SCM can report SERVICE_STOPPED while the service process is still winding
    down (taosadapter does for several seconds).  taskkill in that window
    reports exit 255 ("no running instance of the task") while the process is
    still alive, so wait for the original service PID to exit as well.
    """
    try:
        returncode, state, pid = _query_windows_service(name)
    except (OSError, subprocess.TimeoutExpired) as error:
        print(f"[windows-ci] unable to query service {name}: {error}", flush=True)
        return
    if returncode != 0:
        return
    if state == WINDOWS_SERVICE_STOPPED:
        if pid > 0 and not _wait_for_windows_process_exit(name, pid, timeout):
            print(f"[windows-ci] service {name} process {pid} is still exiting after {timeout}s",
                  flush=True)
        return
    print(f"[windows-ci] stopping Windows service {name}", flush=True)
    try:
        result = subprocess.run(
            ["sc.exe", "stop", name],
            stdout=subprocess.PIPE, stderr=subprocess.STDOUT,
            text=True, errors="replace", timeout=15, check=False,
        )
    except (OSError, subprocess.TimeoutExpired) as error:
        print(f"[windows-ci] unable to stop service {name}: {error}", flush=True)
        return
    print(f"[windows-ci] sc stop {name}: exit={result.returncode}; {result.stdout.strip()}", flush=True)
    deadline = time.monotonic() + timeout
    stopped = False
    while time.monotonic() < deadline:
        try:
            returncode, current_state, current_pid = _query_windows_service(name)
        except (OSError, subprocess.TimeoutExpired) as error:
            print(f"[windows-ci] unable to query service {name}: {error}", flush=True)
            return
        if current_pid > 0:
            pid = current_pid
        if returncode == WINDOWS_SERVICE_NOT_FOUND or (
                returncode == 0 and current_state == WINDOWS_SERVICE_STOPPED):
            stopped = True
            break
        time.sleep(1)
    if not stopped:
        print(f"[windows-ci] service {name} did not stop within {timeout}s", flush=True)
        return
    if pid > 0 and not _wait_for_windows_process_exit(
            name, pid, max(0.0, deadline - time.monotonic())):
        print(f"[windows-ci] service {name} process {pid} is still exiting after {timeout}s",
              flush=True)


def stop_processes():
    # Stop the installed services before taskkill: killing a service process
    # makes SCM apply recovery actions and restart taosd on port 6030.
    stop_windows_service("taosd")
    stop_windows_service("taosadapter")
    # Kill the server tree first, then catch UDF processes whose parent has exited.
    stop_process_images(("taosd", "xnoded", "taosudf", "taos", "taosBenchmark", "taosadapter", "taoskeeper"))


def stop_build_processes():
    stop_process_images(("cargo", "rustc", "git", "go", "jom", "cmake", "nmake", "cl", "link", "lib"))


def remove_build_directory(debug_dir):
    if not debug_dir.exists():
        return
    print(f"[windows-ci] removing previous build directory: {debug_dir}")
    cleanup_path = os.path.abspath(debug_dir)
    if os.name == "nt" and not cleanup_path.startswith("\\\\?\\"):
        # Cargo registry sources can exceed MAX_PATH even in a normal checkout.
        # Use extended paths for recursive deletion rather than retrying an
        # existing deep file as though it were missing.
        if cleanup_path.startswith("\\\\"):
            cleanup_path = "\\\\?\\UNC\\" + cleanup_path[2:]
        else:
            cleanup_path = "\\\\?\\" + cleanup_path
    last_error = None
    for attempt in range(1, 6):
        # Repeat process cleanup in case a child was still starting on the last attempt.
        stop_processes()
        stop_build_processes()
        subprocess.run(["attrib", "-R", str(debug_dir / "*"), "/S", "/D"], stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL, check=False)
        try:
            shutil.rmtree(cleanup_path)
            return
        except OSError as error:
            last_error = error
            print(f"[windows-ci] build cleanup attempt {attempt}/5 failed: {error}")
            if attempt < 5:
                time.sleep(2)
    fail(f"unable to remove previous build directory after retries: {last_error}")


def is_git_process_running():
    try:
        result = subprocess.run(
            ["tasklist", "/fi", "imagename eq git.exe", "/nh"],
            stdout=subprocess.PIPE,
            stderr=subprocess.DEVNULL,
            text=True,
            check=False,
        )
    except FileNotFoundError:
        return False
    return "git.exe" in result.stdout.lower()


def remove_stale_git_index_lock(source_dir):
    lock = source_dir / ".git" / "index.lock"
    if not lock.exists():
        return
    print(f"[windows-ci] detected git index lock: {lock}")
    deadline = time.monotonic() + GIT_LOCK_WAIT_SECONDS
    while lock.exists() and time.monotonic() < deadline:
        if is_git_process_running():
            print("[windows-ci] waiting for active git.exe before removing index lock")
            time.sleep(2)
            continue
        try:
            lock.unlink()
            print("[windows-ci] removed stale git index lock")
            return
        except OSError as error:
            print(f"[windows-ci] unable to remove git index lock: {error}")
            time.sleep(2)
    if lock.exists():
        fail(f"git index lock remains after {GIT_LOCK_WAIT_SECONDS} seconds: {lock}")


def stop_processes_under(root):
    """Kill processes whose executable or working directory lives under root.

    A cancelled job leaves engines such as taosd.exe running from the
    workspace build tree; their image files cannot be deleted and Windows
    refuses to remove directories they use, which blocks the rebuild.  A
    python test driver whose *working directory* is the workspace test
    tree holds that directory the same way even though its image lives in
    the CI venv (WinError 32 "used by another process"), so check both.
    """
    root_str = str(root).rstrip("\\").lower() + "\\"
    try:
        import psutil
    except ImportError:
        psutil = None
    if psutil is not None:
        own = os.getpid()
        for proc in psutil.process_iter(["pid", "name", "exe"]):
            try:
                if proc.pid == own:
                    continue
                exe = (proc.info.get("exe") or "").lower()
                hit = bool(exe) and exe.startswith(root_str)
                if not hit:
                    try:
                        cwd = (proc.cwd() or "").lower()
                    except (psutil.Error, OSError):
                        cwd = ""
                    hit = bool(cwd) and (cwd + "\\").startswith(root_str)
                if hit:
                    proc.kill()
                    print(f"[windows-ci] killed {proc.pid} {proc.info.get('name')}", flush=True)
            except (psutil.Error, OSError):
                continue
        return
    # psutil is not installed: fall back to the image-path scan.
    root_path = str(root)
    escaped = root_path.replace("'", "''")
    script = (
        f"$root = [System.IO.Path]::GetFullPath('{escaped}'); "
        "Get-CimInstance Win32_Process -ErrorAction SilentlyContinue | "
        "Where-Object { $_.ExecutablePath -and $_.ExecutablePath.StartsWith($root, "
        "[System.StringComparison]::OrdinalIgnoreCase) } | "
        "ForEach-Object { try { Stop-Process -Id $_.ProcessId -Force -ErrorAction Stop; "
        "Write-Output ('[windows-ci] killed ' + $_.ProcessId + ' ' + $_.Name) } catch { } }"
    )
    result = subprocess.run(
        ["powershell", "-NoProfile", "-NonInteractive", "-Command", script],
        stdout=subprocess.PIPE, stderr=subprocess.STDOUT, text=True, errors="replace", check=False)
    for line in result.stdout.splitlines():
        if line.strip():
            print(line.strip(), flush=True)


def sync_source(source_dir):
    source_dir = source_dir.resolve()
    runner_dir = Path(os.environ.get("CI_PROJECT_DIR", REPOSITORY_ROOT)).resolve()
    if source_dir == runner_dir:
        fail("Windows test workspace must be separate from the runner checkout")
    checkout_ref = os.environ["CI_COMMIT_SHA"]
    if "TSDB_CI_CONFIG_SHA" in os.environ:
        checkout_ref = os.environ["TSDB_CI_CONFIG_SHA"]
        if not re.fullmatch(r"[0-9a-f]{40}", checkout_ref) or checkout_ref == "0" * 40:
            fail("invalid Windows CI configuration snapshot")
        if os.environ.get("MR_MERGE_REF_SHA") != checkout_ref:
            fail("Windows source snapshot does not match CI configuration")
        actual = subprocess.run(["git", "-C", str(runner_dir), "rev-parse", "HEAD"],
                                capture_output=True, text=True)
        if actual.returncode or actual.stdout.strip() != checkout_ref:
            fail("runner checkout does not match Windows CI configuration snapshot")

    # A cancelled job can leave engines and test drivers running from the
    # previous workspace; they lock the files the metadata swap and the
    # checkout touch.
    stop_build_processes()
    stop_processes()
    stop_processes_under(source_dir)
    # A runner checkout is shallow and its boundaries change on every job.
    # Never accumulate those histories in the persistent build workspace.
    # Validate fresh metadata before replacing it; ignored dependency caches stay.
    source_dir.mkdir(parents=True, exist_ok=True)
    with tempfile.TemporaryDirectory(prefix="windows-ci-git-", dir=source_dir.parent) as temporary:
        staging = Path(temporary)
        remote = runner_dir.as_uri()
        for command in (
            ["git", "init", str(staging)],
            ["git", "-c", "gc.auto=0", "fetch", "--depth=1", remote, checkout_ref],
            ["git", "update-ref", "HEAD", "FETCH_HEAD"],
            ["git", "fsck", "--connectivity-only"],
        ):
            if run(command, cwd=staging).returncode:
                fail("unable to prepare pipeline commit metadata; existing workspace retained")
        # Keep origin local: no job token is persisted in the shared workspace.
        if run(["git", "remote", "add", "origin", str(runner_dir)], cwd=staging).returncode:
            fail("unable to configure workspace origin")
        metadata = source_dir / ".git"
        if (metadata.is_symlink() or getattr(metadata, "is_junction", lambda: False)()
                or (metadata.exists() and not metadata.is_dir())):
            fail("refusing to replace linked workspace metadata")
        if metadata.exists():
            def writable_retry(function, path, error):
                os.chmod(path, 0o700)
                function(path)
            shutil.rmtree(metadata, onerror=writable_retry)
        shutil.move(str(staging / ".git"), str(metadata))
    for command in (
        ["git", "checkout", "--detach", "-f", checkout_ref],
        ["git", "clean", "-ffd"],
    ):
        if run(command, cwd=source_dir).returncode:
            fail(f"{' '.join(command)} failed")
    print("[windows-ci] source sync complete; Windows CI does not update taos-ui submodules")


def visual_studio_environment():
    vcvars = find_visual_studio_vcvars()
    if not vcvars.exists():
        fail(f"Visual Studio environment script not found: {vcvars}")
    with tempfile.NamedTemporaryFile(mode="w", suffix=".cmd", delete=False, encoding="utf-8", newline="\r\n") as command_file:
        command_file.write(f'@call "{vcvars}" x64\r\n')
        command_file.write("@if errorlevel 1 exit /b %errorlevel%\r\n")
        # cmd's `set` output cannot delimit multiline CI/MR variable values.
        command_file.write(
            f'@"{sys.executable}" -c "import json,os; '
            "print('__TSDB_VS_ENV__'+json.dumps(dict(os.environ)))\"\r\n"
        )
        command_path = command_file.name
    try:
        result = subprocess.run(
            ["cmd.exe", "/d", "/c", command_path],
            text=True,
            stdout=subprocess.PIPE,
            stderr=subprocess.STDOUT,
            check=False,
        )
    finally:
        Path(command_path).unlink(missing_ok=True)
    if result.returncode:
        print(result.stdout)
        fail("vcvarsall.bat failed")
    for line in reversed(result.stdout.splitlines()):
        if line.startswith("__TSDB_VS_ENV__"):
            environment = json.loads(line[len("__TSDB_VS_ENV__"):])
            environment["WIN_VCVARS"] = str(vcvars)
            # Windows names are case-insensitive; callers consistently use PATH.
            path_key = next((key for key in environment if key.upper() == "PATH"), None)
            if path_key and path_key != "PATH":
                environment["PATH"] = environment.pop(path_key)
            original_path = os.environ.get("PATH")
            if original_path:
                environment["PATH"] = environment.get("PATH", "") + os.pathsep + original_path
            return environment
    fail("Visual Studio environment JSON was not returned")


def find_visual_studio_vcvars():
    configured = os.environ.get("WIN_VCVARS")
    candidates = [Path(configured)] if configured else []
    installation = os.environ.get("VSINSTALLDIR")
    if installation:
        candidates.append(Path(installation) / "VC" / "Auxiliary" / "Build" / "vcvarsall.bat")
    for root in filter(None, (os.environ.get("ProgramFiles"), os.environ.get("ProgramFiles(x86)"))):
        root_path = Path(root)
        installer = root_path / "Microsoft Visual Studio" / "Installer" / "vswhere.exe"
        if installer.exists():
            result = subprocess.run(
                [str(installer), "-latest", "-products", "*", "-requires", "Microsoft.VisualStudio.Component.VC.Tools.x86.x64", "-property", "installationPath"],
                stdout=subprocess.PIPE,
                stderr=subprocess.DEVNULL,
                text=True,
                check=False,
            )
            if result.returncode == 0 and result.stdout.strip():
                candidates.append(Path(result.stdout.strip()) / "VC" / "Auxiliary" / "Build" / "vcvarsall.bat")
        for edition in ("BuildTools", "Community", "Professional", "Enterprise", "Preview"):
            candidates.append(root_path / "Microsoft Visual Studio" / "2022" / edition / "VC" / "Auxiliary" / "Build" / "vcvarsall.bat")
    for candidate in candidates:
        if candidate.exists():
            print(f"[windows-ci] using Visual Studio environment: {candidate}", flush=True)
            return candidate
    fallback = candidates[0] if candidates else Path(r"C:\Program Files\Microsoft Visual Studio\2022\Community\VC\Auxiliary\Build\vcvarsall.bat")
    return fallback


def require_command(name, environment):
    if shutil.which(name, path=environment["PATH"]):
        return
    if name == "jom":
        configured = os.environ.get("WIN_JOM")
        candidates = [Path(configured)] if configured else []
        candidates.append(Path(r"C:\Qt\Tools\QtCreator\bin\jom.exe"))
        candidates.extend(Path(r"C:\Qt").glob("**/jom.exe"))
        for candidate in candidates:
            if candidate.exists():
                environment["PATH"] = str(candidate.parent) + os.pathsep + environment["PATH"]
                print(f"[windows-ci] using jom: {candidate}", flush=True)
                return
    if name == "gcc":
        configured = os.environ.get("WIN_GCC")
        candidates = [Path(configured)] if configured else []
        candidates.extend((
            Path(r"C:\ci-tools\windows-ci-runtime\mingw64\bin\gcc.exe"),
            Path(r"C:\mingw64\bin\gcc.exe"),
        ))
        for candidate in candidates:
            if candidate.exists():
                environment["PATH"] = str(candidate.parent) + os.pathsep + environment["PATH"]
                print(f"[windows-ci] using gcc: {candidate}", flush=True)
                return
    fail(f"{name} is not available after loading Visual Studio environment")


def rust_shared_library_path(debug_dir, build_type=WINDOWS_CMAKE_BUILD_TYPE):
    profile = "debug" if build_type.lower() == "debug" else "release"
    return debug_dir / "build" / "taos-connector-rust" / "target" / profile / "taosws.dll"


def ci_cache_dir(source_dir):
    return source_dir.resolve().parent / "ci-cache"


def install_go_toolchain(source_dir, environment):
    cache_dir = ci_cache_dir(source_dir)
    cache_root = Path(os.environ.get("WIN_GO_TOOLCHAIN_CACHE", cache_dir / "go-toolchains"))
    version = GO_TOOLCHAIN_VERSION
    destination = cache_root / version
    go_binary = next(destination.glob("**/bin/go.exe"), None)
    if go_binary is None:
        cache_root.mkdir(parents=True, exist_ok=True)
        archive = cache_root / f"{version}.zip"
        shutil.rmtree(destination, ignore_errors=True)
        archive.unlink(missing_ok=True)
        print(f"[windows-ci] downloading Go toolchain {version}")
        urllib.request.urlretrieve(f"https://nexus.tdengine.net/repository/goproxy/golang.org/toolchain/@v/{version}.zip", archive)
        destination.mkdir(parents=True, exist_ok=True)
        if run(["tar.exe", "-xf", str(archive), "-C", str(destination)]).returncode:
            fail("Go toolchain extraction failed")
        go_binary = next(destination.glob("**/bin/go.exe"), None)
    if go_binary is None:
        fail(f"go.exe not found under {destination}")
    environment["GOROOT"] = str(go_binary.parent.parent)
    environment["PATH"] = f"{go_binary.parent};{environment['PATH']}"
    environment["GOTOOLCHAIN"] = "local"
    environment["GOPROXY"] = "https://nexus.tdengine.net/repository/goproxy/,direct"
    environment["GOSUMDB"] = "sum.golang.org"
    environment["GODEBUG"] = "http2client=0"
    # Keeper selects its persistent cache only if GOMODCACHE exists at configure time.
    for name, subdir in (("GOMODCACHE", "go-mod"), ("GOCACHE", "go-build")):
        path = environment.get(name) or str(cache_dir / subdir)
        Path(path).mkdir(parents=True, exist_ok=True)
        environment[name] = path
        print(f"[windows-ci] {name}={path}", flush=True)


def perl_flavour(perl):
    """``"<$^O> <version>"`` as printed by a perl, or None when it cannot run."""
    try:
        result = subprocess.run(
            [str(perl), "-e", 'print "$^O $]"'],
            stdout=subprocess.PIPE,
            stderr=subprocess.DEVNULL,
            text=True,
            timeout=60,
            check=False,
        )
    except (OSError, subprocess.SubprocessError):
        return None
    return result.stdout.strip() if result.returncode == 0 else None


def perls_on_path(path):
    """Every perl executable on ``path``, in lookup order."""
    suffixes = ("",) if os.name != "nt" else (".exe", ".bat", ".cmd", "")
    for directory in (path or "").split(os.pathsep):
        for suffix in suffixes:
            candidate = Path(directory or ".") / ("perl" + suffix)
            if candidate.is_file():
                yield candidate
                break


def file_sha256(path):
    digest = hashlib.sha256()
    with open(path, "rb") as handle:
        for chunk in iter(lambda: handle.read(1024 * 1024), b""):
            digest.update(chunk)
    return digest.hexdigest()


def add_path_entry(environment, directory, *, prepend=False):
    """Add one directory to a child environment without altering its order elsewhere."""
    directory = str(directory)
    entries = environment.get("PATH", "").split(os.pathsep) if environment.get("PATH") else []
    normalized = {os.path.normcase(os.path.normpath(entry)) for entry in entries if entry}
    if os.path.normcase(os.path.normpath(directory)) in normalized:
        return
    entries.insert(0, directory) if prepend else entries.append(directory)
    environment["PATH"] = os.pathsep.join(entries)


def install_innoextract(source_dir):
    """Install the pinned portable innoextract used by compatibility-package tests."""
    cache_root = Path(os.environ.get(
        "WIN_INNOEXTRACT_CACHE",
        r"C:\ci-tools\windows-ci-runtime\innoextract",
    ))
    destination = cache_root / INNOEXTRACT_VERSION
    executable = destination / "innoextract.exe"
    if executable.is_file():
        return executable

    cache_root.mkdir(parents=True, exist_ok=True)
    archive = cache_root / INNOEXTRACT_ARCHIVE
    if not (archive.exists() and file_sha256(archive) == INNOEXTRACT_SHA256):
        archive.unlink(missing_ok=True)
        print(f"[windows-ci] downloading innoextract {INNOEXTRACT_VERSION}", flush=True)
        try:
            urllib.request.urlretrieve(INNOEXTRACT_URL, archive)
        except OSError as error:
            archive.unlink(missing_ok=True)
            fail(f"cannot download {INNOEXTRACT_URL}: {error}")
        digest = file_sha256(archive)
        if digest != INNOEXTRACT_SHA256:
            archive.unlink(missing_ok=True)
            fail(f"{INNOEXTRACT_ARCHIVE} has SHA256 {digest}, expected {INNOEXTRACT_SHA256}")

    staging = cache_root / f"{INNOEXTRACT_VERSION}.partial"
    shutil.rmtree(staging, ignore_errors=True)
    staging.mkdir(parents=True)
    with zipfile.ZipFile(archive) as bundle:
        for member in bundle.infolist():
            member_path = PurePosixPath(member.filename.replace("\\", "/"))
            if member_path.is_absolute() or ".." in member_path.parts:
                fail(f"unsafe path in {INNOEXTRACT_ARCHIVE}: {member.filename}")
            bundle.extract(member, staging)
    if not (staging / "innoextract.exe").is_file():
        fail(f"{INNOEXTRACT_ARCHIVE} does not contain innoextract.exe")
    shutil.rmtree(destination, ignore_errors=True)
    staging.rename(destination)
    print(f"[windows-ci] innoextract ready: {executable}", flush=True)
    return executable


def ensure_openssl_cli(environment):
    """Make the OpenSSL command-line tool visible without putting all Git tools first."""
    configured = os.environ.get("WIN_OPENSSL_EXECUTABLE")
    candidates = [Path(configured)] if configured else []
    on_path = shutil.which("openssl", path=environment.get("PATH", ""))
    if on_path:
        candidates.append(Path(on_path))
    candidates.extend((
        Path(r"C:\ci-tools\git\usr\bin\openssl.exe"),
        Path(r"C:\Program Files\Git\usr\bin\openssl.exe"),
        Path(r"C:\Program Files (x86)\Git\usr\bin\openssl.exe"),
    ))
    for candidate in candidates:
        if candidate.is_file():
            add_path_entry(environment, candidate.parent)
            print(f"[windows-ci] using openssl: {candidate}", flush=True)
            return candidate
    fail(
        "openssl command-line tool is not available. Install Git for Windows "
        "or set WIN_OPENSSL_EXECUTABLE to openssl.exe."
    )


def ensure_innoextract(source_dir, environment):
    executable = install_innoextract(source_dir)
    add_path_entry(environment, executable.parent, prepend=True)
    return executable


def ensure_pyudf_runtime(source_dir, environment):
    """Expose the CPython SDK linked into taospyudf to taosudf's child process."""
    install_root = source_dir / ".externals" / "install"
    candidates = []
    for package_root in sorted(install_root.glob("ext_cpython_*")):
        for configuration in ("Debug", "Release"):
            python_root = package_root / configuration / "python"
            minor_dlls = [
                path for path in python_root.glob("python3*.dll")
                if path.name.lower() != "python3.dll"
            ]
            if (
                (python_root / "python3.dll").is_file()
                and minor_dlls
                and (python_root / "Lib" / "encodings").is_dir()
            ):
                candidates.append(python_root)
    if not candidates:
        fail(
            "Python UDF runtime is missing under "
            f"{install_root}; BUILD_PYUDF must provide ext_cpython_*/Debug/python"
        )
    runtime = sorted(candidates, key=lambda path: str(path).lower())[-1]
    add_path_entry(environment, runtime, prepend=True)
    print(f"[windows-ci] using Python UDF runtime: {runtime}", flush=True)
    return runtime


def install_strawberry_perl(source_dir):
    """Fetch the portable Strawberry Perl that builds OpenSSL, see ensure_openssl_perl.

    Like the Go toolchain it is cached next to the source tree and reused by
    later runs.  Only the perl/ tree of the archive is unpacked, a fifth of
    it; the MinGW toolchain Strawberry ships with is not needed.
    """
    cache_root = Path(os.environ.get("WIN_STRAWBERRY_PERL_CACHE", ci_cache_dir(source_dir) / "strawberry-perl"))
    destination = cache_root / STRAWBERRY_PERL_VERSION
    perl = destination / "perl" / "bin" / "perl.exe"
    if perl.exists():
        return perl
    cache_root.mkdir(parents=True, exist_ok=True)
    archive = cache_root / STRAWBERRY_PERL_ARCHIVE
    if not (archive.exists() and file_sha256(archive) == STRAWBERRY_PERL_SHA256):
        archive.unlink(missing_ok=True)
        print(f"[windows-ci] downloading portable Strawberry Perl {STRAWBERRY_PERL_VERSION}", flush=True)
        try:
            urllib.request.urlretrieve(STRAWBERRY_PERL_URL, archive)
        except OSError as error:
            archive.unlink(missing_ok=True)
            fail(f"cannot download {STRAWBERRY_PERL_URL}: {error}")
        digest = file_sha256(archive)
        if digest != STRAWBERRY_PERL_SHA256:
            archive.unlink(missing_ok=True)
            fail(f"{STRAWBERRY_PERL_ARCHIVE} has SHA256 {digest}, expected {STRAWBERRY_PERL_SHA256}")
    # Unpack beside the destination and swap it in once complete, so an
    # interrupted run is never mistaken for a usable installation.
    staging = cache_root / f"{STRAWBERRY_PERL_VERSION}.partial"
    shutil.rmtree(staging, ignore_errors=True)
    staging.mkdir(parents=True)
    with zipfile.ZipFile(archive) as bundle:
        for member in bundle.infolist():
            if member.filename.startswith("perl/"):
                bundle.extract(member, staging)
    if not (staging / "perl" / "bin" / "perl.exe").exists():
        fail(f"{STRAWBERRY_PERL_ARCHIVE} does not contain perl/bin/perl.exe")
    shutil.rmtree(destination, ignore_errors=True)
    staging.rename(destination)
    print(f"[windows-ci] portable Strawberry Perl ready: {perl}", flush=True)
    return perl


def ensure_openssl_perl(environment, source_dir):
    """Locate a native Windows perl for OpenSSL's Configure script.

    OpenSSL's Configure drives the NMake build with the perl that ran it (the
    makefile takes PERL from $^X).  The perl bundled with Git for Windows is
    an MSYS/Cygwin perl: it reports a POSIX $^X and lacks modules Configure
    needs, so it is skipped and the search goes on along PATH.  When nothing
    native is installed, the portable Strawberry Perl is fetched instead.

    The perl directory is deliberately not added to PATH.  Git's usr\\bin
    ships a GNU link.exe too, which shadows the MSVC linker as soon as it
    precedes the Visual Studio directories.
    """
    configured = os.environ.get("WIN_OPENSSL_PERL")
    candidates = [Path(configured)] if configured else []
    candidates.extend(perls_on_path(environment.get("PATH")))
    candidates.append(Path(r"C:\Strawberry\perl\bin\perl.exe"))
    rejected = []
    for candidate in candidates:
        flavour = perl_flavour(candidate) if candidate.is_file() else None
        if flavour is None:
            continue
        if flavour.split()[0] == "MSWin32":
            print(f"[windows-ci] using perl for OpenSSL: {candidate} ({flavour})", flush=True)
            return candidate
        rejected.append(f"{candidate} ({flavour})")
    if rejected:
        print(f"[windows-ci] no native Windows perl installed, rejected: {'; '.join(rejected)}", flush=True)
    return install_strawberry_perl(source_dir)


def ensure_rust_toolchain(environment):
    configured = environment.get("WIN_CARGO_HOME") or os.environ.get("WIN_CARGO_HOME")
    candidates = [Path(configured)] if configured else []
    candidates.extend((Path(r"C:\ci-tools\cargo"), Path.home() / ".cargo"))
    for root in candidates:
        if not root:
            continue
        cargo_dir = root / "bin"
        if (cargo_dir / "cargo.exe").exists() and (cargo_dir / "rustc.exe").exists():
            environment["CARGO_HOME"] = str(root)
            rustup_home = Path(environment.get("RUSTUP_HOME", root.parent / "rustup"))
            if rustup_home.is_dir():
                environment["RUSTUP_HOME"] = str(rustup_home)
            environment["PATH"] = str(cargo_dir) + os.pathsep + environment["PATH"]
            print(f"[windows-ci] using Rust toolchain: {cargo_dir}", flush=True)
            return
    print("[windows-ci] Rust toolchain will be resolved from the runner PATH", flush=True)


def federated_query_base_dir():
    override = os.environ.get("FQ_BASE_DIR")
    if override:
        return Path(override)
    if os.name == "nt":
        # GitLab Runner services normally run as LocalSystem, whose
        # LOCALAPPDATA resolves to systemprofile.  Keep provider packages and
        # the setup environment in a stable machine-local directory instead
        # of making the pytest process depend on the account that launched it.
        return Path(os.environ.get("WIN_FQ_BASE_DIR", r"C:\ci-tools\windows-ci-runtime\fq"))
    local_app_data = os.environ.get("LOCALAPPDATA")
    if local_app_data:
        return Path(local_app_data) / "taostest" / "fq"
    return Path.home() / "AppData" / "Local" / "taostest" / "fq"


def extract_libpq_runtime(archive, target):
    """Extract only the PostgreSQL client directories needed by the build.

    EnterpriseDB's ZIP also contains the pgAdmin web application, whose
    deeply nested paths exceed the Windows MAX_PATH limit.  Extracting the
    complete archive therefore fails before the libpq files are available.
    """
    selected = []
    root_name = None
    with zipfile.ZipFile(archive) as bundle:
        for info in bundle.infolist():
            parts = PurePosixPath(info.filename.replace("\\", "/")).parts
            if len(parts) < 2 or parts[0] in ("", ".", ".."):
                continue
            if parts[1] not in {"bin", "include", "lib", "share"}:
                continue
            if any(part in ("", ".", "..") for part in parts):
                continue
            if root_name is None:
                root_name = parts[0]
            if parts[0] != root_name:
                continue
            selected.append((info, PurePosixPath(*parts[1:])))
        if not selected:
            fail("PostgreSQL ZIP had no libpq client directories")
        for info, relative in selected:
            destination = target.joinpath(*relative.parts)
            if info.is_dir():
                destination.mkdir(parents=True, exist_ok=True)
                continue
            destination.parent.mkdir(parents=True, exist_ok=True)
            with bundle.open(info) as source, destination.open("wb") as output:
                shutil.copyfileobj(source, output)


def ensure_libpq_runtime(environment):
    """Stage the PostgreSQL client runtime used by the federated-query provider.

    On Windows the provider only needs libpq's headers at build time and its
    DLLs at run time, so BUILD_WITH_LIBPQ links against a prebuilt EnterpriseDB
    runtime (EXT_LIBPQ_ROOT) instead of building libpq with Meson (which would
    require OpenSSL + meson + ninja on the build host).  Reuse the runtime the
    federated-query tests provision under <FQ_BASE_DIR>/pg/<ver>; when it is
    absent, download and extract the same pinned ZIP here so the build is
    self-contained.
    """
    required = ("include/libpq-fe.h", "bin/libpq.dll", "bin/pg_ctl.exe", "share/postgres.bki")
    root = environment.get("EXT_LIBPQ_ROOT")
    if root and all((Path(root) / relative).is_file() for relative in required):
        print(f"[windows-ci] EXT_LIBPQ_ROOT={root}", flush=True)
        return

    versions = [item.strip() for item in (environment.get("FQ_PG_VERSIONS") or "18.6").split(",") if item.strip()]
    version = versions[0] if versions else "18.6"
    server_target = federated_query_base_dir() / "pg" / version
    # A server-only installation may lack headers. Stage the build client
    # separately instead of replacing DLLs held open by a running PostgreSQL.
    # VS can ship a 32-bit CMake: System32 is then redirected to SysWOW64,
    # hiding the service account's PostgreSQL files even though Python sees them.
    client_cache = Path(environment.get("WIN_LIBPQ_CLIENT_CACHE", r"C:\ci-tools\windows-ci-runtime\pg-client"))
    target = client_cache / version
    if all((target / relative).is_file() for relative in required):
        environment["EXT_LIBPQ_ROOT"] = str(target)
        print(f"[windows-ci] EXT_LIBPQ_ROOT={target} (existing federated-query runtime)", flush=True)
        return

    # Keep the package table in sync with ensure_ext_env.ps1: both stage the
    # identical EnterpriseDB ZIP so the build and the tests share one runtime.
    packages = {"14": "14.17-1", "15": "15.12-1", "16": "16.8-1", "17": "17.4-1",
                "18.6": "18.6-1"}
    tag = version.replace(".", "")
    url = environment.get(f"FQ_PG_TARBALL_{tag}")
    if not url:
        mirror = (environment.get("FQ_PG_MIRROR") or "https://get.enterprisedb.com/postgresql").rstrip("/")
        package = packages.get(version)
        if package is None:
            fail(f"unsupported FQ_PG_VERSIONS entry for the build runtime: {version}")
        url = f"{mirror}/postgresql-{package}-windows-x64-binaries.zip"

    target.parent.mkdir(parents=True, exist_ok=True)
    archive = server_target.parent / f"postgresql-{version}-binaries.zip"
    archive.parent.mkdir(parents=True, exist_ok=True)
    print(f"[windows-ci] downloading PostgreSQL client runtime: {url}", flush=True)
    if not archive.is_file() or not zipfile.is_zipfile(archive):
        urllib.request.urlretrieve(url, archive)
    print(f"[windows-ci] extracting PostgreSQL client runtime into {target}", flush=True)
    target.mkdir(parents=True, exist_ok=True)
    extract_libpq_runtime(archive, target)
    if not all((target / relative).is_file() for relative in required):
        fail(f"PostgreSQL runtime is incomplete after extraction: {target}")
    environment["EXT_LIBPQ_ROOT"] = str(target)
    print(f"[windows-ci] EXT_LIBPQ_ROOT={target}", flush=True)


def ensure_oracle_client(source_dir, debug_dir):
    """Stage the 19c Instant Client when the build skipped it.

    ext_oracle_19c treats the Windows bundle as optional (the artifact lives
    only on the dependency mirror): when the download cannot run, the external
    completes with an empty source tree and ``build\\driver\\oracle\\19c`` is
    never populated.  The 11g server runs from the container and its admin and
    provider paths need that client, so fetch the hash-pinned bundle and run
    the same layout picker the build uses.  A staged tree makes this a no-op.
    """
    staged = debug_dir / "build" / "driver" / "oracle" / "19c"
    if (staged.is_dir() and any(staged.glob("sqora*.dll"))
            and any(staged.glob("oraociei*.dll"))):
        return
    cmake_dir = source_dir / "source" / "taos-community" / "cmake"
    work_dir = debug_dir / "oracle-client-19c"
    print("[windows-ci] staging the 19c Oracle Instant Client from the dependency mirror", flush=True)
    if run([
        "cmake", f"-Dwork_dir={work_dir}",
        f"-Dmirror_url={ORACLE_EXTERNALS_URL}/{ORACLE_19C_ARTIFACT}",
        f"-Dmirror_sha256={ORACLE_19C_SHA256}",
        f"-Dartifact_name={ORACLE_19C_ARTIFACT}",
        "-Dbasic_url=", "-Dbasic_sha256=", "-Dodbc_url=", "-Dodbc_sha256=",
        "-P", str(cmake_dir / "download_oracle_instantclient_windows.cmake"),
    ], cwd=source_dir).returncode:
        fail("19c Oracle Instant Client download failed")
    staged.mkdir(parents=True, exist_ok=True)
    if run(["cmake", f"-Dsrc={work_dir}", f"-Ddst={staged}",
             "-P", str(cmake_dir / "install_oracle_instantclient.cmake")],
           cwd=source_dir).returncode:
        fail("19c Oracle Instant Client staging failed")
    if not any(staged.glob("sqora*.dll")):
        fail(f"19c Oracle Instant Client did not stage into {staged}")


def run_logged_build(jom, debug_dir, environment, artifact_dir):
    build_log = debug_dir / "build.log"
    log_file = build_log.open("w", encoding="utf-8")
    try:
        with log_file:
            return run([jom, "-j8"], cwd=debug_dir, env=environment, stdout=log_file, stderr=subprocess.STDOUT)
    finally:
        try:
            artifact_dir.mkdir(parents=True, exist_ok=True)
            shutil.copy2(build_log, artifact_dir / build_log.name)
        except OSError as error:
            print(f"[windows-ci] could not preserve build log: {error}", flush=True)


EXTERNAL_BUILD_MARKER = ".windows-ci-external-build-complete"


def prepare_external_build(source_dir):
    external_dir = source_dir / ".externals"
    external_build = external_dir / "build"
    marker = external_dir / EXTERNAL_BUILD_MARKER

    if marker.is_file() and marker.read_text(encoding="ascii").strip() == "complete":
        marker.unlink()
        return

    marker.unlink(missing_ok=True)
    if external_build.exists():
        print("[windows-ci] removing external build without a completion marker", flush=True)
        remove_build_directory(external_build)


def mark_external_build_complete(source_dir):
    external_dir = source_dir / ".externals"
    external_dir.mkdir(parents=True, exist_ok=True)
    (external_dir / EXTERNAL_BUILD_MARKER).write_text("complete\n", encoding="ascii")


def connector_cargo_home(source_dir):
    return ci_cache_dir(source_dir) / "cargo-home"


def prefetch_cargo_dependencies(source_dir, debug_dir, environment, cargo, attempts=3):
    connector_dir = source_dir / "source" / "taos-connector-rust"
    manifest = connector_dir / "Cargo.toml"
    rust_base_dir = debug_dir / "build" / "taos-connector-rust"
    cargo_home = connector_cargo_home(source_dir)
    target_dir = rust_base_dir / "target"
    cargo_home.mkdir(parents=True, exist_ok=True)
    target_dir.mkdir(parents=True, exist_ok=True)

    builder_config_dir = source_dir / "tools" / "tsdb-builder" / ".cargo"
    internal_config = builder_config_dir / "config.toml"
    public_config = builder_config_dir / "config.toml.public"
    config_source = next(
        (path for path in (internal_config, public_config) if path.is_file()),
        None,
    )
    config_file = cargo_home / "config.toml"
    config_file.unlink(missing_ok=True)
    if config_source is not None:
        shutil.copy2(config_source, config_file)

    git_config_file = cargo_home / "gitconfig"
    git_config_file.write_text("", encoding="utf-8")
    if internal_config.is_file():
        git = shutil.which("git", path=environment.get("PATH")) or "git"
        for upstream, mirror in CARGO_GIT_MIRRORS:
            result = run([
                git,
                "config",
                "--file",
                str(git_config_file),
                f"url.{mirror}.insteadOf",
                upstream,
            ], cwd=connector_dir, env=environment)
            if result.returncode:
                fail(f"unable to configure cargo git mirror for {upstream}")

    prefetch_environment = environment.copy()
    prefetch_environment.update({
        "CARGO_HOME": str(cargo_home),
        "CARGO_TARGET_DIR": str(target_dir),
        "GIT_CONFIG_GLOBAL": str(git_config_file),
        "CARGO_HTTP_TIMEOUT": "120",
        "CARGO_NET_RETRY": "5",
        "CARGO_HTTP_MULTIPLEXING": "false",
    })
    command = [str(cargo), "fetch", "--locked", "--manifest-path", str(manifest)]
    for attempt in range(1, attempts + 1):
        result = run(command, cwd=connector_dir, env=prefetch_environment)
        if result.returncode == 0:
            return
        if attempt < attempts:
            delay = 15 * attempt
            print(
                f"[windows-ci] cargo fetch attempt {attempt}/{attempts} failed; retrying in {delay}s",
                flush=True,
            )
            time.sleep(delay)
    fail(f"cargo dependency prefetch failed after {attempts} attempts")


def build(source_dir, debug_dir, artifact_dir):
    require_env("TD_ENTERPRISE_EDITION_SIGNATURE_SALT")
    sync_source(source_dir)
    prepare_external_build(source_dir)
    stop_processes()
    remove_build_directory(debug_dir)
    if debug_dir.exists():
        fail(f"unable to remove previous build directory: {debug_dir}")
    debug_dir.mkdir(parents=True)
    environment = visual_studio_environment()
    cmake_name = environment.get("WIN_CMAKE_EXECUTABLE", "cmake")
    for command in ("cl", cmake_name, "jom"):
        require_command(command, environment)
    cmake = shutil.which(cmake_name, path=environment["PATH"])
    jom = shutil.which("jom", path=environment["PATH"])
    install_go_toolchain(source_dir, environment)
    require_command("go", environment)
    ensure_rust_toolchain(environment)
    require_command("cargo", environment)
    cargo = shutil.which("cargo", path=environment["PATH"])
    prefetch_cargo_dependencies(source_dir, debug_dir, environment, cargo)
    require_command("gcc", environment)
    ensure_libpq_runtime(environment)
    openssl_perl = ensure_openssl_perl(environment, source_dir)

    # Avoid Release inlining/LTO when unit tests patch function entries with cppstub.
    # MariaDB/PostgreSQL/ODBC providers are on: the Windows test matrix covers all
    # four federated-query backends.  BUILD_WITH_ARROW enables the InfluxDB
    # provider plugin; on Windows it is built with the HTTP transport only (no
    # Arrow/gRPC runtime is linked or built), so this adds no Arrow dependency.
    configure = [
        cmake, str(source_dir.resolve()), "-G", "NMake Makefiles JOM", f"-DCMAKE_MAKE_PROGRAM={jom}",
        f"-DCMAKE_BUILD_TYPE={WINDOWS_CMAKE_BUILD_TYPE}",
        f"-DTD_CONNECTOR_CARGO_HOME:PATH={connector_cargo_home(source_dir).as_posix()}",
        f"-DOPENSSL_PERL_EXECUTABLE={openssl_perl}",
        "-DBUILD_ENTERPRISE=ON", "-DBUILD_TEST=ON", "-DBUILD_TOOLS=ON", "-DBUILD_ADAPTER=ON", "-DBUILD_KEEPER=ON",
        "-DBUILD_RUST=ON", "-DBUILD_WITH_MARIADB=ON", "-DBUILD_WITH_LIBPQ=ON", "-DBUILD_WITH_ODBC=ON",
        "-DINSTALL_FQ_RUNTIME_LIBS=ON", "-DBUILD_WITH_ARROW=ON", "-DBUILD_ROCKSDB=ON",
        "-DBUILD_CONTRIB=ON", "-DBUILD_ASSERT_NOT_CORE=ON", "-DCPUTYPE=x64", "-DOSTYPE=Windows",
    ]
    if environment.get("EXT_LIBPQ_ROOT"):
        libpq_root = environment["EXT_LIBPQ_ROOT"].replace("\\", "/")
        configure.append(f"-DEXT_LIBPQ_ROOT={libpq_root}")
    environment["VSLANG"] = "1033"
    if run(configure, cwd=debug_dir, env=environment).returncode:
        fail("cmake failed")
    build_result = run_logged_build(jom, debug_dir, environment, artifact_dir)
    if build_result.returncode:
        tail(debug_dir / "build.log", 300)
        fail(f"jom build failed with exit code {build_result.returncode}")
    for binary in BUILD_BINARIES:
        if not (debug_dir / "build" / "bin" / binary).exists():
            fail(f"{binary} is missing from build output")
    adapter = debug_dir / "build" / "bin" / "taosadapter.exe"
    adapter_environment = environment.copy()
    adapter_environment["PATH"] = f"{adapter.parent}{os.pathsep}{adapter_environment['PATH']}"
    if run([str(adapter), "--version"], cwd=adapter.parent, env=adapter_environment).returncode:
        fail("taosadapter.exe cannot start after build")
    taosws = rust_shared_library_path(debug_dir)
    if not taosws.exists():
        run([jom, "taos_connector_rust"], cwd=debug_dir, env=environment)
        fail("taosws.dll is missing from build output")
    mark_external_build_complete(source_dir)
    ensure_oracle_client(source_dir, debug_dir)


def write_ctest_failure_junit(path, name, message):
    suite = ElementTree.Element("testsuite", name=name, tests="1", failures="1", errors="0", skipped="0")
    case = ElementTree.SubElement(suite, "testcase", name=name, classname="windows.ctest")
    ElementTree.SubElement(case, "failure", message=message).text = message
    ElementTree.ElementTree(suite).write(path, encoding="utf-8", xml_declaration=True)


def append_ctest_failure_junit(path, name, message):
    """Keep completed CTest cases when infrastructure fails after the tests."""
    if not path.exists():
        write_ctest_failure_junit(path, name, message)
        return
    tree = ElementTree.parse(path)
    root = tree.getroot()
    suite = root
    if root.tag == "testsuites":
        suite = ElementTree.SubElement(root, "testsuite", name=name)
    case = ElementTree.SubElement(suite, "testcase", name=name, classname="windows.ctest")
    ElementTree.SubElement(case, "failure", message=message).text = message
    elements = [suite] if suite is root else [suite, root]
    for element in elements:
        for key in ("tests", "failures"):
            element.set(key, str(int(element.get(key, "0")) + 1))
    tree.write(path, encoding="utf-8", xml_declaration=True)


def run_ctest_command(ctest_dir, debug_dir, group, *, include_pattern=None, exclude_pattern=None, jobs=1, env=None):
    junit = debug_dir / f"junit-windows-{group}.xml"
    log = debug_dir / f"ctest-{group}.log"
    command = ["ctest", "--test-dir", str(ctest_dir)]
    if include_pattern:
        command.extend(["-R", include_pattern])
    if exclude_pattern:
        command.extend(["-E", exclude_pattern])
    command.extend(["--output-on-failure", "--output-junit", str(junit), "--timeout", "900", f"-j{jobs}"])
    print(f"[windows-ci] running {group} ctest group (-j{jobs})")
    with log.open("w", encoding="utf-8") as log_file:
        result = run(command, env=env, stdout=log_file, stderr=subprocess.STDOUT)
    tail(log, 80)
    if not junit.exists():
        if result.returncode:
            write_ctest_failure_junit(junit, f"windows-{group}-ctest", f"ctest {group} group exited {result.returncode}; see {log.name}")
        else:
            ElementTree.ElementTree(ElementTree.Element("testsuite", name=f"windows-{group}-ctest", tests="0", failures="0", errors="0", skipped="0")).write(junit, encoding="utf-8", xml_declaration=True)
    return result.returncode


def merge_ctest_junit(debug_dir):
    destination = debug_dir / "junit-windows.xml"
    root = ElementTree.Element("testsuites", name="windows-unit")
    for group in ("parallel", "serial"):
        source = debug_dir / f"junit-windows-{group}.xml"
        if not source.exists():
            write_ctest_failure_junit(source, f"windows-{group}-ctest", f"ctest {group} group did not produce a report")
        parsed = ElementTree.parse(source).getroot()
        if parsed.tag == "testsuite":
            root.append(parsed)
        elif parsed.tag == "testsuites":
            root.extend(list(parsed))
    ElementTree.ElementTree(root).write(destination, encoding="utf-8", xml_declaration=True)


def write_ctest_failure_logs(debug_dir):
    failure_dir = debug_dir / "ctest-failures"
    shutil.rmtree(failure_dir, ignore_errors=True)
    failure_dir.mkdir()
    failures = []
    for group in ("parallel", "serial"):
        report = debug_dir / f"junit-windows-{group}.xml"
        if not report.exists():
            continue
        for case in ElementTree.parse(report).getroot().iter("testcase"):
            failure = case.find("failure")
            if failure is None:
                failure = case.find("error")
            if failure is None:
                continue
            test_name = case.get("name", "unknown-test")
            filename = f"{group}-{re.sub(r'[^A-Za-z0-9_.-]+', '_', test_name)}.log"
            details = [f"group: {group}", f"test: {test_name}"]
            if failure.get("message"):
                details.append(f"failure: {failure.get('message')}")
            if failure.text:
                details.extend(("", failure.text.strip()))
            output = case.findtext("system-out")
            if output:
                details.extend(("", output.strip()))
            (failure_dir / filename).write_text("\n".join(details) + "\n", encoding="utf-8")
            failures.append((group, test_name, filename))
    return failures


def print_ctest_failure_logs(debug_dir, failures):
    if not failures:
        return
    failure_dir = debug_dir / "ctest-failures"
    print("\x1b[31m" + "=" * 80 + "\x1b[0m")
    print("\x1b[31m[windows-ci] CTEST FAILURE SUMMARY\x1b[0m")
    for group, test_name, filename in failures:
        section_name = f"ctest_failure_{re.sub(r'[^A-Za-z0-9_]+', '_', filename)}"
        print(f"\x1b[31m[windows-ci] FAILED [{group}] {test_name}\x1b[0m")
        print(f"\x1b[0Ksection_start:{int(time.time())}:{section_name}[collapsed=true]\r\x1b[0K\x1b[31m▶ full {group} failure log: {test_name}\x1b[0m")
        print(f"\x1b[31m{(failure_dir / filename).read_text(encoding='utf-8', errors='replace')}\x1b[0m", end="")
        print(f"\x1b[0Ksection_end:{int(time.time())}:{section_name}\r\x1b[0K")
    for group in sorted({group for group, _, _ in failures}):
        group_log = debug_dir / f"ctest-{group}.log"
        if not group_log.exists():
            continue
        section_name = f"ctest_{group}_full_log"
        print(f"\x1b[0Ksection_start:{int(time.time())}:{section_name}[collapsed=true]\r\x1b[0K\x1b[31m▶ full {group} ctest log\x1b[0m")
        print(f"\x1b[31m{group_log.read_text(encoding='utf-8', errors='replace')}\x1b[0m", end="")
        print(f"\x1b[0Ksection_end:{int(time.time())}:{section_name}\r\x1b[0K")
    print("\x1b[31m" + "=" * 80 + "\x1b[0m")


class CTestPortError(RuntimeError):
    pass


def ctest_listener_pids():
    try:
        import psutil
    except ImportError as error:
        raise CTestPortError("psutil is required to verify CTest TCP port ownership") from error
    try:
        return {connection.pid for connection in psutil.net_connections(kind="tcp")
                if connection.status == psutil.CONN_LISTEN and connection.laddr.port == CTEST_PORT}
    except (OSError, psutil.Error) as error:
        raise CTestPortError(f"cannot verify TCP port {CTEST_PORT} ownership: {error}") from error


def ctest_port_owned_by(pid=None):
    owners = ctest_listener_pids()
    if owners and (pid is None or owners != {pid}):
        listeners = ", ".join(sorted("unknown" if owner is None else str(owner) for owner in owners))
        raise CTestPortError(f"TCP port {CTEST_PORT} has an unexpected listener (PID: {listeners})")
    return bool(owners)


def ctest_readiness_error(server, command, health_file, *, cwd, env):
    database = f"ci_ctest_probe_{uuid.uuid4().hex}"
    statements = (
        (f"create database if not exists {database} vgroups 1", "Create OK,"),
        (f"create table if not exists {database}.probe (ts timestamp, v int)", "Create OK,"),
        (f"insert into {database}.probe values (now, 42)", "Insert OK,"),
        (f"select v from {database}.probe limit 1", "Query OK, 1 row(s)"),
        (f"drop database {database}", "Drop OK,"),
    )
    deadline = time.monotonic() + CTEST_READY_TIMEOUT_SECONDS
    while server.poll() is None and time.monotonic() < deadline:
        for sql, expected in statements:
            remaining = deadline - time.monotonic()
            if remaining <= 0:
                break
            if not ctest_port_owned_by(server.pid) or server.poll() is not None:
                break
            try:
                result = subprocess.run(
                    [*command, "-s", sql], stdout=subprocess.PIPE, stderr=subprocess.STDOUT,
                    text=True, errors="replace", timeout=min(10, remaining), check=False, cwd=cwd, env=env,
                )
            except subprocess.TimeoutExpired:
                print(f"SQL readiness command timed out: {sql}", file=health_file, flush=True)
                break
            print(result.stdout, file=health_file, flush=True)
            if "0x80000800" in result.stdout.lower():
                return "TDengine license expired (0x80000800); see taosd-ctest-health.log"
            if result.returncode or "DB error:" in result.stdout or expected not in result.stdout:
                break
            if sql.startswith("select ") and not re.search(r"(?m)^\s*42\s*\|", result.stdout):
                break
        else:
            return None
        time.sleep(2)
    if server.returncode is not None:
        return f"taosd exited before SQL readiness (exit={server.returncode}); see taosd-ctest logs"
    return f"taosd did not pass the SQL read/write probe within {CTEST_READY_TIMEOUT_SECONDS} seconds; see taosd-ctest-health.log"


def stop_ctest_server(server, health_file):
    descendants = []
    if server.poll() is None:
        try:
            if os.name == "nt":
                import psutil

                try:
                    descendants = psutil.Process(server.pid).children(recursive=True)
                except psutil.NoSuchProcess:
                    pass
                if server.poll() is None:
                    result = subprocess.run(["taskkill", "/f", "/t", "/pid", str(server.pid)],
                                            stdout=health_file, stderr=subprocess.STDOUT, timeout=15, check=False)
                    if result.returncode:
                        print(f"taosd tree taskkill exit={result.returncode}", file=health_file, flush=True)
        except (OSError, subprocess.TimeoutExpired) as error:
            print(f"could not stop taosd tree: {error}", file=health_file, flush=True)
        if server.poll() is None:
            server.kill()
    server.wait(timeout=15)
    if descendants:
        _, alive = psutil.wait_procs(descendants, timeout=15)
        if alive:
            pids = ", ".join(str(process.pid) for process in alive)
            message = f"CTest taosd descendants did not exit (PIDs: {pids}); preserving runtime"
            print(message, file=health_file, flush=True)
            raise RuntimeError(message)


def remove_ctest_runtime(runtime, health_log):
    # Waiting for the process is necessary but does not guarantee that Windows
    # has released mapped files or completed pending directory deletions. Both
    # sharing violations and nonempty directories can occur during teardown.
    retryable_winerrors = {32, 145}
    attempts = 12
    for attempt in range(attempts):
        try:
            shutil.rmtree(runtime)
            return
        except OSError as error:
            if getattr(error, "winerror", None) not in retryable_winerrors:
                raise
            with health_log.open("a", encoding="utf-8") as health_file:
                print(f"CTest runtime cleanup pending (attempt {attempt + 1}/{attempts}): {error}", file=health_file)
            if attempt == attempts - 1:
                with health_log.open("a", encoding="utf-8") as health_file:
                    for directory, directories, files in os.walk(runtime):
                        print(f"Retained: {directory}: directories={directories}, files={files}",
                              file=health_file)
                raise RuntimeError(f"CTest runtime cleanup incomplete; remaining files retained at {runtime}") from error
            time.sleep(min(0.5 * (attempt + 1), 2.0))


def run_parallel_ctest(debug_dir, ctest_dir, env):
    taosd, taos = (debug_dir.resolve() / "build" / "bin" / name for name in ("taosd.exe", "taos.exe"))
    stdout_log, stderr_log, health_log = (debug_dir / name for name in ("taosd-ctest.stdout.log", "taosd-ctest.stderr.log", "taosd-ctest-health.log"))
    job_id = os.environ.get("CI_JOB_ID", "")
    job_key = job_id if re.fullmatch(r"[0-9]+", job_id) else "local"
    runtime = Path(tempfile.mkdtemp(prefix=f"ctest-taosd-{job_key}-", dir=debug_dir.resolve()))
    print(f"[windows-ci] isolated CTest data directory: {runtime / 'data'}", flush=True)
    server = None
    server_stopped = False
    parallel_result = 1
    endpoint = f"{CTEST_HOST}:{CTEST_PORT}"
    isolated_keys = {"datadir", "logdir", "tempdir", "fqdn", "serverport", "firstep", "secondep", "apollourl",
                     "testconfigdir", "stmt2testcfgdir"}
    isolated_env = {key: value for key, value in (os.environ if env is None else env).items()
                    if key.upper() != "TDENGINE_DRIVER"
                    and not (key.upper().startswith("TAOS_") and key[5:].replace("_", "").lower() in isolated_keys)}
    try:
        with (stdout_log.open("w", encoding="utf-8") as stdout_file,
              stderr_log.open("w", encoding="utf-8") as stderr_file,
              health_log.open("w", encoding="utf-8") as health_file):
            ctest_port_owned_by()
            env_file = runtime / ".env"
            env_file.touch()
            (runtime / "taos.cfg").write_text(
                f"fqdn {CTEST_HOST}\nserverPort {CTEST_PORT}\nfirstEp {endpoint}\nsecondEp {endpoint}\n"
                f"dataDir @{runtime / 'data'}@\ntempDir @{runtime / 'tmp'}@\nlogDir @{runtime / 'log'}@\n",
                encoding="utf-8",
            )
            server = subprocess.Popen([str(taosd), "-c", str(runtime), "-E", str(env_file)], cwd=runtime,
                                      env=isolated_env, stdout=stdout_file, stderr=stderr_file)
            try:
                probe = [str(taos), "-c", str(runtime), "-h", CTEST_HOST, "-P", str(CTEST_PORT), "-Z", "native"]
                message = ctest_readiness_error(server, probe, health_file, cwd=runtime, env=isolated_env)
                if message:
                    print(f"[windows-ci] {message}")
                    write_ctest_failure_junit(debug_dir / "junit-windows-parallel.xml", "windows-parallel-ctest", message)
                    return 1
                if not ctest_port_owned_by(server.pid) or server.poll() is not None:
                    raise CTestPortError(f"taosd lost TCP port {CTEST_PORT} before parallel CTest")
                parallel_env = dict(isolated_env, TDENGINE_DRIVER="native", TAOS_TEST_CONFIG_DIR=str(runtime),
                                    TAOS_STMT2_TEST_CFG_DIR=str(runtime))
                parallel_result = run_ctest_command(
                    ctest_dir, debug_dir, "parallel", exclude_pattern=SERIAL_CTEST_PATTERN, jobs=4, env=parallel_env
                )
            finally:
                stop_ctest_server(server, health_file)
                server_stopped = True
    finally:
        if server is None or server_stopped:
            try:
                remove_ctest_runtime(runtime, health_log)
            except (OSError, RuntimeError) as error:
                message = f"CTest runtime cleanup failed: {error}"
                with health_log.open("a", encoding="utf-8") as health_file:
                    print(message, file=health_file, flush=True)
                append_ctest_failure_junit(debug_dir / "junit-windows-parallel.xml",
                                           "windows-ctest-cleanup", message)
                parallel_result = 1
    return parallel_result


def run_ctest(debug_dir, ctest_dir, env=None):
    # --skip-build reuses debug_dir: only reports produced by this invocation
    # may be retained when an infrastructure failure is appended.
    for report in ("junit-windows-parallel.xml", "junit-windows-serial.xml", "junit-windows.xml"):
        (debug_dir / report).unlink(missing_ok=True)
    group = "parallel"
    try:
        parallel_result = run_parallel_ctest(debug_dir, ctest_dir, env)
        group = "serial"
        ctest_port_owned_by()
        serial_result = run_ctest_command(
            ctest_dir, debug_dir, "serial", include_pattern=SERIAL_CTEST_PATTERN, jobs=1, env=env
        )
    except Exception as error:
        with (debug_dir / "taosd-ctest-health.log").open("a", encoding="utf-8") as health_file:
            print(error, file=health_file)
        append_ctest_failure_junit(debug_dir / f"junit-windows-{group}.xml",
                                   f"windows-{group}-infrastructure", str(error))
        if group == "parallel":
            write_ctest_failure_junit(debug_dir / "junit-windows-serial.xml", "windows-serial-ctest",
                                      "serial CTest not run because parallel infrastructure failed")
        merge_ctest_junit(debug_dir)
        print_ctest_failure_logs(debug_dir, write_ctest_failure_logs(debug_dir))
        raise
    merge_ctest_junit(debug_dir)
    failures = write_ctest_failure_logs(debug_dir)
    print(f"[windows-ci] ctest result: parallel={parallel_result}, serial={serial_result}")
    return (1 if parallel_result or serial_result else 0), failures


def ensure_fq_pytest_dependencies(environment):
    """Install the federated-query suites' third-party client libraries.

    The FQ cases talk to MySQL/PostgreSQL/InfluxDB directly (pymysql,
    psycopg2) and steer the engines over HTTP (requests); a runner that has
    only the base pytest environment fails every FQ file at setup_class with
    ModuleNotFoundError.  pip is a no-op for packages that are present.
    """
    mirror = os.environ.get("FQ_PYPI_MIRROR", "https://nexus.tdengine.net/repository/pypi-group/simple")
    command = [
        sys.executable, "-m", "pip", "install", "--disable-pip-version-check", "-q",
        "--index-url", mirror, "pymysql", "psycopg2-binary", "requests", "pytz",
    ]
    if run(command, env=environment).returncode:
        print("[windows-ci] warning: installing the federated-query pytest dependencies failed; "
              "the FQ cases will report the missing module", flush=True)


FQ_ENGINE_VERSION_VARS = {
    "mysql": "FQ_MYSQL_VERSIONS",
    "pg": "FQ_PG_VERSIONS",
    "influx": "FQ_INFLUX_VERSIONS",
    "sqlserver": "FQ_SQLSERVER_VERSIONS",
    "oracle": "FQ_ORACLE_VERSIONS",
}


def federated_query_services(environment):
    """Return the engines FQ_REQUIRED_SERVICES asks this run to provision.

    Mirrors ``ExtSrcEnv.required_services`` in federated_query_common.py: every
    engine is required by default, ``none`` disables all of them, and anything
    else narrows the set.  The setup script reads the per-engine version lists,
    where an empty value means "do not provision this engine"; forwarding the
    selection that way avoids installing engines this run never uses.
    """
    value = environment.get("FQ_REQUIRED_SERVICES", "mysql,pg,influx,sqlserver,oracle")
    services = set() if value == "none" else set(value.split(","))
    unknown = services - set(FQ_ENGINE_VERSION_VARS)
    if unknown:
        raise ValueError(f"invalid FQ_REQUIRED_SERVICES: {sorted(unknown)}")
    return services


def provision_federated_query_env(source_dir, environment):
    """Install/start the federated-query engines this run requires.

    Provisioning downloads several engine packages and must not run inside a
    pytest test (the plugin timeout would kill the first FQ case mid-download).
    The setup script is idempotent, so the FQ suites simply reuse the engines.
    Its Write-Host output can vanish under the runner service, hence the
    setup.log tail printed afterwards.
    """
    script = source_dir / "source" / "taos-community" / "test" / "cases" / "09-DataQuerying" / "19-FederatedQuery" / "ensure_ext_env.ps1"
    if not script.exists():
        print("[windows-ci] federated-query setup script not found; skipping provisioning", flush=True)
        return
    test_dir = source_dir / "source" / "taos-community" / "test"
    if run([sys.executable, "-m", "unittest", "test_windows_case_utils.TestWindowsInflux18Reset"],
           cwd=test_dir / "ci", env=environment).returncode:
        fail("InfluxDB 1.8 provisioning regression tests failed")
    environment = dict(environment)
    services = federated_query_services(environment)
    environment["FQ_SERVICES_TO_RESET"] = ",".join(sorted(services)) or "none"
    for engine, variable in FQ_ENGINE_VERSION_VARS.items():
        if engine not in services:
            environment[variable] = ""
    print(f"[windows-ci] provisioning federated-query external engines: {script.name}", flush=True)
    print("[windows-ci] federated-query engines requested: "
          f"{', '.join(sorted(services)) or 'none'}", flush=True)
    base = environment.get("FQ_BASE_DIR") or str(federated_query_base_dir())
    environment["FQ_BASE_DIR"] = base
    setup_log = Path(base) / "setup.log"
    command = ["powershell.exe", "-ExecutionPolicy", "Bypass", "-NoProfile", "-File", str(script)]
    # Windows PowerShell 5.1 can terminate while the setup script starts MySQL
    # or InfluxDB: the scriptblock output handlers run on a thread without a
    # runspace context (WER: PSInvalidOperation in ScriptBlock.GetContextFromTLS).
    # The engine itself keeps running, so a retry finds it up and continues
    # with the next engine; four attempts cover both cold starts.
    attempts = 4
    for attempt in range(1, attempts + 1):
        offset = setup_log.stat().st_size if setup_log.exists() else 0
        proc = subprocess.Popen(command, env=environment)
        deadline = time.monotonic() + 7200
        timed_out = False
        while proc.poll() is None:
            if time.monotonic() > deadline:
                proc.kill()
                print("[windows-ci] federated-query provisioning timed out after 7200s", flush=True)
                timed_out = True
                break
            try:
                with setup_log.open("r", encoding="utf-8", errors="replace") as log_file:
                    log_file.seek(offset)
                    chunk = log_file.read()
                    offset = log_file.tell()
            except OSError:
                chunk = ""
            if chunk:
                print(chunk.rstrip(), flush=True)
            time.sleep(5)
        returncode = proc.wait()
        # Flush whatever the script wrote between the last poll and its exit; the
        # interesting lines (a failing rule, a thrown error) are usually the last.
        try:
            with setup_log.open("r", encoding="utf-8", errors="replace") as log_file:
                log_file.seek(offset)
                chunk = log_file.read()
        except OSError:
            chunk = ""
        if chunk:
            print(chunk.rstrip(), flush=True)
        if returncode == 0:
            return
        if timed_out:
            print("[windows-ci] warning: federated-query provisioning timed out; the FQ cases will report the failure", flush=True)
            return
        if attempt == attempts:
            print(f"[windows-ci] warning: federated-query provisioning exited {returncode}; the FQ cases will report the failure", flush=True)
            return
        print(f"[windows-ci] federated-query provisioning exited {returncode}; "
              f"retrying ({attempt + 1} of {attempts})", flush=True)
        # Give the engine the failed attempt already started time to come up.
        time.sleep(20)


def _select_cases(test_dir, task_file, log_dir, predicate, name):
    source = (test_dir / task_file).read_text(encoding="utf-8", errors="replace")
    lines = [line for line in source.splitlines() if predicate(line)]
    filtered = log_dir / f"win_cases_{name}.task"
    filtered.write_text("\n".join(lines) + "\n", encoding="utf-8")
    return filtered, len(lines)


def running_fq_postgres():
    import psutil

    instances = {}
    for pid_file in federated_query_base_dir().glob("pg/*/data/postmaster.pid"):
        try:
            pid = int(pid_file.read_text(encoding="utf-8").splitlines()[0])
            process = psutil.Process(pid)
            if process.name().lower() == "postgres.exe":
                instances[pid_file.parent] = (pid, process.create_time())
        except (OSError, ValueError, IndexError, psutil.Error):
            continue
    return instances


def running_fq_mysql():
    import psutil

    instances = {}
    root = federated_query_base_dir() / "mysql"
    for executable in root.glob("*/bin/mysqld.exe"):
        for process in psutil.process_iter(["pid", "name", "exe", "create_time"]):
            try:
                if process.info["exe"] and Path(process.info["exe"]).resolve() == executable.resolve():
                    instances[(process.pid, process.info["create_time"])] = executable.parent.parent
            except (OSError, psutil.Error):
                continue
    return instances


def stop_owned_fq_mysql(existing, source_dir):
    """Gracefully stop only the FQ MySQL processes created during this run."""
    import psutil

    current = running_fq_mysql()
    owned = {identity: base for identity, base in current.items() if identity not in existing}
    if not owned:
        return
    setup = (source_dir / "source/taos-community/test/cases/09-DataQuerying/"
             "19-FederatedQuery/ensure_ext_env.ps1").read_text(encoding="utf-8-sig")
    # Use the provisioning script's own credential defaults without logging them.
    match = re.search(r"(?m)^\$MysqlPass\s*=\s*Get-EnvOr\s+['\"]([^'\"]+)['\"]\s+['\"]([^'\"]*)['\"]", setup)
    if not match:
        raise RuntimeError("Cannot resolve FQ MySQL shutdown credentials")
    for base in set(owned.values()):
        identities = [identity for identity, directory in owned.items() if directory == base]
        # A pre-existing instance in the same directory must be preserved.
        if base in existing.values():
            continue
        ini = (base / "my.ini").read_text(encoding="utf-8-sig")
        port = re.search(r"(?m)^port\s*=\s*([0-9]+)\s*$", ini)
        if not port:
            raise RuntimeError(f"Cannot resolve FQ MySQL port: {base}")
        owners = {connection.pid for connection in psutil.net_connections(kind="tcp")
                  if connection.status == psutil.CONN_LISTEN
                  and connection.laddr.port == int(port.group(1))}
        if not owners or not owners.issubset({pid for pid, _ in identities}):
            raise RuntimeError(f"FQ MySQL listening port is not owned by this run: {base}")
        environment = os.environ.copy()
        environment["MYSQL_PWD"] = environment.get(match.group(1)) or match.group(2)
        environment["PATH"] = str(base / "lib/private") + os.pathsep + environment.get("PATH", "")
        result = subprocess.run(
            [str(base / "bin/mysqladmin.exe"), "--host=127.0.0.1", f"--port={port.group(1)}",
             "--user=root", "--protocol=tcp", "--connect-timeout=5", "shutdown"],
            env=environment, capture_output=True, timeout=60, check=False,
        )
        print(f"[windows-ci] stop owned MySQL {base}: exit={result.returncode}", flush=True)
        if result.returncode:
            raise RuntimeError(f"Unable to stop owned FQ MySQL: {base}")
        for pid, created in identities:
            try:
                process = psutil.Process(pid)
                if process.create_time() == created:
                    process.wait(timeout=30)
            except psutil.NoSuchProcess:
                pass


def running_fq_influx():
    import psutil

    binaries = {path.resolve() for pattern in ("*/bin/influxdb3.exe", "*/bin/influxd.exe")
                for path in (federated_query_base_dir() / "influxdb").glob(pattern)}
    instances = {}
    for process in psutil.process_iter(["pid", "exe", "create_time"]):
        try:
            if process.info["exe"] and Path(process.info["exe"]).resolve() in binaries:
                instances[(process.pid, process.info["create_time"])] = Path(process.info["exe"]).resolve()
        except (OSError, psutil.Error):
            continue
    return instances


def stop_owned_fq_influx(existing):
    import psutil

    for (pid, created), executable in running_fq_influx().items():
        if (pid, created) in existing:
            continue
        try:
            process = psutil.Process(pid)
            # The PID may have been reused since discovery. Never kill its new owner.
            if process.create_time() != created:
                continue
            print(f"[windows-ci] stopping owned InfluxDB pid={pid}: {executable}", flush=True)
            process.kill()
            process.wait(timeout=30)
            print(f"[windows-ci] stopped owned InfluxDB pid={pid}", flush=True)
        except psutil.NoSuchProcess:
            pass


@contextmanager
def managed_fq_services(source_dir):
    # Preserve instances that were already running before this validation.
    # Long-lived database descendants can retain runner handles even after
    # pytest exits; close only the instances started during our run.
    existing = running_fq_postgres()
    existing_mysql = running_fq_mysql()
    existing_influx = running_fq_influx()
    try:
        yield
    finally:
        try:
            stop_owned_fq_mysql(existing_mysql, source_dir)
        finally:
            try:
                for data_dir, identity in running_fq_postgres().items():
                    # Provisioning may restart an unresponsive instance in the
                    # same directory. Its replacement belongs to this run.
                    if existing.get(data_dir) == identity:
                        continue
                    pg_ctl = data_dir.parent / "bin" / "pg_ctl.exe"
                    try:
                        result = subprocess.run(
                            [str(pg_ctl), "-D", str(data_dir), "-m", "fast", "-w", "stop"],
                            capture_output=True, text=True, errors="replace", timeout=60,
                            check=False,
                        )
                        print(f"[windows-ci] stop owned PostgreSQL {data_dir}: "
                              f"exit={result.returncode}; {result.stdout.strip()} {result.stderr.strip()}",
                              flush=True)
                    except (OSError, subprocess.TimeoutExpired) as error:
                        print(f"[windows-ci] unable to stop owned PostgreSQL {data_dir}: {error}", flush=True)
            finally:
                stop_owned_fq_influx(existing_influx)


def _restore_system_runtime_dll(destination, backup, attempts=10, delay=1.0):
    for attempt in range(attempts):
        try:
            if backup is not None:
                shutil.copy2(backup, destination)
            elif destination.exists():
                destination.unlink()
            return None
        except OSError as error:
            if attempt + 1 == attempts:
                return error
            time.sleep(delay)
    return None


@contextmanager
def staged_system_runtime_dlls(bin_dir, system_dir, taosws):
    """Stage build runtime DLLs in System32 and restore the installed set."""
    sources = [
        (bin_dir / name, system_dir / name)
        for name in ("taos.dll", "pthreadVC3.dll", "taosnative.dll")
        if (bin_dir / name).exists()
    ]
    if taosws.exists():
        sources.append((taosws, system_dir / taosws.name))
    backup_dir = Path(tempfile.mkdtemp(prefix="windows-ci-system32-"))
    staged = []
    try:
        for source, destination in sources:
            backup = None
            if destination.exists():
                backup = backup_dir / destination.name
                shutil.copy2(destination, backup)
            staged.append((destination, backup))
            shutil.copy2(source, destination)
        yield
    finally:
        errors = []
        for destination, backup in reversed(staged):
            error = _restore_system_runtime_dll(destination, backup)
            if error is not None:
                errors.append(f"{destination}: {error}")
        if errors:
            raise RuntimeError(
                "Unable to restore System32 runtime DLLs; backups kept at "
                f"{backup_dir}: {'; '.join(errors)}"
            )
        shutil.rmtree(backup_dir, ignore_errors=True)


def run_pytest(
    source_dir,
    debug_dir,
    log_dir,
    only_fq=False,
    case_filter="",
    suite="smoke",
    base_environment=None,
):
    bin_dir = debug_dir / "build" / "bin"
    system_dir = Path(os.environ.get("SystemRoot", r"C:\Windows")) / "System32"
    taosws = rust_shared_library_path(debug_dir)
    with staged_system_runtime_dlls(bin_dir, system_dir, taosws):
        stop_processes()
        time.sleep(3)
        log_dir.mkdir(parents=True, exist_ok=True)
        environment = (
            base_environment.copy()
            if base_environment is not None
            else visual_studio_environment()
        )
        environment["PATH"] = environment.get("PATH", "")
        ensure_pyudf_runtime(source_dir, environment)
        ensure_innoextract(source_dir, environment)
        ensure_openssl_cli(environment)
        add_path_entry(environment, bin_dir, prepend=True)
        environment["WIN_TEST_SUITE"] = suite
        environment["WIN_WS_PROFILE"] = (
            "debug" if WINDOWS_CMAKE_BUILD_TYPE.lower() == "debug" else "release"
        )
        environment["WIN_DEBUG_BIN_DIR"] = str(bin_dir)
        with managed_fq_services(source_dir):
            return run_pytest_cases(
                source_dir,
                environment,
                log_dir,
                only_fq,
                case_filter,
                suite,
                debug_dir=debug_dir,
            )


def federated_query_influx_versions(task_text, environment):
    return '3.0' if environment.get('FQ_INFLUX_VERSIONS', '3.0') else ''


def selected_federated_query_services(contents, environment):
    """Prepare the union declared by the commands that will actually run."""
    import shlex
    services = set()
    for line in contents.splitlines():
        if not line.strip() or line.lstrip().startswith("#"):
            continue
        fields = line.split(",", 4)
        if len(fields) != 5:
            continue
        command = fields[4]
        declarations = [argument.split("=", 1)[1]
                        for argument in shlex.split(command)
                        if argument.startswith("FQ_REQUIRED_SERVICES=")]
        if declarations:
            services.update(federated_query_services(
                {"FQ_REQUIRED_SERVICES": declarations[-1]}))
        elif is_federated_query_command(command):
            services.update(federated_query_services(environment))
    return services


def build_xnode_mock_binary(source_dir, debug_dir, environment):
    """Build the Windows xnoded test stand-in used by Xnode pytest cases."""
    compiler = shutil.which("cl", path=environment.get("PATH", ""))
    if compiler is None:
        fail("Windows Xnode tests require cl.exe from the Visual Studio toolchain")
    source = source_dir / "source" / "taos-community" / "test" / "ci" / "mock_xnoded.c"
    if not source.is_file():
        fail(f"Windows Xnode mock source is missing: {source}")
    ssl_root = source_dir / ".externals" / "install" / "ext_ssl" / WINDOWS_CMAKE_BUILD_TYPE
    include_dir = ssl_root / "include"
    crypto_library = ssl_root / "lib" / "libcrypto.lib"
    if not include_dir.is_dir() or not crypto_library.is_file():
        fail(f"Windows Xnode mock requires the CMake-built OpenSSL under {ssl_root}")
    target_dir = debug_dir / "xnode-ci-mock"
    target_dir.mkdir(parents=True, exist_ok=True)
    target = target_dir / "xnoded.exe"
    runtime_flag = "/MDd" if WINDOWS_CMAKE_BUILD_TYPE.lower() == "debug" else "/MD"
    command = [
        compiler,
        "/nologo",
        "/std:c11",
        runtime_flag,
        "/O2",
        "/W3",
        "/D_CRT_SECURE_NO_WARNINGS",
        str(source),
        f"/I{include_dir}",
        f"/Fo:{target_dir / 'mock_xnoded.obj'}",
        f"/Fe:{target}",
        "/link",
        str(crypto_library),
        "ws2_32.lib",
        "advapi32.lib",
        "user32.lib",
        "crypt32.lib",
        "bcrypt.lib",
    ]
    if run(command, cwd=source.parent, env=environment).returncode:
        fail(f"unable to build Windows Xnode mock xnoded.exe from {source}")
    return target


def run_pytest_cases(
    source_dir,
    environment,
    log_dir,
    only_fq,
    case_filter,
    suite="smoke",
    debug_dir=None,
):
    test_dir = source_dir / "source" / "taos-community" / "test"
    task_file = log_dir / "windows-cases.task"
    contents = windows_task_manifest(test_dir / "ci", suite, os.environ.get("WIN_TASK_FILE", ""))
    contents = windows_fq_task_manifest(contents)
    shard_count_text = os.environ.get("WIN_SHARD_COUNT", "").strip()
    shard_index_text = os.environ.get("WIN_SHARD_INDEX", "").strip()
    if bool(shard_count_text) != bool(shard_index_text):
        raise ValueError("WIN_SHARD_COUNT and WIN_SHARD_INDEX must be set together")
    if shard_count_text:
        if suite != "full":
            raise ValueError("Windows sharding requires --suite full")
        if (only_fq or case_filter or os.environ.get("WIN_CASE_SUBSET")
                or os.environ.get("WIN_PYTEST_RESUME_FILE") or os.environ.get("WIN_TASK_FILE")):
            raise ValueError("Windows sharding cannot be combined with targeted or resumed selections")
        shard_count = int(shard_count_text)
        shard_index = int(shard_index_text)
        weights_file = Path(os.environ.get(
            "WIN_SHARD_WEIGHTS_FILE",
            Path(__file__).with_name("windows_case_durations.json"),
        ))
        source_manifest_sha256 = hashlib.sha256(contents.encode("utf-8")).hexdigest()
        shard, plan = select_windows_shard(
            test_dir / "ci", contents, shard_count, shard_index, weights_file,
        )
        contents = shard.manifest()
        metadata = shard.metadata(plan, source_manifest_sha256)
        metadata["weights_file"] = weights_file.name
        (log_dir / "windows-shard.json").write_text(
            json.dumps(metadata, ensure_ascii=False, indent=2) + "\n",
            encoding="utf-8",
        )
        print(
            f"[windows-ci] selected shard {shard_index + 1}/{shard_count}: "
            f"{len(shard.cases)} cases, estimated {shard.estimated_seconds:.1f}s; "
            f"formal plan={len(plan.cases)} unique cases",
            flush=True,
        )
    environment = dict(environment)
    # The PERIOD boundary regression uses one-second windows. InfluxDB 3's
    # default one-second WAL flush can make newly written rows visible only
    # after that window closes; keep CI writes visible within the window.
    environment.setdefault("INFLUXDB3_WAL_FLUSH_INTERVAL", "100ms")
    environment["FQ_BASE_DIR"] = environment.get("FQ_BASE_DIR") or str(federated_query_base_dir())
    environment["FQ_INFLUX_VERSIONS"] = federated_query_influx_versions(contents, environment)
    environment["FQ_ORACLE_VERSIONS"] = "26ai" if environment.get("FQ_ORACLE_VERSIONS", "26ai") else ""
    if os.environ.get("WIN_TASK_FILE"):
        print(f"[windows-ci] selected task file: {os.environ['WIN_TASK_FILE']}", flush=True)
    if only_fq:
        # Federated-query coverage only: Windows CI does not run the rest of
        # the inventory, so drop every non-FQ line before anything is queued.
        contents = "\n".join(line for line in contents.splitlines() if is_fq_command(line)) + "\n"
    subset = os.environ.get("WIN_CASE_SUBSET", "").strip().lower()
    if subset == "related":
        # Focused verification: only the cases that exercise the local changes.
        contents = "\n".join(line for line in contents.splitlines() if is_related_command(line)) + "\n"
    elif subset == "uncovered":
        # Complement of the focused round: everything the focused selection
        # did not already cover.
        contents = "\n".join(line for line in contents.splitlines() if not is_related_command(line)) + "\n"
    elif subset:
        raise ValueError(f"Unknown WIN_CASE_SUBSET: {subset}")
    if case_filter:
        contents = "\n".join(line for line in contents.splitlines() if case_filter in line) + "\n"
    if not any(line.strip() and not line.lstrip().startswith("#") for line in contents.splitlines()):
        raise ValueError("Windows test selection is empty")
    # Federated-query cases exist in both inventories now that Windows supports
    # them, so provision the engines whenever the selection contains one (the
    # full suite includes them too; only the smoke subset used to be exempt
    # from win_ignore_cases).
    print(f"[windows-ci] selected test suite: {suite}", flush=True)
    prior_failures = 0
    resume_file = os.environ.get("WIN_PYTEST_RESUME_FILE")
    if resume_file and not case_filter:
        if suite != "full":
            raise ValueError("WIN_PYTEST_RESUME_FILE requires --suite full")
        checkpoint = json.loads(Path(resume_file).read_text(encoding="utf-8"))
        contents, skipped = resume_task_manifest(contents, checkpoint)
        (log_dir / "resume-checkpoint.json").write_text(json.dumps(checkpoint, indent=2), encoding="utf-8")
        prior_failures = sum(record["status"] == "Failed" for record in checkpoint["completed"])
        print(f"[windows-ci] resume job {checkpoint['source_job']}: skipping {skipped} completed commands; retaining {prior_failures} prior failures", flush=True)
    services = selected_federated_query_services(contents, environment)
    if services:
        ensure_fq_pytest_dependencies(environment)
        provision_environment = dict(environment)
        provision_environment["FQ_REQUIRED_SERVICES"] = ",".join(sorted(services))
        provision_federated_query_env(source_dir, provision_environment)
    if any(
        not line.lstrip().startswith("#") and "cases/42-Xnode/" in line
        for line in contents.splitlines()
    ):
        if debug_dir is None:
            debug_dir = Path(os.environ.get("WIN_DEBUG_DIR", source_dir / "debug"))
        environment["WIN_XNODED_MOCK_BINARY"] = str(
            build_xnode_mock_binary(source_dir, debug_dir, environment)
        )
    task_file.write_text(contents, encoding="utf-8")
    result = run([sys.executable, "ci/run_win_cases.py", str(task_file), str(log_dir)], cwd=test_dir, env=environment).returncode
    if prior_failures:
        print(f"[windows-ci] {prior_failures} prior failures remain unresolved; see resume-checkpoint.json", flush=True)
    return result or (1 if prior_failures else 0)


def parse_result_records(result_file):
    if result_file is None:
        return []
    results = []
    for line in result_file.read_text(encoding="utf-8", errors="replace").splitlines():
        fields = line.split("\t")
        if len(fields) < 2 or fields[0] not in {"SUCCESS", "FAILED", "ERROR", "Skip"}:
            continue
        duration = next((field[:-1] for field in fields if field.endswith("s") and field[:-1].replace(".", "", 1).isdigit()), "0")
        results.append((fields[0], fields[1], duration, "\t".join(fields[5:]).strip()))
    return results


def parse_results(result_file):
    return [(status, command, duration) for status, command, duration, _ in parse_result_records(result_file)]


def latest_log_file(log_dir, pattern):
    """Newest file in ``log_dir`` matching ``pattern``, or None.

    The names embed the source revision ("result_<sha>_<timestamp>.txt"), so
    sorting by name would order by revision before time and hand back a
    previous run's file when the workspace is reused.
    """
    candidates = list(log_dir.glob(pattern))
    return max(candidates, key=lambda path: (path.stat().st_mtime, path.name)) if candidates else None


def match_pytest_log_name(available, command):
    """Find the case log, tolerating the environment-specific name hash.

    run_win_cases names each log with the case environment folded into the
    hash; the failure reporter only knows the command, so an exact lookup can
    miss.  Fall back to the case-file prefix (the hash is the only suffix).
    """
    exact = pytest_log_name(command)
    if exact in available:
        return exact
    prefix = case_log_prefix(command) + "-"
    for name in available:
        if name.startswith(prefix) and name.endswith(".log"):
            return name
    return None


def print_pytest_failure_logs(log_dir):
    records = parse_result_records(latest_log_file(log_dir, "result_*.txt"))
    failures = [record for record in records if record[0] in {"FAILED", "ERROR"}]
    archive_name = latest_log_file(log_dir, "log_*.zip")
    if not failures:
        return []
    reports = []
    archive = zipfile.ZipFile(archive_name) if archive_name else None
    try:
        members = {Path(member).name: member for member in archive.namelist()} if archive else {}
        for status, command, _, detail in failures:
            log_name = match_pytest_log_name(members, command) if archive else None
            if archive and log_name:
                output = archive.read(members[log_name]).decode("utf-8", errors="replace")
            else:
                log_name = pytest_log_name(command)
                output = detail or "pytest runner did not produce a case log"
            reports.append((status, command, log_name, output))
    finally:
        if archive:
            archive.close()
    return reports


def print_pytest_failure_reports(reports):
    if not reports:
        return
    print("\x1b[31m" + "=" * 80 + "\x1b[0m")
    print("\x1b[31m[windows-ci] PYTEST FAILURE SUMMARY\x1b[0m")
    for status, command, log_name, output in reports:
        section_name = f"pytest_failure_{re.sub(r'[^A-Za-z0-9_]+', '_', log_name)}"
        print(f"\x1b[31m[windows-ci] {status} {command}\x1b[0m")
        print(f"\x1b[0Ksection_start:{int(time.time())}:{section_name}[collapsed=true]\r\x1b[0K\x1b[31m▶ full pytest failure log: {log_name}\x1b[0m")
        print(f"\x1b[31m{output}\x1b[0m", end="" if output.endswith("\n") else "\n")
        print(f"\x1b[0Ksection_end:{int(time.time())}:{section_name}\r\x1b[0K")
    print("\x1b[31m" + "=" * 80 + "\x1b[0m")


def copy_pytest_archive(source, destination, max_archive_bytes=64 * 1024 * 1024,
                        max_evidence_file_bytes=16 * 1024 * 1024):
    """Keep full runner evidence and publish a bounded diagnostic copy."""
    if source.stat().st_size <= max_archive_bytes:
        shutil.copy2(source, destination)
        return
    limit = max_evidence_file_bytes
    while True:
        clipped = []
        with zipfile.ZipFile(source) as original, zipfile.ZipFile(
                destination, "w", zipfile.ZIP_DEFLATED) as published:
            for item in original.infolist():
                if item.is_dir():
                    continue
                if "-evidence/" in item.filename and item.file_size > limit:
                    head_size = limit // 2
                    tail_size = limit - head_size
                    with original.open(item) as stream:
                        head = stream.read(head_size)
                        stream.seek(item.file_size - tail_size)
                        tail = stream.read(tail_size)
                    published.writestr(item.filename, head +
                        b"\n[log middle omitted; see evidence-manifest.json]\n" + tail)
                    clipped.append({"file": item.filename, "original_bytes": item.file_size,
                                    "retained_ranges": [[0, head_size],
                                                        [item.file_size - tail_size, item.file_size]]})
                else:
                    with original.open(item) as reader, published.open(item.filename, "w") as writer:
                        shutil.copyfileobj(reader, writer)
            published.writestr("evidence-manifest.json", json.dumps({
                "full_archive_on_runner": str(source),
                "full_archive_bytes": source.stat().st_size,
                "note": "Only large server evidence is clipped; pytest logs and results are complete.",
                "clipped_files": clipped,
            }, ensure_ascii=False, indent=2))
        if destination.stat().st_size <= max_archive_bytes:
            print(f"[windows-ci] bounded artifact: {destination}; full evidence retained at {source}", flush=True)
            return
        if limit <= 128 * 1024:
            raise RuntimeError(f"Pytest artifact exceeds {max_archive_bytes} bytes even after evidence clipping: {destination}")
        limit = max(128 * 1024, limit // 2)


def preserve_taosd_crash_files(bin_dir, log_dir, started_at):
    """Keep this job's crash files in the runner log directory."""
    for source in sorted(bin_dir.glob("taosd_*")):
        if not re.fullmatch(r"taosd_\d{8}_\d{6}(?:_stack\.log|\.dmp)", source.name):
            continue
        try:
            if is_log_link(source) or not source.is_file() or source.stat().st_mtime < started_at:
                continue
            log_dir.mkdir(parents=True, exist_ok=True)
            saved = log_dir / source.name
            temporary = saved.with_name(saved.name + ".part")
            try:
                shutil.copy2(source, temporary)
                temporary.replace(saved)
            finally:
                temporary.unlink(missing_ok=True)
            print(f"[windows-ci] taosd crash evidence retained on runner: {saved.resolve()}", flush=True)
        except OSError as error:
            print(f"[windows-ci] could not preserve taosd crash evidence {source}: {error}", flush=True)


def collect_artifacts(debug_dir, log_dir, artifact_dir):
    artifact_dir.mkdir(parents=True, exist_ok=True)
    for name in ("build.log", "CMakeFiles/CMakeOutput.log", "CMakeFiles/CMakeError.log", "taosd-ctest.stdout.log", "taosd-ctest.stderr.log", "taosd-ctest-health.log", "ctest-parallel.log", "ctest-serial.log", "junit-windows-parallel.xml", "junit-windows-serial.xml"):
        source = debug_dir / name
        if source.exists():
            shutil.copy2(source, artifact_dir / source.name)
    junit = debug_dir / "junit-windows.xml"
    if junit.exists():
        shutil.copy2(junit, artifact_dir / junit.name)
    else:
        (artifact_dir / junit.name).write_text('<?xml version="1.0" encoding="UTF-8"?><testsuite name="windows-unit" tests="0" failures="0" errors="0" skipped="0" />', encoding="utf-8")
    ctest_artifacts = artifact_dir / "ctest"
    ctest_artifacts.mkdir(exist_ok=True)
    rows = []
    for group in ("parallel", "serial"):
        log = debug_dir / f"ctest-{group}.log"
        report = debug_dir / f"junit-windows-{group}.xml"
        rows.append(f'<tr><td>{group}</td><td><a href="../{html.escape(log.name)}">ctest log</a></td><td><a href="../{html.escape(report.name)}">JUnit XML</a></td></tr>')
    source_failure_dir = debug_dir / "ctest-failures"
    artifact_failure_dir = ctest_artifacts / "failures"
    if source_failure_dir.exists():
        shutil.copytree(source_failure_dir, artifact_failure_dir, dirs_exist_ok=True)
    failure_rows = "".join(f'<li><a href="failures/{html.escape(path.name)}">{html.escape(path.stem)}</a></li>' for path in sorted(artifact_failure_dir.glob("*.log")))
    failure_section = f"<h2>Failed tests</h2><ul>{failure_rows}</ul>" if failure_rows else "<h2>Failed tests</h2><p>None.</p>"
    ctest_report = '<!doctype html><html><head><meta charset="utf-8"><title>Windows unit-test report</title><style>body{font-family:Segoe UI,Arial,sans-serif;margin:2rem;color:#1f2937}table{border-collapse:collapse}th,td{border:1px solid #d1d5db;padding:.55rem;text-align:left}th{background:#f3f4f6}</style></head><body><h1>Windows unit-test report</h1><p>Parallel tests share one ready taosd; serial tests manage their own taosd and run with -j1.</p><table><thead><tr><th>Group</th><th>Console log</th><th>GitLab test report</th></tr></thead><tbody>' + ''.join(rows) + '</tbody></table>' + failure_section + '</body></html>'
    (ctest_artifacts / "index.html").write_text(ctest_report, encoding="utf-8")
    pytest_artifacts = artifact_dir / "pytest"
    pytest_artifacts.mkdir(exist_ok=True)
    task_file = log_dir / "windows-cases.task"
    if task_file.exists():
        shutil.copy2(task_file, pytest_artifacts / task_file.name)
    shard_file = log_dir / "windows-shard.json"
    if shard_file.exists():
        shutil.copy2(shard_file, pytest_artifacts / shard_file.name)
    checkpoint_file = log_dir / "resume-checkpoint.json"
    if checkpoint_file.exists():
        shutil.copy2(checkpoint_file, pytest_artifacts / checkpoint_file.name)
    result_file = latest_log_file(log_dir, "result_*.txt")
    if result_file:
        shutil.copy2(result_file, pytest_artifacts / "result.txt")
    archives = sorted(log_dir.glob("log_*.zip"))
    archive_links = []
    for archive in archives:
        copied = pytest_artifacts / archive.name
        copy_pytest_archive(archive, copied)
        with zipfile.ZipFile(copied) as zip_file:
            note = ""
            if "evidence-manifest.json" in zip_file.namelist():
                note = (" (large server logs contain their beginning and end; "
                        "evidence-manifest.json records omitted ranges and the full runner archive)")
            archive_links.append(f'<li><a href="{html.escape(archive.name)}">'
                                 f'{html.escape(archive.name)}</a>{note}</li>')
            # Keep server evidence compressed; expanding multi-GB logs here
            # makes GitLab's outer artifact exceed its upload limit again.
            members = [item for item in zip_file.infolist()
                       if "/" not in item.filename.strip("/")]
            zip_file.extractall(pytest_artifacts / archive.stem, members=members)
    records = parse_result_records(result_file)
    results = [(status, command, duration) for status, command, duration, _ in records]
    skip_details = {command: detail for status, command, _, detail in records if status == "Skip" and detail}
    if checkpoint_file.exists():
        checkpoint = json.loads(checkpoint_file.read_text(encoding="utf-8"))
        # Resume requires command/status; older audited successes may have no
        # timing metadata. JUnit uses zero for an unknown historical duration.
        results = [("FAILED" if record["status"] == "Failed" else "SUCCESS",
                    record["command"], str(record.get("duration", 0)))
                   for record in checkpoint["completed"]] + results
    suite = ElementTree.Element("testsuite", name="windows-pytest", tests=str(len(results)), failures=str(sum(status == "FAILED" for status, _, _ in results)), errors=str(sum(status == "ERROR" for status, _, _ in results)), skipped=str(sum(status == "Skip" for status, _, _ in results)))
    for status, command, duration in results:
        case = ElementTree.SubElement(suite, "testcase", name=command, classname="windows.pytest", time=duration)
        if status in {"FAILED", "ERROR"}:
            tag = "failure" if status == "FAILED" else "error"
            ElementTree.SubElement(case, tag, message="pytest command failed; see pytest artifact logs").text = command
        elif status == "Skip":
            ElementTree.SubElement(case, "skipped").text = skip_details.get(command, "pytest command skipped; see pytest artifact logs")
    ElementTree.ElementTree(suite).write(pytest_artifacts / "junit-pytest-windows.xml", encoding="utf-8", xml_declaration=True)
    archive = latest_log_file(log_dir, "log_*.zip")
    available_logs = ({path.name for path in (pytest_artifacts / archive.stem).glob("*.log")}
                      if archive else set())
    rows = []
    for status, command, duration in results:
        link = ""
        log_name = match_pytest_log_name(available_logs, command) if available_logs else None
        if archive and status in {"FAILED", "ERROR"} and log_name:
            link = f'<a href="{html.escape(archive.stem + "/" + log_name)}">open log</a>'
        rows.append(f'<tr><td class="{html.escape(status)}">{html.escape(status)}</td><td><code>{html.escape(command)}</code></td><td>{html.escape(duration)} s</td><td>{link}</td></tr>')
    report = f'<!doctype html><html><head><meta charset="utf-8"><title>Windows pytest report</title><style>body{{font-family:Segoe UI,Arial,sans-serif;margin:2rem;color:#1f2937}}table{{border-collapse:collapse;width:100%}}th,td{{border:1px solid #d1d5db;padding:.55rem;text-align:left}}th{{background:#f3f4f6}}.SUCCESS{{color:#15803d}}.FAILED,.ERROR{{color:#b91c1c;font-weight:600}}.Skip{{color:#6b7280}}</style></head><body><h1>Windows pytest report</h1><table><thead><tr><th>Status</th><th>Command</th><th>Duration</th><th>Failure log</th></tr></thead><tbody>{"".join(rows)}</tbody></table></body></html>'
    report = report.replace("<h1>Windows pytest report</h1>",
                            "<h1>Windows pytest report</h1><ul>" + "".join(archive_links) + "</ul>")
    (pytest_artifacts / "index.html").write_text(report, encoding="utf-8")


def print_failure_summary(stage, message, debug_dir):
    print("\x1b[31m" + "=" * 80 + "\x1b[0m", flush=True)
    print(f"\x1b[31m[windows-ci] {stage.upper()} FAILED: {message}\x1b[0m", flush=True)
    build_log = debug_dir / "build.log"
    if stage == "build" and message.startswith("jom build failed") and build_log.exists():
        lines = build_log.read_text(encoding="utf-8", errors="replace").splitlines()
        diagnostics = list(dict.fromkeys(line for line in lines if re.search(
            r"\b(?:fatal\s+)?error(?:\s+[A-Z]+\d+|\s*:)|undefined reference|LNK\d+", line, re.IGNORECASE)))
        for line in (diagnostics[:20] if diagnostics else lines[-15:]):
            print(f"\x1b[31m{line}\x1b[0m", flush=True)
        print(f"\x1b[31m[windows-ci] full build log: {build_log}\x1b[0m", flush=True)
    print("\x1b[31m" + "=" * 80 + "\x1b[0m", flush=True)


def is_log_link(path):
    metadata = path.lstat()
    return stat.S_ISLNK(metadata.st_mode) or bool(
        getattr(metadata, "st_file_attributes", 0) & stat.FILE_ATTRIBUTE_REPARSE_POINT
    )


def prune_windows_logs(root, current, *, apply=False, now=None):
    cutoff = (time.time() if now is None else now) - 7 * 24 * 60 * 60
    if not root.is_dir() or any(is_log_link(path) for path in (root, *root.parents)):
        return
    for candidate in root.iterdir():
        if candidate == current or not re.fullmatch(r"PR-(?:local|\d+)-\d+-job-\d+", candidate.name):
            continue
        try:
            if is_log_link(candidate) or not candidate.is_dir():
                continue
            pending = [candidate]
            while pending:
                path = pending.pop()
                if is_log_link(path) or path.stat().st_mtime >= cutoff:
                    break
                if path.is_dir():
                    pending.extend(path.iterdir())
            else:
                print(f"[windows-ci] {'remove' if apply else 'would remove'} expired logs: {candidate}", flush=True)
                if apply:
                    shutil.rmtree(candidate)
        except OSError as error:
            print(f"[windows-ci] log retention skipped {candidate}: {error}", flush=True)


def install_stability_build(debug_dir, install_dir):
    # The connector build produces taosws.dll outside the install input tree.
    bin_dir = debug_dir / "build" / "bin"
    ws = rust_shared_library_path(debug_dir)
    shutil.copy2(ws, bin_dir / "taosws.dll")
    environment = visual_studio_environment()
    environment["TD_STABILITY_INSTALL_DIR"] = str(install_dir)
    cmake = environment.get("WIN_CMAKE_EXECUTABLE", "cmake")
    if run([cmake, "--install", str(debug_dir)], cwd=debug_dir, env=environment).returncode:
        fail("Windows stability installation failed")
    # The batch installer does not propagate every copy failure.
    for name in (*BUILD_BINARIES, "taos.dll", "taosnative.dll", "pthreadVC3.dll", "taosws.dll"):
        if file_sha256(bin_dir / name) != file_sha256(install_dir / name):
            fail(f"Installed file does not match the current build: {name}")


def main():
    # GitLab consumes UTF-8, while redirected Python stdout on Windows may
    # default to GBK. Failure logs can contain Unicode outside that code page.
    for stream in (sys.stdout, sys.stderr):
        if hasattr(stream, "reconfigure"):
            stream.reconfigure(encoding="utf-8", errors="backslashreplace")
    parser = argparse.ArgumentParser()
    parser.add_argument("--source-dir", type=Path, default=Path(os.environ.get("WIN_TSDB_SRC", REPOSITORY_ROOT)))
    parser.add_argument("--debug-dir", type=Path, default=Path(os.environ.get("WIN_DEBUG_DIR", REPOSITORY_ROOT / "debug")))
    parser.add_argument("--ctest-dir", type=Path, default=Path(os.environ.get("WIN_CTEST_DIR", REPOSITORY_ROOT / "debug" / "source" / "taos-community")))
    log_root = Path(os.environ.get("WIN_LOG_DIR", REPOSITORY_ROOT / "ci-log"))
    pipeline = os.environ.get("CI_PIPELINE_ID", "local")
    job = os.environ.get("CI_JOB_ID", "")
    mr = os.environ.get("PARENT_MR_IID") or "local"
    managed_logs = os.environ.get("GITLAB_CI") == "true" and pipeline.isdecimal() and job.isdecimal()
    log_name = f"PR-{mr}-{pipeline}" + (f"-job-{job}" if managed_logs else "")
    parser.add_argument("--log-dir", type=Path)
    parser.add_argument("--artifact-dir", type=Path, default=Path(os.environ.get("CI_PROJECT_DIR", REPOSITORY_ROOT)) / "ci-artifacts" / "windows")
    parser.add_argument("--install-stability", type=Path, help="Build and install for Windows stability tests only")
    parser.add_argument("--skip-build", action="store_true", default=os.environ.get("WIN_SKIP_BUILD", "").lower() in {"1", "true", "yes"})
    parser.add_argument("--skip-ctest", action="store_true", default=os.environ.get("WIN_SKIP_CTEST", "").lower() in {"1", "true", "yes"})
    parser.add_argument("--skip-packaging-tests", action="store_true", default=os.environ.get("WIN_SKIP_PACKAGING_TESTS", "").lower() in {"1", "true", "yes"})
    parser.add_argument("--skip-pytest", action="store_true", default=os.environ.get("WIN_SKIP_PYTEST", "").lower() in {"1", "true", "yes"})
    parser.add_argument("--suite", choices=("smoke", "full"), default=os.environ.get("WIN_TEST_SUITE", "smoke"),
                        help="smoke: representative Windows gate; full: cases.task with Windows exclusions")
    parser.add_argument("--only-fq", action="store_true", default=os.environ.get("WIN_ONLY_FQ", "").lower() in {"1", "true", "yes"})
    parser.add_argument("--case-filter", default=os.environ.get("WIN_CASE_FILTER", ""),
                        help="run only task lines containing this substring (diagnostics)")
    arguments = parser.parse_args()
    if arguments.log_dir is None:
        arguments.log_dir = log_root / log_name
        if managed_logs:
            try:
                prune_windows_logs(log_root, arguments.log_dir, apply=os.environ.get("WIN_LOG_RETENTION_APPLY") == "1")
            except OSError as error:
                print(f"[windows-ci] log retention unavailable: {error}", flush=True)
    print_host_identity()
    if arguments.install_stability:
        build(arguments.source_dir, arguments.debug_dir, arguments.artifact_dir)
        install_stability_build(arguments.debug_dir, arguments.install_stability)
        return 0
    result = 1
    ctest_result = 1
    ctest_failures = []
    pytest_result = 1
    pytest_failures = []
    tests_started = False
    test_started_at = None
    stage = "build"
    failure_message = None
    preserve_tdengine_processes = False
    try:
        if arguments.skip_build:
            if os.environ.get("CI_COMMIT_SHA") or os.environ.get("WIN_BOOTSTRAP_SOURCE") == "true":
                # A continuation reuses binaries, but must run the requested tests.
                sync_source(arguments.source_dir)
            print("[windows-ci] build is skipped; reusing existing Windows build output")
        else:
            build(arguments.source_dir, arguments.debug_dir, arguments.artifact_dir)
        tests_started = True
        test_started_at = time.time()
        stage = "packaging"
        packaging_test = arguments.source_dir / "source/taos-internal/packaging/tests/test_windows_mimalloc.py"
        packaging_env = visual_studio_environment()
        require_command("cmake", packaging_env)
        if not arguments.skip_ctest:
            require_command("ctest", packaging_env)
        require_command("jom", packaging_env)
        packaging_env.update(
            TD_ALLOCATOR_BIN=str(arguments.debug_dir / "build/bin"),
            TD_ALLOCATOR_CACHE=str(arguments.debug_dir / "CMakeCache.txt"),
        )
        if arguments.skip_packaging_tests:
            print("[windows-ci] packaging checks skipped for this non-primary shard")
        elif run([sys.executable, str(packaging_test), "-v"], cwd=arguments.source_dir,
                 env=packaging_env).returncode:
            fail("Windows mimalloc packaging checks failed")
        if arguments.skip_ctest:
            print("[windows-ci] ctest skipped for this explicit continuation run")
            ctest_result = 0
        else:
            stage = "ctest"
            ctest_result, ctest_failures = run_ctest(
                arguments.debug_dir, arguments.ctest_dir, env=packaging_env
            )
        stage = "pytest"
        if arguments.skip_pytest:
            print("[windows-ci] pytest is skipped for this ctest-only validation run")
            pytest_result = 0
        else:
            pytest_result = run_pytest(arguments.source_dir, arguments.debug_dir, arguments.log_dir,
                                      only_fq=arguments.only_fq,
                                      case_filter=arguments.case_filter, suite=arguments.suite,
                                      base_environment=packaging_env)
            pytest_failures = print_pytest_failure_logs(arguments.log_dir)
        result = 1 if ctest_result or pytest_result else 0
        print(f"[windows-ci] result: ctest={ctest_result}, pytest={pytest_result}")
        print_ctest_failure_logs(arguments.debug_dir, ctest_failures)
        print_pytest_failure_reports(pytest_failures)
        if result:
            stage = "tests"
            failure_message = f"ctest={ctest_result}, pytest={pytest_result}; see failure logs above"
    except Exception as error:
        preserve_tdengine_processes = isinstance(error, CTestPortError)
        failure_message = str(error)
        result = 1
        print(f"\x1b[31m[windows-ci] {stage} failed: {error}\x1b[0m", flush=True)
    finally:
        for name, cleanup in (("stop_processes", stop_processes), ("stop_build_processes", stop_build_processes)):
            if name == "stop_processes" and preserve_tdengine_processes:
                continue
            started = time.monotonic()
            print(f"[windows-ci] finalization start: {name}", flush=True)
            try:
                cleanup()
            except Exception as error:
                print(f"[windows-ci] finalization failed: {name}: {error}", flush=True)
                result = 1
            print(f"[windows-ci] finalization end: {name} ({time.monotonic() - started:.1f}s)", flush=True)
        if tests_started:
            if result:
                preserve_taosd_crash_files(
                    arguments.debug_dir / "build" / "bin", arguments.log_dir / "crash-dumps",
                    test_started_at)
            print("[windows-ci] finalization start: collect_artifacts", flush=True)
            try:
                collect_artifacts(arguments.debug_dir, arguments.log_dir, arguments.artifact_dir)
            except Exception as error:
                print(f"[windows-ci] artifact collection failed: {error}", flush=True)
                if failure_message is None:
                    stage = "artifacts"
                    failure_message = str(error)
                result = 1
            print("[windows-ci] finalization end: collect_artifacts", flush=True)
        else:
            print("[windows-ci] preparation failed; previous test reports are not collected", flush=True)
    if failure_message:
        print_failure_summary(stage, failure_message, arguments.debug_dir)
    print(f"[windows-ci] exiting with result={result}", flush=True)
    return result


if __name__ == "__main__":
    sys.exit(main())

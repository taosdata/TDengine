# Copyright (c) 2026 TAOS Data, Inc. <jhtao@taosdata.com>
#
# SPDX-License-Identifier: AGPL-3.0-or-later
#
# This program is free software: you can use, redistribute, and/or modify
# it under the terms of the GNU Affero General Public License, version 3
# or later ("AGPL-3.0-or-later"), as published by the Free Software Foundation.
#
# This program is distributed in the hope that it will be useful, but WITHOUT
# ANY WARRANTY; without even the implied warranty of MERCHANTABILITY or
# FITNESS FOR A PARTICULAR PURPOSE. See the GNU Affero General Public License
# for more details.
#
# You should have received a copy of the GNU Affero General Public License
# along with this program. If not, see <http://www.gnu.org/licenses/>.

"""Standalone end-to-end stress check for TIME_ALIGN recalculation coalescing.

This script is intentionally not registered in CI. It starts an isolated
taosd, pauses an unfinished FILL_HISTORY stream, injects many out-of-order WAL
versions across the physical sources of a virtual table, restarts taosd, and
verifies that replay converges and produces stable, correct output.

Run with --help for parameters.
"""

from __future__ import annotations

import argparse
import json
import os
import pathlib
import re
import shutil
import socket
import statistics
import subprocess
import sys
import tempfile
import time
from dataclasses import dataclass
from typing import Any, Iterator

DEFAULT_BASE_TS = 1750000000000
LOG_MERGE_MARKER = b"merge pending recalc request"
LOG_DISORDER_MARKER = b"add recalc request for disorder data"
LOG_RESTART_MARKER = b"stream restart replay"
LOG_STREAM_RE = re.compile(r"STREAM:(?P<stream_id>[0-9A-Fa-f]+)")
IDENTIFIER_RE = re.compile(r"^[A-Za-z_][A-Za-z0-9_]*$")
RESTART_REPLAY_RE = re.compile(
    r"stream restart replay, streamId:(?P<stream_id>[0-9A-Fa-f]+), vgId:(?P<vg_id>\d+), "
    r"startVer:(?P<start_ver>\d+), savedVer:(?P<saved_ver>\d+), "
    r"replayStartVer:(?P<replay_start_ver>\d+), lookbackVersions:(?P<lookback_versions>-?\d+), "
    r"fastRestartReplay:(?P<fast_restart_replay>\d+)"
)


class CheckFailure(RuntimeError):
    pass


@dataclass
class StreamSnapshot:
    stream_id: str | None
    status: str | None
    history_pct: int | None
    lag_ms: int | None


@dataclass
class OutputSnapshot:
    rows: int
    min_ts: int | None
    max_ts: int | None


@dataclass
class OutputStallTracker:
    started_at: float
    last_state: tuple[int, int | None] | None = None
    last_change_at: float = 0.0
    longest_s: float = 0.0
    settled: bool = False

    def __post_init__(self) -> None:
        self.last_change_at = self.started_at

    def observe(self, state: tuple[int, int | None], now: float) -> None:
        if self.settled:
            return
        if self.last_state is None:
            self.last_state = state
        elif state != self.last_state:
            self.longest_s = max(self.longest_s, now - self.last_change_at)
            self.last_state = state
            self.last_change_at = now
        self.longest_s = max(self.longest_s, now - self.last_change_at)

    def settle(self, now: float) -> None:
        if self.settled:
            return
        self.longest_s = max(self.longest_s, now - self.last_change_at)
        self.settled = True


def _validate_identifier(value: str, label: str) -> str:
    if not IDENTIFIER_RE.fullmatch(value):
        raise ValueError(f"{label} must match {IDENTIFIER_RE.pattern}: {value!r}")
    return value


def _normalize_stream_id(value: str) -> str:
    normalized = value.strip().lower()
    return normalized[2:] if normalized.startswith("0x") else normalized


def _free_tcp_port() -> int:
    with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as sock:
        sock.bind(("127.0.0.1", 0))
        return int(sock.getsockname()[1])


def _infer_client_lib_dir(args: argparse.Namespace) -> pathlib.Path | None:
    if args.client_lib_dir is not None:
        return args.client_lib_dir.resolve()
    if args.taosd is None:
        return None
    candidate = args.taosd.resolve().parent.parent / "lib"
    return candidate if (candidate / "libtaos.so").is_file() else None


def _reexec_with_client_library(args: argparse.Namespace) -> None:
    lib_dir = _infer_client_lib_dir(args)
    if lib_dir is None:
        return
    current = [entry for entry in os.environ.get("LD_LIBRARY_PATH", "").split(":") if entry]
    resolved_current = {str(pathlib.Path(entry).resolve()) for entry in current}
    if str(lib_dir) in resolved_current:
        return
    env = os.environ.copy()
    env["LD_LIBRARY_PATH"] = ":".join([str(lib_dir), *current])
    os.execvpe(sys.executable, [sys.executable, *sys.argv], env)


def _import_taos() -> Any:
    try:
        import taos  # pylint: disable=import-outside-toplevel
    except Exception as exc:  # pragma: no cover - environment dependent
        raise CheckFailure(
            "Python TDengine connector 'taos' is required. "
            f"Install it or set LD_LIBRARY_PATH for the matching libtaos: {exc}"
        ) from exc
    return taos


def _read_process_metrics(pid: int | None) -> tuple[float, float]:
    if pid is None:
        return 0.0, 0.0
    proc = pathlib.Path("/proc") / str(pid)
    try:
        stat_text = (proc / "stat").read_text(encoding="utf-8")
        fields = stat_text[stat_text.rfind(")") + 2 :].split()
        ticks = int(fields[11]) + int(fields[12])
        cpu_seconds = ticks / os.sysconf("SC_CLK_TCK")
        rss_kb = 0
        hwm_kb = 0
        for line in (proc / "status").read_text(encoding="utf-8").splitlines():
            if line.startswith("VmRSS:"):
                rss_kb = int(line.split()[1])
            elif line.startswith("VmHWM:"):
                hwm_kb = int(line.split()[1])
        peak_rss_kb = hwm_kb if hwm_kb > 0 else rss_kb
        return cpu_seconds, peak_rss_kb / 1024.0
    except (FileNotFoundError, IndexError, OSError, ValueError):
        return 0.0, 0.0


class Engine:
    def __init__(self, args: argparse.Namespace, work_dir: pathlib.Path, taos: Any):
        self.args = args
        self.work_dir = work_dir
        self.taos = taos
        self.isolated = args.taosd is not None
        self.mode = "isolated" if self.isolated else "existing"
        self.host = "localhost" if self.isolated else (args.host or "127.0.0.1")
        self.port = args.port or (_free_tcp_port() if self.isolated else 6030)
        self.cfg_dir = work_dir / "cfg" if self.isolated else args.client_config_dir
        self.data_dir = work_dir / "data"
        self.log_dir = work_dir / "log"
        self.tmp_dir = work_dir / "tmp"
        self.proc: subprocess.Popen[bytes] | None = None
        self.conn: Any = None
        self.server_version: str | None = None
        self.peak_rss_mb = 0.0
        self.cpu_seconds = 0.0
        self._cpu_before = 0.0

    @property
    def pid(self) -> int | None:
        return self.proc.pid if self.proc is not None and self.proc.poll() is None else None

    def _write_config(self) -> None:
        for directory in (self.cfg_dir, self.data_dir, self.log_dir, self.tmp_dir):
            directory.mkdir(parents=True, exist_ok=True)
        config = "\n".join(
            [
                "fqdn localhost",
                f"serverPort {self.port}",
                f"firstEp localhost:{self.port}",
                f"secondEp localhost:{self.port}",
                f"dataDir @{self.data_dir}@",
                f"logDir @{self.log_dir}@",
                f"tempDir @{self.tmp_dir}@",
                "charset UTF-8",
                "monitor 0",
                "telemetryReporting 0",
                "supportVnodes 64",
                "streamRestartReplayVersions 16",
                "stDebugFlag 135",
                "",
            ]
        )
        (self.cfg_dir / "taos.cfg").write_text(config, encoding="utf-8")

    def _start_process(self) -> None:
        stdout_path = self.work_dir / "taosd.stdout.log"
        with stdout_path.open("ab") as output:
            self.proc = subprocess.Popen(
                [str(self.args.taosd), "-c", str(self.cfg_dir)],
                cwd=self.work_dir,
                stdout=output,
                stderr=subprocess.STDOUT,
            )

    def snapshot_log_offsets(self) -> dict[tuple[int, int], int]:
        offsets: dict[tuple[int, int], int] = {}
        if not self.isolated or not self.log_dir.is_dir():
            return offsets
        for path in sorted(self.log_dir.glob("taosdlog.*")):
            try:
                stat = path.stat()
            except FileNotFoundError:
                continue
            offsets[(stat.st_dev, stat.st_ino)] = stat.st_size
        return offsets

    def iter_log_lines_since(
        self,
        snapshot: dict[tuple[int, int], int],
        end_snapshot: dict[tuple[int, int], int] | None = None,
    ) -> Iterator[bytes]:
        if not self.isolated or not self.log_dir.is_dir():
            return
        for path in sorted(self.log_dir.glob("taosdlog.*")):
            try:
                log = path.open("rb")
            except FileNotFoundError:
                continue
            with log:
                stat = os.fstat(log.fileno())
                key = (stat.st_dev, stat.st_ino)
                offset = snapshot.get(key, 0)
                if stat.st_size < offset:
                    offset = 0
                end_offset = stat.st_size
                if end_snapshot is not None:
                    if key not in end_snapshot:
                        continue
                    end_offset = end_snapshot[key]
                if end_offset < offset:
                    offset = 0
                log.seek(offset)
                remaining = end_offset - offset
                while remaining > 0:
                    line = log.readline()
                    if not line or len(line) > remaining:
                        break
                    remaining -= len(line)
                    yield line

    def sample_metrics(self) -> None:
        proc_cpu, rss_mb = _read_process_metrics(self.pid)
        if self.pid is not None:
            self.cpu_seconds = max(self.cpu_seconds, self._cpu_before + proc_cpu)
            self.peak_rss_mb = max(self.peak_rss_mb, rss_mb)

    def _stop_process(self) -> None:
        self.sample_metrics()
        if self.proc is None:
            return
        if self.proc.poll() is None:
            self.proc.terminate()
            try:
                self.proc.wait(timeout=35)
            except subprocess.TimeoutExpired:
                self.proc.kill()
                self.proc.wait()
        self.proc = None

    def _close_connection(self) -> None:
        if self.conn is not None:
            try:
                self.conn.close()
            except Exception:
                pass
            self.conn = None

    def _connect_with_retry(self, timeout: float) -> None:
        deadline = time.monotonic() + timeout
        last_error: Exception | None = None
        while time.monotonic() < deadline:
            if self.proc is not None and self.proc.poll() is not None:
                raise CheckFailure(f"taosd exited before becoming ready (code {self.proc.returncode})")
            try:
                kwargs: dict[str, Any] = {
                    "host": self.host,
                    "port": self.port,
                    "user": self.args.user,
                    "password": self.args.password,
                }
                if self.cfg_dir is not None:
                    kwargs["config"] = str(self.cfg_dir)
                self.conn = self.taos.connect(**kwargs)
                rows = self.query("select server_version()")
                if rows and rows[0] and rows[0][0]:
                    self.server_version = str(rows[0][0])
                if self.isolated:
                    dnodes = self.query("show dnodes")
                    if not any(
                        len(row) > 4 and str(row[4]).lower() == "ready" for row in dnodes
                    ):
                        raise CheckFailure("dnode is not ready yet")
                return
            except Exception as exc:
                last_error = exc
                self._close_connection()
                time.sleep(0.3)
        raise CheckFailure(f"could not connect to taosd at {self.host}:{self.port}: {last_error}")

    def _ensure_snode(self) -> None:
        if self.query("show snodes"):
            return
        if not self.isolated:
            raise CheckFailure("the existing deployment has no SNode; create one or use --taosd mode")
        dnodes = self.query("show dnodes")
        dnode_id = int(dnodes[0][0])
        self.query(f"create snode on dnode {dnode_id}")
        deadline = time.monotonic() + 60
        while time.monotonic() < deadline:
            if self.query("show snodes"):
                return
            time.sleep(0.3)
        raise CheckFailure("SNode did not become available after create snode")

    def start(self) -> None:
        if self.isolated:
            self._write_config()
            self._start_process()
        self._connect_with_retry(90 if self.isolated else 30)
        self._ensure_snode()

    def restart(self) -> float:
        if not self.isolated:
            return 0.0
        started = time.monotonic()
        self.sample_metrics()
        self._close_connection()
        self._stop_process()
        self._cpu_before = self.cpu_seconds
        self._start_process()
        self._connect_with_retry(90)
        self._ensure_snode()
        return time.monotonic() - started

    def query(self, sql: str) -> list[tuple[Any, ...]]:
        if self.conn is None:
            raise CheckFailure("TDengine connection is closed")
        try:
            return self.conn.query(sql).fetch_all()
        except Exception as exc:
            summary = sql if len(sql) <= 240 else sql[:237] + "..."
            raise CheckFailure(f"SQL failed: {summary}\n{exc}") from exc

    def close(self) -> None:
        self._close_connection()
        if self.isolated:
            self._stop_process()


class StreamRecalcE2E:
    def __init__(self, args: argparse.Namespace, work_dir: pathlib.Path, taos: Any):
        self.args = args
        self.work_dir = work_dir
        self.engine = Engine(args, work_dir, taos)
        self.db = args.database or self._default_database()
        self.stream = args.stream
        self.output = args.output
        self.base_ts = args.base_timestamp
        self.history_rows = args.history_rows
        self.replay_versions = args.replay_versions
        self.replay_range_groups = args.replay_range_groups
        self.replay_range_step_ms = args.replay_range_step_ms
        self.source_count = args.sources
        self.lo_ts = self.base_ts + 1000
        self.replay_first_hi_ts = self.base_ts + (self.history_rows + 1000) * 1000
        self.replay_last_hi_ts = (
            self.replay_first_hi_ts
            + max(0, self.replay_range_groups - 1) * self.replay_range_step_ms
        )
        if self.replay_range_groups > 0:
            self.hi_ts = self.replay_last_hi_ts + max(1000, self.replay_range_step_ms)
        else:
            self.hi_ts = self.replay_first_hi_ts
        self.probe1_ts = self.hi_ts + 1_000_000
        self.probe2_ts = self.probe1_ts + 1_000_000
        self.expected_output_rows = self.history_rows + self.replay_range_groups + 3
        self.expected_hi_values = self._expected_hi_values()
        self.stream_id: str | None = None
        self._owns_external_database = False
        self.report: dict[str, Any] = {
            "result": "running",
            "mode": self.engine.mode,
            "database": self.db,
            "stream": self.stream,
            "server_version": None,
            "work_dir": str(self.work_dir),
        }
        self._started_at = time.monotonic()
        self._replay_lag_samples: list[int] = []
        self._probe_lag_samples: list[int] = []
        self._max_replay_lag_ms: int | None = None
        self._max_probe_lag_ms: int | None = None
        self._longest_output_stall_s = 0.0
        self._longest_probe_output_stall_s = 0.0
        self._restart_log_snapshot: dict[tuple[int, int], int] | None = None
        self._replay_end_log_snapshot: dict[tuple[int, int], int] | None = None

    def _default_database(self) -> str:
        if self.engine.isolated:
            return "srecalc_e2e"
        suffix = f"{int(time.time()) % 100000000:08d}"
        return f"srecalc_e2e_{suffix}"

    def _expected_hi_values(self) -> list[int]:
        if self.replay_range_groups > 0:
            return [25_000_000 + index for index in range(self.source_count)]
        last_indexes = [
            ((self.replay_versions - 1 - index) // self.source_count) * self.source_count + index
            for index in range(self.source_count)
        ]
        return [20_000_000 + index for index in last_indexes]

    def _log(self, message: str) -> None:
        elapsed = time.monotonic() - self._started_at
        print(f"[{elapsed:7.1f}s] {message}", flush=True)

    def _columns_sql(self) -> str:
        return ", ".join(f"c{index} int" for index in range(self.source_count))

    def _trigger_columns_sql(self) -> str:
        return ", ".join(f"c{index}" for index in range(self.source_count))

    def _rules_sql(self) -> str:
        return ";".join(f"c{index}:PREV:_p" for index in range(self.source_count))

    def _projection_sql(self) -> str:
        return ", ".join(f"last(c{index}) as c{index}" for index in range(self.source_count))

    def _select_columns_sql(self) -> str:
        return ", ".join(f"c{index}" for index in range(self.source_count))

    def _create_fixture(self) -> None:
        self._log(f"creating database {self.db} and {self.source_count} physical sources")
        self.engine.query(
            f"create database {self.db} vgroups 1 precision 'ms' keep 3650 wal_retention_period 3600"
        )
        self._owns_external_database = not self.engine.isolated
        for index in range(self.source_count):
            self.engine.query(f"create table {self.db}.src{index} (ts timestamp, v int)")
        self.engine.query(
            f"create stable {self.db}.vs (ts timestamp, {self._columns_sql()}) tags(site int) virtual 1"
        )
        refs = ", ".join(
            f"c{index} from src{index}.v" for index in range(self.source_count)
        )
        self.engine.query(
            f"create vtable {self.db}.vt0 ({refs}) using {self.db}.vs tags(1)"
        )

    def _insert_history(self) -> None:
        self._log(
            f"loading history: {self.history_rows} timestamps x {self.source_count} sources "
            f"({self.history_rows * self.source_count} rows)"
        )
        started = time.monotonic()
        for source in range(self.source_count):
            for batch_start in range(0, self.history_rows, self.args.batch_size):
                batch_end = min(batch_start + self.args.batch_size, self.history_rows)
                values = " ".join(
                    f"({self.base_ts + (offset + 1) * 1000}, {source * 1_000_000 + offset})"
                    for offset in range(batch_start, batch_end)
                )
                self.engine.query(f"insert into {self.db}.src{source} values {values}")
        self.engine.query(f"flush database {self.db}")
        self.report["history_load_seconds"] = round(time.monotonic() - started, 3)

    def _create_stream(self) -> None:
        rules = self._rules_sql()
        source = f"table(time_align(table {self.db}.vs, true, '{rules}'))"
        inner = f"table(time_align(table %%tbname, true, '{rules}'))"
        sql = (
            f"create stream {self.db}.{self.stream} "
            f"count_window(1, {self._trigger_columns_sql()}) "
            f"from {source} partition by tbname "
            "stream_options(config(timezone='Asia/Shanghai', firstDayOfWeek=1) | fill_history) "
            f"into {self.db}.{self.output} nodelay_create_subtable "
            f"output_subtable(concat('ana_', tbname, '_out')) "
            f"as select _twstart+0s as ts, {self._projection_sql()} "
            f"from {inner} where _c0 >= _twstart and _c0 <= _twend"
        )
        self._log("creating virtual-table COUNT_WINDOW + TIME_ALIGN + FILL_HISTORY stream")
        self.engine.query(sql)

    def _stream_snapshot(self) -> StreamSnapshot | None:
        rows = self.engine.query(
            "select stream_id, status, history_progress_pct, realtime_lag_ms "
            "from information_schema.ins_streams "
            f"where db_name='{self.db}' and stream_name='{self.stream}'"
        )
        if not rows:
            return None
        stream_id, status, history_pct, lag_ms = rows[0]
        if stream_id is not None:
            self.stream_id = str(stream_id)
        return StreamSnapshot(
            stream_id=self.stream_id,
            status=str(status) if status is not None else None,
            history_pct=int(history_pct) if history_pct is not None else None,
            lag_ms=int(lag_ms) if lag_ms is not None else None,
        )

    def _output_snapshot(self) -> OutputSnapshot:
        try:
            rows = self.engine.query(
                f"select count(*), cast(min(ts) as bigint), cast(max(ts) as bigint) "
                f"from {self.db}.{self.output}"
            )
        except CheckFailure as exc:
            text = str(exc)
            if "Table does not exist" in text or "0x80002603" in text or "0x2603" in text:
                return OutputSnapshot(rows=0, min_ts=None, max_ts=None)
            raise
        return OutputSnapshot(
            rows=int(rows[0][0] or 0),
            min_ts=int(rows[0][1]) if rows[0][1] is not None else None,
            max_ts=int(rows[0][2]) if rows[0][2] is not None else None,
        )

    def _output_row(self, ts: int) -> tuple[int, ...] | None:
        try:
            rows = self.engine.query(
                f"select {self._select_columns_sql()} "
                f"from {self.db}.{self.output} where ts={ts}"
            )
        except CheckFailure as exc:
            text = str(exc)
            if "Table does not exist" in text or "0x80002603" in text or "0x2603" in text:
                return None
            raise
        if not rows:
            return None
        return tuple(int(value) for value in rows[0])

    def _record_runtime_sample(
        self,
        stream: StreamSnapshot,
        output: OutputSnapshot,
        output_stall: OutputStallTracker,
        lag_phase: str,
    ) -> None:
        if stream.lag_ms is not None:
            if lag_phase == "replay":
                self._replay_lag_samples.append(stream.lag_ms)
                self._max_replay_lag_ms = (
                    stream.lag_ms
                    if self._max_replay_lag_ms is None
                    else max(self._max_replay_lag_ms, stream.lag_ms)
                )
            elif lag_phase == "probe":
                self._probe_lag_samples.append(stream.lag_ms)
                self._max_probe_lag_ms = (
                    stream.lag_ms
                    if self._max_probe_lag_ms is None
                    else max(self._max_probe_lag_ms, stream.lag_ms)
                )
        output_stall.observe((output.rows, output.max_ts), time.monotonic())

    def _runtime_summary(self) -> dict[str, Any]:
        median_replay_lag = (
            round(statistics.median(self._replay_lag_samples), 1)
            if self._replay_lag_samples
            else None
        )
        median_probe_lag = (
            round(statistics.median(self._probe_lag_samples), 1)
            if self._probe_lag_samples
            else None
        )
        return {
            "peak_taosd_rss_mb": round(self.engine.peak_rss_mb, 1),
            "taosd_cpu_seconds": round(self.engine.cpu_seconds, 2),
            "max_replay_lag_ms": self._max_replay_lag_ms,
            "median_replay_lag_ms": median_replay_lag,
            "max_probe_lag_ms": self._max_probe_lag_ms,
            "median_probe_lag_ms": median_probe_lag,
            "longest_output_stall_seconds": round(self._longest_output_stall_s, 3),
            "longest_probe_output_stall_seconds": round(
                self._longest_probe_output_stall_s, 3
            ),
        }

    def _failed_tasks(self) -> list[tuple[Any, ...]]:
        if self.stream_id is None:
            return []
        return self.engine.query(
            "select task_id, `type`, status "
            "from information_schema.ins_stream_tasks "
            f"where stream_id='{self.stream_id}' and status='Failed'"
        )

    def _wait_stream_status(self, expected: str, timeout: float) -> StreamSnapshot:
        deadline = time.monotonic() + timeout
        last: StreamSnapshot | None = None
        while time.monotonic() < deadline:
            last = self._stream_snapshot()
            if last is not None:
                if last.status == "Failed":
                    raise CheckFailure(f"stream failed while waiting for {expected}")
                if last.status == expected:
                    return last
                if expected == "Running" and self._failed_tasks():
                    raise CheckFailure("stream task entered Failed state")
            time.sleep(min(0.5, self.args.poll_interval))
        raise CheckFailure(f"stream did not reach {expected}; last snapshot={last}")

    def _pause_unfinished_history(self) -> int | None:
        self._log("waiting for stream trigger to start and pausing before FILL_HISTORY completes")
        snapshot = self._wait_stream_status("Running", 90)
        paused_pct = snapshot.history_pct
        if paused_pct is not None and paused_pct >= 100:
            raise CheckFailure(
                "FILL_HISTORY completed before the stream could be paused; "
                "increase --history-rows so WAL replay starts from the original history boundary"
            )
        self.engine.query(f"stop stream {self.db}.{self.stream}")
        stopped = self._wait_stream_status("Stopped", 90)
        if stopped.history_pct is not None and stopped.history_pct >= 100:
            raise CheckFailure(
                "FILL_HISTORY completed before the stream finished stopping; "
                "increase --history-rows so WAL replay starts from the original history boundary"
            )
        deadline = time.monotonic() + 90
        while time.monotonic() < deadline:
            if self.stream_id is None:
                break
            rows = self.engine.query(
                "select count(*) from information_schema.ins_stream_tasks "
                f"where stream_id='{self.stream_id}' and `type` in ('Reader', 'Trigger')"
            )
            if int(rows[0][0]) == 0:
                break
            time.sleep(0.3)
        else:
            raise CheckFailure("Reader/Trigger tasks did not undeploy after stop stream")
        return stopped.history_pct if stopped.history_pct is not None else paused_pct

    def _inject_replay_wal(self) -> None:
        if self.replay_range_groups > 0:
            self._inject_grouped_replay_wal()
            return
        self._log(
            f"injecting {self.replay_versions} out-of-order WAL versions "
            f"spanning [{self.lo_ts}, {self.hi_ts}]"
        )
        started = time.monotonic()
        progress_step = max(1, self.replay_versions // 5)
        for index in range(self.replay_versions):
            source = index % self.source_count
            self.engine.query(
                f"insert into {self.db}.src{source} values "
                f"({self.lo_ts}, {10_000_000 + index}) "
                f"({self.hi_ts}, {20_000_000 + index})"
            )
            if (index + 1) % progress_step == 0 or index + 1 == self.replay_versions:
                self._log(f"injected {index + 1}/{self.replay_versions} WAL versions")
        self.report["replay_inject_seconds"] = round(time.monotonic() - started, 3)

    def _inject_grouped_replay_wal(self) -> None:
        low_versions = self.replay_versions - self.replay_range_groups
        self._log(
            f"injecting {self.replay_versions} grouped WAL versions: "
            f"{self.replay_range_groups} increasing thresholds and {low_versions} overlapping requests "
            f"on {self.db}.src0"
        )
        started = time.monotonic()
        progress_step = max(1, self.replay_versions // 5)
        injected = 0
        for group in range(self.replay_range_groups):
            hi_ts = self.replay_first_hi_ts + group * self.replay_range_step_ms
            self.engine.query(
                f"insert into {self.db}.src0 values ({hi_ts}, {20_000_000 + group})"
            )
            injected += 1
            start = group * low_versions // self.replay_range_groups
            end = (group + 1) * low_versions // self.replay_range_groups
            for index in range(start, end):
                self.engine.query(
                    f"insert into {self.db}.src0 values ({self.lo_ts}, {10_000_000 + index})"
                )
                injected += 1
                if injected % progress_step == 0 or injected == self.replay_versions:
                    self._log(f"injected {injected}/{self.replay_versions} WAL versions")

        for source in range(self.source_count):
            self.engine.query(
                f"insert into {self.db}.src{source} values "
                f"({self.hi_ts}, {25_000_000 + source})"
            )
        self.report["replay_inject_seconds"] = round(time.monotonic() - started, 3)

    def _restart_and_start_stream(self) -> None:
        if self.engine.isolated:
            self._log("stopping and restarting isolated taosd")
            self._restart_log_snapshot = self.engine.snapshot_log_offsets()
            restart_seconds = self.engine.restart()
            self.report["server_restart_seconds"] = round(restart_seconds, 3)
            self.report["server_restarted"] = True
        else:
            self._log("resuming stream on the existing deployment (taosd process is not restarted)")
            self.report["server_restart_seconds"] = 0.0
            self.report["server_restarted"] = False
        self.engine.query(f"start stream {self.db}.{self.stream}")

    def _insert_probe(self, ts: int, value_base: int) -> list[int]:
        expected = [value_base + index for index in range(self.source_count)]
        for source, value in enumerate(expected):
            self.engine.query(
                f"insert into {self.db}.src{source} values ({ts}, {value})"
            )
        return expected

    def _wait_for_stable_row(
        self,
        ts: int,
        expected: list[int],
        deadline: float,
        phase: str,
        output_stall: OutputStallTracker,
        lag_phase: str,
    ) -> tuple[OutputSnapshot, StreamSnapshot]:
        expected_tuple = tuple(expected)
        stable = 0
        last_row: tuple[int, ...] | None = None
        last_stream: StreamSnapshot | None = None
        last_output = OutputSnapshot(rows=0, min_ts=None, max_ts=None)
        last_activity = time.monotonic()
        last_signature: tuple[Any, ...] | None = None
        last_print = 0.0

        while time.monotonic() < deadline:
            stream = self._stream_snapshot()
            if stream is None:
                raise CheckFailure("stream disappeared from information_schema.ins_streams")
            if stream.status == "Failed" or self._failed_tasks():
                raise CheckFailure(f"stream failed during {phase}: {stream}")
            output = self._output_snapshot()
            row = self._output_row(ts)
            now = time.monotonic()
            self._record_runtime_sample(stream, output, output_stall, lag_phase)

            signature = (stream.status, stream.history_pct, output.rows, output.max_ts, row)
            if signature != last_signature:
                last_signature = signature
                last_activity = now

            row_ok = row == expected_tuple
            lag_ok = stream.lag_ms is not None and stream.lag_ms <= self.args.max_final_lag_ms
            history_ok = stream.history_pct == 100
            if (
                stream.status == "Running"
                and history_ok
                and lag_ok
                and output.max_ts == ts
                and row_ok
            ):
                stable += 1
                if stable == 1:
                    output_stall.settle(now)
            else:
                stable = 0

            if now - last_activity > self.args.stall_timeout:
                raise CheckFailure(
                    f"no replay progress for {self.args.stall_timeout:.0f}s during {phase}; "
                    f"stream={stream}, output={output}, row={row}, expected={expected_tuple}"
                )

            if now - last_print >= self.args.progress_interval:
                last_print = now
                elapsed = now - self._started_at
                history_text = f"{stream.history_pct}%" if stream.history_pct is not None else "n/a"
                lag_text = f"{stream.lag_ms}ms" if stream.lag_ms is not None else "n/a"
                self._log(
                    f"{phase}: elapsed={elapsed:.0f}s status={stream.status} "
                    f"history={history_text} lag={lag_text} rows={output.rows} "
                    f"max_ts={output.max_ts} stable={stable}/{self.args.stable_samples}"
                )

            last_row = row
            last_stream = stream
            last_output = output
            if stable >= self.args.stable_samples:
                return output, stream
            time.sleep(self.args.poll_interval)

        raise CheckFailure(
            f"timed out waiting for stable output at ts={ts} during {phase}; "
            f"last_stream={last_stream}, last_output={last_output}, "
            f"last_row={last_row}, expected={expected_tuple}"
        )

    def _wait_replay_convergence(self) -> float:
        self._log("waiting for WAL replay and FILL_HISTORY to converge")
        deadline = time.monotonic() + self.args.catchup_timeout
        started = time.monotonic()
        output_stall = OutputStallTracker(started)
        try:
            self._wait_for_stable_row(
                self.hi_ts,
                self.expected_hi_values,
                deadline,
                "replay catch-up",
                output_stall,
                "replay",
            )
        finally:
            self._replay_end_log_snapshot = self.engine.snapshot_log_offsets()
            self._longest_output_stall_s = max(
                self._longest_output_stall_s, output_stall.longest_s
            )
        return time.monotonic() - started

    def _validate_steady_state(self) -> dict[str, Any]:
        self._log("verifying steady-state output after recovery")
        deadline = time.monotonic() + self.args.catchup_timeout
        probe1_stall = OutputStallTracker(time.monotonic())
        try:
            p1_values = self._insert_probe(self.probe1_ts, 30_000_000)
            self._wait_for_stable_row(
                self.probe1_ts, p1_values, deadline, "probe 1", probe1_stall, "probe"
            )
        finally:
            self._longest_probe_output_stall_s = max(
                self._longest_probe_output_stall_s, probe1_stall.longest_s
            )

        deadline = time.monotonic() + self.args.catchup_timeout
        probe2_stall = OutputStallTracker(time.monotonic())
        try:
            p2_values = self._insert_probe(self.probe2_ts, 40_000_000)
            self._wait_for_stable_row(
                self.probe2_ts, p2_values, deadline, "probe 2", probe2_stall, "probe"
            )
        finally:
            self._longest_probe_output_stall_s = max(
                self._longest_probe_output_stall_s, probe2_stall.longest_s
            )

        expected_count = self.expected_output_rows
        expected_min = self.base_ts + 1000
        counts = self.engine.query(
            f"select count(*), cast(min(ts) as bigint), cast(max(ts) as bigint) "
            f"from {self.db}.{self.output}"
        )
        actual_count = int(counts[0][0])
        actual_min = int(counts[0][1]) if counts[0][1] is not None else None
        actual_max = int(counts[0][2]) if counts[0][2] is not None else None
        if (actual_count, actual_min, actual_max) != (expected_count, expected_min, self.probe2_ts):
            raise CheckFailure(
                "unexpected stable output bounds: "
                f"actual={(actual_count, actual_min, actual_max)}, "
                f"expected={(expected_count, expected_min, self.probe2_ts)}"
            )

        for ts, expected, label in (
            (self.hi_ts, self.expected_hi_values, "replay tail"),
            (self.probe1_ts, p1_values, "probe 1"),
            (self.probe2_ts, p2_values, "probe 2"),
        ):
            row = self._output_row(ts)
            if row != tuple(expected):
                raise CheckFailure(
                    f"unexpected {label} row at ts={ts}: actual={row}, expected={tuple(expected)}"
                )

        stream = self._stream_snapshot()
        if (
            stream is None
            or stream.status != "Running"
            or stream.history_pct != 100
            or stream.lag_ms is None
            or stream.lag_ms > self.args.max_final_lag_ms
        ):
            raise CheckFailure(
                f"stream did not remain healthy after probes (max lag {self.args.max_final_lag_ms}ms): {stream}"
            )
        if self._failed_tasks():
            raise CheckFailure("stream has Failed tasks after probes")

        return {
            "output_rows": actual_count,
            "output_min_ts": actual_min,
            "output_max_ts": actual_max,
            "probe1_ts": self.probe1_ts,
            "probe2_ts": self.probe2_ts,
            "final_status": stream.status,
            "final_history_progress_pct": stream.history_pct,
            "final_realtime_lag_ms": stream.lag_ms,
        }

    def _collect_restart_replay_evidence(self) -> list[dict[str, int]]:
        if (
            not self.engine.isolated
            or self._restart_log_snapshot is None
            or self.stream_id is None
        ):
            return []
        target_stream_id = _normalize_stream_id(self.stream_id)
        replay_end_snapshot = (
            self._replay_end_log_snapshot or self.engine.snapshot_log_offsets()
        )
        entries: list[dict[str, int]] = []
        for raw_line in self.engine.iter_log_lines_since(
            self._restart_log_snapshot, replay_end_snapshot
        ):
            if LOG_RESTART_MARKER not in raw_line:
                continue
            match = RESTART_REPLAY_RE.search(raw_line.decode("utf-8", "replace"))
            if match is None or match.group("stream_id").lower() != target_stream_id:
                continue
            entries.append(
                {
                    "vg_id": int(match.group("vg_id")),
                    "start_ver": int(match.group("start_ver")),
                    "saved_ver": int(match.group("saved_ver")),
                    "replay_start_ver": int(match.group("replay_start_ver")),
                    "lookback_versions": int(match.group("lookback_versions")),
                    "fast_restart_replay": int(match.group("fast_restart_replay")),
                }
            )
        return entries

    def _collect_replay_stream_log_count(self, marker: bytes) -> int:
        if (
            self._restart_log_snapshot is None
            or self.stream_id is None
        ):
            return 0
        target_stream_id = _normalize_stream_id(self.stream_id)
        replay_end_snapshot = (
            self._replay_end_log_snapshot or self.engine.snapshot_log_offsets()
        )
        count = 0
        for raw_line in self.engine.iter_log_lines_since(
            self._restart_log_snapshot, replay_end_snapshot
        ):
            if marker not in raw_line:
                continue
            match = LOG_STREAM_RE.search(raw_line.decode("utf-8", "replace"))
            if match is not None and match.group("stream_id").lower() == target_stream_id:
                count += 1
        return count

    def _collect_log_counts(self) -> dict[str, Any]:
        if not self.engine.isolated:
            return {
                "merge_log_count": None,
                "disorder_log_count": None,
                "restart_replay_log_count": None,
                "restart_replay_evidence": None,
            }
        restart_replay_evidence = self._collect_restart_replay_evidence()
        return {
            "merge_log_count": self._collect_replay_stream_log_count(LOG_MERGE_MARKER),
            "disorder_log_count": self._collect_replay_stream_log_count(LOG_DISORDER_MARKER),
            "restart_replay_log_count": len(restart_replay_evidence),
            "restart_replay_evidence": restart_replay_evidence,
        }

    def _cleanup_external_database(self) -> None:
        if not self._owns_external_database or self.args.keep_db:
            return
        self._owns_external_database = False
        for statement in (
            f"drop stream if exists {self.db}.{self.stream}",
            f"drop database if exists {self.db}",
        ):
            try:
                self.engine.query(statement)
            except Exception as exc:
                self._log(
                    f"warning: failed to clean external database {self.db} "
                    f"with '{statement}': {exc}"
                )

    def run(self) -> dict[str, Any]:
        passed = False
        try:
            self.engine.start()
            self.report["server_version"] = self.engine.server_version
            self._create_fixture()
            self._insert_history()
            self._create_stream()
            paused_pct = self._pause_unfinished_history()
            self.report["history_progress_before_pause_pct"] = paused_pct
            self._inject_replay_wal()
            self._restart_and_start_stream()
            catchup_seconds = self._wait_replay_convergence()
            validation = self._validate_steady_state()
            if self.engine.isolated:
                self.engine.sample_metrics()
                self.engine.close()
                log_counts = self._collect_log_counts()
                self.report["logs"] = log_counts
            else:
                log_counts = {
                    "merge_log_count": None,
                    "disorder_log_count": None,
                    "restart_replay_log_count": None,
                    "restart_replay_evidence": None,
                }
                self.report["logs"] = log_counts

            if self.engine.isolated and not self.args.no_require_merge_log:
                if int(log_counts["merge_log_count"] or 0) == 0:
                    raise CheckFailure(
                        "WAL replay completed without exercising pending TIME_ALIGN recalculation merging"
                    )
            if self.engine.isolated:
                replay_evidence = log_counts["restart_replay_evidence"] or []
                if not replay_evidence:
                    raise CheckFailure(
                        "restart replay evidence is missing for the target stream"
                    )
                for entry in replay_evidence:
                    if entry["fast_restart_replay"] != 0:
                        raise CheckFailure(
                            "target stream used fast restart replay before FILL_HISTORY completed: "
                            f"{entry}"
                        )
                    if entry["replay_start_ver"] != entry["start_ver"]:
                        raise CheckFailure(
                            "target stream did not restart from its original WAL version: "
                            f"{entry}"
                        )

            self.report.update(
                {
                    "result": "passed",
                    "workload": {
                        "source_tables": self.source_count,
                        "history_rows": self.history_rows,
                        "history_source_rows": self.history_rows * self.source_count,
                        "replay_versions": self.replay_versions,
                        "replay_range_groups": self.replay_range_groups,
                        "replay_range_step_ms": self.replay_range_step_ms,
                        "base_ts": self.base_ts,
                        "replay_range": [self.lo_ts, self.replay_last_hi_ts],
                        "tail_ts": self.hi_ts,
                    },
                    "timings_seconds": {
                        "history_load": self.report.get("history_load_seconds"),
                        "replay_inject": self.report.get("replay_inject_seconds"),
                        "server_restart": self.report.get("server_restart_seconds"),
                        "replay_catchup": round(catchup_seconds, 3),
                        "total": round(time.monotonic() - self._started_at, 3),
                    },
                    "validation": validation,
                    "runtime": {
                        **self._runtime_summary(),
                        "final_realtime_lag_ms": validation.get("final_realtime_lag_ms"),
                        "max_final_lag_ms": self.args.max_final_lag_ms,
                    },
                    "logs": log_counts,
                }
            )
            passed = True
        except Exception as exc:
            self.report["result"] = "failed"
            self.report["error"] = f"{type(exc).__name__}: {exc}"
            self.report["timings_seconds"] = {
                "history_load": self.report.get("history_load_seconds"),
                "replay_inject": self.report.get("replay_inject_seconds"),
                "server_restart": self.report.get("server_restart_seconds"),
                "total": round(time.monotonic() - self._started_at, 3),
            }
            self.report["runtime"] = self._runtime_summary()
            raise
        finally:
            self.engine.sample_metrics()
            self._cleanup_external_database()
            self.engine.close()
            if self.engine.isolated and "logs" not in self.report:
                self.report["logs"] = self._collect_log_counts()
            self.report.setdefault("logs", None)
            if self.args.report is not None:
                self.args.report.parent.mkdir(parents=True, exist_ok=True)
                self.args.report.write_text(
                    json.dumps(self.report, indent=2, ensure_ascii=False) + "\n",
                    encoding="utf-8",
                )
            if not passed or self.args.keep or self.args.work_dir is not None:
                (self.work_dir / "report.json").write_text(
                    json.dumps(self.report, indent=2, ensure_ascii=False) + "\n",
                    encoding="utf-8",
                )
        return self.report


def _parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        description=(
            "Run an isolated end-to-end TIME_ALIGN recalculation coalescing check. "
            "This script is not part of CI."
        ),
        formatter_class=argparse.ArgumentDefaultsHelpFormatter,
        epilog=(
            "Examples:\n"
            "  python3 source/taos-community/test/tools/stream_time_align_recalc_coalesce_e2e.py "
            "--taosd /root/tsdb/debug/build/bin/taosd\n"
            "  python3 source/taos-community/test/tools/stream_time_align_recalc_coalesce_e2e.py "
            "--taosd /root/tsdb/debug/build/bin/taosd --history-rows 1500 --replay-versions 100000 "
            "--catchup-timeout 1200 --keep\n"
            "  python3 source/taos-community/test/tools/stream_time_align_recalc_coalesce_e2e.py "
            "--taosd <fixed-taosd> --history-rows 300 --replay-versions 50000 "
            "--replay-range-groups 100\n"
        ),
    )
    parser.add_argument("--taosd", type=pathlib.Path, help="isolated taosd binary to start and restart")
    parser.add_argument("--host", help="existing deployment host (cannot be combined with --taosd)")
    parser.add_argument("--port", type=int, help="server port; chosen automatically in isolated mode")
    parser.add_argument("--user", default="root", help="TDengine user")
    parser.add_argument("--password", default="taosdata", help="TDengine password")
    parser.add_argument(
        "--client-lib-dir",
        type=pathlib.Path,
        help="directory containing libtaos.so; inferred from --taosd when possible",
    )
    parser.add_argument(
        "--client-config-dir",
        type=pathlib.Path,
        help="client configuration directory when using an existing deployment",
    )
    parser.add_argument("--work-dir", type=pathlib.Path, help="new or empty directory for isolated run artifacts")
    parser.add_argument("--keep", action="store_true", help="retain the temporary work directory after success")
    parser.add_argument("--report", type=pathlib.Path, help="write the final JSON report to this path")
    parser.add_argument("--database", help="database name; defaults to a fresh name")
    parser.add_argument("--stream", default="s_recalc", help="stream name")
    parser.add_argument("--output", default="out_recalc", help="stream output table name")
    parser.add_argument("--sources", type=int, default=8, help="number of physical source tables")
    parser.add_argument(
        "--history-rows",
        type=int,
        default=1200,
        help="timestamps in preloaded history; must remain incomplete when paused",
    )
    parser.add_argument(
        "--replay-versions",
        type=int,
        default=10000,
        help="out-of-order WAL insert versions injected while the stream is stopped",
    )
    parser.add_argument(
        "--replay-range-groups",
        type=int,
        default=0,
        help=(
            "monotonic threshold groups for A/B stress; 0 uses one shared tail timestamp. "
            "Each group adds one increasing source row before its overlapping lower-range requests"
        ),
    )
    parser.add_argument(
        "--replay-range-step-ms",
        type=int,
        default=1000,
        help="timestamp spacing between --replay-range-groups",
    )
    parser.add_argument("--batch-size", type=int, default=500, help="history insert batch size")
    parser.add_argument("--base-timestamp", type=int, default=DEFAULT_BASE_TS, help="fixed ms base timestamp")
    parser.add_argument("--poll-interval", type=float, default=1.0, help="poll interval in seconds")
    parser.add_argument("--progress-interval", type=float, default=10.0, help="progress print interval")
    parser.add_argument("--catchup-timeout", type=float, default=900.0, help="maximum catch-up seconds")
    parser.add_argument("--stall-timeout", type=float, default=300.0, help="maximum seconds without progress")
    parser.add_argument("--max-final-lag-ms", type=int, default=30000, help="allowed stable lag in milliseconds")
    parser.add_argument("--stable-samples", type=int, default=3, help="consecutive stable polls")
    parser.add_argument("--keep-db", action="store_true", help="keep the database on an existing deployment")
    parser.add_argument(
        "--no-require-merge-log",
        action="store_true",
        help="do not fail isolated runs when no pending recalculation merge is logged",
    )
    args = parser.parse_args()

    if args.taosd is not None and args.host is not None:
        parser.error("--host cannot be combined with --taosd")
    if args.taosd is not None and not args.taosd.is_file():
        parser.error(f"--taosd does not exist: {args.taosd}")
    if args.taosd is not None and not os.access(args.taosd, os.X_OK):
        parser.error(f"--taosd is not executable: {args.taosd}")
    if args.taosd is not None:
        args.taosd = args.taosd.resolve()
    if not (2 <= args.sources <= 32):
        parser.error("--sources must be between 2 and 32")
    if args.history_rows < 10:
        parser.error("--history-rows must be at least 10")
    if args.replay_versions < args.sources:
        parser.error("--replay-versions must be at least --sources")
    if args.replay_range_groups < 0:
        parser.error("--replay-range-groups must be non-negative")
    if args.replay_range_groups > 0 and args.replay_versions <= args.replay_range_groups:
        parser.error("--replay-versions must be greater than --replay-range-groups")
    if args.replay_range_step_ms < 1:
        parser.error("--replay-range-step-ms must be positive")
    if args.batch_size < 1:
        parser.error("--batch-size must be positive")
    if args.poll_interval <= 0 or args.progress_interval <= 0:
        parser.error("poll intervals must be positive")
    if args.catchup_timeout <= 0 or args.stall_timeout <= 0:
        parser.error("timeouts must be positive")
    if args.max_final_lag_ms < 0:
        parser.error("--max-final-lag-ms must be non-negative")
    if args.stable_samples < 1:
        parser.error("--stable-samples must be positive")
    if args.port is not None and not (1 <= args.port <= 65535):
        parser.error("--port must be between 1 and 65535")
    if args.database is not None:
        try:
            _validate_identifier(args.database, "--database")
        except ValueError as exc:
            parser.error(str(exc))
    for value, label in ((args.stream, "--stream"), (args.output, "--output")):
        try:
            _validate_identifier(value, label)
        except ValueError as exc:
            parser.error(str(exc))
    return args


def _prepare_work_dir(args: argparse.Namespace) -> tuple[pathlib.Path, bool]:
    if args.work_dir is None:
        return pathlib.Path(tempfile.mkdtemp(prefix="stream-recalc-e2e-")), True
    work_dir = args.work_dir.resolve()
    if work_dir.exists():
        if not work_dir.is_dir() or any(work_dir.iterdir()):
            raise ValueError(f"--work-dir must be a new or empty directory: {work_dir}")
    else:
        work_dir.mkdir(parents=True)
    return work_dir, False


def _remove_temporary_work_dir(work_dir: pathlib.Path, args: argparse.Namespace) -> bool:
    if args.keep or args.work_dir is not None:
        return False
    if args.report is not None:
        try:
            args.report.resolve().relative_to(work_dir)
            return False
        except ValueError:
            pass
    temp_root = pathlib.Path(tempfile.gettempdir()).resolve()
    resolved = work_dir.resolve()
    if resolved.parent != temp_root or not resolved.name.startswith("stream-recalc-e2e-"):
        return False
    shutil.rmtree(resolved)
    return True


def main() -> int:
    args = _parse_args()
    _reexec_with_client_library(args)
    taos = _import_taos()
    try:
        work_dir, is_temporary = _prepare_work_dir(args)
    except ValueError as exc:
        print(f"ERROR: {exc}", file=sys.stderr)
        return 2

    runner = StreamRecalcE2E(args, work_dir, taos)
    try:
        report = runner.run()
    except Exception as exc:
        report = runner.report
        print(json.dumps(report, indent=2, ensure_ascii=False))
        print(f"FAILED: {exc}", file=sys.stderr)
        print(f"Artifacts retained: {work_dir}", file=sys.stderr)
        return 1

    print(json.dumps(report, indent=2, ensure_ascii=False))
    removed = False
    if is_temporary:
        try:
            removed = _remove_temporary_work_dir(work_dir, args)
        except OSError as exc:
            print(f"WARNING: temporary work directory was not removed: {exc}", file=sys.stderr)
    if removed:
        print("PASSED (temporary work directory removed)")
    else:
        print(f"PASSED (artifacts retained: {work_dir})")
    return 0


if __name__ == "__main__":
    sys.exit(main())

---
sidebar_label: Recording and Replay
title: Recording and Replay
toc_max_heading_level: 4
---

Workload recording captures the operations an application sends to TDengine, and `taosreplay` reissues them on a test cluster to reproduce issues, analyse performance, or run regression checks.

:::warning
Recordings contain unmasked SQL and bound parameter values. Restrict access to the recording directory and files, and handle copies as sensitive data. Replay can execute writes and DDL. Always specify the address of an isolated test cluster, and verify the target database and account permissions before replaying. Never replay against a production cluster.
:::

## Supported Operating Systems

| Capability | Supported platforms |
| --- | --- |
| Recording | Windows and Linux |
| Replay | Linux only (`taosreplay` is built from source on Linux and is not shipped in the installation package) |

Recordings made on Windows can be copied to a Linux machine and inspected or replayed there.

## How It Works

Recording and replay happen entirely inside the client library `libtaos`; neither the server nor the wire protocol is modified.

- **Recording**: like a dashcam fitted to `libtaos`, each public API call (connect, SQL, STMT, schemaless, result fetching, and so on) is noted with its arguments, timing, and result, then flushed to `.wlr` files by a background thread; if a write fails, recording stops and that session may be incomplete.
- **Replay**: `taosreplay` reads the `.wlr` files and reissues the calls on the test cluster with the original connection count, thread count, and pacing.

## Recording Workload

### Choose Where to Configure Recording

Enable the switch in the `taos.cfg` of **the process that loads `libtaos`**, then restart that process:

| Connection type | Process that loads `libtaos` | `taos.cfg` to edit | Application to restart |
| --- | --- | --- | --- |
| Native | The application itself (`taos` CLI, taosBenchmark, connectors, custom programs, and so on) | That application's `taos.cfg` | That application |
| WebSocket | taosAdapter | taosAdapter's `taos.cfg` | taosAdapter |
| REST | taosAdapter | taosAdapter's `taos.cfg` | taosAdapter |

WebSocket and REST requests are executed by the `libtaos` inside taosAdapter, so enabling recording in taosAdapter captures both connection types.

Common `taos.cfg` locations:

- Default:
  - Linux: `/etc/taos/taos.cfg`
  - Windows: `C:\TDengine\cfg\taos.cfg`
- Custom:
  - taosAdapter: edit the `taos.cfg` under the directory set by `taosConfigDir` in `taosadapter.toml`.
  - Other applications (tools, connectors, and so on): edit the `taos.cfg` that the application is configured to load.

### Enable Recording

In the `taos.cfg` of the process that loads `libtaos`, add:

```ini
workloadRecord 1
workloadRecordDir /var/log/taos/workload
workloadRecordBufferSize 256
```

- `workloadRecord`: `0` disables recording, `1` enables it; `2`–`255` are reserved and leave recording disabled.
- `workloadRecordDir`: directory for recording files, default `logDir/workload`.
- `workloadRecordBufferSize`: recording buffer size in MB, `16`–`4096`.

:::note

- All three are read only at startup, so restart the application after changing them.
- Recordings are `wlr-*.wlr` segment files plus session manifests; exit the client normally before copying them.
- To stop recording, set `workloadRecord` back to `0` and restart.
- See [taosc configuration parameters](../../03-components/02-taosc.md#debugging-related) for details.
- If the directory is unavailable or a write fails, business calls continue but the recording may be incomplete; check the client logs for `WLR` messages.

:::

## Inspect the Recording

`taosreplay` is a development tool built from source on Linux; it is not included in the product installation package. Find it in `build/bin` under the source build directory, and inspect the recording before replaying it:

```bash
taosreplay inspect --input /var/log/taos/workload
```

`--input` accepts a directory containing `.wlr` files or an individual `.wlr` file. You can provide it more than once. Add `--verbose` to inspect individual events; its output may contain SQL text, so protect terminal output as well.

### Load Limit

A single run loads at most 20,000,000 events by default. Above that limit it prints a WARNING, stops loading, and continues on the prefix that was loaded instead of aborting; the WARNING reports how many events were loaded, how many remain after the skipped-database filter, and how many were dropped by it.

The limit is a memory budget: the event array costs 376 bytes per event (its capacity grows in powers of two) and every segment file is also read into memory whole. Use `--max-events` to raise the limit, up to 50,000,000. The replay report records `truncatedAtCap`, `inputEventCap`, `skippedDbCalls`, and `skippedDbEvents` so automation can tell a truncated or filtered run from a complete one.

## Export the Recording

To compute a call distribution or analyse a recording offline, export it as text:

```bash
taosreplay export --input /var/log/taos/workload --format csv --output /tmp/recording.csv
```

`--format csv` writes one event per line and ends each line with a `session` column identifying the recording session; `--format jsonl` writes one JSON object per line with the same fields. Omitting `--output` writes to standard output so the data can be piped through other tools. The export contains SQL and bind data, so treat it as sensitive.

## Replay on a Test Cluster

Prepare the required databases and accounts on an isolated test cluster. At minimum, `taosreplay replay` needs only `--input`: by default it connects to `localhost:6030`, uses the account `root` with password `taosdata`, and writes `replay-report.json` to the current directory. Replay executes writes and DDL from the recording; always verify the target cluster and account permissions.

### Target Host and Port

- The default target is `localhost:6030`.
- Use `-h/--host` to set the target host and `-P/--port` to set the port (range `1`–`65535`).
- The address in a recording is usually the site's FQDN, which typically differs from the test cluster. Redirect all connections with `-h/--host`, or map them one by one with `--endpoint-map site-FQDN:6030=test-FQDN:6030`. See [Network Configuration](../09-network.md) for FQDN resolution and configuration.
- `--endpoint-map <old-host[:port]=new-host[:port]>` can be repeated; a mapping target without a port uses `6030`. It cannot be combined with `-h/--host` or `-P/--port`. Map every recorded address, because an unmapped recorded address is rejected instead of falling back to the original cluster.

For example:

```bash
taosreplay replay --input /var/log/taos/workload \
  -h test-taos.example.com -P 6030
```

### Credentials

Credential options follow `taos` CLI conventions:

- Use `-u/--user` and `-p/--password` to supply the user name and password of recorded accounts. They can be repeated as matching pairs for multiple recorded users, and the `--user=root --password=xxx`, `-uroot`, and `-pPASSWORD` forms are also accepted.
- With `-u` and no `-p`, a `TAOSREPLAY_USER_PASSWORD=user=password` entry matching that user supplies the password; otherwise the password defaults to `taosdata`. With a single `-p`, the user defaults to `root`; several `-p` values without matching `-u` values, or mismatched counts, are rejected.
- When neither `-u` nor `-p` is given, `TAOSREPLAY_USER_PASSWORD=user=password` is used if set (it supplies one account); otherwise the defaults `root`/`taosdata` apply.
- Using `-p/--password` on the command line exposes the password in the process list and shell history, and the program prints a warning. Use it only in a controlled environment, or prefer the environment variable.

The following example supplies credentials through an environment variable so the password does not appear in the command arguments or shell history:

```bash
export TAOSREPLAY_USER_PASSWORD='root=test-cluster-password'
taosreplay replay --input /var/log/taos/workload \
  -h test-taos.example.com -P 6030
unset TAOSREPLAY_USER_PASSWORD
```

### Input Completeness

- Replay refuses a recording with a gap in its events by default. Use `--allow-incomplete` only if replaying the intact prefix is acceptable.
- A call with a BEGIN event but no END event does not, by itself, count as an event gap. `--unfinished-timeout <seconds>` bounds the wait for unfinished calls; it defaults to `300` seconds, and `0` removes the limit.

### Replay Pacing and Time Shift

Replay reproduces the recorded pacing by default. `--time-scale <factor>` compresses or stretches it: `--time-scale 10` turns a recorded 10-second gap into one second. It changes only the send timing — neither the number nor the order of calls changes.

With `--start-time`, replay uses a shifted clock:

- The recorded wall clock at the timeline origin (the moment the recording began) is mapped onto the given instant, and every write keeps the offset between its data timestamp and the wall clock when it was written. A real-time sample therefore lands near the replay clock, while a backfilled or out-of-order sample stays exactly as far behind the write instant as recorded; writes also keep their recorded pacing relative to one another.
- If the recording has no usable wall clock, replay falls back to anchoring the earliest written timestamp on `--start-time` and says so on the terminal.
- `--start-time` accepts an ISO date-time with an optional zone (`2026-12-16T00:00:00+08:00`; without a zone it is local time, and a bare date is accepted), an epoch integer of 10/13/16/19 digits (s/ms/us/ns), or `now` in any case, which resolves to the instant the replay actually starts. Without it the recorded times are used and exactly one round runs.
- Only writes are rewritten: `INSERT ... VALUES` literals, line-protocol payloads, and the TIMESTAMP columns of STMT/STMT2 bound parameters. Bind values carry no precision, so the unit is inferred from the column's first non-null value as s/ms/us/ns by its 10/13/16/19 digits; a column whose values fit none of those is left as recorded, and tag payloads and table-name lists are never touched.
- Recorded queries keep their own time window and therefore usually match nothing after the shift. Keep the shifted range inside the database `KEEP` window.
- `--align-timestamps <interval>` is used with `--start-time` and rounds the global time shift and the per-round step to multiples of `<interval>`, with `us`, `ms`, `s`, `m`, and `h` suffixes (for example `60s`, `1m`, `1h`). It preserves the recorded timestamps' grid phase: minute-aligned data stays on `:00.000`, and timestamps that were not aligned are not snapped to a different phase. With `--start-time now`, round 1 waits for the aligned start instant, so every row keeps its `data timestamp - write wall clock` offset; `--no-follow-clock` skips that wait.

### Multiple Rounds

- `--repeat <n>` sets the number of rounds. It defaults to `24` when `--start-time` is given and to `1` otherwise; asking for more than one round without `--start-time` is an error.
- Each round advances by the recorded timeline duration plus 1 ms. The timeline duration is the time from the timeline origin to the last event; a recording without a wall clock uses the probed write span. Rounds advance by replay pacing: real-time data does not collide with earlier-round primary keys, but if the data timestamps span more than the timeline duration (for example, extensive historical backfill), later rounds can reuse primary keys written by earlier rounds. Use fewer rounds or a recording without wide backfill when overwrites must be avoided.
- A round that finishes with API errors or skipped calls still advances to the next round (the exit code reports the worst round); only a connection failure, an argument error, or an internal error stops the loop.
- A repeated run writes each round's report to `<report-dir>/round-<r>/` and creates that directory when it is missing.

With `--start-time now` each round starts only once the local clock has reached that round's planned start: before each round starts, the round's start instant is compared with the local clock, and when it would run ahead the loop waits for the clock to catch up and says so. The offset therefore never accumulates across rounds. Timestamps inside a round still follow `--time-scale`, so a compressed round can temporarily run ahead of the wall clock by up to the recorded span. `--no-follow-clock` skips that wait so rounds run back-to-back, which is the right choice when the goal is only to load data as fast as possible. An explicit `--start-time` is never paced, otherwise a future anchor would hang the run.

### Write Filtering

- `--drop-unchanged` keeps an ordinary `INSERT ... VALUES` row only when a field other than the leading timestamp differs from the last row this process kept for the same table: a row with identical fields is dropped, and a statement with no rows left is not sent. The comparison uses the last row prepared for sending, not rows already stored in the target, so the first row of each table is always kept.
- Tables are identified by database and name: a bare table name uses the connection's current database, which is the database given at connect or set later by a successful `USE`, and unquoted names are case-insensitive. A different column list or `USING ... TAGS` clause counts as a change.
- Integers, strings, `NULL`, and booleans compare exactly; a large integer beyond double precision is not rounded into a match.
- `--drop-tolerance <abs>` turns the filter on, defaults to `0`, and must be non-negative. Only numbers written as decimals or in scientific notation use that absolute deadband; a value within it counts as unchanged.
- `STMT`, schemaless, `INSERT ... SELECT`, and any write the filter cannot parse pass through.
- Filtering happens before the `--start-time` shift, and every `--repeat` round in the same process shares this state, so a later round also drops rows whose values have not changed. The final report counts dropped rows, written rows, statements not sent, and statements rewritten. Without these options, replay is unchanged.

### Skipped Databases

- Replay does not replay the `log` database by default. A recording also captures the monitoring clients (taoskeeper, taosAdapter) writing into `log`, and replaying those statements only mixes another instance's monitoring rows into the target without exercising the business workload.
- Such calls are dropped at load time: a table reference that names the database as `db.table` or `` `db`.`table` ``, a `USE db` or `select_db` call, and every fetch, free_result, or STMT call that belongs to a dropped call are skipped together, and the terminal reports how many calls and events were skipped. A column or table alias qualifier that happens to match a database name (for example `log.ts` where `log` is a table or alias in another database) is not a database reference.
- The filter also follows each connection's default database through connect, `select_db`, `USE`, and reset_current_db, and drops SQL statements that do not qualify their tables with another database until the connection switches to another one. A statement whose table references are all qualified with another database (for example `INSERT INTO business.t`) is kept; a statement with any unqualified table reference is dropped while the default database is skipped. A failed `USE` or `select_db` does not change the tracked default database.
- `--skip-db <db>` adds another database to the default `log` list and can be repeated; `--skip-db none` replays everything.
- Detection still works on statement text, so writes that carry no SQL and rely on the connection's default database (for example schemaless writes without a prefix) are still replayed.

### Async Calls and Connection Retry

#### Async Overlap

By default, replay serialises the shape where an asynchronous call has not reached DONE before the same recorded thread issues another call, in recorded begin order: asynchronous APIs are still reissued synchronously, so each call finishes before the next begins and the overlap itself is not reproduced. Recordings such as taosAdapter's asynchronous STMT2 writes therefore replay directly, and the terminal reports how many calls had asynchronous overlap.

Use `--allow-sync-overlap` to keep the strict behaviour and reject any such recording before a target connection is opened or mutated.

#### Missing Default Database Reconnect

If a recorded `connect` names a database the target does not have yet, replay reconnects without the default database and lets the recording's own `CREATE DATABASE` and `use` establish it, so a session recorded from an empty instance bootstraps itself. That retry happens only when the failure is the missing database; replay then reports that the connection has no default database, because statements relying on it fail until the recording issues `use`. Other connection failures (credentials, network) are reported as they are and are not retried.

### Reports and Progress

- `--report-dir <path>` sets the directory for `replay-report.json`; it defaults to the current directory `.`. Replay also prints the report to the terminal.
- The report includes the counts of succeeded, failed, and skipped calls. With `--drop-unchanged`, it also counts dropped rows, written rows, statements not sent, and statements rewritten.
- The report records `truncatedAtCap`, `inputEventCap`, `skippedDbCalls`, and `skippedDbEvents` so automation can tell a truncated or filtered run from a complete one.
- A report write failure prints a warning and does not change replay's exit code.

Replay also reports progress while it runs:

- At startup it prints the input paths, load time, event and call counts, recorded span, target, and credential count.
- Every 100,000 executed calls it prints a line with the running totals, percentage, skipped calls, API errors, and elapsed time.
- It prints a line when each round starts and finishes; the finish line includes the round's duration and exit code.
- It prints a "still running" line when the counters have not moved for 30 seconds.
- While waiting for the local clock it prints the remaining seconds every 30 seconds and sleeps in one-second slices, so Ctrl+C is honoured promptly.

## Complete Example

The following walkthrough covers recording on site and replaying in the lab.

1. **Enable recording on the on-site client.** Find the process that loads `libtaos` for your connection type (see "Recording Workload" above) and edit its `taos.cfg`, adding:

   ```ini
   workloadRecord 1
   workloadRecordDir /var/log/taos/workload
   workloadRecordBufferSize 256
   ```

   Restart the client process, run the workload you want to reproduce, then exit the client normally.

2. **Package the recording.** The recording directory contains `wlr-*.wlr` segment files and session manifests. Package the whole directory and transfer it to the lab:

   ```bash
   tar -czf workload.tgz -C /var/log/taos/workload .
   ```

   Recordings made on Windows can be copied to Linux unchanged.

3. **Inspect the recording on Linux.** Extract it and list the session summary:

   ```bash
   tar -xzf workload.tgz -C /tmp/workload
   taosreplay inspect --input /tmp/workload
   ```

   Use `--verbose` for per-event detail, or `taosreplay export --format jsonl` for offline analysis.

4. **Prepare the test cluster.** Import the on-site data snapshot into an isolated test cluster and create the databases and accounts used in the recording. If the test cluster is local and uses the default `root`/`taosdata` account, no address or credentials are needed; otherwise redirect connections with `-h/--host` and `-P/--port`, or map FQDNs individually.

5. **Replay.** By default the target is `localhost:6030` with user `root` and password `taosdata`; supply credentials through an environment variable so passwords do not appear in shell history:

   ```bash
   export TAOSREPLAY_USER_PASSWORD='root=test-cluster-password'
   taosreplay replay --input /tmp/workload \
     -h test-taos.example.com -P 6030
   unset TAOSREPLAY_USER_PASSWORD
   ```

   Add `--time-scale 10` to compress the pacing to one tenth for faster reproduction; it speeds up sending without dropping calls.

6. **Read the replay report.** Replay prints a report to the terminal with the counts of succeeded, failed, and skipped calls. `replay-report.json` is written to the current directory by default; use `--report-dir /tmp/replay-report` to change the directory. With `--drop-unchanged`, the report also counts dropped rows, written rows, statements not sent, and statements rewritten. See "Reports and Progress" above for details about progress output.

## taosreplay Options

The deprecated options `--target-host`, `--target-port`, `--user-password`, and `--allow-async-overlap` are still accepted as compatibility aliases with a deprecation warning. New scripts should use `-h/--host`, `-P/--port`, `-u/--user`/`-p/--password`, and the default async-overlap behaviour (use `--allow-sync-overlap` for strict mode).

### General Options

| Option | Command | Description |
| --- | --- | --- |
| `--input <path>` | `inspect`, `export`, `replay` | Required and repeatable. Accepts a recording directory or an individual `.wlr` segment. |
| `--max-events <n>` | `inspect`, `export`, `replay` | Maximum number of events loaded by one run; default `20000000`, maximum `50000000`. Reaching the limit prints a WARNING and the replay continues on the loaded prefix. |
| `--verbose` | `inspect` | Prints individual event details, which may include SQL; the default output is a summary. |
| `--format <csv\|jsonl>` | `export` | Export format: `csv` for tabular text, `jsonl` for one JSON object per line. |
| `--output <path>` | `export` | Writes to the given file; without it the export goes to standard output. |
| `--help`, `-?` | `inspect`, `export`, `replay` | Displays command usage. |

### Replay Options

| Option | Description |
| --- | --- |
| `-h <host>`, `--host <host>` | Redirects all recorded connections to this host; defaults to `localhost`. Cannot be combined with `--endpoint-map`. Explicitly specify an isolated test cluster. |
| `-P <port>`, `--port <port>` | Target port, from `1` to `65535`; defaults to `6030`. Like `-h/--host`, cannot be combined with `--endpoint-map`. |
| `--endpoint-map <old-host[:port]=new-host[:port]>` | Maps one recorded endpoint to a target endpoint; repeat as needed. A target without a port uses `6030`. Cannot be combined with `-h/--host` or `-P/--port`; an unmatched recorded address is rejected. |
| `-u <user>`, `--user <user>` | User name of a recorded account; repeat to match multiple recorded accounts. Defaults to `root`. When `-u` is given without `-p`, a matching `TAOSREPLAY_USER_PASSWORD` entry supplies the password before the `taosdata` fallback. Paired with `-p/--password` in order; supports `-uroot` and `--user=root`. |
| `-p <password>`, `--password <password>` | Password of a recorded account on the target cluster; repeat as needed. A single `-p` implies user `root`; multiple `-p` values must match the number of `-u` values. Supports `-pPASSWORD` and `--password=...`. When neither `-u` nor `-p` is given, `TAOSREPLAY_USER_PASSWORD=user=password` can supply one credential. Command-line passwords may appear in process lists and shell history, and the program prints a warning. |
| `--allow-incomplete` | Replays the verifiable prefix of a recording with an event gap; such input is refused by default. |
| `--unfinished-timeout <seconds>` | Wait limit for unfinished calls. Defaults to `300` seconds; `0` disables the limit. |
| `--allow-sync-overlap` | Rejects recordings where an asynchronous call has not reached DONE before the same thread issues another call. By default such recordings are allowed and replayed serially in recorded begin order, without reproducing the overlap itself. |
| `--report-dir <path>` | Writes `replay-report.json` to an existing directory; defaults to the current directory `.`. The report is also printed to the terminal. |
| `--time-scale <factor>` | Divides the recorded pacing by `factor`: default `1`, `10` compresses the gaps to one tenth. Only the timing changes; no call is dropped. |
| `--start-time <value>` | Origin of the replay timeline: maps the recorded wall clock at the timeline origin onto this value, preserving each write's `data timestamp - write wall clock` offset; without a usable wall clock, anchors the earliest write instead. Accepts an ISO date-time (optional zone, local time when absent), an epoch integer of 10/13/16/19 digits, or `now`. Without it the recorded times are used and only one round runs. |
| `--align-timestamps <interval>` | Used with `--start-time`; rounds the global time shift and the per-round step to multiples of `<interval>`, preserving the recorded timestamps' grid phase (for example minute-aligned data stays on `:00.000`). Supports `us`, `ms`, `s`, `m`, and `h` suffixes; a bare number is seconds. With `--start-time now` the first round waits for the aligned start instant before running. |
| `--repeat <n>` | Number of rounds; defaults to `24` with `--start-time` and to `1` without it. Each round advances by the recorded timeline duration plus 1 ms (or the write span plus 1 ms when no wall clock is available). With `--align-timestamps` the round step is rounded up to a multiple of the interval. |
| `--no-follow-clock` | Disables the wait for the local clock during `--start-time now` replays, so rounds run back-to-back. |
| `--drop-unchanged` | Drops ordinary `INSERT ... VALUES` rows that match the last kept row of the same table. A statement with no rows left is not sent. Off by default. |
| `--drop-tolerance <abs>` | Absolute float deadband. Defaults to `0` and implies `--drop-unchanged`. Must be non-negative. Applies only to decimals and scientific notation; integers, strings, `NULL`, and booleans still compare exactly. |
| `--skip-db <db>` | Does not replay calls that target this database. Repeatable. The default list already contains `log`; `--skip-db none` replays everything. |

Exit code `0` means success; `2` means invalid input or arguments; `3` means a credentials or connection error; `4` means replay finished with errors, skipped calls, or incomplete input; and `5` means an internal error. Exit code `1` is reserved.

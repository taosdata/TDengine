---
sidebar_label: Data Ingestion (Xnode)
title: Data Ingestion (Xnode)
description: "Xnode distributed node and task management instructions"
toc_max_heading_level: 4
---

Xnode is a distributed execution node in the TDengine data ingestion service. It runs data synchronization tasks and writes data from external data sources into TDengine in real time or in batches. This document describes the SQL commands used to manage data ingestion, including Xnode nodes, data ingestion tasks, Job shards, and Agents.

Task auto-resume is controlled by the `xnoded` daemon and can be configured via `--auto-resume` or the `XNODED_AUTO_RESUME` environment variable; it is enabled by default.

## Command Scope

The Xnode commands operate on three kinds of objects: **Xnode nodes**, **tasks**, and **jobs**. Two dimensions must be kept apart:

- **Placement**: which Xnode runs a task or job. Changed by `REBALANCE` and `DRAIN`.
- **Running state**: use `START` to request execution and `STOP` to request a stop.

`REBALANCE` and `DRAIN` change placement only and never change the running state: they do not start a stopped task. Use `START XNODE TASK` to run a task.

### Xnode Status Transitions

`SHOW XNODES` reports `online`, `offline`, `drain`, or `unknown` in the `status` column. `offline` means `xnoded` has determined that the connection is down. `unknown` means the connection state cannot be confirmed. Neither proves that a task has stopped. The host runs taosd and taosX as separate processes, so `SHOW DNODES` cannot replace `SHOW XNODES`.

```mermaid
stateDiagram-v2
    classDef stateOn    fill:#1a6ea8,color:#fff,stroke:#0d4f7d
    classDef stateDrain fill:#f39c12,color:#000,stroke:#d68910
    classDef stateOff   fill:#7f8c8d,color:#fff,stroke:#566573

    [*] --> unknown: no connection information yet
    unknown --> online: connection confirmed
    unknown --> offline: disconnection confirmed
    offline --> online: reconnected
    online --> offline: disconnection confirmed
    online --> unknown: no current confirmation
    offline --> unknown: no current confirmation
    online --> drain: DRAIN XNODE
    drain --> online: connected after UNDRAIN XNODE
    drain --> offline: disconnected after undrain
    drain --> unknown: unconfirmed after undrain
    online --> [*]: DROP XNODE
    drain --> [*]: DROP XNODE

    class online stateOn
    class drain stateDrain
    class offline,unknown stateOff
```

- Once a node is `drain`, the status is kept: it still reads `drain` after taosX disconnects, after a taosd restart, or after `RESTART XNODE`. Only `UNDRAIN XNODE` clears it.
- Only `online` nodes can accept new tasks. Clearing `drain` does not guarantee that a node is online.
- Before running `UNDRAIN XNODE`, confirm that no tasks or jobs remain assigned to the node.

### Task and Job Status Transitions

The `status` column of `SHOW XNODE TASKS` and `SHOW XNODE JOBS` takes these values: `-` (unknown), `created`, `queued`, `running`, `tick`, `stopping`, `stopped`, `completed`, `failed`, `deleting`, `delete_failed`.

```mermaid
stateDiagram-v2
    classDef stActive   fill:#1a6ea8,color:#fff,stroke:#0d4f7d
    classDef stStopping fill:#f39c12,color:#000,stroke:#d68910
    classDef stSettled  fill:#16a085,color:#fff,stroke:#0e6655
    classDef stFailed   fill:#c0392b,color:#fff,stroke:#8e2620
    classDef stRemoving fill:#7f8c8d,color:#fff,stroke:#566573

    [*] --> queued: CREATE / START XNODE TASK
    queued --> running: taosX starts executing
    running --> tick: waiting for the next scheduled run
    tick --> running: next run starts
    running --> stopping: STOP or non-retryable error
    tick --> stopping: STOP XNODE TASK
    stopping --> stopped: user stop confirmed
    stopping --> failed: non-retryable error, all execution stopped
    stopped --> queued: START XNODE TASK
    running --> failed: execution failed
    failed --> queued: eligible for recovery or explicit START
    running --> completed: one-shot task finished
    completed --> queued: explicit START
    completed --> deleting: DROP XNODE TASK
    running --> deleting: DROP XNODE TASK
    deleting --> [*]: cleanup finished

    class queued,running,tick stActive
    class stopping stStopping
    class stopped,completed stSettled
    class failed stFailed
    class deleting stRemoving

    note right of deleting
        DROP XNODE TASK applies to any status;
        a permanent cleanup error stays in delete_failed,
        re-run the command after fixing the cause
    end note
```

`tick` means a periodic task is active and waiting for its next scheduled run. It does not configure the interval. There is no need to restart the task.

| Status | Meaning | Usual next |
| --- | --- | --- |
| `queued` | Accepted, waiting for taosX | `running` |
| `running` / `tick` | Executing / waiting for the next scheduled run | `stopping`, `failed`, `completed` |
| `stopping` | Waiting for confirmation that execution has stopped | `stopped`, `failed` |
| `stopped` | Stopped | `queued` (`START XNODE TASK`) |
| `failed` | Execution failed. Check `desired_state` and `reason`. | `queued` if eligible for recovery; otherwise fix the cause and start explicitly |
| `completed` | One-shot task finished. `STOP` preserves this status. | Explicit restart or deletion |
| `deleting` | Stopping execution or cleaning up resources | Row disappears or `delete_failed` |
| `delete_failed` | Cleanup hit a permanent error; fix `reason` and `DROP` again | `deleting` |

- **Desired state and execution status**: `desired_state` indicates whether the task should run. `status` shows the actual execution state. A one-shot task can finish with `desired_state=running`. `REBALANCE` and `DRAIN` change placement only.
- **Failure and recovery**: Retryable failures follow the automatic recovery settings. If the task or any job reports a non-retryable error, such as a stop-on-error policy or a missing shared library for Kafka GSSAPI `kinit`, the entire task switches to `desired_state=stopped`. Its status is `stopping` until all execution stops, then `failed`. `reason` retains the first non-retryable cause. Fix it and run `START XNODE TASK`. The system does not automatically retry on another node.
- **Job status**: A task with jobs shows `tick` only when all its jobs are waiting for the next scheduled run. If any job is executing, the other jobs waiting do not put the task in `tick`. A task running directly on an Xnode can have no jobs. Use `SHOW XNODE JOBS` to inspect individual jobs.
- **Unconfirmed status**: When controller confirmation expires, tasks and jobs previously shown as `running` or `tick` show `-` with an explanation in `reason`. Confirmed terminal states remain unchanged.
- `DRAIN XNODE` moves both tasks that run directly on the node and individual jobs. Running tasks and jobs stop on the source before starting on a target. Stopped or completed tasks and jobs do not restart.

## Xnode Management

Xnodes are the basic execution units of the data synchronization service, responsible for specific data transmission tasks.

### Create Xnode

**Syntax**

```sql
CREATE XNODE 'url';

CREATE XNODE 'url'
  USER name
  PASS 'password';

CREATE XNODE 'url'
  TOKEN 'token';
```

**Parameter Description**

- **url**: The address of the Xnode, in the format `host:port` with port to taosx GRPC service (6055 by default)
- **name** and **password**: For initial creation, it is recommended to specify a token or username and password for daemon xnoded to connect to taosd. If neither a token nor username and password is specified, a default token will be created.
- **token**: For authenticating when connecting to taosd

:::note
`USER ... PASS ...` or `TOKEN ...` in `CREATE XNODE` only take effect when the cluster has no XNode daemon credential yet (first creation). When a credential already exists, supplying the **same** credential for a **new URL** passes the credential consistency check; the same URL still returns an already-exists error. A **different** credential, including switching between username/password and token, returns `0x8000802C` and does not create a node. Omitting the credential reuses the stored one. The credential is shared cluster-wide by the `xnoded` daemon. Dropping and recreating an XNode does not clear or update the credential; use [ALTER XNODE SET](#modify-authorization) to change it. For the full procedure after a database password change, see [Password Change Impact and Remediation](../07-user-and-privilege/03-password-change-impact.md).
:::

While the control connection is active, a taosX instance accepts xnoded connections from only one TDengine cluster. If another cluster tries to register it, `CREATE XNODE` returns the ownership conflict error `0x80008028` without interrupting the existing control connection. To migrate the taosX instance, first execute `DROP XNODE` in the original cluster and then execute `CREATE XNODE` in the new cluster. The current xnoded identity uses a compile-time static JWT secret and a client-declared `cluster_id`. This mechanism prevents accidental registration; it does not protect against forged identities or malicious takeover.

**Example**

```sql
CREATE XNODE "h1:6055";

CREATE XNODE 'x1:6055'
  USER root
  PASS 'taosdata';

CREATE XNODE 'x2:6055'
  TOKEN 'C8V3o0ZVvYQ6sMEnjfixjtw0OvN9nIPFAL1HWvSKmHbQsds8vBpVbrEZn2hrzar';
```

### Modify Authorization

Modifying authentication will restart the daemon xnoded. This command alters the credentials used by the single `xnoded` daemon to connect to `taosd`.

```sql
ALTER XNODE SET USER name PASS 'password';

ALTER XNODE SET TOKEN 'token';
```

**Parameter Description**

- **token**: For authenticating when connecting to taosd

**Example**

```sql
ALTER XNODE SET TOKEN 'C8V3o0ZVvYQ6sMEnjfixjtw0OvN9nIPFAL1HWvSKmHbQsds8vBpVbrEZn2hrzar';

ALTER XNODE SET USER root PASS 'taosdata';
```

### Restart Daemon

Restart the `xnoded` daemon on the dnode hosting the current mnode leader. This command does not restart the remote `taosx` data-plane process.

This operation requires the `NODE ALTER` privilege and briefly interrupts the `xnoded` daemon. Avoid issuing it repeatedly in a short period.

**Syntax**

```sql
RESTART XNODE
```

**Example**

```sql
RESTART XNODE;
```

### View Xnodes

**Syntax**

```sql
SHOW XNODES [WHERE condition]
```

**Example**

```sql
SHOW XNODES;
```

Example output:

```text
id | url     | status | create_time                 | update_time             |
===============================================================================
1  | h1:6055 | online | 2025-12-14 01:01:34.655     | 2025-12-14 01:01:34.655 |
```

### Drain Xnode

Move tasks that run directly on the node and individual jobs to other nodes.

**Syntax**

```sql
DRAIN XNODE id
```

**Parameter Description**

- **id**: The ID of the Xnode

**Example**

```sql
DRAIN XNODE 4;
```

:::note

- A successful return means only that the drain request was accepted. It does not mean that tasks have stopped or migration has finished. Migration runs in the background. The node stays in `drain` and accepts no new tasks.
- If you cannot confirm that a one-shot task can migrate safely, stop it and verify that execution has ended, or wait for it to finish, before running `DRAIN XNODE`.
- Tasks that run directly on the node may have no jobs. For node 4, poll `SHOW XNODES WHERE id = 4`, `SHOW XNODE TASKS WHERE xnode_id = 4`, and `SHOW XNODE JOBS WHERE xnode_id = 4`. The drain is complete only when the node status is `drain` and both the task and job queries return 0 rows.
- Do not repeat `DRAIN XNODE` or run `UNDRAIN XNODE` while migration is in progress. If the node is busy (`0x8000802E`), check the drain progress again later.

:::

### Undrain Xnode

Clear the drain state so the node can be scheduled again. First confirm that the drain is complete. If any tasks or jobs remain assigned to the node, move or drop them first. If the Xnode is not draining, the command has no effect.

If `UNDRAIN XNODE` returns `0x80008030`, check the remaining assignments in `SHOW XNODE TASKS` and `SHOW XNODE JOBS`. The node stays in the `drain` state both when it is busy and when jobs remain.

Automation scripts should check [Xnode error codes](../../10-developer-guide/09-error-codes.md#xnode) rather than match message text. The generic error `0x8000800C` does not establish that the node is busy or belongs to another cluster. Check the taosd and xnoded logs first.

**Syntax**

```sql
UNDRAIN XNODE id
```

**Parameter Description**

- **id**: The ID of the Xnode

**Example**

```sql
UNDRAIN XNODE 4;
```

### Delete Xnode

**Syntax**

```sql
DROP XNODE {id | 'url'} [FORCE]
DROP XNODE FORCE {id | 'url'}
```

**Parameter Description**

- **id**: The ID of the Xnode
- **url**: The address of the Xnode
- **FORCE**: Use only after permanently isolating the old node. The system still attempts to notify it but does not wait for reconnection. Tasks that should run are rescheduled. Removing a node does not confirm that taosX-Agent has stopped collecting data.

**Example**

```sql
DROP XNODE 1;

DROP XNODE 'localhost:6055';
```

To register the taosX instance with a different TDengine cluster, you must first execute `DROP XNODE` in the original cluster to release ownership.

`DROP XNODE` removes only the node registration; it does not delete the daemon credential record. Recreating a node does not update the credential. Use [ALTER XNODE SET](#modify-authorization) to change it.

## Task Management

Tasks define the source, destination, and data parsing rules for data synchronization.

Task and Agent names must be 1–64 bytes long, measured after decoding, not 64 Chinese characters. Empty or overlong names return an error instead of being truncated. This limit applies when creating, renaming, or managing resources by name. The behavior is documented in the [v3.4.4.2 behavior changes](../../17-release-history/01-notes/3.4.4.2.md#62-behavior-changes); check version-specific behavior separately for older distributions.

### Create Task

There are two types of tasks:

- **Normal tasks**: write data from external data sources such as MQTT and Kafka into TDengine.
- **Active-active tasks**: available from v3.4.3.12, replicate data from a source database to a target database and can be used to build an active-active configuration.

Use `CREATE XNODE TASK` to create either type. Specify `WITH TYPE 'replica'` for an active-active task; omit it for a normal task.

#### Normal Tasks

**Syntax**

```sql
CREATE XNODE TASK 'name'
  FROM { 'from_dns' | DATABASE 'dbname' | TOPIC 'topic' }
  TO { 'to_dns' | DATABASE 'dbname' }
  [ WITH task_options ]

task_options:
  [ TYPE 'replica' ]
  [ PARSER 'parser' ]
  [ VIA viaId ]
  [ XNODE_ID xnodeId ]
  [ LABELS 'labels' ]
```

**Note**

Separate `task_options` with spaces. You can combine options in any order.

The system maintains `status` and `reason` for tasks and jobs. For compatibility with older clients, `CREATE` accepts and ignores `STATUS 'created'` (case-insensitive). Specifying any other status or a `REASON` returns an error.

In distributions that support this capability, using `TO DATABASE 'dbname'` with `CREATE XNODE TASK` or `ALTER XNODE TASK` creates or reuses a default token for the task owner to connect to that target database. Altering a task still uses the original task owner's identity, not the operator's identity. This token does not replace the required target database permissions and is separate from the cluster-wide `xnoded` daemon credential managed through `CREATE XNODE` and `ALTER XNODE SET`. Token names beginning with `__xnode_` are reserved by the system and cannot be used for user-created tokens. See the [v3.4.4.2 release notes](../../17-release-history/01-notes/3.4.4.2.md) and their [Behavior changes](../../17-release-history/01-notes/3.4.4.2.md#62-behavior-changes) for the related capabilities and behavior. Do not infer support in older distributions.

**Parameter Description**

| Parameter    | Description                                        |
| :----------- | :------------------------------------------------- |
| **name**     | Task name, 1–64 bytes                               |
| **from_dns** | Source connection string (e.g., `mqtt://...`)      |
| **dbname**   | Database name                                      |
| **topic**    | Topic name                                         |
| **to_dns**   | Destination connection string (e.g., `taos://...`) |
| **parser**   | Data parsing configuration (JSON format)           |
| **xnodeId**  | The xnode node ID where the task resides           |
| **viaId**    | The agent ID where the task resides                |
| **labels**   | Task labels, stored as a JSON string               |
| `TYPE` | Available from v3.4.3.12. Accepts only `replica`, case-insensitively; omission creates a normal task. Immutable after creation. |

**Example**

```sql
CREATE XNODE TASK "t4"
  FROM 'kafka://localhost:9092?topics=abc&group=abcgroup'
  TO 'taos+ws://localhost:6041/test'
  WITH PARSER '{"model":{"name":"cc_abc","using":"cc","tags":["g"],"columns":["ts","b"]},"mutate":[{"map":{"ts":{"cast":"ts","as":"TIMESTAMP(ms)"},"b":{"cast":"a","as":"VARCHAR"},"g":{"value":"1","as":"INT"}}}]}';
```

#### Active-Active Tasks

From v3.4.3.12, `WITH TYPE 'replica'` creates active-active tasks scheduled by xnoded. Each task copies data from a source database to a target database. Create a reverse task in the other cluster to build an active-active configuration.

**Prerequisites**

- The management cluster, xnoded, and taosX have been upgraded to a version supporting this syntax.
- Both endpoints run v3.4.0.0 or later.
- Both databases exist with matching precision, and the source database has `wal_retention_period > 0`.
- Both endpoints meet the active-active license requirements.

**DSN Parameters**

Specify the DSNs in `FROM` and `TO` when creating a task, and use `ALTER XNODE TASK` to update them. Active-active tasks accept only the connection information and parameters listed below. Unrecognized parameters are rejected.

**Connection Information**

The following connection information applies to both `FROM` and `TO`. The driver, protocol, address list, ports, and database name are immutable after creation; changes to the other items take effect on the next task start.

| Parameter | Description |
| --- | --- |
| Driver, protocol, address list, ports, and database | Must meet the source and target requirements on creation; immutable after creation |
| Username and password | Optional on creation; can be modified, and changes take effect on the next start |
| `token`, `bearer_token`, `td.connect.token` | Optional on creation; can be modified, and changes take effect on the next start |
| `tls_mode`, `tls_version`, `tls_ca`, `conn_mode` | Optional on creation; can be modified, and changes take effect on the next start |

**Subscription Start Parameters**

The following parameters apply only to `FROM` and can be set only when creating a task. When modifying the DSN, keep any supplied parameters and their original values. Do not add previously omitted parameters, even if their values match the defaults.

| Parameter | Description |
| --- | --- |
| `auto.offset.reset` | Initial position of the consumer group subscription, defaulting to `earliest`. Accepts `earliest` or `latest`, effective only when no committed position exists; otherwise consumption resumes from the committed position |
| `experimental.snapshot.enable` | Defaults to `true`. `true` reads persisted TSDB data before WAL; `false` reads only WAL |
| `msg.consume.start.ts` | Subscription sync start time, defaulting to `0`. Copies only data records whose primary timestamp `ts` is no earlier than this value. Accepts a nonnegative integer Unix timestamp in milliseconds; `0` disables the filter |

**Runtime Parameters**

The following parameters apply only to `FROM`. You can set them when creating a task or change them when modifying the DSN. Changes take effect the next time the task starts. Parameter values and combination restrictions are checked during both creation and modification. For detailed definitions, see [Managing Consumers](../../10-developer-guide/07-subscription-api.md#creation-parameters).

| Parameter | Description |
| --- | --- |
| `write_concurrency` | Write concurrency per consumer. Applies only in interlaced write mode or when concurrent polling (`enable.concurrent.polling`) is enabled and no transformation actions are configured. In all other cases, each consumer writes serially. If this parameter and its alias are unset, taosX uses `TMQ_WRITE_CONCURRENCY` or `1` if the variable is unset. The legacy value `0` is treated as `1` |
| `num.of.writers` | Alias for `write_concurrency` |
| `commit.chunk.size` | taosX position commit tuning |
| `commit.interval.ms` | taosX position commit tuning; adjusts the commit interval |
| `max.polling.timeout` | Consumption polling tuning |
| `enable.concurrent.polling` | Consumption polling tuning |
| `refresh.progress.interval` | Progress refresh tuning |
| `enable.auto.commit` | Whether to enable automatic offset commit. Accepts only `false`; taosX commits positions after successful target writes |
| `auto.commit.interval.ms` | Time interval for automatic offset commits. Forwarded, but has no effect because auto-commit is disabled |
| `enable.replay` | Whether to enable the data replay function. Accepts only `false`; timed WAL replay does not support database replication and resume |
| `msg.consume.rawdata` | Pulls raw WAL binary payloads when consuming data. Defaults to `0` for decoded data; nonzero values require `msg.consume.start.ts` to be omitted or set to `0` |
| `msg.with.table.name` | Whether to allow parsing the table name from the message. Forwarded |
| `msg.enable.batchmeta` | Whether the server may combine multiple metadata records into a batch metadata response. Forwarded |
| `session.timeout.ms` | Timeout after consumer heartbeat is lost. Forwarded |
| `max.poll.interval.ms` | The longest time interval for consumer poll data fetching. Forwarded |
| `fetch.max.wait.ms` | The maximum time it takes for the server to return data once. Forwarded |
| `min.poll.rows` | The minimum number of data returned by the server once. Forwarded |

**System-Reserved Parameters**

The system sets or generates these parameters. They cannot be supplied manually in either `FROM` or `TO`, on creation or modification.

| Parameter | Description |
| --- | --- |
| `replica`, `msg.consume.excluded` | Set by the system |
| `timeout`, `prefer`, `enable.wal.marker` | Set by the system |
| `group.id`, `use.topic.name`, `client.id` | Generated by the system |

Parameter names are URL-decoded before validation, so `%72eplica` is reserved too. Normal tasks also reject `replica` and `msg.consume.excluded` in the source DSN on creation and modification.

**Usage Notes**

`FROM` must be a `tmq` DSN and `TO` a `taos` DSN, with database names in their paths. `FROM DATABASE`, `FROM TOPIC`, `TO DATABASE`, `PARSER` (including transformations), and `VIA` are unsupported. A newly created task is stopped.

Within one management cluster, each mapping from a source address and database to a target address and database can have only one active-active task. Stopped tasks and tasks in `deleting` or `delete_failed` state still reserve their mapping. A duplicate `CREATE XNODE TASK` fails without creating another record. Reverse mappings, different target databases, and different target clusters can have separate tasks. The uniqueness check treats Native and WebSocket drivers as equivalent for the same address. Administrators must also avoid creating duplicate tasks through address aliases or in separate management clusters.

Each task owns a separate topic and consumer group, both named `__replica__<management_cluster_id>_<task_id>`. `group.id`, `use.topic.name`, and `client.id` are generated automatically and cannot be supplied. Different mappings must not share a consumer group: sharing distributes source vgroups across tasks and leaves each target with only part of the data.

See [Error Codes](../../10-developer-guide/09-error-codes.md#xnode) for related error codes, causes, and recommended actions. See [Active-Active Configuration](../../12-operations-and-tooling/02-operations/12-ha/03-dual.md) for progress queries, WAL limits, monitoring, and migration from v3.3.

**Example**

```sql
CREATE XNODE TASK 'aa_power_a_b'
  FROM 'tmq+ws://root:taosdata@td1:6041/power'
  TO 'taos+ws://root:taosdata@td2:6041/power'
  WITH TYPE 'replica';

START XNODE TASK 'aa_power_a_b';
```

### View Tasks

**Syntax**

```sql
SHOW XNODE TASKS [WHERE condition]
```

From v3.4.3.12, the final `type` column contains `normal` for normal tasks or `replica` for active-active tasks; `information_schema.ins_xnode_tasks` provides the same column. Use `SHOW XNODE TASKS WHERE type = 'replica';` to query active-active tasks. The `desired_state` column indicates the state requested by the user, while the `status` and `reason` columns indicate the actual execution state of the task and the most recent failure reason.

The `parser` column uses BLOB to return the complete task configuration. In a `WHERE` condition, `parser` supports relational comparisons, `IS NULL`, `IS NOT NULL`, `LIKE`, `NOT LIKE`, `MATCH`/`REGEXP`, `NMATCH`, `IN`, `NOT IN`, `BETWEEN`, and `NOT BETWEEN`, including logical combinations. String functions, JSON operators, arithmetic, and bitwise operators are not supported for this column. Operators for other columns depend on their respective data types.

```sql
SHOW XNODE TASKS WHERE parser != '{}' AND parser IS NOT NULL;
```

**Example**

```sql
SHOW XNODE TASKS \G;
```

Example output:

```text
*************************** 1.row ***************************
         id: 3
       name: t4
       from: kafka://localhost:9092?topics=abc&group=abcgroup
         to: taos+ws://localhost:6041/test
     parser: {"model":{"name":"cc_abc","using":"cc","tags":["g"],"columns":["ts","b"]},"mutate":[{"map":{"ts":{"cast":"ts","as":"TIMESTAMP(ms)"},"b":{"cast":"a","as":"VARCHAR"},"g":{"value":"1","as":"INT"}}}]}
        via: NULL
   xnode_id: NULL
     status: NULL
     reason: NULL
 created_by: root
     labels: NULL
create_time: 2026-01-13 07:56:18.076
update_time: 2026-01-13 07:56:18.076
```

### Start Task

**Syntax**

```sql
START XNODE TASK id | 'name'
```

Before running this command, ensure the corresponding Xnode is online and reachable.

Success means the start request was accepted. Running `START XNODE TASK` again on an active task stops the previous execution before starting a new one. If the response times out, check `SHOW XNODE TASKS` and `SHOW XNODE JOBS` before retrying.

If xnoded finds an invalid DSN for an active-active task during startup or reconnection, it saves `status=failed` and `desired_state=stopped` and records the failure in `reason`. The task and its jobs do not resume automatically. Run `SHOW XNODE TASKS` to check the status and reason. After correcting the DSN, explicitly run `START XNODE TASK` to resume the task.

**Example**

```sql
START XNODE TASK 1;
```

### Stop Task

**Syntax**

```sql
STOP XNODE TASK id | 'name'
```

Success means the stop request was accepted. Poll `status` in `SHOW XNODE TASKS` instead of relying on `desired_state` alone. `stopping` means the execution node or a participating taosX-Agent has not yet confirmed the stop. `-` means the status is unknown. For a task that has started, stop polling on one of these results:

- `stopped`: the task stopped as requested.
- `completed`: the one-shot task finished. `STOP` preserves this status. Do not wait for `stopped`, even if `desired_state` is still `running`.
- `failed`: execution ended in failure. Record `reason` and report the failure, not a successful run.

**Active-Active Task Note**: Stopping an active-active task commits the offsets of data that has been written to the target successfully; starting the task again resumes replication from those offsets.

**Example**

```sql
STOP XNODE TASK 1;
```

### Modify Task

**Syntax**

```sql
ALTER XNODE TASK { id | 'name' }
  [ FROM { 'from_dns' | DATABASE 'dbname' | TOPIC 'topic' } ]
  [ TO { 'to_dns' | DATABASE 'dbname' } ]
  [ WITH alter_options ]

alter_options:
  [ PARSER 'parser' ]
  [ NAME 'name' ]
  [ VIA viaId ]
  [ XNODE_ID xnodeId ]
  [ LABELS 'labels' ]
```

**Note**

The `alter_options` have the same meanings as on creation. You cannot set `STATUS` or `REASON` on a task or job with `ALTER`. If a task has a sharding plan or any jobs, you cannot assign a nonzero `XNODE_ID` to the parent task, even after completion.

**Active-Active Task Notes**

Task type is immutable after creation. When modifying an active-active task's DSNs, follow these rules:

- The driver, protocol, address list, ports, and database are immutable. Hostnames are compared case-insensitively, and ports are compared as supplied without inserting defaults. Switching between Native and WebSocket also changes the connection target.
- Keep all supplied subscription start parameters and their original values. Do not add previously omitted parameters, even if their values match the defaults.
- Credentials and allowed runtime parameters can be changed. Changes take effect on the next task start. For a running task, run `STOP XNODE TASK` followed by `START XNODE TASK` to apply the changes.

**Example**

```sql
ALTER XNODE TASK 3 FROM 'pulsar://localhost:6650' TO 'testdb' WITH XNODE_ID 33 VIA 333;
```

### Delete Task

**Syntax**

```sql
DROP XNODE TASK id | 'name'
```

**Deletion Behavior**

Both normal and active-active tasks are deleted asynchronously. You can drop a running task directly. A successful `DROP XNODE TASK` means only that the request was accepted. The task enters `deleting` with `desired_state=stopped`. You cannot start a task in `deleting` or `delete_failed`.

Poll `SHOW XNODE TASKS` by the original task ID. Deletion is complete when the query succeeds and returns no matching row. If a command times out or a query fails, query again before drawing conclusions about the outcome.

**Normal Task Notes**

The system stops execution and associated collection, removes the jobs, and then removes the task record. If the execution node or taosX-Agent is temporarily unreachable, the task may remain in `deleting`. Cleanup resumes after reconnection.

**Active-Active Task Notes**

Active-active tasks also require cleanup of the automatically created source topic, consumer group, and positions. The task record remains visible until cleanup finishes.

If no other consumer group uses the topic, cleanup uses `DROP TOPIC IF EXISTS FORCE`; otherwise it uses `DROP CONSUMER GROUP IF EXISTS FORCE` to remove only this task's group. Cleanup also succeeds if the resources no longer exist.

xnoded retries temporary connection failures with backoff and resumes cleanup from mnode after a restart. Permanent errors, such as permission or credential failures, put the task in `delete_failed` state. This state and the `reason` are persisted, and restarting does not resume cleanup. Fix the problem and run `DROP XNODE TASK` again.

The same active-active mapping cannot be recreated until cleanup completes. Recreating a task after cleanup generates new identifiers and positions without inheriting old progress.

**Example**

```sql
DROP XNODE TASK 3;
```

## Job Management

Job is the execution shard of a Task, supporting both manual and automatic load balancing.

### View Jobs

**Syntax**

```sql
SHOW XNODE JOBS [WHERE condition]
```

The `config` column uses BLOB to return the complete job configuration. In a `WHERE` condition, `config` supports relational comparisons, `IS NULL`, `IS NOT NULL`, `LIKE`, `NOT LIKE`, `MATCH`/`REGEXP`, `NMATCH`, `IN`, `NOT IN`, `BETWEEN`, and `NOT BETWEEN`, including logical combinations. String functions, JSON operators, arithmetic, and bitwise operators are not supported for this column. Operators for other columns depend on their respective data types.

```sql
SHOW XNODE JOBS WHERE config != '{}' AND config IS NOT NULL;
```

**Example**

```sql
SHOW XNODE JOBS \G;
```

Example output:

```text
*************************** 1.row ***************************
       id: 1
  task_id: 3
   config: config_json
      via: -1
 xnode_id: 11
   status: running
   reason: NULL
create_time: 2025-12-14 02:52:31.281
update_time: 2025-12-14 02:52:31.281
```

`status` is the job's execution status and `reason` records the last failure, including a failed migration (see "Command Scope"). `update_time` is also refreshed when the task status changes, for example when taosX reconnects and restarts the job, so it does not mean the configuration changed.

### Manual Rebalance

**Syntax**

```sql
REBALANCE XNODE JOB jid WITH XNODE_ID xnodeId;
```

**Note**

Manual rebalance currently only supports the xnode_id parameter, which must include xnode id information.

- The command changes where the job runs, not whether it runs. A running job is stopped on the source xnode and started on the target; a stopped job is only reassigned and is **not** started, so use `START XNODE TASK` or `START XNODE JOB` to run it.
- The migration runs in the background, so a successful return only means the request was accepted. Watch `SHOW XNODE JOBS` for the job's xnode and status; a failure reason is written to its `reason` column. See "Confirming Command Results" in the appendix for the full procedure.
- The target xnode must be `online` (not `drain`) with an available agent route. When it is not available the migration is skipped, the source job keeps running, and the failure is recorded in the xnoded log.
- A job that is `queued` or `stopping` is in transition and is not migrated; retry later.
- When the job cannot be started on the target, it stays on the source xnode with status `failed` and a persisted `reason`. Fix the cause, then re-run the command or `START` the job.

**Example**

```sql
REBALANCE XNODE JOB 1 WITH xnode_id 1;
```

### Automatic Rebalance

**Syntax**

```sql
REBALANCE XNODE JOBS [ WHERE job_conditions ]
```

**Note**

WHERE job_conditions is optional, used to filter job data that meets the conditions. Functions are not supported, all fields that appear in the SHOW XNODE JOBS command are supported. Without a WHERE condition statement, it means all jobs will undergo automatic load balancing.

Automatic rebalance does not guarantee to spread jobs evenly across nodes. Use `REBALANCE XNODE JOB ... WITH XNODE_ID` when a placement must be pinned.

As with manual rebalance, the command changes placement only: running jobs are stopped and started on the new xnode, while stopped jobs are only reassigned. Failed migrations keep the job on its source xnode with status `failed` and a persisted `reason`.

It also runs in the background. When the filter matches no job it returns error `0x8000802F` instead of succeeding silently.

**Example**

```sql
REBALANCE XNODE JOBS WHERE id > 1;

REBALANCE XNODE JOBS WHERE task_id = 1 AND (xnode_id = 3 OR xnode_id = 4);

REBALANCE XNODE JOBS;
```

## Agent Management

The Agent node serves as the data collection and forwarding unit in the data synchronization service, responsible for collecting data and forwarding it to Xnode nodes.

### Create Agent

**Syntax**

```sql
CREATE XNODE AGENT 'name' [WITH agent_options]

agent_options:
  [STATUS 'status']
```

**Parameters**

- **name**: Name of the Agent node, 1–64 bytes
- **status**: Specifies the initial status using the `WITH`clause

**Example**

```sql
CREATE XNODE AGENT 'a1';

CREATE XNODE AGENT 'a2'
  WITH STATUS 'running';
```

### Query Agent

**Syntax**

```sql
SHOW XNODE AGENTS [WHERE condition]
```

**Example**

```sql
SHOW XNODE AGENTS \G;
```

Example output:

```text
*************************** 1.row ***************************
         id: 1
       name: a1
      token: eyJhbGciOiJIUzI1NiIsInR5cCI6IkpXVCJ9.eyJpYXQiOjE3NjgxODI3MDEzNjQsInN1YiI6MX0.FP5rfzQplBrJrbV7Dj_R8fCpiN5uLaADegcnqExwepg
     status: NULL
create_time: 2026-01-12 09:51:41.364
update_time: 2026-01-12 09:51:41.364
```

### Update Agent

**Syntax**

```sql
ALTER XNODE AGENT {agent_id | 'name'} WITH alter_options

alter_options {
    STATUS 'status'
  | NAME 'name'
}
```

**Parameters**

- **agent_id** / **name**: ID or name of the Agent node
- **name**: New name for the Agent node (in `WITH`), 1–64 bytes
- **status**: New status using the `WITH` clause

**Example**

```sql
ALTER xnode agent 1 WITH name 'test1';

ALTER xnode agent 'a2' WITH name 'test2' status 'online';
```

### Delete Agent

**Syntax**

```sql
DROP XNODE AGENT {agent_id | 'name'}
```

**Parameters**

- **agent_id** / **name**: ID or name of the Agent node

**Example**

```sql
DROP xnode agent 1;
```

## Appendix

### Command Reference

| Command | Applies to | Effect on running state | Notes |
| --- | --- | --- | --- |
| `CREATE XNODE` | Xnode node | None | Registers taosX; needs `host:port` |
| `ALTER XNODE SET USER/TOKEN` | Xnode node (ingestion daemon) | Leaves the desired task state unchanged | Restarts the ingestion daemon |
| `RESTART XNODE` | Xnode node (ingestion daemon) | Leaves the desired task state unchanged | Does not clear `drain` |
| `SHOW XNODES` | Xnode node | None | Shows the current node status (connection or drain) |
| `DRAIN XNODE` | Tasks running directly on the node and individual jobs | Running tasks and jobs restart on a target; stopped or completed ones only change their assigned node | The node enters `drain` |
| `UNDRAIN XNODE` | Xnode node | None | Confirm that the drain is complete first |
| `DROP XNODE` | Xnode node | Drains first |  |
| `CREATE XNODE TASK` | Task | Creates, plans the jobs and starts them | Relational target check completes before returning |
| `START XNODE TASK` | Task | Requests execution (`desired_state=running`) | Stops the previous execution first on restart |
| `STOP XNODE TASK` | Task | Requests a stop and preserves any terminal status and reason | Check the execution status |
| `ALTER XNODE TASK` | Task configuration | Does not change the desired state | Cannot assign a node to the parent of a sharding plan or existing jobs |
| `DROP XNODE TASK` | Task | Stops and cleans up asynchronously | Active-active tasks also require subscription cleanup |
| `REBALANCE XNODE JOB ... WITH XNODE_ID` | One job | Running: stop and start on the target; stopped or failed: node only | The target must be `online` and not `drain` |
| `REBALANCE XNODE JOBS [WHERE ...]` | Jobs in bulk | Same as above | An empty selection returns error `0x8000802F` |
| `SHOW XNODE JOBS` | Job | None | Shows the execution status and the last failure reason |

### Confirming Command Results

For commands that run in the background, a successful return only means the request was accepted; `DROP XNODE` runs synchronously but may be slow when the node still has many jobs. The SQL below confirms the actual result. For unlisted commands (`CREATE XNODE`, `SHOW`, `UNDRAIN XNODE`, and so on) a successful return means the command is complete.

| Command | SQL to confirm the result | Completion |
| --- | --- | --- |
| `DRAIN XNODE n` | `SHOW XNODES WHERE id = n`; `SHOW XNODE TASKS WHERE xnode_id = n`; `SHOW XNODE JOBS WHERE xnode_id = n` | The node status is `drain` and both the task and job queries return 0 rows |
| `REBALANCE XNODE JOB j WITH XNODE_ID n` | `SHOW XNODE JOBS WHERE id = j` | `xnode_id = n` and `status` is stable; check `reason` on failure |
| `REBALANCE XNODE JOBS [WHERE ...]` | `SHOW XNODE JOBS WHERE xnode_id = <source xnode>` | Check every row's `xnode_id` and `status` |
| `CREATE XNODE TASK` | `SHOW XNODE TASKS WHERE name = 'task-name'`; `SHOW XNODE JOBS WHERE task_id = <id>` | Verify the definition, desired state, and any jobs |
| `START XNODE TASK t` | `SHOW XNODE TASKS WHERE id = t` | `running` or `tick`; a one-shot task may already be `completed`. Check `reason` on failure. |
| `STOP XNODE TASK t` | `SHOW XNODE TASKS WHERE id = t` | `stopped` means stopped, `completed` means finished. For `failed`, record `reason` and report failure. |
| `DROP XNODE TASK t` | `SHOW XNODE TASKS WHERE id = t` | The row disappears; when it is `delete_failed`, fix the cause from `reason` and run it again |
| `DROP XNODE n` | `SHOW XNODES WHERE id = n` | The row disappears |
| `RESTART XNODE` / `ALTER XNODE SET` | `SHOW XNODES` | The node is `online` again |

### Common Operations

| Scenario | Command |
| --- | --- |
| Start or resume writing data | `START XNODE TASK` |
| Pause a task | `STOP XNODE TASK` |
| Move a job to another node without starting it | `REBALANCE XNODE JOB ... WITH XNODE_ID` |
| Take a node offline for maintenance | Run `DRAIN XNODE` and confirm the drain is complete before taking the node offline. Run `UNDRAIN XNODE` after maintenance or `DROP XNODE` to remove the node permanently. |
| Change the taosX username/password or token | `ALTER XNODE SET USER ... PASS ...` or `ALTER XNODE SET TOKEN ...` |
| Restart the ingestion daemon | `RESTART XNODE` |

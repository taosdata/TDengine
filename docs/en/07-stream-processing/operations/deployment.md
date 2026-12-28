---
title: "Deployment and Permissions"
sidebar_position: 1
toc_max_heading_level: 4
---

At least one available snode is required to create streams. It evaluates triggers and runs calculations. If the cluster already has one, proceed to [permissions](#permission-control). Multiple streams can share an snode.

## High Availability

A dnode can host at most one snode. A single snode can run streams but cannot provide high availability. In production, deploy multiple snodes on separate physical hosts to distribute work and replicate stream state and progress.

### Deploy an Snode

List dnodes and existing snodes first.

```sql
SHOW DNODES;
SHOW SNODES;
```

If there is no snode, choose an online dnode without one. Replace `dnode_id` with its actual ID from `SHOW DNODES`.

```sql
CREATE SNODE ON DNODE dnode_id;
```

### View Snodes

Check the deployment with `SHOW SNODES` or `ins_snodes`.

```sql
SELECT id, endpoint, `replicaId`, `asReplicaOf`
FROM information_schema.ins_snodes;
```

Compare `id` and `endpoint` with `SHOW DNODES` to confirm the host is online. `replicaId` identifies this snode's replica and `asReplicaOf` lists the snodes it backs up. In a single-snode deployment `replicaId` is 0.

### Delete an Snode

During a rolling upgrade, upgrade all mnodes before running `DROP SNODE` on an snode that hosts streams.

Check the replica and remaining capacity before removal. The snode and its replica must be online to synchronize state or removal will fail. This command removes a node. To pause one stream, use [STOP STREAM](lifecycle.md).

```sql
DROP SNODE ON DNODE dnode_id;
```

## Permission Control

For the [motor current report](../index.md), check the following privileges on local objects. For cross-database streams, check access to each database involved.

| Action | Privilege to check |
| --- | --- |
| Create `motor_current_1m` in `test` | `CREATE STREAM` on the stream database |
| Trigger on `test.meters` and read current values | `SELECT` on the trigger table and the tables read by the calculation |
| Write the report using `INTO` | `CREATE TABLE` on the output database |
| Store notifications with [NOTIFY_PERSIST](../results/notification-persistence.md) | `USE` on the existing notification database |
| [Reload the original stream plan](reload.md) | `CREATE STREAM` on the stream database and the original source and destination privileges |
| Start, stop or recalculate an existing stream | `START`, `STOP` or `RECALCULATE` on the target stream as needed |

For example, if `operator` already has access to `test` and needs to recalculate just this report, grant the privilege on this one stream.

```sql
GRANT RECALCULATE ON STREAM test.motor_current_1m TO operator;
```

[Stream privileges and grant scopes](../../05-tdengine-sql/07-user-and-privilege/02-grant.md)

## Configuration Parameters

| Purpose | Parameters | Effect |
| --- | --- | --- |
| Stream management | `numOfMnodeStreamMgmtThreads`, `numOfStreamMgmtThreads` | Management threads on mnodes and on vnodes/snodes respectively |
| Reading, triggering and calculation | `numOfVnodeStreamReaderThreads`, `numOfStreamTriggerThreads`, `numOfStreamRunnerThreads` | Thread counts for reading, evaluating triggers and calculating results |
| Trigger row cache | `streamBufferSize` | Cache limit for `%%trows` in MB. Total stream memory can be higher |
| Sending notifications | `streamNotifyMessageSize`, `streamNotifyFrameSize` | Message and frame sizes in KB |
| Notification concurrency and batching | `streamNotifyWorkerNum`, `streamNotifyBatchIntervalMs` | Async notification threads per snode and maximum batch wait in milliseconds. The default wait is 5 ms |
| Queued notifications | `streamNotifyParamPoolSize` | Capacity in KB for pending notifications shared by streams. Older pending notifications can be discarded or overwritten at capacity |

For ranges and when changes take effect, see [taosd stream parameters](../../12-operations-and-tooling/03-components/01-taosd.md#stream-computing-parameters).

## Deployment

For a light workload, an snode can share a dnode with a vnode or mnode. To isolate heavy writes or queries, consider dedicated dnodes for stream processing. Deploy multiple snodes before creating many streams to allow work to be distributed.

## Configuration

Use [runtime metrics](metrics.md) to distinguish delays in reading, calculating and delivering results. If only notifications arrive late, check the receiver and notification settings first. For a query reading unrelated data, [narrow the input](../performance.md#read-less). Additional threads can consume more CPU. When increasing cache size, leave memory for other workloads.

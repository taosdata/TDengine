---
title: "Reload a Stream Plan"
toc_max_heading_level: 4
---

Existing streams keep their plans after a server upgrade. Stopping and starting a stream also keeps its plan. To apply the current optimizer to an existing stream, use `RELOAD` to recompile the original stream SQL.

| Goal | Operation |
| --- | --- |
| Update the plan of one stream while keeping its definition | `RELOAD STREAM db_name.stream_name;` |
| Update stream plans in a database in sequence | `RELOAD STREAMS IN db_name;` |
| Resume processing after a stop | [START STREAM](02-lifecycle.md) |
| Correct historical reports using the current data | [RECALCULATE STREAM](03-manual-recalculation.md) |

Reload keeps the stream ID, result table, subtable names, watermark and checkpoint progress. It leaves existing results intact and skips completed `FILL_HISTORY` work. New results may differ under the new plan. Try one representative stream first and check the next output before reloading the whole database.

## Before you reload {#before-reload}

1. Upgrade the client, all mnodes and the primary and paired snodes that can run the trigger. You need `CREATE STREAM` on the stream database and the source and destination privileges required by the original definition.
2. Confirm that historical processing has finished and a usable checkpoint records where the stream can resume. If progress is uncertain, let the original stream run and check [backfill progress](06-metrics.md).
3. Exclude `PERIOD` streams and streams using [NOTIFY_PERSIST](../04-results/06-notification-persistence.md). A scheduled trigger keeps its clock-aligned schedule and saved checkpoint progress bound to the deployed plan, so reloading its execution plan is not supported. Neither type supports reload. An individual reload fails and keeps the old plan. A database batch is still accepted and counts these streams as failures.

<details>
<summary>What if an external source, output table or deployment location changed?</summary>

- For external triggers, verify the source name, type, host and port, plus the remote database, schema, table and timestamp column. For InfluxDB, reload also checks the configured version (1.8 or 3) and an explicitly configured 1.8 retention policy. It cannot detect a change in the remote default policy.
- The output table name and original column mapping must match. A saved table UID must match the current UID. For older streams without a regular table UID and streams that automatically created a regular table after stream creation, the first successful reload records the current UID. Until then, a replacement regular table with the same name and mapping may pass validation. Verify the destination yourself.
- A mismatch between the [first timestamp's precision](../04-results/03-output-tables.md#timestamp-precision) and the output database fails recompilation and retains the old plan. If the old plan converted units in other timestamp columns, check existing and new values to avoid mixing units in a column.
- If the old trigger is outside its configured snode pair, the system copies and verifies the handoff checkpoint on both nodes before stopping it. The original stream keeps running if this fails. Later reloads ignore partial copies. Recovery requires a checkpoint containing usable progress, at least as recent as the version accepted for reload.

</details>

## Reload one stream first {#run}

For the [motor current report](../index.md), record the `stream_id` using the [queries below](#progress), then run the individual command. Qualify the name with the stream database even after `USE test`.

```sql
RELOAD STREAM test.motor_current_1m;
```

The command waits for success or an error.

- For a running stream, the system checks the new trigger, then freezes the old trigger and retains its tasks. The new trigger restores log and window state from the handoff checkpoint. Until the switch commits, it cannot write results, send notifications or update the official checkpoint. Once committed, it starts processing and later heartbeats remove the old tasks.
- If the switch fails, the system first tries to resume the old instance. If that instance is gone, it attempts to recover the old plan from the checkpoint.
- A stopped stream receives the new plan but stays `Stopped`. To run it, issue `START STREAM test.motor_current_1m;`. If you see `waiting for the previous stream deployment to stop` just after stopping it, wait for the old tasks to exit before retrying.

Check that the stream ID is unchanged. Suppose `d1` reports only 24 A and 26 A in the 10:02 minute. When a reading arrives at 10:03:00, the original result subtable should show 25 A for 10:02. Verify it with the [output subtable query](../04-results/03-output-tables.md).

## Reload a database {#batch}

```sql
RELOAD STREAMS IN test;
```

**Success means the batch was accepted.** The command returns no per-stream results. An empty database also succeeds. The system processes the streams owned by `test` in sequence and continues after an individual failure.

For example, a database contains just the minute report above and a `PERIOD` stream. The command can succeed immediately and the final summary can still read `total:2 succeeded:1 failed:1 skipped:0`. The minute report switched plans and the scheduled stream kept its old plan. Use the checks below to identify the failure.

## Check progress and results {#progress}

Run the following in another connection. For a database reload, remove the stream name condition to inspect the whole database.

```sql
SHOW TRANSACTIONS;

SELECT stream_id, status, message
FROM information_schema.ins_streams
WHERE db_name = 'test' AND stream_name = 'motor_current_1m';
```

In `SHOW TRANSACTIONS`, locate the transaction by `db`, `stable` and `oper` and record its `id`. Neither `Running` nor `ins_stream_tasks.start_time` proves a new plan is active.

| Where to look | What to check |
| --- | --- |
| Parent transaction `reload-streams` | `last_action_info` shows progress and the current stream, for example `reload batch 0/2 current=1.test.motor_current_1m` |
| Individual transaction, sometimes truncated to `reload-stream-p` | Check the handoff stage, wait reason and elapsed time. `ins_streams.message` can also show the reload or rollback stage |
| `waiting for outstanding WAL Reader reply` | A previously issued write-ahead log (WAL) read is still outstanding |
| `checkpoint WAL replay in progress` | The trigger is replaying the log needed to restore its checkpoint. Handoff can proceed before the entire live backlog clears |
| Transaction retry code `0x3d3` | Check `last_action_info` for checkpoint version, probe code `raw` and any `last task error`. Search mnode logs by transaction and stream ID |

To confirm the batch result, search the logs on each mnode by parent transaction ID. Look for `reload batch accepted` (database and total), `reload stream succeeded` (INFO) and `reload stream failed` (ERROR). Each stream entry shows the full name, ID and sequence number. Failures include an error code and reason. Check `reload batch summary` for counts of successes, failures and skips, plus elapsed time. Save these results before logs rotate.

## Cancel a reload and handle rollback {#cancel}

Disconnecting or pressing Ctrl+C leaves an accepted operation running on the server. Use an authorized connection to run `SHOW TRANSACTIONS` and confirm the transaction ID and stage. Substitute the intended ID for `trans_id` only after confirming that `killable` is `yes`.

```sql
KILL TRANSACTION trans_id;
```

- To cancel an online reload before the switch commits, use the individual transaction ID. This starts rollback for that stream. If it belongs to a batch, the other streams continue.
- To cancel the batch, use the parent ID. The system stops dispatching streams and requests cancellation of the current child transaction if it can still roll back. Committed plans remain in place. Undispatched streams count as skipped.

`old plan recovery pending` or a batch log entry with `rollback pending` means the system is still confirming recovery of the old plan. Conflicting operations on that stream remain blocked. The batch can proceed to other streams.

:::warning

**Avoid repeating cancellation during rollback.** If `stage` is `undoAction`, `last_action_info` shows `confirm old Trigger recovery` and `killable` is `yes`, canceling the individual transaction again requests a safe stop on the old plan. Only do this if downtime is acceptable.

:::

After `safe stop requested`, the system must still confirm the triggers have exited and verify the checkpoint. Restore access to unavailable nodes or unreadable checkpoints first. Wait for the transaction to disappear and the stream to reach `Stopped`. Resolve the recovery problem, then run `START STREAM test.motor_current_1m;` to resume from the retained checkpoint.

---
title: "Troubleshooting"
toc_max_heading_level: 4
---

Identify what is missing first. Check the source readings, the calculation result and the notification separately. Focus on one stream, device and period. Cluster-wide rates cannot tell you whether a particular row is missing.

| Symptom | First check |
| --- | --- |
| Stream creation fails | Use [DESCRIBE CREATE STREAM](../07-reference/03-management-commands.md) to check SQL, fields and the destination, then check [snodes and permissions](01-deployment.md) |
| Stream is not `Running` | Read `ins_streams.status` and `message`. A `Stopped` stream needs an [explicit start](02-lifecycle.md). Follow any error message to the related tables and tasks |
| Trigger table was dropped | If `status` is `Failed` and `message` contains `Stream trigger table was dropped`, follow [Dropped Trigger Table](#dropped-trigger-table) |
| A running stream has a missing row | Check the device's trigger time, filters and output key as shown below |
| Reports keep falling behind | Track [runtime metrics](06-metrics.md) and task status. For external input, `realtime_lag_ms` is `NULL`. Check source progress separately |
| A stored result produced no notification | Check [event subscriptions, conditions and addresses](#missing-notice) |
| A pushed event is missing from SQL results | Check the [stream ID and subtable](../04-results/06-notification-persistence.md#table) and use the node clock at submission. Recheck later, then investigate [target failures, expiration and size limits](../04-results/06-notification-persistence.md#retention) |
| Historical results are still incorrect | Distinguish [initial history](../03-processing/04-history.md), [automatic recalculation](../03-processing/03-updates-deletes.md) and [manual requests](03-manual-recalculation.md) |
| Earliest results missing after recalculation | Compare the result key with the output database’s `KEEP` cutoff and check the log for [skipped rows](../04-results/03-output-tables.md#expired-results) |
| A stream kept its old plan after an accepted database reload | Use the parent transaction ID to check [mnode batch logs](04-reload.md#progress) for individual failures, reasons and skips |

## Dropped Trigger Table

If `SHOW STREAMS` or `information_schema.ins_streams` shows `Failed` in `status` and `Stream trigger table was dropped` in `message`, compare the reported table name with the trigger table in the stream definition. If you drop the table while the stream is stopped, the stream stays `Stopped` without a new error. After `START STREAM`, check `status` and `message` again once the stream resumes reading and checks the original table.

A table recreated under the same name has a new UID. The original stream does not bind to it automatically. Save the definition with `SHOW CREATE STREAM`, verify the new schema, output table, and history backfill range, then use `DROP STREAM` to remove the old stream and recreate it from the saved definition.

## Why is a report row missing from a running stream? {#missing-minute}

Consider the [motor current report](../index.md). Subtable `d1` of `test.meters` reports 8 A at 10:00:10 and 12 A at 10:00:40, but the 10:00 report row is missing. Check that you are inspecting the same stream, source and result table. The queries check readings for January 1, 2026 in the `test` database.

```sql
SELECT stream_id, status, message, realtime_lag_ms,
       input_rows_per_sec_1m, output_rows_per_sec_1m, history_progress_pct
FROM information_schema.ins_streams
WHERE db_name = 'test' AND stream_name = 'motor_current_1m';
```

If the query returns nothing, check the database and stream names. For a `Running` stream, compare this meter's latest sample time with the minute starts in its report.

```sql
SELECT ts, current FROM test.d1
WHERE ts >= '2026-01-01 10:00:00' AND ts < '2026-01-01 10:01:00'
ORDER BY ts;

SELECT LAST_ROW(ts) FROM test.d1;

SELECT minute_start, avg_current FROM test.motor_current_report
WHERE tag_tbname = 'd1' AND minute_start = '2026-01-01 10:00:00';
```

| Observation | Interpretation and next check |
| --- | --- |
| The newest reading from `d1` is at 10:00:40, but `d2` has reported through 10:01:20 | The stream groups by meter. Only an advance in the group for `d1` can close its window. Wait for its sample time to reach 10:01:00. |
| The running stream receives both readings in order, followed by one at 10:01:00 | Expect one row with `minute_start` at 10:00:00 and an average of 10 A. Processing is asynchronous. Check whether lag keeps increasing. |
| Both rows were written before stream creation | Backfill is off by default. Check the requirements for [historical processing](../03-processing/04-history.md) or [manual recalculation](03-manual-recalculation.md). |
| A custom stream uses `WATERMARK` or `PRE_FILTER` | Check whether the [watermark](../03-processing/02-late-data.md#watermark) advanced and the closing input passed the [pre-filter](../01-sources/01-trigger-source.md#pre-filter). |

If you find results only for other meters, check whether `OUTPUT_SUBTABLE` sends multiple groups to one table. If the minute start alone is the key, simultaneous results overwrite each other. See [result keys](../05-performance.md#output-keys).

If the row is due and lag keeps increasing, check the most recent task reports. Streams in different databases can share a name, so match the `stream_id` from the first query.

```sql
SELECT stream_id, type, node_id, status, last_update, message
FROM information_schema.ins_stream_tasks
WHERE stream_id = (
  SELECT stream_id FROM information_schema.ins_streams
  WHERE db_name = 'test' AND stream_name = 'motor_current_1m'
)
ORDER BY type, node_id;
```

If `last_update` is stale, check the node and task status before interpreting the last [runtime metrics](06-metrics.md). Rates can be `NULL` until a new task has a complete minute of statistics.

## Why did a stored row produce no notification? {#missing-notice}

1. Check `NOTIFY` and its URLs in `SHOW CREATE STREAM`. The introductory `motor_current_1m` writes results only. `NOTIFY()` with [NOTIFY_PERSIST](../04-results/06-notification-persistence.md) stores notifications without pushing them.
2. Compare `ON` with the actual event. A subscription to close events will not fire at open. History notifications are off by default. For manual recalculation, also check the [option on the request](03-manual-recalculation.md#notify-history).
3. Evaluate [NOTIFY ... WHERE](../04-results/04-notifications.md#notify-where) on the result. For example, exactly 20 A fails `avg_current > 20` even though the row is stored.
4. Check that the host running `taosd` can reach the [receiver address](../04-results/04-notifications.md#endpoint). If messages arrive, examine every [stream and event](../04-results/05-notification-payload.md#read-result) in the message.

For complete column definitions, see [System Information](../../05-tdengine-sql/09-system-info/01-meta.md#ins_streams).

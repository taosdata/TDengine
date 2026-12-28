---
title: "STREAM_OPTIONS Index"
sidebar_position: 2
toc_max_heading_level: 4
---

Place `STREAM_OPTIONS` after the trigger and grouping and before `NOTIFY` and `INTO`. Omit it for the defaults. In an `INTERVAL` stream, this fragment allows ten seconds for late arrivals and limits automatic corrections to the last thirty seconds of processing progress.

```sql
STREAM_OPTIONS(WATERMARK(10s) | EXPIRED_TIME(30s))
```

Separate options with `|`. Only `CONFIG` can repeat. Follow an option name for its parameters and examples.

## Input and corrections

| Option | Purpose | Default or constraint |
| --- | --- | --- |
| [`PRE_FILTER`](../sources/trigger-source.md#pre-filter) | Choose the readings evaluated by the trigger | All rows by default. Filter explicit source queries separately |
| [`WATERMARK`](../processing/late-data.md#watermark) | Wait for late readings by delaying trigger evaluation | Defaults to 0. Advances with sample time |
| [`EXPIRED_TIME`](../processing/late-data.md#expired-time) | Limit how far back late arrivals can correct results | No expiry by default. Must exceed the watermark |
| [`IGNORE_DISORDER`](../processing/late-data.md#ignore-disorder) | Ignore late writes and updates to processed periods | Off by default. Affected writes no longer trigger automatic recalculation |
| [`DELETE_RECALC`](../processing/updates-deletes.md#delete-recalc) | Recalculate a window after deleting a reading | Off by default. Check window type and count step |
| [`DELETE_OUTPUT_TABLE`](../processing/updates-deletes.md#delete-output-table) | Drop a dedicated result subtable with its source | Retained by default. Use only with one-to-one subtables to avoid losing shared results |

## Trigger timing

| Option | Purpose | Default or constraint |
| --- | --- | --- |
| [`EVENT_TYPE`](../processing/trigger-events.md#event-type) | Choose open, close, idle or resume calculations | Windows default to close. Choose notifications separately with `ON` |
| [`MAX_DELAY`](../processing/trigger-events.md#max-delay) | Refresh a window while it is open | No periodic refresh by default. Uses processing time |
| [`IGNORE_NODATA_TRIGGER`](../processing/trigger-events.md#ignore-nodata-trigger) | Skip windows or ticks without trigger input | Off by default. Independent of how many rows the query returns |
| [`IDLE_TIMEOUT`](../processing/trigger-events.md#idle-timeout) | Set how long a group can go without data | Required for `IDLE` or `RESUME` |
| [`FLUSH_ON_OUTER_CLOSE`](../triggers/nested.md#flush-on-outer-close) | Finish incomplete innermost windows at outer close | Nested windows only. Incomplete windows are dropped by default |
| [`CONFIG`](../processing/trigger-events.md#config) | Save timezone and first day of the week | Defaults to the connection settings at creation |

## History and delivery

| Option | Purpose | Default or constraint |
| --- | --- | --- |
| [`FILL_HISTORY`](../processing/history.md#fill-history) | Process past data while live work can proceed | No backfill by default. An optional start limits the range |
| [`FILL_HISTORY_FIRST`](../processing/history.md#fill-history-first) | Finish historical processing before processing live data | Cannot be combined with `FILL_HISTORY` |
| [`LOW_LATENCY_CALC`](../results/calculation.md#low-latency-calc) | Start work promptly after a trigger | Batching is possible by default. Does not close a window earlier |
| [`FORCE_OUTPUT`](../results/calculation.md#force-output) | Produce a row when a calculation returns none | Off by default. A skipped trigger produces no row |
| [`CALC_NOTIFY_ONLY`](../results/notifications.md#calc-notify-only) | Include results in notifications without a result table | Use `NOTIFY` and `AS` and omit `INTO` |

Enable history notifications with [NOTIFY_OPTIONS(NOTIFY_HISTORY)](../results/notifications.md#events) at creation or [for one recalculation](../operations/manual-recalculation.md#notify-history). To query notifications with SQL, add [NOTIFY_PERSIST](../results/notification-persistence.md) to the `NOTIFY` clause. Both settings go outside `STREAM_OPTIONS`.

See the [support matrix](support-matrix.md) or the [complete syntax](create-stream.md).

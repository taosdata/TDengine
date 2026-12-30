---
title: "Stream Lifecycle"
sidebar_position: 2
toc_max_heading_level: 4
---

A new stream starts automatically. Tasks may still be starting when `CREATE STREAM` returns. For the [motor current report](../index.md), run this query in the stream's database and wait for `Running` before writing readings intended for live processing.

```sql
SELECT stream_name, status, message FROM information_schema.ins_streams
WHERE db_name = DATABASE() AND stream_name = 'motor_current_1m';
```

| Goal | Action | Check |
| --- | --- | --- |
| Pause reports, keeping the definition and results | `STOP STREAM` | Wait for `Stopped` |
| Continue from saved progress | `START STREAM` | Wait for `Running`, then check results for the pause |
| Retire this stream | [DROP STREAM](../reference/management-commands.md#delete-a-stream) | The definition is gone and the saved rows remain |
| Repair an existing report for one period | [RECALCULATE STREAM](manual-recalculation.md) | Track the request and check results for that period |
| Recompile the original SQL after an upgrade | [RELOAD STREAM](reload.md) | Check the individual result or the batch log, then verify the next output |

`DATABASE()` returns the database selected by the connection. For a stream in a different database, use its database name in the query and qualify management commands with `db_name.stream_name`.

## Start or Stop a Stream

### Start a Stream

```sql
START STREAM [IF EXISTS] [IGNORE UNTREATED] [db_name.]stream_name;
```

Starting a stopped stream resumes processing from its saved progress. The current version accepts `IGNORE UNTREATED` but still processes writes made during the pause.

### Stop a Stream

```sql
STOP STREAM [IF EXISTS] [db_name.]stream_name;
```

The stream stays stopped until you issue `START STREAM`. With `IF EXISTS`, both commands succeed if the stream is absent. Without it, a missing stream produces an error.

Tasks on individual nodes stop asynchronously. After `STOP STREAM` succeeds, work already dispatched can still write to the output table, even when `ins_streams` shows `Stopped` and `ins_stream_tasks` lists no tasks for the stream. If you run `DELETE` immediately, deleted rows can reappear.

## What happens to readings written during a pause?

Suppose the [motor current report](../index.md) has processed data through 10:01:00 on January 1, 2026. Pause the stream with the following command. The meters can keep writing to the source table.

```sql
STOP STREAM motor_current_1m;
```

After the stream reaches `Stopped`, meter `d1` reports 8 A at 10:02:10, 12 A at 10:02:40 and 30 A at 10:03:00. The report has no row for 10:02 during the pause. Restart the stream and wait until it has processed the 10:03:00 reading before checking that minute.

```sql
START STREAM motor_current_1m;
```

Check status again. A `Running` stream may still be catching up with the backlog.

```sql
SELECT minute_start, avg_current FROM motor_current_report
WHERE tag_tbname = 'd1'
  AND minute_start = '2026-01-01 10:02:00';
```

With the input still available, the 10:02 row has an average of 10 A. Using `START STREAM IGNORE UNTREATED motor_current_1m;` yields the same row in this example. For a display that should show only new periods after restart, filter the report on `minute_start`.

The [history options](../processing/history.md) control processing of existing data at initial creation.

---
title: "Stream Management Commands"
toc_max_heading_level: 4
---

Choose the command for your task. Square brackets mark optional syntax. Omit the brackets and replace the parameter names when running a command.

| Task | Command or query |
| --- | --- |
| Check output columns before creating a stream | [DESCRIBE CREATE STREAM](#preview-stream-output-columns) |
| List streams or retrieve the creation statement | [SHOW STREAMS and SHOW CREATE STREAM](#view-stream-information) |
| Locate a failing task and the node running it | [ins_stream_tasks](#view-stream-tasks) |
| Pause or resume processing | [STOP STREAM and START STREAM](../06-operations/02-lifecycle.md) |
| Reload one plan or all plans in a database | [RELOAD STREAM and RELOAD STREAMS IN](../06-operations/04-reload.md) |
| Correct results or resend alarms for a period | [RECALCULATE STREAM](../06-operations/03-manual-recalculation.md) and [per-request notifications](../06-operations/03-manual-recalculation.md#notify-history) |
| Remove a stream and keep its results | [DROP STREAM](#delete-a-stream) |

## Preview Stream Output Columns

Prefix a complete `CREATE STREAM` statement with `DESCRIBE` to inspect the calculation query's output columns before creating the stream. The preview reads only the metadata needed to compile the definition. It checks the current user's permissions and compatibility with an existing target table. If compilation fails, it returns the same compilation error as `CREATE STREAM`. To create the stream, process data, and send any configured notifications, run `CREATE STREAM` separately.

The preview checks that the [first result timestamp](../04-results/03-output-tables.md#timestamp-precision) matches the output database precision. For [NOTIFY_PERSIST](../04-results/06-notification-persistence.md), it checks only the format of the database name. The server checks existence and the user’s `USE` privilege on that database when it creates the stream.

For a `FILE(...)` source, the preview uses the column declaration, which can contain up to 4096 columns. The CSV file is opened and its rows are checked when you run `CREATE STREAM`.

For example, suppose database `db` uses millisecond precision and contains the source table `src(ts TIMESTAMP, v INT)`. The following statement previews the window start and row count for each minute, with `db.dst` as the proposed target table.

```sql
DESCRIBE CREATE STREAM db.s INTERVAL(1m) FROM db.src
INTO db.dst (ts, samples)
AS SELECT _twstart AS window_start, _twrownum AS sample_count;
```

| field | type | length | precision | scale | is_timestamp |
| --- | --- | --- | --- | --- | --- |
| window_start | TIMESTAMP | 8 | 3 | NULL | true |
| sample_count | BIGINT | 8 | NULL | NULL | false |

The result contains one row per visible output column in `SELECT` list order. In the example, `field` contains the query aliases `window_start` and `sample_count`. The `INTO` names `ts` and `samples` identify the target columns. A valid notification-only stream that omits the `AS` query returns zero rows with the same six fields.

| Field | Type | Meaning |
| --- | --- | --- |
| `field` | VARCHAR | Query alias or output column name inferred by the engine. |
| `type` | VARCHAR | SQL base type name, such as `TIMESTAMP` or `DECIMAL`. |
| `length` | INT | Uses the same units as table `DESCRIBE`. Fixed-width types use bytes, `VARCHAR` and `VARBINARY` use the maximum content length in bytes, and `NCHAR` uses characters. |
| `precision` | INT | Total digits `p` for `DECIMAL(p,s)`. For timestamps, the number of fractional second digits is 3, 6, or 9 for millisecond, microsecond, or nanosecond precision. Other types return `NULL`. |
| `scale` | INT | Fractional digits `s` for `DECIMAL(p,s)`, including 0. Other types return `NULL`. |
| `is_timestamp` | BOOL | `true` for every `TIMESTAMP` output column, regardless of its position. |

You can preview a definition using an existing stream name. Even with `IF NOT EXISTS`, the preview fully validates the submitted definition.

## Delete a Stream

`DROP STREAM` removes the definition and stops processing. The result tables and their data remain. You cannot restart a dropped stream with `START STREAM`. Use [STOP STREAM](../06-operations/02-lifecycle.md) to keep the definition and progress.

For streams using [NOTIFY_PERSIST](../04-results/06-notification-persistence.md#retention), the notification subtable and its history also remain. If you recreate a stream under the same name, use the new stream ID to look up its notifications.

```sql
DROP STREAM [IF EXISTS] [db_name.]stream_name [, [db_name.]stream_name] ...;
```

## View Streams

### View Stream Information

List the streams in the current database or a specified database. You can use `LIKE` to match stream names. See [SHOW STREAMS](../../05-tdengine-sql/09-system-info/03-show.md#show-streams) for the full syntax.

```sql
SHOW [db_name.]STREAMS [LIKE 'pattern'];
```

To display the statement used to create a stream (supported from `v3.4.1.13`):

```sql
SHOW CREATE STREAM [db_name.]stream_name;
```

In the database for the [motor current report](../index.md), list streams whose names start with `motor` and retrieve the definition of one of them.

```sql
SHOW STREAMS LIKE 'motor%';
SHOW CREATE STREAM motor_current_1m;
```

To check the time zone and first day of the week saved at creation, query [`INS_STREAMS`](../../05-tdengine-sql/09-system-info/01-meta.md#ins_streams):

```sql
SELECT
  stream_name,
  `timezone`,
  `first_day_of_week`,
  `sql`
FROM information_schema.ins_streams
WHERE db_name = DATABASE() AND stream_name = 'motor_current_1m';
```

For user streams created in `v3.4.3` or later, `sql` includes a complete `CONFIG`, and `timezone` and `first_day_of_week` are the values saved at creation. User streams that already existed before the upgrade have `NULL` in both columns, keep the original `CREATE STREAM` SQL, and may still follow the environment at runtime. `CREATE TSMA` objects can also have `NULL` in those columns, but their SQL is `CREATE TSMA`. Do not treat them as leftover user streams from before the upgrade.

For recalculation records, see [`INS_STREAM_RECALCULATES`](../../05-tdengine-sql/09-system-info/01-meta.md#ins_stream_recalculates).

### View Stream Tasks

A stream runs as several tasks. Streams in different databases can share a name. Use the current database and stream name to find the `stream_id`, then look up its tasks in [`INS_STREAM_TASKS`](../../05-tdengine-sql/09-system-info/01-meta.md#ins_stream_tasks).

```sql
SELECT task_id, type, node_type, node_id, status, last_update, message
FROM information_schema.ins_stream_tasks
WHERE stream_id = (
  SELECT stream_id FROM information_schema.ins_streams
  WHERE db_name = DATABASE() AND stream_name = 'motor_current_1m'
)
ORDER BY type, task_id;
```

Check `status` and `message`, locate the node using `node_type` and `node_id`, and use `last_update` to see when the status was refreshed. For help identifying slow tasks, see [Runtime Metrics](../06-operations/06-metrics.md).

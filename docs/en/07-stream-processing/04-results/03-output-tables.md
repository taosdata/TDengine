---
title: "Result Tables and Output Subtables"
toc_max_heading_level: 4
---

`INTO` names the destination for calculation results. Trigger grouping determines the table type and how to find a result.

| Trigger | Object named by `INTO` | Destination |
| --- | --- | --- |
| No grouping | Regular table | All results go to that table |
| `PARTITION BY` or `ROLLUP BY` | Supertable | One subtable per group by default |
| Event notifications only, or `CALC_NOTIFY_ONLY` | Omit `INTO` | No results stored |

For instance, two meters can each write a minute average at 10:00 in separate subtables. If they share a subtable, include the meter name in the key to distinguish the two rows.

```text
[INTO [db_name.]table_name [NODELAY_CREATE_SUBTABLE]
  [OUTPUT_SUBTABLE(tbname_expr)]
  [(column_name1, column_name2 [COMPOSITE KEY][, ...])]
  [TAGS (tag_definition [, ...])]]

tag_definition:
  tag_name type_name AS expr
```

## Subtable names, columns, and tags {#output-schema}

- `OUTPUT_SUBTABLE(tbname_expr)` names each subtable with a string expression. By default, the system generates a unique name per group. Overlong names are truncated. Make sure names remain distinct after truncation unless groups are intended to share a subtable.
- Column names default to the output names in the calculation query. You can instead list the names in query order. The first column must be a timestamp. To keep multiple rows at one timestamp in a table, put `COMPOSITE KEY` after the second column and ensure the two columns together are unique. See [several meters sharing a subtable](../05-performance.md#output-keys).
- `TAGS` specifies tag names, types and values. A tag describes the whole subtable. Store values that vary by row in data columns. If you omit `TAGS`, all grouping columns become tags and their names must be distinct. Grouping by `tbname` gives the default tag `tag_tbname VARCHAR(270)`.

Only grouped streams can specify `OUTPUT_SUBTABLE` and `TAGS`. Both can reference grouping values. With [ROLLUP BY](../01-sources/02-grouping.md), the default tag holds the current node's full path. Use `%%1` for the full path and `%%rollup_tag` for its last segment. Only the calculation query can use `_trollup_tbcount`.

## Match timestamp precision to the output database {#timestamp-precision}

The first column of the calculation query supplies the result table's primary timestamp. **It must be a `TIMESTAMP` with the same precision as the output database.** A mismatch prevents creation whether the stream creates the table or uses an existing one. At runtime, a row with a `NULL` first column is discarded.

Suppose `meter_us.d1` holds meter readings in a microsecond database. To record when voltage rises above 250 V and how many readings it takes to recover, preview the result columns with [DESCRIBE CREATE STREAM](../07-reference/03-management-commands.md).

```sql
USE meter_us;

DESCRIBE CREATE STREAM unit_test
  EVENT_WINDOW(START WITH voltage > 250 END WITH voltage <= 250)
  FROM d1 INTO meter_us.match_out
  AS SELECT _twstart AS ts, _twrownum AS n;
```

The preview reports `precision` of `6` for `ts`. Remove `DESCRIBE` to create the stream. If you target `meter_ms.match_out` in a millisecond database, `_twstart` still uses microseconds. Both preview and creation fail. Changing `INTO` does not convert the timestamp.

**Other timestamp columns retain the integer values produced by the query.** For example, the microsecond count for an instant is 1000 times the millisecond count. Reading the former as milliseconds gives the wrong date. Use time expressions with the precision of the output database to preserve the instant. See [Insert from a Query](../../05-tdengine-sql/03-data-write/01-insert.md#insert-from-a-query).

## Find the meter behind a report row

The [motor current report](../index.md) groups by `tbname`. With default subtable names and tags, use `tag_tbname` to query the five latest rows for source meter `d1`. The result's `tbname` identifies the output subtable, and `tag_tbname` holds the source name.

```sql
SELECT tbname, tag_tbname, minute_start, avg_current
FROM motor_current_report WHERE tag_tbname = 'd1'
ORDER BY minute_start DESC LIMIT 5;
```

If the application expects names such as `report_d1` and identifies meters by `meter_name`, specify both when creating the stream.

```sql
CREATE STREAM machine_current_1m INTERVAL(1m)
  FROM meters PARTITION BY tbname
  INTO machine_report OUTPUT_SUBTABLE(CONCAT('report_', %%tbname))
    TAGS (meter_name VARCHAR(270) AS %%tbname)
  AS SELECT _twstart AS minute_start, AVG(current) AS avg_current
     FROM %%tbname WHERE ts >= _twstart AND ts < _twend;
```

The [meter and workshop example](../01-sources/02-grouping.md#meter-or-shop) gives these results.

| Source | Output `tbname` | Tag `meter_name` | `minute_start` | `avg_current` |
| --- | --- | --- | --- | --- |
| `d1` | `report_d1` | `d1` | 10:00:00 | 10 A |
| `d2` | `report_d2` | `d2` | 10:00:00 | 40 A |

With these explicit `TAGS`, use `WHERE meter_name = 'd1'`. The two timestamps can be identical because the rows go to separate subtables. A single fixed output name would give both rows the same timestamp key in one table, so only one could survive.

When groups share a subtable, avoid [DELETE_OUTPUT_TABLE](../03-processing/03-updates-deletes.md#delete-output-table) even with a composite key. Dropping a source subtable can affect the whole result subtable.

## When are the result tables available? {#nodelay-create-subtable}

By default, the output supertable is created with the stream. Regular output tables and subtables are created on demand. If a reporting tool needs to check the schema in advance, add `NODELAY_CREATE_SUBTABLE` after the table name in `INTO`.

- Without grouping, the regular table is created with the stream.
- With grouping, subtable creation runs asynchronously. A stream can be `Running` while some subtables are still pending. Use `SELECT DISTINCT tbname FROM machine_report;` to check existing subtables.
- For an empty virtual group, the name or tags may require a trigger value such as `_twstart`. The first calculation with that value creates the subtable even if the query returns zero rows.

Some subtables may be skipped if a virtual group lacks a required grouping value, a stream stopped during precreation resumes from saved progress, or `TIME_ALIGN` restarts after a snapshot expires. Later calculations still create the affected subtables on demand.

## Why did a successful recalculation miss the earliest rows? {#expired-results}

Suppose the source retains a year of readings and the report database retains 30 days. Even if the source rows are available, check the result's primary timestamp against the output database's `KEEP` range. The destination shard uses its actual settings when it receives the write.

Assume the earliest acceptable time is 10:00:00 when a batch arrives. For a bound output subtable that meets the conditions below, the following rules apply.

| Report times in one batch | Outcome |
| --- | --- |
| 09:59, 10:00, 10:01 | Skip 09:59, retain 10:00 exactly at the cutoff and 10:01 after it |
| 09:58, 09:59 | Both have expired. The submission can succeed without writing a row |

A subtable is **bound** when the current writer has confirmed its identity, parent supertable and schema. Finding the table by name alone is insufficient. If `NODELAY_CREATE_SUBTABLE` creates the subtable in advance and binding completes, the first batch is also eligible. Look for `stream output expired rows` in the server log for the skipped and retained counts, target UID and cutoff.

<details>
<summary>Which writes can skip expired rows?</summary>

Upgrade the relevant nodes to the same version first. All the following conditions must hold.

- The destination shard has one replica, no learner replica and no pending metadata transaction.
- The stream created the output supertable and writes all columns in row format. The trigger window, result column and destination database have matching time precision.
- The current writer can verify the subtable UID, parent supertable and current schema version.

Regular tables, explicit column mappings to existing tables, initial automatic table creation, the first binding after a writer restart, conditional admission writes and tables with a hidden receive-time column follow the ordinary write path. An expired row can still fail the entire batch.

</details>

Filtering applies only at write time. [Backfill](../03-processing/04-history.md), automatic recalculation and manual recalculation still scan their original ranges. Schema errors, corrupt rows, duplicate keys and timestamps above the upper limit can still fail the write. The cutoff can advance and settings or schema can change between this check and the final write.

[Full CREATE STREAM syntax](../07-reference/01-create-stream.md)

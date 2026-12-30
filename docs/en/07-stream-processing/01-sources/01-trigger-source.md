---
title: "Trigger Sources and Pre-filtering"
toc_max_heading_level: 4
---

A stream can have two `FROM` clauses. The one after the trigger type identifies **which writes can trigger a calculation**. The one in `AS SELECT` specifies **which data to read**. For example, when a motor stops, the status table can trigger a query that reads the last five minutes of current from the meter table.

```sql
[FROM [db_name.]table_name]
```

A local trigger can use a regular table, subtable, supertable, or virtual table. System tables, views, and subqueries cannot serve as trigger tables. See [Virtual Tables and Time Alignment](03-time-align.md) to combine signals and [External Data Sources](04-external-sources.md) to read from another system.

Only a [scheduled trigger](../02-triggers/02-period.md) can omit the trigger table. An hourly notification can run on the clock alone. To group by meter or use `%%trows` for readings written between two scheduled triggers, specify a trigger table.

## PRE_FILTER {#pre-filter}

By default, the stream evaluates every reading in the trigger table. With `STREAM_OPTIONS(PRE_FILTER(expr))`, only rows for which the condition is true reach the trigger. The expression can use columns, tags, constants, scalar functions, and logical operators. Subqueries are not allowed.

During live processing, filtered rows cannot advance a window. For initial backfill, single-level `INTERVAL` and standalone `SLIDING` triggers still use their timestamps to determine the [end of the historical range](../03-processing/04-history.md#history-boundary).

Decide whether a reading should affect the window before choosing where to filter it.

| Requirement | Where to apply the condition |
| --- | --- |
| Self-tests must not advance the window | `PRE_FILTER(voltage > 0)` |
| A reading can close the window but must be excluded from the average | Read the source table in the calculation query and exclude the row with `WHERE` |
| Store every result and notify only when the average current exceeds 20 A | `NOTIFY ... WHERE avg_current > 20` |

For example, a voltage above 250 V opens a window and a reading at or below 250 V closes it. With `PRE_FILTER(voltage > 250)`, the recovery reading never reaches `END WITH voltage <= 250`. Keep the recovery reading and specify both conditions in the [event window](../02-triggers/07-event.md).

## Exclude sensor self-tests {#valid-readings}

This meter reports `voltage` as 0 during a self-test. Its current reading is unreliable at that time. Under this meter's reporting convention, only readings with positive voltage should advance the window or contribute to the average current for each minute.

```sql
CREATE STREAM meter_valid_current INTERVAL(1m)
  FROM meters PARTITION BY tbname
  STREAM_OPTIONS(PRE_FILTER(voltage > 0))
  INTO valid_readings
  AS SELECT _twstart AS ts, AVG(current) AS avg_current
     FROM %%tbname
     WHERE ts >= _twstart AND ts < _twend
       AND voltage > 0;
```

The two uses of `voltage > 0` serve different purposes. `PRE_FILTER` excludes self-tests before window evaluation. `WHERE` excludes them when the calculation reads the source. If only the average needs to exclude self-tests, the `WHERE` clause alone is enough.

| Time | Voltage | Current | Included in the 10:00 calculation? |
| --- | --- | --- | --- |
| 10:00:10 | 230 V | 8 A | Yes |
| 10:00:20 | 0 V | 40 A | Filtered before window evaluation |
| 10:00:40 | 235 V | 12 A | Yes |
| 10:01:00 | 240 V | 20 A | Closes the previous window and enters the next minute |

The 10:00 row in `valid_readings` records 10 A. Removing only `AND voltage > 0` from the query includes the 40 A reading in the average, raising it to 20 A. See [Calculation Queries and Input Rows](../04-results/01-calculation.md#input-after-filter).

## Select trigger sources by column {#source-columns}

A dashboard reads both samples and minute averages from one virtual table. The samples come from `d1` and the stream writes averages to `report_vm1`. How can the meter advance the window without the stream triggering itself when it writes a result?

Since `v3.4.5.0`, you can specify virtual columns in `INTERVAL` or standalone `SLIDING`. **The column names identify the physical tables that drive the trigger.** This example uses `d1`, a subtable of `test.meters`. Create the result subtable first so that the virtual subtable `vm1` can reference columns from both it and `d1`.

![Both current and voltage come from d1. Writes to d1 advance the window. A report write makes the average visible in vm1 without triggering another calculation.](../../assets/stream-trigger-sources.svg)

```sql
USE test;

CREATE STABLE current_minutes (ts TIMESTAMP, avg_current DOUBLE)
  TAGS (tag_tbname VARCHAR(270));
CREATE TABLE report_vm1 USING current_minutes TAGS ('vm1');

CREATE STABLE meter_views (ts TIMESTAMP, current FLOAT, voltage INT, minute_avg DOUBLE)
  TAGS (device INT) VIRTUAL 1;
CREATE VTABLE vm1 (
  current FROM test.d1.current,
  voltage FROM test.d1.voltage,
  minute_avg FROM test.report_vm1.avg_current
) USING meter_views TAGS (1);

CREATE STREAM meter_minute_view INTERVAL(1m, current)
  FROM meter_views PARTITION BY tbname
  STREAM_OPTIONS(IGNORE_NODATA_TRIGGER)
  INTO current_minutes OUTPUT_SUBTABLE(CONCAT('report_', tbname))
  AS SELECT _twstart AS ts, AVG(current) AS avg_current
     FROM %%tbname WHERE ts >= _twstart AND ts < _twend;
```

For `vm1`, `INTERVAL(1m, current)` follows the mapping of `current` to `d1`. Once the stream is `Running`, follow the writes in order to see what closes the first window.

| Write | Effect on the `vm1` group |
| --- | --- |
| `d1` records 8 A at 10:00:10 and 12 A at 10:00:40 | The window has two current readings |
| `d1` records only voltage at 10:01:00 | Even with a `NULL` current, the write closes the previous minute. The average is (8 + 12) ÷ 2 = 10 A |
| The stream writes 10 A to `report_vm1` at timestamp 10:00:00 | `vm1.minute_avg` shows 10 A. This write neither advances the window nor triggers out-of-order recalculation |

To reproduce this sequence, use a period with no other data in a test database. Wait for processing after the inserts, then query `vm1`. The row at 10:00:00 should have `minute_avg` of 10.

```sql
INSERT INTO d1 (ts, current) VALUES
  ('2026-01-01 10:00:10', 8) ('2026-01-01 10:00:40', 12);
INSERT INTO d1 (ts, voltage) VALUES ('2026-01-01 10:01:00', 240);

SELECT ts, minute_avg FROM vm1
WHERE ts = '2026-01-01 10:00:00';
```

### Source selection, row filtering and query scope

- Use a virtual supertable with `tbname` as the only partition key. Each virtual subtable uses its own mappings. List ordinary data columns only. Primary timestamps, tags, expressions, nested windows and external sources are unsupported here.
- List the columns after the duration and optional offset, as in `SLIDING(5m, current)`. For a time window with a step, use `INTERVAL(1h, 10m, current, voltage) SLIDING(5m)`. If both columns reference `d1`, the stream evaluates each write once. Omitting the list keeps the default trigger rules.
- To require a non-null current reading before advancing the window, add `PRE_FILTER(current IS NOT NULL)`. The query can still read other columns, including `minute_avg`, through `FROM %%tbname`.
- The selected tables determine the range for automatic backfill. [Manual recalculation](../06-operations/03-manual-recalculation.md) and [DELETE_RECALC](../03-processing/03-updates-deletes.md) follow their own rules.

[Event Notifications](../04-results/04-notifications.md)

[Full CREATE STREAM syntax](../07-reference/01-create-stream.md)

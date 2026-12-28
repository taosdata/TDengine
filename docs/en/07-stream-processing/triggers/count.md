---
title: "Count Window (COUNT_WINDOW)"
sidebar_position: 8
toc_max_heading_level: 4
---

## Syntax and behavior

```sql
COUNT_WINDOW(count_val[, sliding_val][, col1[, ...]])
```

Use `COUNT_WINDOW` to collect batches of qualifying readings even when a meter reports at irregular intervals. By default, a complete batch triggers the calculation. An incomplete final batch waits for more readings.

- `count_val` is the number of qualifying rows in a full window. It must be at least 1 and less than 2,147,483,647.
- `sliding_val` is the number of qualifying rows between window starts. It defaults to `count_val`. Use a positive integer for an explicit step. A single-level count stream also treats a step of 0 as `count_val`.
- `col1, ...` accepts optional regular data columns. A row counts if at least one listed column is non-`NULL`. To require both current and voltage, use `PRE_FILTER(current IS NOT NULL AND voltage IS NOT NULL)`.

Number six qualifying readings in increasing timestamp order.

| Expression | Rows in complete windows | Use |
| --- | --- | --- |
| `COUNT_WINDOW(3)` | 1, 2, 3 and 4, 5, 6 | Report once per batch |
| `COUNT_WINDOW(3, 2)` | 1, 2, 3 and 3, 4, 5 | Refresh a three-reading average every two readings |
| `COUNT_WINDOW(2, 3)` | 1, 2 and 4, 5 | Take the first two of every three, skipping rows 3 and 6 |

Specify a trigger table and include `tbname` in the grouping for a supertable. `PRE_FILTER` applies before counting. Only a step of 1 allows [recalculation for out-of-order data and updates](../processing/late-data.md) and [recalculation after deletion](../processing/updates-deletes.md).

## Update a three-sample average every two new readings

A meter always reports voltage but sometimes omits current. To count only readings with current, use `COUNT_WINDOW(3, 2, current)`. The first calculation needs three valid readings. Each subsequent calculation needs two more.

```sql
CREATE STREAM meter_three_samples COUNT_WINDOW(3, 2, current)
  FROM meters PARTITION BY tbname INTO meter_sample_report
  AS SELECT _twstart AS ts, _twend AS end_time, AVG(current) AS avg_current
     FROM %%tbname
     WHERE ts >= _twstart AND ts <= _twend AND current IS NOT NULL;
```

Create the stream first, then write six readings in timestamp order without updating them. The query includes the last qualifying reading at the window end. To use the rows actually collected for this trigger, replace the calculation query’s `FROM` and `WHERE` clauses with `FROM %%trows`. The row at second 1 has voltage but no current.

![The readings are 2 A, NULL, 4 A, 6 A, 8 A and 10 A. After skipping the missing current, the two windows use 2, 4 and 6 A, then 6, 8 and 10 A.](../../assets/stream-count-step.svg)

| Result | Start and end | Current readings | Average |
| --- | --- | --- | --- |
| Row 1 | Seconds 0 to 3 | 2, 4, 6 A | 4 A |
| Row 2 | Seconds 3 to 5 | 6, 8, 10 A | 8 A |

Both windows use the 6 A reading at second 3. For separate batches of three valid readings, use `COUNT_WINDOW(3, 3, current)`. These inputs yield only the first row. With `COUNT_WINDOW(3)`, the missing current still takes up a position. `AVG(current)` skips the `NULL` value, giving a first average of 3 A.

## Count Window Trigger

The count window determines when to trigger. The calculation can read another table or use just the rows that completed the batch.

### Query the last five minutes at each stop {#one-row}

In the [motor example](../index.md), `motor_status(ts TIMESTAMP, running INT)` records each start (1) and stop (0) of motor 1. Its readings are in meter subtable `d1`. `PRE_FILTER` excludes start records, so each stop triggers a query for the preceding five minutes. Write the current readings before reporting the stop to include them in the report.

```sql
CREATE STREAM motor_stop_current COUNT_WINDOW(1)
  FROM motor_status
  STREAM_OPTIONS(PRE_FILTER(running = 0))
  INTO motor_stop_report
  AS SELECT _twstart AS stop_time, AVG(current) AS avg_current
     FROM d1
     WHERE ts >= _twend - 5m AND ts < _twend;
```

Suppose `d1` records 6, 10, and 0 A at 14:00, 14:03, and 14:05. The motor stops at 14:05, so `_twend` is 14:05. The query includes 14:00 and excludes the 0 A stop reading. The average is (6 + 10) ÷ 2 = 8 A.

Triggering on a meter that reports once a second would reread five minutes of data every second. For a one-minute report, use a [time window](interval.md).

### Send one average per ten qualifying readings {#notify-batch}

Count each meter separately and accept only positive current readings. Send an average after each batch of ten without writing a result table. Use `%%trows` for the ten readings that triggered this notification.

```sql
CREATE STREAM meter_ten_readings COUNT_WINDOW(10)
  FROM meters PARTITION BY tbname
  STREAM_OPTIONS(CALC_NOTIFY_ONLY | PRE_FILTER(current > 0))
  NOTIFY('ws://localhost:8080/notify') ON (WINDOW_CLOSE)
  AS SELECT _twstart AS ts, AVG(current) AS avg_current
     FROM %%trows;
```

Suppose a meter reports 1 through 10 A with an extra 0 A reading in between. `PRE_FILTER` excludes the zero. The tenth positive reading yields a notification with `avg_current` equal to 5.5 A.

**Why keep `%%trows` here?** Suppose the stream has processed readings of 1 through 5 A. A delayed 100 A reading arrives with a timestamp between the first two samples. The meter then reports 6 through 10 A. With a step of 10, this count window ignores the late reading. `%%trows` still contains ten readings averaging 5.5 A. A time-range query against the subtable would include 100 A even with `current > 0`, giving (55 + 100) ÷ 11 ≈ 14.09 A. If the report needs late readings, check [how count windows handle them](../processing/late-data.md).

[Full CREATE STREAM syntax](../reference/create-stream.md)

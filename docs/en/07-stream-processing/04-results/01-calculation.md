---
title: "Calculation Queries and Input Rows"
toc_max_heading_level: 4
---

The query after `AS` determines what to calculate at each trigger. The trigger table determines when to run it. The query can read that table or a different table, even in another database.

| Required result | Calculation input |
| --- | --- |
| Window bounds or the trigger window's row count | Select [placeholders](02-placeholders.md) directly and omit the query's `FROM` |
| Current readings for this meter during a known period | Group the trigger by `tbname` and query `FROM %%tbname` with time bounds |
| Data from another table | Specify the table, device and time range. Apply [TABLE(TIME_ALIGN(...))](../01-sources/03-time-align.md) separately in the query if needed |
| New arrivals between scheduled triggers | Use [FROM %%trows](../05-performance.md#arrivals) when the source lacks a write timestamp |

## Return a row from trigger information alone {#no-from}

To record the start, end and sample count each time the voltage rises above 250 V and returns to normal, use the window information directly. Only the trigger needs `FROM meters`.

```sql
CREATE STREAM voltage_log
  EVENT_WINDOW(START WITH voltage > 250 END WITH voltage <= 250)
  FROM meters PARTITION BY tbname INTO voltage_events
  AS SELECT _twstart AS ts, _twend AS recovery_time, _twrownum AS samples;
```

A meter reports 253, 255 and 249 V. The 249 V reading closes the event. The query returns one row with `samples` equal to 3. Appending `WHERE _twrownum >= 4` would give zero rows for this event.

- A query without `FROM` can use constants and placeholders available for this trigger. Referencing a source column such as `current` requires a query source. Queries without `FROM` do not support `CLIENT_VERSION()`, `CURRENT_USER()`, `SERVER_STATUS()`, `SERVER_VERSION()` or `DATABASE()`.
- To write to a [result table](03-output-tables.md), the first column must be a `TIMESTAMP`. An incorrect type prevents stream creation. Rows with a `NULL` timestamp are discarded at runtime. If a `JOIN` or `GROUP BY` produces multiple rows for the same timestamp in one table, use a unique [composite key](../05-performance.md#output-keys) to preserve them.

## Which rows can a calculation see after filtering? {#input-after-filter}

In the [meter self-test example](../01-sources/01-trigger-source.md#valid-readings), one minute contains 8, 40, and 12 A. Only the middle reading comes from a self-test. `PRE_FILTER(voltage > 0)` excludes the 40 A reading before window evaluation. The calculation selects the meter with `%%tbname` and applies the time bounds and `AND voltage > 0` to average 8 A and 12 A, giving 10 A.

A technician may want self-tests to count toward the average without affecting trigger evaluation. Keep `PRE_FILTER` and apply **only the time bounds** in the subtable query. The diagram compares this query with using the trigger rows in `%%trows`.

![The trigger rows are 8 and 12 A, averaging 10 A. A subtable query with only time bounds also includes 40 A, giving 20 A.](../../assets/stream-filter-input.svg)

```sql
CREATE STREAM meter_all_current INTERVAL(1m)
  FROM meters PARTITION BY tbname
  STREAM_OPTIONS(PRE_FILTER(voltage > 0))
  INTO all_readings
  AS SELECT _twstart AS ts, AVG(current) AS avg_current
     FROM %%tbname WHERE ts >= _twstart AND ts < _twend;
```

The result in `all_readings` is (8 + 40 + 12) ÷ 3 = 20 A. The placeholder `%%tbname` selects the table. The query's `WHERE` clause selects the rows. The source query does not inherit the `PRE_FILTER` condition.

## LOW_LATENCY_CALC {#low-latency-calc}

By default, when many meters recover together the system can batch the close calculations or notifications. A daily report can usually tolerate the wait. For a console that needs each recovery promptly, specify `LOW_LATENCY_CALC` in `STREAM_OPTIONS`. Processing triggers individually can require more resources.

This option only affects the wait after a trigger. If opening requires two consecutive readings above 250 V, the first reading still cannot open the window.

## FORCE_OUTPUT {#force-output}

Each time the voltage returns to normal after exceeding 250 V, report the first non-null current reading taken above 300 V. The operator also needs a record of events that never reached that threshold.

```sql
CREATE STREAM voltage_peaks
  EVENT_WINDOW(START WITH voltage > 250 END WITH voltage <= 250)
  FROM meters PARTITION BY tbname
  STREAM_OPTIONS(FORCE_OUTPUT)
  INTO peak_readings
  AS SELECT _twstart AS ts, FIRST(current) AS amps
     FROM %%tbname
     WHERE ts >= _twstart AND ts <= _twend AND voltage > 300;
```

| One event on a meter | Default | With `FORCE_OUTPUT` |
| --- | --- | --- |
| 252, 255, 249 V | No row | One row with the event start in `ts` and `NULL` in `amps` |
| 260, 301, 249 V with 12 A at 301 V | One row with 12 A in `amps` | The same row with 12 A |

`FORCE_OUTPUT` supplies a row only when a trigger runs a query that returns no rows. Constants and values fixed for this trigger, such as `_twstart`, are retained. Other columns are `NULL`. To store the row, use a first column that yields a timestamp even without input rows, such as `_twstart`. In a time window, a trigger skipped by [IGNORE_NODATA_TRIGGER](../03-processing/01-trigger-events.md#ignore-nodata-trigger) produces no such row.

## Choose the calculation input

Check what the end time represents. A 10:00 window in `INTERVAL(1m)` excludes 10:01:00, so use `ts < _twend`. When the end is the timestamp of the last reading to include, use `ts <= _twend`.

The following calculation uses an event window on `meters` partitioned by `tbname`. The average for each meter includes the reading that closes the window, so the query uses `ts <= _twend`.

```sql
AS SELECT _twstart AS ts, AVG(current) AS avg_current
   FROM %%tbname WHERE ts >= _twstart AND ts <= _twend
```

[Stream SQL Performance Guide](../05-performance.md)

[Full CREATE STREAM syntax](../07-reference/01-create-stream.md)

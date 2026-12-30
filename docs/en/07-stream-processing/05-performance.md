---
title: "Stream SQL Performance Guide"
toc_max_heading_level: 4
---

<span id="designing-streams">A workshop has 1,000 meters, each reporting once per second. The operator wants the average current for each meter every minute.</span> The stream receives 60,000 readings per minute, but the report needs just 1,000 rows. Computing once when each minute closes can save work compared with updating the same report on every reading.

Decide **which readings belong in each result, when to deliver it, and whether late readings must correct it**. The examples use the `meters` supertable from this chapter. See the [table definition and test data](#compare-inputs) and [SQL generation rules](#sql-generation) below.

| Requirement | Where to start |
| --- | --- |
| Notify an operator when voltage returns to normal | [Send a window-close event without a calculation query](#event-only) |
| Record window boundaries or the window's own row count | [Use placeholders and omit `FROM` in the calculation](#window-info) |
| Average current per meter and minute by sample time | [Prefer `%%tbname` with window time bounds](#window-rows) |
| Exclude meter self-tests from the minute average | [Add a voltage condition to the subtable query](#filtered-readings) |
| Report new arrivals between scheduled triggers, including delayed uploads | [Use `%%trows` to select the readings that arrived](#arrivals) |
| Average only the ten readings accepted by a count window | [Use `%%trows` to exclude late readings ignored by the window](02-triggers/08-count.md#notify-batch) |
| Read another table or time range | [Restrict the query to the relevant devices and timestamps](#read-range) |
| Save only the final value for each minute | [Keep the default close event and skip interim updates](#frequency) |
| Report by meter or by workshop | [Choose the grouping and check the output key](#group-output) |
| Deliver alerts sooner | [Distinguish time spent waiting for a close from scheduling delay](#latency) |
| Process new writes only, or accept only recent corrections | [Limit backfill and recalculation](#history-recalc) |

## What drives stream processing cost? {#cost}

<span id="reduce-work-for-the-requested-result">Even with the same write rate, streams can differ in how often they trigger, how much data each calculation reads, and how many rows or notifications they deliver.</span>

![In one minute, 1,000 meters send 60,000 readings. Each meter has 60 readings and produces one average, for a total of 1,000 output rows.](../assets/stream-perf-cost.svg)

Suppose every meter reports continuously. The stream partitions by `tbname`, uses nonoverlapping windows, and calculates only on close. There is no backfill or recalculation. Once all meters have advanced into the next minute, count the windows that closed for the previous full minute.

| Trigger           | When each meter produces a result | Window closes per minute across all meters |
| ----------------- | --------------------------------- | ------------------------------------------ |
| `INTERVAL(1m)`    | Once per minute                   | 1,000                                      |
| `INTERVAL(10s)`   | Every 10 seconds                  | 6,000                                      |
| `COUNT_WINDOW(1)` | On each reading                   | 60,000                                     |

Switching from ten-second to one-minute intervals cuts the number of window closes by a factor of six. Calculation time may fall by a different proportion. **If the operator needs a result every 10 seconds, a one-minute report misses that requirement.**

Even for the same 1,000 closes, recording a start time, averaging 60 readings, and joining another table require different amounts of work. Backfill and corrections can also make the stream process earlier readings again.

## How to read less data per calculation {#read-less}

### Send an event without a calculation query {#event-only}

After voltage exceeds 250 V, the operator only wants a message when it falls back to 250 V or below. The [window-close event](04-results/05-notification-payload.md) already identifies the meter and the window boundaries. Omit both `AS SELECT` and `INTO`. Replace the WebSocket URL with an endpoint accessible to the stream processing node.

```sql
CREATE STREAM meter_recovery_notice
  EVENT_WINDOW(START WITH voltage > 250 END WITH voltage <= 250)
  FROM meters
  PARTITION BY tbname
  NOTIFY('ws://localhost:8080/notify') ON (WINDOW_CLOSE);
```

### Omit `FROM` when the calculation needs only window information {#window-info}

<span id="output-window-boundaries">If technicians need to look up when each high-voltage period began and ended, save the window boundaries in a table.</span>

```sql
CREATE STREAM meter_overvoltage
  EVENT_WINDOW(START WITH voltage > 250 END WITH voltage <= 250)
  FROM meters
  PARTITION BY tbname
  INTO meter_overvoltage_periods
  AS
    SELECT
      _twstart AS start_time,
      _twend AS end_time;
```

Keep `FROM meters` so the trigger can detect voltage changes. The calculation takes `_twstart` and `_twend` directly from the trigger. For readings of 253, 254, and 243 V, this query returns one row. Adding `FROM %%trows` produces three rows with identical boundaries, one per reading. Writes to the same key can leave a single visible row in the table.

#### Compare two ways to count samples {#count-samples}

<span id="compare-two-ways-to-count-samples">To count the samples in each run of normal or high voltage, use `_twrownum` when the window's count answers the question.</span> The expression `voltage > 250` distinguishes the two states. A change closes the previous window.

```sql
CREATE STREAM meter_state_count
  STATE_WINDOW(voltage > 250)
  FROM meters
  PARTITION BY tbname
  INTO meter_state_counts
  AS
    SELECT
      _twstart AS ts,
      _twrownum AS samples;
```

For comparison, the following stream passes the window's rows to the calculation and counts them with `COUNT(*)`.

```sql
CREATE STREAM meter_state_count_rows
  STATE_WINDOW(voltage > 250)
  FROM meters
  PARTITION BY tbname
  INTO meter_state_row_counts
  AS
    SELECT
      _twstart AS ts,
      COUNT(*) AS samples
    FROM %%trows;
```

![The readings at 0 and 1 seconds form a normal window. The readings at 4 and 5 seconds form a high-voltage window. Both queries return 2 for each. The next window starts at 8 seconds.](../assets/stream-perf-count.svg)

For the [five readings in the state window example](02-triggers/06-state.md#extend), both tables contain two rows. The windows start at 0 and 4 seconds and both have `samples` equal to 2. The reading at 8 seconds closes the high-voltage window and belongs to the new normal window.

Check the definition of the count before making this change. For example, if one of three readings has a `NULL` current, `COUNT(current)` returns 2 while `COUNT(*)` returns 3. An event window that requires confirmation before closing can also give different counts. In the [example with two consecutive low temperatures](02-triggers/07-event.md#count-confirmed-close), `_twrownum` is 3 and `COUNT(*) FROM %%trows` is 4. Keep `COUNT(*)` to count all four rows supplied to the query.

### For per-meter averages, start with the subtable and time range {#window-rows}

<span id="can-the-calculation-skip-a-table-read">For each meter and minute, first decide whether the average depends on when the meter sampled a reading or when the reading arrived.</span> Prefer `FROM %%tbname` when the meter, sample time, and filters identify all the readings you need. The following query partitions the trigger by `tbname` and uses `ts >= _twstart AND ts < _twend` to include the start of the `INTERVAL` window and exclude its end.

```sql
CREATE STREAM meter_avg_source
  INTERVAL(1m)
  FROM meters
  PARTITION BY tbname
  INTO meter_source_report
  AS
    SELECT
      _twstart AS ts,
      AVG(current) AS avg_current
    FROM %%tbname
    WHERE ts >= _twstart
      AND ts < _twend;
```

The next query uses `%%trows` to average only the readings collected for this trigger.

```sql
CREATE STREAM meter_avg_input
  INTERVAL(1m)
  FROM meters
  PARTITION BY tbname
  INTO meter_input_report
  AS
    SELECT
      _twstart AS ts,
      AVG(current) AS avg_current
    FROM %%trows;
```

**When both queries select the same readings, prefer `%%tbname` with time bounds.** In the [32-meter comparison](#measurements), both reports produced the same 320 rows. Reading the subtables reduced calculation time for the batch, but the full report was available only about 0.7 seconds sooner. For your own report, check the rows first, then measure the time from the start of ingestion until all results are available.

#### Query a subtable after pre-filtering {#filtered-readings}

A meter reports 8, 40, and 12 A in one minute. The 40 A reading comes from a self-test marked by a voltage of 0 V. To exclude self-tests from both window evaluation and the average, filter the trigger input and the subtable query. In `meter_avg_source`, add `STREAM_OPTIONS(PRE_FILTER(voltage > 0))` before `INTO` and replace the calculation's `FROM` and `WHERE` clauses with the following.

```sql
FROM %%tbname
WHERE ts >= _twstart AND ts < _twend
  AND voltage > 0;
```

**A subtable query is still the preferred choice with `PRE_FILTER`.** The trigger applies `PRE_FILTER` before evaluating the window, so `%%trows` contains only the readings that pass. An explicit source query uses its own `WHERE` clause and does not inherit the trigger filter. To exclude self-tests only from the average, the query filter alone is enough.

Compare the two streams above using the [four test readings](#compare-inputs). All readings arrive in order after stream creation, with no updates or deletes before the calculation.

| Trigger filter for both streams | Conditions on `%%tbname` | Mean with `%%tbname` | Mean with `%%trows` |
| --- | --- | --- | --- |
| None | Time bounds only | 20 A | 20 A |
| `PRE_FILTER(voltage > 0)` | Time bounds plus `AND voltage > 0` | 10 A | 10 A |
| `PRE_FILTER(voltage > 0)` | Time bounds only, including the 40 A reading | 20 A | 10 A |

If rows already exist at stream creation, the [first window's average](#backfill) can differ even with matching filters. See [Trigger Sources and Pre-filtering](01-sources/01-trigger-source.md#valid-readings) for the full SQL. Check both row counts and averages, as in this [example with matching counts and different averages](#filtered-batch).

### Report new arrivals from a gateway {#arrivals}

When a gateway reconnects, it uploads readings collected while offline. Every 15 seconds, an operator wants the count and average current of all valid readings **written since the previous trigger** for each meter, including delayed uploads.

The `INTERVAL` streams above group readings by sample time even when the query uses `%%trows`. The `meters` table stores only the sample time `ts`. Filtering on `ts` for the last 15 seconds misses older readings uploaded during that period. Use `PERIOD(15s)` to schedule the calculation and `%%trows` to select the readings written between triggers that passed the filter.

```sql
CREATE STREAM meter_arrival_current PERIOD(15s)
  FROM meters PARTITION BY tbname
  STREAM_OPTIONS(PRE_FILTER(voltage > 0) | IGNORE_NODATA_TRIGGER)
  INTO meter_arrival_report
  AS SELECT CAST(_tlocaltime / 1000000 AS TIMESTAMP) AS report_time,
            COUNT(*) AS samples, AVG(current) AS avg_current
     FROM %%trows;
```

This example uses a millisecond-precision database and converts `_tlocaltime` from nanoseconds to milliseconds for the report timestamp. `IGNORE_NODATA_TRIGGER` skips the trigger if there are no new writes.

Suppose the two triggers fire at 10:00:00 and 10:00:15. Both meters sampled 8 A at 09:58, 12 A at 09:59, and 16 A at 10:00:01. Different readings arrived late for each meter.

| Meter | Already stored at 10:00:00 | Delayed upload | On-time reading | Result at 10:00:15 |
| --- | --- | --- | --- | --- |
| `d1` | 8 A | 12 A | 16 A | 2 readings, mean 14 A |
| `d2` | 12 A | 8 A | 16 A | 2 readings, mean 12 A |

Filtering the source by sample time over those 15 seconds returns only 16 A for both meters. Moving the start back to 09:58 includes earlier arrivals as well, giving both meters a mean of 12 A. The sample times alone cannot tell you which older reading arrived during this period.

`PERIOD` requires a trigger table to use `%%trows`. Window triggers support `%%trows` only with the default close event or `WINDOW_CLOSE` alone. See [trigger placeholders](04-results/02-placeholders.md) for other restrictions.

### Restrict explicit reads by device and time {#read-range}

- **Which meter?** With a trigger partitioned by `tbname`, `FROM %%tbname` selects the current subtable. Replacing it with `FROM meters` and keeping only a time predicate includes other meters. For another supertable, filter on a device identifier shared by both tables.
- **Which timestamps?** For the five minutes before a motor stops at 14:05, include 14:00 and exclude 14:05. If the stop opens the event window, use `ts >= _twstart - 5m AND ts < _twstart`. To include the recovery reading in the voltage example, use `ts >= _twstart AND ts <= _twend`.
- **Which columns?** If the report needs only average current, return `AVG(current)` instead of sending all columns downstream. For a cross-table calculation, check that the other table already has the necessary readings when the stream triggers.

**Can a per-reading alarm use the latest row?** Suppose the limit is 80 and the device writes 90 and 70 in one batch. `COUNT_WINDOW(1)` triggers twice, but 70 may already be the latest value when both queries run. An unbounded `LAST(vol)` can miss the first alarm. With one reading per timestamp and triggers partitioned by `tbname`, use `FROM %%tbname WHERE ts = _twend` to read the row that triggered each check. See the [adjustable alarm threshold example](06-operations/05-schema-and-compatibility.md#dynamic-threshold).

### Apply filters at the right stage {#filter}

| What to exclude | Where to filter | Effect |
| --- | --- | --- |
| Self-tests that should never open or close a window | `PRE_FILTER(voltage > 0)` | Neither the trigger nor `%%trows` sees these rows. A source query can still read them. See [Calculation Queries and Input Rows](04-results/01-calculation.md#input-after-filter) |
| Self-tests excluded from both trigger evaluation and the source query's average | `PRE_FILTER(voltage > 0)` and [`AND voltage > 0` in the query](#filtered-readings) | Both stages exclude self-tests |
| Self-tests only when computing the mean | `WHERE` in an explicit source query | Window boundaries stay the same. A query using only `FROM %%trows` cannot take a direct `WHERE` clause |
| Notifications for averages at or below 20 A | `WHERE avg_current > 20` in the `NOTIFY` clause | The calculation still runs. If the stream also writes a table, it saves results even when it sends no notification |

For example, adding `PRE_FILTER(voltage > 250)` to the recovery alert would discard the recovery reading itself. The original close condition could never match. See [notification conditions and filter examples](04-results/04-notifications.md#notify-where).

## How to avoid unnecessary calculations {#frequency}

### Match the trigger to the reporting schedule

For an hourly report, choose the trigger based on what should cause the update.

- To refresh a daily report on the hour by the system clock, use `PERIOD(1h)`. A trigger table is optional unless you need to group by that table or use `%%trows`.
- To update a daily running total each time the readings advance by another hour of event time, consider standalone `SLIDING(1h)`.
- To report on the readings in each hour separately, use `INTERVAL(1h)`.

See the [trigger comparison](02-triggers/01-comparison.md) for count, state, and event triggers.

**Window length and update frequency are separate choices.** Consider a workshop that needs the average current over five minutes.

| Report                                                | Trigger                    | Windows that include the 10:04:30 reading                      |
| ----------------------------------------------------- | -------------------------- | -------------------------------------------------------------- |
| One row every five minutes for nonoverlapping periods | `INTERVAL(5m)`             | Only the window starting at 10:00                              |
| A fresh five-minute average every minute              | `INTERVAL(5m) SLIDING(1m)` | Five windows starting at 10:00, 10:01, 10:02, 10:03, and 10:04 |

![The reading at 10:04:30 falls in one fixed window or in five overlapping windows. Each window is five minutes long.](../assets/stream-perf-overlap.svg)

For a continuous series of complete windows, a shorter slide means that each reading contributes to more windows. Choose a one-minute slide when the report needs that frequency.

### Produce only the results you need

- **One result at the end of each high-voltage period.** Keep the default close event. `EVENT_TYPE(WINDOW_OPEN | WINDOW_CLOSE)` triggers both when the period starts and when it ends. Request the open event if operators also need an alert at the start.
- **Updates during a long high-voltage period.** With `MAX_DELAY(5s)`, an open window can produce interim results every five seconds of processing time. If each write uses the same key, the table may still show only one row. See [multiple triggers in one window](03-processing/01-trigger-events.md#max-delay).
- **Several metrics in the same report.** When the input rows, groups, trigger events, and output keys match, compute `AVG(current)` and `MAX(current)` in the same query to avoid running a separate stream for the second metric.
- **No report for empty periods.** For `INTERVAL`, standalone `SLIDING`, and `PERIOD` with a trigger table, consider [`IGNORE_NODATA_TRIGGER`](03-processing/01-trigger-events.md#ignore-nodata-trigger). Keep empty periods if operators rely on them to detect silent devices.

## How to group and deliver results {#group-output}

### Group by what the report measures

In one workshop, meter `d1` reports 8 A at 10:00:10 and 12 A at 10:00:40. Meter `d2` reports 40 A at 10:00:20. Both send another reading at 10:01:00. Consider three reports that use `INTERVAL(1m)` and `AVG(current)`.

| Report                                   | Trigger partition                                               | Result                                              |
| ---------------------------------------- | --------------------------------------------------------------- | --------------------------------------------------- |
| Average for each meter                   | `PARTITION BY tbname`                                           | Two rows, 10 A and 40 A                             |
| Average of all readings in each workshop | `PARTITION BY groupId`, where `groupId` identifies the workshop | One row, (8 + 12 + 40) ÷ 3 = 20 A                   |
| Average of all readings in the plant     | No partition clause                                             | Includes other workshops if they also send readings |

Averaging the two meter averages gives (10 + 40) ÷ 2 = 25 A. That gives each meter equal weight. To give each reading equal weight and get 20 A, [partition by workshop](01-sources/02-grouping.md#meter-or-shop) directly. State, event, and count windows on a supertable require partitioning by `tbname`, so the workshop partition does not apply to those windows.

With `PARTITION BY tbname` and `FROM %%tbname`, the query already reads a single meter's data. There is no need to group by meter again. Consider `GROUP BY` only if the report needs separate groups within that meter's readings. When querying other tables, still restrict the device and time range.

### Keep distinct results separate and update the right row {#output-keys}

By default, groups write to separate subtables. Both `d1` and `d2` can write a result for 10:00. With many groups this creates many subtables. Before using `OUTPUT_SUBTABLE` to share a subtable, check the [output table key](04-results/03-output-tables.md).

- If two meters write to the same table using 10:00 as the only key, one result overwrites the other. To keep both, use the meter identifier as the second column and declare it as a `COMPOSITE KEY`. The combination must be unique.
- A correction to the same meter and window should reuse the original key. If recalculation changes the end time, using `_twend` as the primary timestamp can add another row. Use `_twstart` when the start is stable. TDengine discards result rows whose primary timestamp is `NULL`.
- Notifications do not overwrite earlier messages. A receiver that needs only the latest value should recognize repeated messages and corrections for the same window.

For example, all meters in one plant can share the `plant_1_report` subtable. The plant name is a tag for the entire subtable. The meter name is the second key column in each row.

Keep the default table retention policy for shared outputs. Enabling [DELETE_OUTPUT_TABLE](03-processing/03-updates-deletes.md#delete-output-table) can cause the entire `plant_1_report` table, including the results for `d2`, to be dropped when `d1` is retired.

```sql
CREATE STREAM meter_shared
  INTERVAL(1m)
  FROM meters
  PARTITION BY tbname
  INTO meter_shared_report
    OUTPUT_SUBTABLE('plant_1_report') (ts, meter_name COMPOSITE KEY, avg_current)
    TAGS (plant VARCHAR(16) AS 'plant_1')
  AS
    SELECT
      _twstart AS ts,
      %%tbname AS meter_name,
      AVG(current) AS avg_current
    FROM %%tbname
    WHERE ts >= _twstart
      AND ts < _twend;
```

With the two meters above, the subtable keeps both the 10 A result for `d1` and the 40 A result for `d2` at 10:00. Correcting the 12 A reading from `d1` to 16 A updates only that meter's row after recalculation. Its average becomes 12 A and the result for `d2` stays at 40 A.

### Send a calculated result without saving it {#notify-only}

Suppose operators need a notification only when a meter's average current for the minute exceeds 20 A. Unlike the [voltage recovery alert](#event-only), this requires a calculation. Use `CALC_NOTIFY_ONLY` to send the result without writing a table.

```sql
CREATE STREAM meter_current_notice
  INTERVAL(1m)
  FROM meters
  PARTITION BY tbname
  STREAM_OPTIONS(CALC_NOTIFY_ONLY)
  NOTIFY('ws://localhost:8080/notify') ON (WINDOW_CLOSE) WHERE avg_current > 20
  AS
    SELECT
      _twstart AS ts,
      AVG(current) AS avg_current
    FROM %%tbname
    WHERE ts >= _twstart
      AND ts < _twend;
```

An average of 25 A produces a notification, while 12 A does not. The stream calculates both averages. To keep a complete minute report as well, remove [`CALC_NOTIFY_ONLY`](04-results/04-notifications.md#calc-notify-only) and specify `INTO`.

To look up qualifying alarms later, combine `CALC_NOTIFY_ONLY` with [NOTIFY_PERSIST](04-results/06-notification-persistence.md). Each match adds write and storage costs in the notification database. Omit persistence when you only need live delivery.

## How to balance latency and resource use {#latency}

Find out where the delay occurs. For example, if the reading that confirms voltage recovery has not arrived, faster scheduling cannot confirm recovery any sooner.

| What is the stream waiting for? | Option to consider | Tradeoff |
| --- | --- | --- |
| Late readings | Set [`WATERMARK`](03-processing/02-late-data.md#watermark) according to typical delays in each group | A larger allowance usually delays results. The watermark advances with event time, so it does not advance with the clock when input stops |
| An open window whose progress matters | Request interim results with `MAX_DELAY` | More triggers, each reporting only the progress so far |
| Scheduling after the event has triggered | Use `STREAM_OPTIONS(LOW_LATENCY_CALC)` for time-sensitive work | Starting calculations sooner after each trigger leaves fewer opportunities to process windows together and may require more resources |

![The same three windows close at the same times. Default scheduling can batch the work. Low-latency scheduling starts work as soon as possible after each close.](../assets/stream-perf-latency.svg)

Use default scheduling for routine reports. [`LOW_LATENCY_CALC`](04-results/01-calculation.md#low-latency-calc) leaves the close condition unchanged and cannot guarantee delivery within a fixed number of milliseconds. To measure the operator's wait, also record when the message reaches the receiver.

## How to limit backfill and recalculation {#history-recalc}

Before importing delayed readings into an existing subtable, decide when reports need to reflect them. If corrections can wait, use [archive writes](03-processing/04-history.md#archive-writes) to avoid repeated out-of-order recalculations. Recalculate the affected period once after reviewing the import.

### Backfill only the history the report needs {#backfill}

Omit both history options if only new writes should trigger calculations. To backfill a December report, `STREAM_OPTIONS(FILL_HISTORY('2026-12-01 00:00:00'))` includes readings from midnight on December 1 and usually prioritizes live data. Choose `FILL_HISTORY_FIRST` if historical processing must finish first. Specifying a history option without a start time includes all available history. `PERIOD` supports neither option.

**Even without backfill, an explicit source query still reads older rows that match its predicates.** In the 10:02 minute, a meter reports 20 A before stream creation, then a 40 A self-test and a normal 22 A reading after creation. Both [minute-average streams](#filtered-readings) use `PRE_FILTER(voltage > 0)`, and the subtable query also specifies `AND voltage > 0`. Both exclude the self-test, but the first window has different results.

- For all valid readings sampled during the minute, `%%tbname` returns 20 A and 22 A, giving a mean of 21 A.
- For valid readings received only after stream creation, `%%trows` returns just 22 A in this example.

For count windows, check the slide as well. With two readings before creation and `FILL_HISTORY_FIRST`, `COUNT_WINDOW(3, 1)` can combine those readings with the first live reading. In this example, `COUNT_WINDOW(3)` starts counting again with live data. See [how historical and live data meet](03-processing/04-history.md#history-minute).

### Reduce out-of-order writes and decide which corrections matter {#corrections}

Write readings in timestamp order within each trigger group whenever possible. Late inserts and updates can require TDengine to recalculate earlier windows. Preserve the ability to apply corrections if they affect billing.

| Requirement | How to handle it |
| --- | --- |
| Accept recent corrections but stop revising older results automatically | Set `EXPIRED_TIME`. When used with `WATERMARK`, it must be strictly greater than the watermark interval |
| Leave processed periods unchanged on a live dashboard | `IGNORE_DISORDER` ignores both out-of-order inserts and updates in the processed range |
| Correct reports after deleting erroneous readings | Enable [`DELETE_RECALC`](03-processing/03-updates-deletes.md#delete-recalc) on supported windows. Count windows require a slide of 1 |

For example, with `WATERMARK(10s)` and `EXPIRED_TIME(30s)`, a meter's latest sample is at 10:01:00 and the stream has processed data through 10:00:50. A correction for 10:00:20 has expired, while one for 10:00:21 can still trigger recalculation. With `IGNORE_DISORDER` as well, the stream ignores both corrections. See [three late readings](03-processing/02-late-data.md#ignore-disorder).

These options control how the stream responds to writes. They do not delete source readings. Count windows with a slide other than 1 already ignore out-of-order inserts and updates. If corrections are essential, verify that the window supports them.

## How to verify an optimization {#verify}

### Check the window boundary and average with four readings {#compare-inputs}

Create a meter in an empty test database. This example assumes a consistent time zone and dates within your database's retention period.

```sql
CREATE STABLE meters (
  ts      TIMESTAMP,
  current FLOAT,
  voltage INT,
  phase   FLOAT
) TAGS (
  groupId  INT,
  location BINARY(24)
);

CREATE TABLE d1
  USING meters
  TAGS (1, 'A.Shop1.Line1');
```

Run both [one-minute average stream definitions](#window-rows) as shown in the same database. Use the [metrics query](#check-metrics) to confirm that `meter_avg_input` and `meter_avg_source` both have status `Running`, then insert the readings.

```sql
INSERT INTO d1
VALUES ('2026-01-01 10:00:10', 8, 230, 0.4)
       ('2026-01-01 10:00:20', 40, 0, 0.4)
       ('2026-01-01 10:00:40', 12, 235, 0.4)
       ('2026-01-01 10:01:00', 60, 240, 0.4);
```

The reading at 10:01:00 closes the preceding window and belongs to the next minute. Once the results have been written, sort both tables by meter name (`tag_tbname`) and window start (`ts`) to compare the averages row by row.

```sql
SELECT
  tag_tbname,
  ts,
  avg_current
FROM meter_input_report
ORDER BY tag_tbname, ts;

SELECT
  tag_tbname,
  ts,
  avg_current
FROM meter_source_report
ORDER BY tag_tbname, ts;
```

Both tables should have one row for meter `d1`, with a window start of 10:00:00 and an average of 20 A. The 60 A reading at the boundary makes an error easy to spot. With `ts <= _twend`, the source query would return (8 + 40 + 12 + 60) ÷ 4 = 30 A.

### Compare the same workload {#measure}

Scale the test to 32 meters. Start on a minute boundary and take one reading per second for ten minutes, alternating between 8 and 12 A. Write one more reading per meter at the start of the next minute. This gives 32 × (600 + 1) = 19,232 input rows. Use the queries above to check the results. Expect 10 rows per meter, 320 rows in total, with an average of 10 A in every row.

Run each form separately on the same version, nodes, and database configuration. Keep grouping, write order, batch size, write rate, and trigger events the same. Compare runs at the same point in event time. To assess sustained throughput, keep writing over several measurement periods and exclude the effects of stream creation, initial output subtable creation, and backfill.

### Identify the bottleneck with stream metrics {#check-metrics}

Run this query in the database that contains the streams. If you use separate test databases, run it in each one.

```sql
SELECT
  stream_name,
  status,
  realtime_lag_ms,
  input_rows_per_sec_1m,
  output_rows_per_sec_1m,
  runner_result_latency_avg_1m_ms,
  history_progress_pct
FROM information_schema.ins_streams
WHERE db_name = DATABASE()
  AND stream_name IN ('meter_avg_input', 'meter_avg_source');
```

| Question | What to check |
| --- | --- |
| Can the stream keep up? | Confirm that `status` is `Running`. If `realtime_lag_ms` keeps growing at a steady write rate, the stream is falling further behind |
| Do different input and output rates mean data was lost? | `input_rows_per_sec_1m` and `output_rows_per_sec_1m` measure accepted inputs and successfully delivered results. A minute average combines many readings into one row. Check for missing results by meter and window |
| How long does a window take to calculate on average? | `runner_result_latency_avg_1m_ms` measures the average time from the start of processing to result formation per window. It excludes the wait before processing starts. [Measure report availability separately](#measurements) |
| Is backfill still running? | Check `history_progress_pct` when backfilling. Compare live processing separately from backfill |

**Why can the input rate be zero after a write?** The two streams above can use timestamp ranges to close a window without checking each current value. In this case, `input_rows_per_sec_1m` can be zero even when the report contains results. Check successful writes at the producer or count the source rows to verify the write volume.

Metrics with `1m` cover the last complete 60 seconds. A short burst of input and its output may fall into different reporting periods. A `NULL` value does not mean zero. For alerts, also measure the time from writing the input to receiving the notification. See [stream metrics](06-operations/06-metrics.md).

### How long does it take to see the full report? {#measurements}

In the [32-meter report](#measure), the first row can appear while other meters still have results pending. To measure how long the operator waits, **start timing at the first write and stop when all 320 rows are visible**. Then compare meter names, window start times, and average currents row by row.

The test used TDengine `v3.4.4.2.alpha.enterprise` on a single node with one snode and one vgroup in the test database. Each run used a fresh database with one stream. Once the stream was `Running`, each meter supplied one batch of 601 readings in timestamp order. The table shows the median of three runs for each configuration.

The test checked the result table about every 300 milliseconds and stopped timing when the expected row count first appeared. The table also shows batch calculation time from the server logs. This measures the time to process all windows in the batch, excluding any wait before calculation begins.

| Meters | Input                       | Report rows | Time to full report | Batch calculation time |
| ------ | --------------------------- | ----------- | ------------------- | ---------------------- |
| 1      | `%%tbname` with time bounds | 10          | About 6.4 s         | 37.7 ms                |
| 1      | `%%trows`                   | 10          | About 6.1 s         | 44.1 ms                |
| 32     | `%%tbname` with time bounds | 320         | About 6.2 s         | 156.5 ms               |
| 32     | `%%trows`                   | 320         | About 6.9 s         | 596.4 ms               |

With 32 meters, the subtable query reduced batch calculation time, but both queries took about 6 to 7 seconds to deliver the full report. Calculation accounts for only part of that wait. With one meter, the difference in report availability was about one polling interval, too small to tell which query would show the operator a result sooner.

Average latency per window can also be misleading. With 32 meters, `%%trows` had a lower median `runner_result_latency_avg_1m_ms` across three runs (51.2 ms versus 127.9 ms for the subtable query), yet the full report appeared later.

#### Both reports have 320 rows. Do the averages match? {#filtered-batch}

In a separate check with the same 32 meters, the readings at seconds 20 and 21 of each minute were self-tests at 0 V and 40 A. All streams used `PRE_FILTER(voltage > 0)`. This check covered results only. The timings above exclude it.

| Input                                           | Readings per meter per minute         | Report rows | Average in each row |
| ----------------------------------------------- | ------------------------------------- | ----------- | ------------------- |
| `%%tbname` with time bounds and `AND voltage > 0` | 58 normal readings                    | 320         | 10 A                |
| `%%trows`                                       | 58 normal readings                    | 320         | 10 A                |
| `%%tbname` with time bounds only                 | 58 normal readings and 2 self-tests   | 320         | 11 A                |

The last query omits the voltage filter. Including two 40 A self-test readings per minute changes the average to (58 × 10 + 2 × 40) ÷ 60 = 11 A. Checking only the row count would miss this error.

## Appendix A. Rules for generating efficient stream SQL {#sql-generation}

<span id="sql-generation-rules">Use these rules when writing, generating, or reviewing stream SQL.</span> The examples were verified on the [version used in the comparison](#measurements). Before generating SQL, confirm that the target version supports the syntax. Apply a rule only if its condition holds and its exceptions have been ruled out. When requirements are unclear, preserve the original inputs, delivery timing, and correction policy.

| ID | Condition | Preferred SQL | Exceptions and checks |
| --- | --- | --- | --- |
| [P01](#window-info) | Only window boundaries, the window's count, or constants are needed | Project `_twstart`, `_twend`, or `_twrownum` directly and omit the calculation `FROM` | Non-null counts, filtered counts, or confirmed closes may need the actual rows |
| [P02](#window-rows) | `INTERVAL` partitioned by `tbname`, with sample times and filters that identify the required readings | Prefer `FROM %%tbname WHERE ts >= _twstart AND ts < _twend` and add filters as needed | Check preexisting readings and later corrections before switching. Use `%%trows` when the source cannot identify [new arrivals](#arrivals) |
| [P03](#frequency) | Only the final value is needed | Keep the default `WINDOW_CLOSE` event and batch scheduling | Configure open alerts, interim results, or strict delivery targets separately |
| [P04](#group-output) | Each device needs independent results | `PARTITION BY tbname` | For workshop or plant reports, check which units and readings should have equal weight |
| [P05](#backfill) | Only new writes should trigger calculations | Omit `FILL_HISTORY` and `FILL_HISTORY_FIRST` | Check whether an explicit query includes older readings in the first window. For backfill, check the start time and transition to live input |
| [P06](#corrections) | Some or all late corrections can be discarded | Bound corrections with `EXPIRED_TIME`. Use `IGNORE_DISORDER` only if corrections to the entire processed range may be ignored | Reports that require corrections need recalculation support |
| [P07](#event-only) | Only notifications are needed | Omit the query for plain events. Use [`CALC_NOTIFY_ONLY`](#notify-only) for calculated notifications | Specify `INTO` if the report must also be saved |
| [P08](#read-range) | An explicit source query is necessary | Restrict the device, time range, and columns. Use `FROM %%tbname` for the current meter when partitioned by `tbname` | Avoid an unbounded latest-row query for per-reading checks. Check the window endpoint and data availability in other tables |
| [P09](#filter) | Some rows or notifications must be excluded | Use `PRE_FILTER` for trigger input. Repeat the predicate in the [query `WHERE` clause](#filtered-readings) to exclude the same rows from a source query. Use the notification `WHERE` to filter only notifications | Preserve readings needed to open and close windows |
| [P10](#output-keys) | Groups share a result subtable or corrections are allowed | Use a `COMPOSITE KEY` to keep multiple results for one timestamp. Reuse the original key for a correction | Check for null primary timestamps, key collisions, and keys that change during recalculation |

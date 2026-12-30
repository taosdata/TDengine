---
title: "Stream Processing"
toc_max_heading_level: 4
---

A **stream** is a rule you define once. An ordinary query runs each time you submit it. A stream runs whenever its conditions are met. TDengine can store results, send notifications, or do both.

<span id="motor-current-report">Each motor in a workshop has its own meter.</span> Operators want a report showing **the average current per motor per minute**. A stream keeps calculating and saving these averages even when no one has the report open.

![The 10:01:00 reading for motor 1 triggers the calculation for 10:00. Only 8 A and 12 A go into that average. The 20 A reading counts toward the next minute.](../assets/stream-overview.svg)

Motor 1 reports three readings in order. The **timestamp** of the third reading, 10:01:00, triggers the calculation for the previous minute. The stream averages the 8 A reading at 10:00:10 and the 12 A reading at 10:00:40 to get **10 A**. The third reading’s **current value** of 20 A counts toward the next minute.

Suppose the readings stop at 10:00:40. With the default settings in this example, the stream will still be waiting when the server clock reaches 10:01. It needs a reading from that meter with a timestamp of 10:01:00 or later.

<details>
<summary>Show the SQL for the per-motor minute average</summary>

This example uses `test.meters` from the quick start, with one subtable per meter. Assume you create the stream and wait for it to reach `Running` before writing the three readings in the figure.

```sql
USE test;

CREATE STREAM motor_current_1m INTERVAL(1m)
  FROM meters PARTITION BY tbname
  INTO motor_current_report
  AS SELECT _twstart AS minute_start, AVG(current) AS avg_current
     FROM %%tbname
     WHERE ts >= _twstart AND ts < _twend;
```

- `PARTITION BY tbname` groups readings by meter. `INTERVAL(1m)` divides each meter's readings into one-minute intervals.
- `%%tbname` refers to the current meter's subtable. The `WHERE` clause includes the window start (`_twstart`) and excludes the end (`_twend`), so `AVG(current)` averages only 8 A and 12 A.
- `INTO motor_current_report` saves the result in the table used by the report. `_twstart` gives the start of the minute, in this case 10:00:00.

If the subtable already contained readings for this minute when you created the stream, the query includes them. To include only new arrivals, see [Historical Data Processing](03-processing/04-history.md#history-minute).

</details>

:::note

TDengine introduced this stream processing model in `v3.3.7.0`. See the individual sections for feature-specific version requirements.

:::

## How streams work

### Trigger, calculation, and output

<span id="triggers-and-calculations">In the example above, the stream groups readings by meter and divides each group into one-minute intervals.</span> The minute from 10:00:00 up to but excluding 10:01:00 is one **time window**.

| Concept | Question | Report for motor 1 |
| --- | --- | --- |
| Trigger | When does each group trigger? | The 10:01:00 reading closes the 10:00 window. |
| Calculation | What does the stream calculate? | It averages 8 A at 10:00:10 and 12 A at 10:00:40. |
| Output | Where does the result go? | The result table stores the start time (10:00:00) and the average (10 A). |

The **trigger table** supplies the data that determines when the stream runs. Here, the meter readings come from the trigger table. You can filter readings before the stream evaluates the trigger.

This stream runs the calculation when a window closes. You can also trigger when a window opens or at both times. To run on the server clock, use a scheduled trigger, which needs no trigger table.

The data you need depends on the result you want. To record when a machine started and stopped, a query can use just the window boundaries. To find the average current while it ran, the query needs readings from that period. If you only want a notification when the machine stops, the stream can send the event without running a calculation query.

### Separate trigger and calculation sources

The report uses the same meter readings to decide when to calculate and to find the average. Now suppose you want **the average current in the five minutes before each motor stops**. The stop signal and the current readings often come from different tables.

A status table records a row each time a motor starts or stops. When motor 1 stops at 14:05:00, that row triggers a query. The query reads the meter data for **the same motor** from 14:00:00 up to but excluding 14:05:00. If the only readings in that period are 6 A and 10 A, the average is 8 A. The 0 A reading at the instant the motor stops does not count.

![The stop record for motor 1 in the status table triggers a query of the previous five minutes of meter readings. The stream can save the 8 A average, send it in a notification, or do both.](../assets/stream-trigger-calculation.svg)

Here, the status table is the **trigger table** and the meter readings are the **input to the calculation**. The query can select its own tables, columns, and time range. It can even read tables in another database. The stream can write results to a table, send them in notifications, or do both. See the [SQL for the five minutes before a stop](02-triggers/08-count.md#one-row).

## Use cases

| Goal | How a stream helps |
| --- | --- |
| Downsampling and tiered storage | Calculate the minimum, maximum, and average temperature each minute from readings taken every second. Keep raw readings for recent investigations and store minute summaries separately for longer-term analysis. |
| Reports and dashboards | Total each workshop's production every hour. A dashboard can read the totals without scanning production records on every refresh. |
| Alerts | Use successive temperature readings to send a notification when a motor has stayed above 80 °C for five minutes. |
| Equipment runtime | Use pump start and stop records to calculate the start time, end time, and duration of each run. |
| Time alignment | Align separately sampled DC voltage and current readings by time, then multiply them to calculate power. See [Virtual Tables and Time Alignment](01-sources/03-time-align.md). |

You can define these tasks in SQL in TDengine without deploying a separate stream processing system. Reports can often wait for a window to close. If a dashboard needs earlier updates, you can run the calculation several times per window at the cost of additional processing. When devices reconnect and send buffered readings, decide how long to wait and whether late readings should update existing results.

## Reading guide

<span id="in-this-chapter">To create your first stream and check the results</span>, follow the [Stream Processing](../04-quick-start/07-stream-processing.md) quick start. That example also shows how to process existing data and get results before a window closes.

| Question | Where to look |
| --- | --- |
| Which readings trigger the stream? Do I need one stream per device? | [Trigger Sources and Pre-filtering](01-sources/01-trigger-source.md), [Trigger Groups and Hierarchical Rollups](01-sources/02-grouping.md) |
| Which trigger should I use? | [Compare Trigger Types](02-triggers/01-comparison.md), [Trigger Events and Timing](03-processing/01-trigger-events.md) |
| How do I write a stream definition and check which options work together? | [CREATE STREAM Syntax](07-reference/01-create-stream.md), [STREAM_OPTIONS Index](07-reference/02-stream-options.md), [Support Matrix](07-reference/04-support-matrix.md) |
| How do I choose the input rows, store results, or send notifications? | [Calculation Queries and Input Rows](04-results/01-calculation.md), [Result Tables and Output Subtables](04-results/03-output-tables.md), [Event Notifications](04-results/04-notifications.md), [Notification Persistence](04-results/06-notification-persistence.md) |
| What about existing data and readings sent after a device reconnects? | [Historical Data Processing](03-processing/04-history.md), [Out-of-Order and Late Data](03-processing/02-late-data.md) |
| How do I correct a report or update plans after an upgrade? | [Manual Recalculation](06-operations/03-manual-recalculation.md), [Reload a Stream Plan](06-operations/04-reload.md) |
| How do I reduce the cost of a calculation? | [Stream SQL Performance Guide](05-performance.md) |
| How do I check a stream and find out why it has no results? | [Runtime Metrics](06-operations/06-metrics.md), [Troubleshooting](06-operations/07-troubleshooting.md) |

---
sidebar_label: Deployment and Design
title: Deployment and Design
description: Stream processing deployment, stream design, and maintenance suggestions
---

## Best Practices

The redesigned stream processing engine offers greater flexibility and removes many previous limitations. While availability has been improved, it also introduces higher requirements for proper use.

### Deployment

- Deploy snodes on dedicated dnodes to minimize the impact of stream processing on database reads and writes. These dnodes should not host vnodes, mnodes, or qnodes.
- Deploy multiple snodes within the cluster to ensure high availability.
- Create multiple snodes in advance before defining streams to achieve better load balancing.
- When stream processing workloads are heavy, scale out by adding additional snodes to balance the load.

### Configuration

- Configure the number of stream-related threads according to the deployment method and workload. A higher thread count increases CPU resource consumption, while a lower thread count reduces it.
- Configure the maximum stream buffer size based on the deployment method. For heavier workloads or when running many concurrent streams, increase the buffer size—especially when snodes are deployed on dedicated nodes.

### Designing Streams

Before creating a stream, users should carefully review the following key checkpoints. Once clarified, streams can be designed and used accordingly:

- Choose a trigger type based on business characteristics: If you need to process after each one or more data records are written, choose a count trigger. If you need to process when window conditions are met, choose a window trigger. If you need periodic computation based on event time, choose a sliding trigger. If you need periodic computation based on processing time, choose a periodic trigger.
- Choose window trigger options based on timeliness requirements: In addition to selecting the window type, decide whether to trigger on window open, window close, or both. You may also choose whether to compute promptly before the window closes using MAX_DELAY(delay_time).
- Select the trigger table based on event sources: The event source table is used as the trigger table. For periodic triggers, no trigger table is required. However, if grouped outputs or the trigger table dataset (%%trows) during the scheduled interval are needed, a trigger table must be specified.
- Ensure time sequence consistency between source and trigger tables: If the source table and the trigger table are different, ensure that the source table contains valid data when the trigger table event is triggered. Otherwise, computation accuracy may be affected.
- Decide grouping based on final business requirements: For computations on a supertable, no grouping is required for global aggregation. Use tag-based grouping if aggregation by certain tags is needed. Use child-table grouping if results are required at the individual table level.
- Choose grouping and output subtables based on how stream results will be used:
  - Each group can have its own independent output subtable. However, if there are too many groups this may result in too many result tables. Depending on how the results will be used and on system resource limits, you can decide whether each group really needs its own output subtable.
  - If multiple groups can be merged into a single subtable, you can configure those groups to use the same output table name ([OUTPUT_SUBTABLE(tbname_expr)]). Combined with a composite primary key design in the output table, this allows group results to be merged.
- Use the optimal data writing method: The best ingestion pattern for stream processing is sequential writes per group. If there are a large number of out-of-order writes, update writes, or data deletions, this can trigger extensive recalculation. If sequential writing can be guaranteed, computation efficiency will improve significantly.
- Use archive writes when backfilling history into stream-related subtables: Starting from `v3.4.5.0`, when you backfill historical data into a single existing subtable, you can use `INSERT ... ARCHIVE SELECT`. The real-time increment of stream processing ignores these archive writes. Historical computation and recalculation may still read data that has already been stored. See [Archive Writes](./02-instructions.md#archive-writes).
- Check the degree of out-of-order writes: Based on the out-of-order behavior of each child table, determine whether a WATERMARK is needed and what an appropriate WATERMARK duration should be.
- Assess the impact of out-of-order data on stream processing:
  - If out-of-order data is present, confirm whether it affects the correctness of results. In scenarios where timeliness is more important, or where trigger table disorder does not affect computation results, you can use STREAM_OPTIONS(IGNORE_DISORDER) to ignore the out-of-order data.
  - If there are severe out-of-order records from far in the past (where the event time is much earlier than the current processed event time) and these records do not affect correctness, or their timeliness has already been lost, you can mark them as expired and ignore them with STREAM_OPTIONS(EXPIRED_TIME(exp_time)).
- Verify the validity of recalculation for stream results: Out-of-order, update, and delete scenarios are mainly addressed through recalculation. If recalculation is not idempotent or produces invalid results, correctness may be affected. This should be judged based on business requirements.
- Check the impact of deletions on stream processing: If deletions occur and results need to be recomputed based on deleted data, use STREAM_OPTIONS(DELETE_RECALC). For count windows, only windows whose sliding step is 1, such as `COUNT_WINDOW(1)` and `COUNT_WINDOW(n, 1)`, support this option.
- Confirm whether historical data needs to be computed and how:
  - If data already exists in the database before the stream is created, it may need to be computed. Depending on business requirements and logic, confirm whether historical data should be prioritized over real-time data. For example, COUNT_WINDOW triggers should prioritize historical data, otherwise windows may not align properly.
  - To prioritize historical data, specify STREAM_OPTIONS(FILL_HISTORY_FIRST). Otherwise, specify STREAM_OPTIONS(FILL_HISTORY).
- Confirm the level of real-time requirements for stream processing: If your business requires very high timeliness for notifications or computations, you can specify STREAM_OPTIONS(LOW_LATENCY_CALC). This mode consumes more computing resources.
- Clarify the purpose of stream processing: If you only need an event trigger notification without computation, you can use the notification-only mode (i.e., no computation statement specified).
- Confirm how computed results will be used: If only result notifications are required and results do not need to be saved, use the notify-only option (STREAM_OPTIONS(CALC_NOTIFY_ONLY)).
- Verify the reliability of result writes: If the primary key of a computed result is NULL, that result will be discarded.
  - If the query statement includes a grouping clause and results from different groups are written into the same subtable, records with identical timestamps may overwrite each other.
  - If multiple triggers from the same group produce results with the same primary key timestamp, they will overwrite each other.
  - If multiple triggers (including recalculations) from the same group produce results with different primary key timestamps, they will not overwrite each other.

### Stream Maintenance

In the stream status display (query the table information_schema.ins_streams), several detailed status indicators are listed. Examples include whether real-time computations are keeping up with progress, how many recalculations (and what ratio) have occurred, and any error messages. Users and administrators should monitor this information to determine whether stream processing is functioning normally, and use it as a basis for analysis and optimization.

### Notification Persistence

`NOTIFY_PERSIST` persists event notifications to a notification database and distinguishes rows with the `(ts, messageId)` composite key. When consuming notifications continuously, follow these principles:

- Paged scans: page through rows ordered by `(ts, messageId)`; see [Notification Persistence](./01-syntax.md#notification-persistence) for the schema and syntax. The page cursor advances on `(ts, messageId)` within a single scan; never treat the previous round's maximum `ts` or composite key as a permanent consumption watermark.
- Rescan late-arriving rows: rows may commit after the cursor has passed them, so periodically rescan overlapping time ranges and reconcile historical ranges still within retention; each new round restarts paging from the range start.
- Deduplicate by row identity: deduplicate reads by `(streamId, ts, messageId)` and add the array index when processing event-by-event. Do not deduplicate by `(windowStart, groupId)`: OPEN and CLOSE of the same window are distinct events, IDLE/RESUME may lack that field, and recalculation produces new events.
- Retention and authorization: the notification database may be shared with business data, sharing that database's storage, permission scope, and commit resources. Plan retention and control access to the target database accordingly; do not rely on a permanent `ts` cursor and do not assume notifications are never lost.
- Only by stopping new notifications, waiting for all commits to finish, and rescanning a stable range before the data expires can you verify completeness against that range's final visible set; during continuous operation, what you get is repeatable-query capability.

### Stream Creation Example

#### Filter Notifications by Condition {#notify-where}

`NOTIFY ... WHERE` selects which computation result rows appear in notifications while preserving the complete results in the output table. The following examples filter notifications by average current and by quality flags in the source data. For syntax and filter scope, see [Notification Mechanism in Stream Processing](./01-syntax.md#notification-mechanism-in-stream-processing).

Before running the examples, ensure that an snode is available and start a WebSocket receiver at `ws://localhost:8080/notify`. Here, `localhost` refers to the host running taosd. The examples use `Asia/Shanghai` (UTC+8) for both the client and server timezones and millisecond database precision. Create the empty table and both streams first, wait until the streams are ready, and then insert the sample data.

```sql
CREATE DATABASE notify_demo
  VGROUPS 1
  PRECISION 'ms'
  KEEP 3650;

USE notify_demo;

CREATE TABLE measurements (
  ts      TIMESTAMP,
  current DOUBLE,
  quality INT
);
```

**Example 1: Filter notifications by computation results**

Compute the average current when each 10-second window closes and send a result notification only when the average exceeds 20:

```sql
CREATE STREAM avg_alarm
  INTERVAL(10s) SLIDING(10s)
  FROM measurements
  NOTIFY('ws://localhost:8080/notify') ON (WINDOW_CLOSE) WHERE avg_current > 20
  INTO avg_results
  AS
    SELECT
      _twstart AS window_start,
      AVG(current) AS avg_current
    FROM %%trows;
```

`avg_current` is an output alias in the computation query. Results whose average does not exceed 20 are still written to `avg_results`; they are simply excluded from result notifications.

**Example 2: Filter notifications based on source column values**

Suppose `quality = 0` marks an abnormal reading. Send a notification if a window contains at least one abnormal row, while computing the average current over all rows in the window. Add an abnormal-row count, `bad_rows`, to the computation results and use it in the notification condition:

```sql
CREATE STREAM quality_alarm
  INTERVAL(10s) SLIDING(10s)
  FROM measurements
  NOTIFY('ws://localhost:8080/notify') ON (WINDOW_CLOSE) WHERE bad_rows > 0
  INTO quality_results
  AS
    SELECT
      _twstart AS window_start,
      AVG(current) AS avg_current,
      SUM(
        CASE
          WHEN quality = 0 THEN 1
          ELSE 0
        END) AS bad_rows
    FROM %%trows;
```

This condition means that at least one row in the window is abnormal. It does not mean that the last row, or every row, is abnormal. `bad_rows` is an explicit output column, so it appears in both `quality_results` and matching notification results. If the computation query does not output `quality`, directly specifying `NOTIFY ... WHERE quality = 0` is rejected.

**Insert data and check the results**

Query the task status and confirm that the `Trigger` tasks for both streams are `Running` before inserting data:

```sql
SELECT
  stream_name,
  status
FROM information_schema.ins_stream_tasks
WHERE type = 'Trigger';

INSERT INTO measurements
VALUES ('2025-12-09 00:00:00', 10, 0)
       ('2025-12-09 00:00:01', 20, 1)
       ('2025-12-09 00:00:10', 30, 1)
       ('2025-12-09 00:00:11', 50, 1)
       ('2025-12-09 00:00:20', 0, 1);
```

The last row advances event time to `00:00:20`, closing the first two 10-second windows. The row itself belongs to the third window, which remains open. The first two windows produce the following results and notifications:

| window_start | avg_current | bad_rows | avg_alarm result notification | quality_alarm result notification |
| --- | --- | --- | --- | --- |
| 2025-12-09 00:00:00.000 | 15 | 1 | Not sent | Sent |
| 2025-12-09 00:00:10.000 | 40 | 0 | Sent | Not sent |

Both output tables store the results for both windows; only `quality_alarm` outputs `bad_rows`. Query the output tables and compare them with the notifications received over WebSocket for each stream:

```sql
SELECT *
FROM avg_results
ORDER BY window_start;

SELECT *
FROM quality_results
ORDER BY window_start;
```

The first window's `avg_current = 15` shows that the row with `quality = 1` still contributes to the average. `NOTIFY ... WHERE` is not equivalent to `PRE_FILTER` or a `WHERE` clause in the computation query: those filter trigger data or computation input, respectively, while the notification condition filters only result notifications.

#### Use a Tag as a Runtime-Modifiable Threshold {#dynamic-threshold}

The following example stores the upper limit `hi` of device `d1` in a tag of the configuration table `cfg_d1`. Virtual child table `v1` reads that limit through a tag reference. After `cfg_d1`'s tag value changes while the stream is running, later calculations use the new limit. For the applicable conditions and notes, see [Update a Calculation Threshold at Runtime](./02-instructions.md#update-threshold).

An snode must be available before you run the example. Create the tables and the stream first:

```sql
CREATE DATABASE thresh_demo
  VGROUPS 1
  PRECISION 'ms';

USE thresh_demo;

CREATE STABLE src (
  ts  TIMESTAMP,
  vol DOUBLE
) TAGS (
  device VARCHAR(32)
);

CREATE TABLE d1
  USING src
  TAGS ('d1');

CREATE STABLE cfg (
  ts    TIMESTAMP,
  dummy INT
) TAGS (
  hi DOUBLE
);

CREATE TABLE cfg_d1
  USING cfg
  TAGS (80.0);

INSERT INTO cfg_d1
VALUES (NOW, 0);

CREATE STABLE vst (
  ts  TIMESTAMP,
  vol DOUBLE
) TAGS (
  device VARCHAR(32),
  hi     DOUBLE
)
  VIRTUAL 1;

CREATE VTABLE v1 (
  vol FROM d1.vol
)
  USING vst
  TAGS ('d1', cfg_d1.hi);

CREATE STREAM s_hi
  COUNT_WINDOW(1)
  FROM vst
  PARTITION BY tbname
  INTO thresh_alarm
  AS
    SELECT
      _twend AS ts,
      LAST(vol) AS vol,
      LAST(hi) AS hi,
      CASE
        WHEN LAST(vol) > LAST(hi) THEN 1
        ELSE 0
      END AS over_limit
    FROM %%tbname;
```

The stream is grouped by virtual child table. `hi` is used only in the calculation query and is not a grouping column. After the stream's `Trigger` task is `Running`, insert the first row:

```sql
SELECT
  stream_name,
  status
FROM information_schema.ins_stream_tasks
WHERE type = 'Trigger';

INSERT INTO d1
VALUES ('2026-01-01 00:00:00', 90);
```

Change the upper limit to 100, then insert the same value again:

```sql
ALTER TABLE cfg_d1 SET TAG hi = 100.0;

INSERT INTO d1
VALUES ('2026-01-01 00:00:01', 90);
```

Query the result:

```sql
SELECT
  ts,
  vol,
  hi,
  over_limit
FROM thresh_alarm
ORDER BY ts;
```

| ts | vol | hi | over_limit |
| --- | --- | --- | --- |
| 2026-01-01 00:00:00.000 | 90 | 80 | 1 |
| 2026-01-01 00:00:01.000 | 90 | 100 | 0 |

The first row was calculated before the change and keeps its original result. The second row uses the new upper limit.

If the threshold is a tag of the trigger child table itself, for example a `hi` tag defined on `src`, and the stream is grouped by `tbname` with `src` as the trigger table, change it with `ALTER TABLE d1 SET TAG hi = 100.0`. The same rules apply. If the stream is written as `PARTITION BY hi`, that change is rejected.

#### Count Window Trigger

- Each time one row is written into table tb1, compute the average value of column col1 in table tb2 over the past 5 minutes up to that moment, and write the result into table tb3.

```SQL
CREATE STREAM sm1
  COUNT_WINDOW(1)
  FROM tb1
  INTO tb3
  AS
    SELECT
      _twstart,
      AVG(col1)
    FROM tb2
    WHERE _c0 >= _twend - 5m
      AND _c0 <= _twend;
```

- Each time 10 rows are written into table tb1 where column col1 is greater than 0, compute the average of column col1 for those 10 rows. The result does not need to be saved but must be sent as a notification to ws://localhost:8080/notify.

```SQL
CREATE STREAM sm2
  COUNT_WINDOW(10, 1, col1)
  FROM tb1
  STREAM_OPTIONS(CALC_NOTIFY_ONLY | PRE_FILTER(col1 > 0))
  NOTIFY("ws://localhost:8080/notify") ON (WINDOW_CLOSE)
  AS
    SELECT avg(col1)
    FROM %%trows;
```

#### Event Window Trigger

- When the ambient temperature exceeds 80° and remains above that threshold for more than 10 minutes, compute the average ambient temperature.

```SQL
CREATE STREAM `idmp`.`ana_temp`
  EVENT_WINDOW(START WITH `temp` > 80 END WITH `temp` <= 80) TRUE_FOR(10m)
  FROM `idmp`.`vt_envsens02_471544`
  STREAM_OPTIONS(IGNORE_DISORDER)
  INTO `idmp`.`ana_temp`
  AS
    SELECT
      _twstart + 0s AS output_timestamp,
      AVG(`temp`) AS `avgtemp`
    FROM idmp.`vt_engsens02_471544`
    WHERE ts >= _twstart
      AND ts <= _twend;
```

#### Sliding Trigger

- For each subtable of supertable stb1, at the end of every 5-minute time window, compute the average of column col1 over that interval. The results for each subtable are written separately into different subtables of supertable stb2.

```SQL
CREATE STREAM sm1
  INTERVAL(5m) SLIDING(5m)
  FROM stb1
  PARTITION BY tbname
  INTO stb2
  AS
    SELECT
      _twstart,
      AVG(col1)
    FROM %%tbname
    WHERE _c0 >= _twstart
      AND _c0 <= _twend;
```

In the SQL above, `FROM %%tbname WHERE _c0 >= _twstart AND _c0 <= _twend` and `FROM %%trows` are not equivalent. The former means the computation uses data from the trigger group’s corresponding table within the window’s time range; those in-window rows may differ from what `%%trows` saw at trigger time. The latter means the computation uses only the window data captured at the moment of triggering.

- For each subtable of supertable stb1, starting from the earliest data, compute the average of col1 for each 5-minute time window either when the window closes or when 1 minute has elapsed since the window opened and it is still not closed. Write each subtable’s result to a separate subtable under supertable stb2.

```SQL
CREATE STREAM sm2
  INTERVAL(5m) SLIDING(5m)
  FROM stb1
  PARTITION BY tbname
  STREAM_OPTIONS(MAX_DELAY(1m) | FILL_HISTORY_FIRST)
  INTO stb2
  AS
    SELECT
      _twstart,
      avg(col1)
    FROM %%tbname
    WHERE _c0 >= _twstart
      AND _c0 <= _twend;
```

- Compute the per-minute average of the meter current, and send notifications to two target addresses when the window opens and closes. Also send notifications during historical computation (`NOTIFY_HISTORY`).

```sql
CREATE STREAM avg_stream
  INTERVAL(1m) SLIDING(1m)
  FROM meters
  NOTIFY('ws://localhost:8080/notify', 'wss://192.168.1.1:8080/notify?key=foo') ON (WINDOW_OPEN | WINDOW_CLOSE) NOTIFY_OPTIONS(NOTIFY_HISTORY)
  INTO avg_stb
  AS
    SELECT
      _twstart,
      _twend,
      AVG(current)
    FROM %%trows;
```

- The `location` tag of the `meters` supertable uses `.` to represent a location hierarchy. Compute the average current for each hierarchy node every hour. If a child table has `location = 'California.SanFrancisco.Soma'`, its data participates in three groups: `California`, `California.SanFrancisco`, and `California.SanFrancisco.Soma`.

```SQL
CREATE STREAM rollup_avg_current
  INTERVAL(1h) SLIDING(1h)
  FROM meters
  ROLLUP BY location
  INTO rollup_avg
    OUTPUT_SUBTABLE(CONCAT(%%1, '_avg'))
    TAGS (location VARCHAR(256) AS %%1, node_name VARCHAR(64) AS %%rollup_tag)
  AS
    SELECT
      _twstart,
      AVG(current),
      _trollup_tbcount
    FROM %%trows;
```

#### Scheduled Trigger

- Every hour, compute the total number of rows in table tb1 and write the result to table tb2 (in a millisecond-precision database).

```SQL
CREATE STREAM sm1
  PERIOD(1h)
  INTO tb2
  AS
    SELECT
      CAST(_tlocaltime / 1000000 AS TIMESTAMP),
      COUNT(*)
    FROM tb1;
```

- Every hour, send a notification with the current system time to `ws://localhost:8080/notify`.

```SQL
CREATE STREAM sm1
  PERIOD(1h)
  NOTIFY("ws://localhost:8080/notify");
```

- Calculate the sum of power consumption for each subtable in the smart meter supertable meters every day, write the calculation results into the downsampled supertable meters_1d, and carry over the TAG values from each subtable.

```SQL
CREATE STREAM stream_consumer_energy
  PERIOD(1d)
  FROM meters
  PARTITION BY tbname, groupid, location
  INTO meters_1d(ts, sum_power)
    TAGS (groupid INT AS groupid, location VARCHAR(24) AS location)
  AS
    SELECT
      CAST(_tlocaltime / 1000000 AS TIMESTAMP),
      SUM(current * voltage) AS sum_power
    FROM meters
    WHERE ts >= CAST(_tprev_localtime / 1000000 AS TIMESTAMP)
      AND ts <= CAST(_tlocaltime / 1000000 AS TIMESTAMP);
```

- Every Monday at 00:00:00, compute the weekly device operation summary for the previous week and write the results to the weekly_summary table.

```SQL
CREATE STREAM weekly_device_summary
  PERIOD(1w)
  FROM meters
  PARTITION BY location
  INTO weekly_summary
  AS
    SELECT
      _wstart AS week_start,
      location,
      AVG(current) AS avg_current,
      MAX(voltage) AS max_voltage,
      COUNT(*) AS record_count
    FROM meters
    INTERVAL(1w)
    PARTITION BY location;
```

- On the 1st of each month at 00:00:00, compute the energy consumption bill for the previous month and write the results to the monthly_bill table.

```SQL
CREATE STREAM monthly_energy_bill
  PERIOD(1n)
  FROM meters
  PARTITION BY location, groupId
  INTO monthly_bill
  AS
    SELECT
      _wstart AS month_start,
      location,
      groupId,
      SUM(current * voltage) AS total_energy
    FROM meters
    INTERVAL(1n)
    PARTITION BY location, groupId;
```

- On the 15th of each month at 00:00:00, compute the mid-month settlement report (using the offset parameter).

```SQL
CREATE STREAM mid_month_settlement
  PERIOD(1n, 14d)
  FROM meters
  PARTITION BY location
  INTO mid_month_settlement_table
  AS
    SELECT
      _wstart AS period_start,
      location,
      SUM(current * voltage) AS total_energy
    FROM meters
    INTERVAL(1n)
    PARTITION BY location;
```

- On January 1st at 00:00:00 each year, archive the full data from the previous year.

```SQL
CREATE STREAM yearly_archive
  PERIOD(1y)
  FROM meters
  PARTITION BY location, groupId
  INTO yearly_archive_table
  AS
    SELECT
      _wstart AS year_start,
      location,
      groupId,
      AVG(current) AS avg_current,
      SUM(current * voltage) AS total_energy
    FROM meters
    INTERVAL(1y)
    PARTITION BY location, groupId;
```

### Average power from asynchronous readings

Use a database with millisecond precision and a running stream node. The Unix timestamps below start at 2026-01-01 00:00:00 UTC. Set retention to cover the example data.

```sql
CREATE DATABASE manual_align_power PRECISION 'ms' KEEP 3650;
USE manual_align_power;
CREATE TABLE volts (ts TIMESTAMP, value DOUBLE);
CREATE TABLE amps (ts TIMESTAMP, value DOUBLE);
CREATE VTABLE meter (ts TIMESTAMP, voltage DOUBLE FROM volts.value,
                     current_a DOUBLE FROM amps.value);

CREATE STREAM power_10s INTERVAL(10s) SLIDING(10s)
FROM TABLE(TIME_ALIGN(TABLE meter, TRUE, 'voltage:PREV:_p;current_a:PREV:_p'))
PARTITION BY tbname INTO power_10s_out AS
SELECT _twstart AS ws, COUNT(voltage_p * current_a_p) AS samples,
       AVG(voltage_p * current_a_p) AS power_avg
FROM TABLE(TIME_ALIGN(TABLE %%tbname, TRUE, 'voltage:PREV:_p;current_a:PREV:_p'))
WHERE ts >= _twstart AND ts < _twend;

SELECT status FROM information_schema.ins_stream_tasks
WHERE stream_name = 'power_10s' AND type = 'Trigger';
```

When the trigger reports `Running`, write the readings and query the first window after it closes.

```sql
INSERT INTO volts VALUES (1767225600000, 220);
INSERT INTO amps VALUES (1767225601000, 2) (1767225602000, 3);
INSERT INTO amps VALUES (1767225611000, 4);
SELECT CAST(ws AS BIGINT) AS start_ms, samples, power_avg
FROM power_10s_out WHERE ws = 1767225600000;
```

The reading at 11 seconds closes the first ten-second window. The voltage at second zero has no matching current yet. The two later currents yield 220 × 2 and 220 × 3, giving `1767225600000 | 2 | 550` for the first window.

#### Limit the age of a voltage reading

Continue in the same database. The trigger requires a current reading and an aligned voltage of 220. The calculation also specifies `current_a IS NOT NULL` so a voltage-only row carrying an earlier current does not count as a new power sample.

```sql
DROP STREAM power_10s;
CREATE STREAM bounded_power INTERVAL(10s) SLIDING(10s)
FROM TABLE(TIME_ALIGN(TABLE meter, TRUE, 'voltage:PREV(2s):_p;current_a:PREV:_p'))
PARTITION BY tbname
STREAM_OPTIONS(PRE_FILTER(voltage_p = 220 AND current_a IS NOT NULL))
INTO bounded_power_out AS
SELECT _twstart AS ws, COUNT(voltage_p * current_a_p) AS samples,
       AVG(voltage_p * current_a_p) AS power_avg
FROM TABLE(TIME_ALIGN(TABLE %%tbname, TRUE, 'voltage:PREV(2s):_p;current_a:PREV:_p'))
WHERE ts >= _twstart AND ts < _twend AND current_a IS NOT NULL;
SELECT status FROM information_schema.ins_stream_tasks
WHERE stream_name = 'bounded_power' AND type = 'Trigger';
```

Once the trigger reports `Running`, write one current reading exactly two seconds after the voltage and another one millisecond later.

```sql
INSERT INTO volts VALUES (1767225660000, 220);
INSERT INTO amps VALUES (1767225662000, 2) (1767225662001, 3);
INSERT INTO volts VALUES (1767225671000, 220);
INSERT INTO amps VALUES (1767225672000, 4);
SELECT CAST(ws AS BIGINT) AS start_ms, samples, power_avg
FROM bounded_power_out WHERE ws = 1767225660000;
```

The voltage-only row seeds the next current reading even though the trigger filter excludes it. At exactly two seconds the voltage still applies. At 2.001 seconds it has expired. The query returns `1767225660000 | 1 | 440`.

#### Switch the voltage source

The replacement table already contains a 100-volt reading. The following stream selects current readings whose aligned voltage is 100.

```sql
DROP STREAM bounded_power;
CREATE TABLE replacement (ts TIMESTAMP, value DOUBLE);
INSERT INTO replacement VALUES (1767225700000, 100);
CREATE STREAM rebound_power INTERVAL(10s) SLIDING(10s)
FROM TABLE(TIME_ALIGN(TABLE meter, TRUE, 'voltage:PREV:_p;current_a:PREV:_p'))
PARTITION BY tbname
STREAM_OPTIONS(PRE_FILTER(voltage_p = 100 AND current_a IS NOT NULL))
INTO rebound_power_out AS
SELECT _twstart AS ws, COUNT(voltage_p * current_a_p) AS samples,
       AVG(voltage_p * current_a_p) AS power_avg
FROM TABLE(TIME_ALIGN(TABLE %%tbname, TRUE, 'voltage:PREV:_p;current_a:PREV:_p'))
WHERE ts >= _twstart AND ts < _twend AND voltage_p = 100 AND current_a IS NOT NULL;
SELECT status FROM information_schema.ins_stream_tasks
WHERE stream_name = 'rebound_power' AND type = 'Trigger';
```

Once the trigger reports `Running`, write to the original source, switch the voltage reference and send two more current readings.

```sql
INSERT INTO volts VALUES (1767225701000, 220);
INSERT INTO amps VALUES (1767225702000, 2);
ALTER VTABLE meter ALTER COLUMN voltage SET replacement.value;
INSERT INTO amps VALUES (1767225721000, 3);
INSERT INTO replacement VALUES (1767225722000, 100);
INSERT INTO amps VALUES (1767225731000, 4);
SELECT CAST(ws AS BIGINT) AS start_ms, samples, power_avg
FROM rebound_power_out WHERE ws = 1767225720000;
```

The current at 121 seconds uses the replacement voltage. The calculation excludes the voltage-only update at 122 seconds. The current at 131 seconds closes the window. The query returns `1767225720000 | 1 | 300`.

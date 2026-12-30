---
title: Analyzing Out-of-Order Writes
sidebar_label: Out-of-Order Analysis
description: Record when data reaches the server, find subtables and rows written out of order, analyze arrival delay, and identify historical backfill
---

If rows of the same subtable do not arrive at the server in ascending timestamp order, the writes are out of order. Severe out-of-order writes hurt both write and query performance. This page shows how to find which subtables have out-of-order rows, how many such rows there are, how late they arrived, and how to investigate the cause.

The investigation uses the table option `RECORD_RECV_TIME`. After it is enabled, the server records a receive time for each row, which you can query through the `_recv_time` pseudo column. This feature is supported since `v3.4.5.0`. Follow these steps:

1. [Enable receive-time recording](#enable-receive-time-recording), then wait for the application to write for a while.
2. [Find out-of-order data](#find-out-of-order-data) to identify the affected subtables and rows.
3. [Analyze the cause](#analyze-the-cause) to distinguish transmission delay from historical backfill.
4. [Disable receive-time recording](#disable-receive-time-recording).

:::caution
After the option is enabled, each row takes 8 extra bytes and writes incur additional processing cost. Enable it only on the tables you need to investigate, and turn it off when you finish.
:::

## Collection Time and Receive Time

For example, a device collected a row at 10:00, cached it locally because the network was down, and sent it to the server at 10:30. The row has two timestamps:

| Column | Meaning | Example |
| --- | --- | --- |
| `ts` | Primary timestamp, specified by the writer and usually the collection time | 10:00 |
| `_recv_time` | Receive time, recorded by the server when it receives the write request | 10:30 |

If rows collected after 10:00 have already arrived, this row is out of order. Sort the data by `_recv_time` and check whether `ts` increases to find out-of-order rows.

## Enable Receive-Time Recording

`RECORD_RECV_TIME` defaults to `0` (off). Set it to `1` to enable it. You can set it on a super table or a normal table. Child tables inherit the super table setting and cannot set it individually. Virtual tables and system tables do not support this option.

### Enable It on an Existing Table

Enable it on a super table so that all of its child tables take effect together:

```sql
ALTER STABLE meters RECORD_RECV_TIME 1;
```

For a normal table, use `ALTER TABLE`:

```sql
ALTER TABLE dev_status RECORD_RECV_TIME 1;
```

Only rows written after the option is enabled have a receive time. Rows written earlier have `_recv_time` equal to `NULL`.

### Enable It When Creating a Table

The following statements create super table `meters` and child table `d1001`. Later examples use these two tables:

```sql
CREATE STABLE meters (
  ts      TIMESTAMP,
  current FLOAT,
  voltage INT
) TAGS (
  location BINARY(32)
) RECORD_RECV_TIME 1;

CREATE TABLE d1001
  USING meters
  TAGS ('Beijing');
```

### Confirm That It Is Enabled

```sql
SHOW CREATE STABLE meters;
```

If the returned `CREATE` statement contains `RECORD_RECV_TIME 1`, the option is enabled. For a normal table, use `SHOW CREATE TABLE`.

`SELECT *` and `DESCRIBE` do not show `_recv_time`; specify the column name in the query. For the full syntax, see [Tables](../../../05-tdengine-sql/02-ddl/02-table.md#record-receive-time), [Supertables](../../../05-tdengine-sql/02-ddl/03-stable.md#record-receive-time), and [Pseudo Columns](../../../05-tdengine-sql/04-data-query/01-query.md#pseudo-columns).

## Find Out-of-Order Data

First prepare a small set of out-of-order rows. Run the following three statements in order, waiting about one second between them. The third row has an earlier collection time than the second row, but arrives later:

```sql
INSERT INTO d1001
VALUES (NOW() - 2h, 10.1, 220);

INSERT INTO d1001
VALUES (NOW() - 1s, 10.2, 221);

INSERT INTO d1001
VALUES (NOW() - 2m, 10.3, 222);
```

### View the Arrival Order

Sort by receive time and inspect the rows that the subtable received in the last 5 minutes:

```sql
SELECT
  ts,
  _recv_time,
  voltage
FROM d1001
WHERE _recv_time >= NOW() - 5m
ORDER BY _recv_time, ts;
```

In the result, `voltage` is 220, 221, and 222 in that order. The `ts` of the last row is smaller than that of the previous row, so the last row is out of order. This method is suitable for a small number of rows in one subtable.

### Count Out-of-Order Rows per Subtable

The following query inspects rows received in the last hour and lists, for each subtable, the total row count, the out-of-order row count, and the maximum lag. Subtables with the most out-of-order rows appear first:

```sql
SELECT
  tb,
  COUNT(*) AS row_count,
  SUM(
    CASE
      WHEN ts_val < max_val THEN 1
      ELSE 0
    END) AS disorder_count,
  MAX(max_val - ts_val) AS max_behind
FROM (
  SELECT
    tb,
    ts_val,
    MAX(ts_val) OVER(PARTITION BY tb ORDER BY recv_time, ts_val ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW) AS max_val
  FROM (
    SELECT
      tbname AS tb,
      CAST(ts AS BIGINT) AS ts_val,
      _recv_time AS recv_time
    FROM meters
    WHERE _recv_time >= NOW() - 1h
  )
)
GROUP BY tb
ORDER BY disorder_count DESC;
```

The query compares rows in arrival order: if a row's timestamp is smaller than the maximum timestamp of rows that have already arrived, it counts as one out-of-order row. The result columns mean:

| Column | Meaning |
| --- | --- |
| `tb` | Subtable name |
| `row_count` | Number of rows received in the time range |
| `disorder_count` | Number of out-of-order rows; `0` means none were found |
| `max_behind` | Maximum lag of out-of-order rows, in the database time precision; milliseconds by default |

For the sample data above, `d1001` has `row_count` 3 and `disorder_count` 1.

### List Out-of-Order Rows

After you find an out-of-order subtable, use the following query to list the rows:

```sql
SELECT
  ts,
  recv_time,
  voltage,
  max_val - ts_val AS behind
FROM (
  SELECT
    ts,
    ts_val,
    recv_time,
    voltage,
    MAX(ts_val) OVER(ORDER BY recv_time, ts_val ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW) AS max_val
  FROM (
    SELECT
      ts,
      CAST(ts AS BIGINT) AS ts_val,
      _recv_time AS recv_time,
      voltage
    FROM d1001
    WHERE _recv_time >= NOW() - 1h
  )
)
WHERE ts_val < max_val
ORDER BY recv_time, ts;
```

The sample data returns only the row whose `voltage` is 222. `behind` is about 118000, which means the row lags the latest arrived data by about 118 seconds.

### Interpret the Results

- **Rows in the same write batch**: All rows in one write request share the same receive time. The queries above treat them as ordered, so they cannot detect disorder inside a batch.
- **Receive-time precision**: The receive time is accurate to milliseconds. Requests that arrive in the same millisecond cannot be ordered.
- **Duplicate writes**: After a row with the same primary key is written again, `_recv_time` is updated to the latest receive time. The first arrival time is not kept.
- **Historical data far in the past**: TDengine stores data in segments defined by the database parameter `DURATION`. Storage-level disorder occurs only when rows in the same time segment are not written in order. Backfilling much older data still counts toward `disorder_count`, but it may not affect performance. See [FAQ and Feedback](../../../16-faq/01-faq.md#data-writing).

## Analyze the Cause

Out-of-order writes usually come from two situations: the data was delayed in transit, or historical data was written.

### View Arrival Delay

The following query inspects rows that were collected and arrived in the last hour, and lists the row count and average delay by minute:

```sql
SELECT
  TIMETRUNCATE(_recv_time, 1m) AS recv_minute,
  COUNT(*) AS row_count,
  AVG(TIMEDIFF(_recv_time, ts, 1a)) AS avg_delay_ms
FROM meters
WHERE ts >= NOW() - 1h
  AND _recv_time >= NOW() - 1h
GROUP BY recv_minute
ORDER BY recv_minute;
```

`TIMEDIFF(_recv_time, ts, 1a)` returns the difference between the receive time and the collection time in milliseconds. The query restricts both `ts` and `_recv_time` so that backfilled historical data does not inflate the average.

If the average delay rises sharply in some periods, check device networks, message-queue backlog, and the write application for those periods. The delay includes device caching, queueing, and network transfer; it is not the same as slow database writes. If the delay is negative, check whether the device clock and the server clock are synchronized.

### View the Delay Distribution

The following query counts rows by delay range. Adjust the ranges to the reporting interval of the devices:

```sql
SELECT
  CASE
    WHEN TIMEDIFF(_recv_time, ts, 1a) < 0 THEN 'negative'
    WHEN TIMEDIFF(_recv_time, ts, 1a) < 1000 THEN '[0, 1s)'
    WHEN TIMEDIFF(_recv_time, ts, 1a) < 60000 THEN '[1s, 60s)'
    ELSE '>= 60s'
  END AS delay_range,
  COUNT(*) AS row_count
FROM meters
WHERE _recv_time >= NOW() - 1h
GROUP BY delay_range;
```

If most rows have a small delay and only a few have a large delay, the usual causes are retransmission after a device disconnects, or historical backfill.

### Find Historical Backfill

The following query lists rows received in the last 5 minutes whose collection time is more than one hour earlier:

```sql
SELECT
  tbname,
  ts,
  _recv_time,
  voltage
FROM meters
WHERE _recv_time >= NOW() - 5m
  AND ts < NOW() - 1h
ORDER BY _recv_time DESC;
```

If you run it immediately after writing the sample data, it returns the row whose `voltage` is 220. Such rows may come from a backfill job or from a device that was offline for a long time. Confirm with job logs and device status.

After you identify the cause, see [Ingesting Data Efficiently](../../../10-developer-guide/05-high-throughput.md#key-factors) and adjust the write application so that rows of the same subtable are written in timestamp order by the same thread or consumer whenever possible.

## Reduce Query Cost

`_recv_time` is not the primary timestamp. If you filter only by `_recv_time`, even a query for rows received in the last 5 minutes may scan all historical data in the table. When the data volume is large, you can:

- Query individual subtables first instead of the whole super table.
- Restrict the `ts` range as well. For example, to inspect only data collected in the last day, add `ts >= NOW() - 1d`.

:::note
After you restrict `ts`, rows with earlier collection times do not appear in the result. When you look for historical backfill, widen the `ts` range accordingly.
:::

## Disable Receive-Time Recording

When the investigation is finished, set the option to `0`:

```sql
ALTER STABLE meters RECORD_RECV_TIME 0;
```

For a normal table, use `ALTER TABLE`:

```sql
ALTER TABLE dev_status RECORD_RECV_TIME 0;
```

After the option is turned off, querying `_recv_time` raises an error, and newly written rows no longer record a receive time. The space occupied by recorded receive times is not released immediately; it is reclaimed later by compact, an Enterprise capability.

:::warning
Do not rely on re-enabling the option to recover earlier receive times. Export the query results before you turn the option off if you need to keep them.
:::

## FAQ

| Symptom | Cause and action |
| --- | --- |
| Querying `_recv_time` raises an error | `RECORD_RECV_TIME` is not enabled on the table. Confirm with `SHOW CREATE STABLE` or `SHOW CREATE TABLE`. |
| `_recv_time` is `NULL` for some rows | The rows were written before the option was enabled or while it was off. Receive times are not filled in later. |
| Setting `RECORD_RECV_TIME` on a child table raises an error | A child table cannot set the option. Set it on the super table. |
| Newly received rows cannot be queried yet | `_recv_time` does not include replica synchronization or storage write time, and does not mean the data is already queryable. |

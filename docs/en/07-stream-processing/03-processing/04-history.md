---
title: "Historical Data Processing"
toc_max_heading_level: 4
---

When you create a stream, first decide whether to process existing records, then whether live results can come first. These options apply to data already present at creation. For delayed uploads after creation, see [out-of-order and late data](02-late-data.md).

| Reporting requirement | Option | Processing order |
| --- | --- | --- |
| Trigger on new writes only | Omit both history options | Do not scan existing rows to trigger windows |
| Backfill old reports while keeping the live display current | `FILL_HISTORY` | Usually prioritize live data while backfilling history |
| Process existing records before producing live results | `FILL_HISTORY_FIRST` | Finish historical processing before live processing |

Specifying an option without a start time includes the earliest available record. An explicit start time selects by sample time and includes the start itself.

**History options control which readings enter the trigger.** If the calculation queries the source table, it can still see earlier readings within the requested range. A window spanning stream creation can therefore give different results with `%%trows` and a source query.

## FILL_HISTORY {#fill-history}

`FILL_HISTORY[(start_time)]` backfills history alongside live writes. Omitting `start_time` includes the earliest available record. A state window with effective `START` or `END` thresholds is an exception. The task must finish processing historical state before sending live notifications.

## FILL_HISTORY_FIRST {#fill-history-first}

`FILL_HISTORY_FIRST[(start_time)]` processes historical data from the specified start, or from the earliest record if you omit the start. Choose this option when live processing must wait for the backfill to finish.

The options are mutually exclusive. Neither is available with `PERIOD` or a direct [external trigger table](../01-sources/04-external-sources.md). Both modes close an eligible non-nested event window that remains open at the last historical record.

With `FILL_HISTORY`, the end time can move if the first live close recalculates that window. Consider the primary timestamp of the output table. A key based on `_twstart` can update the original row, while `_twend` can produce a second row.

If the report only needs data from today, specify the start of today. Omitting the start can make the stream scan years of data. Check `history_progress_pct` in [Runtime Metrics](../06-operations/06-metrics.md) to see when backfill finishes.

## Which windows close at the end of backfill? {#history-boundary}

For a single-level `INTERVAL` or standalone `SLIDING` trigger, both backfill modes use the last source timestamp in each group at startup. A reading at 10:05 for one meter cannot close a window for another meter whose data ends at 10:02.

**A row excluded by `PRE_FILTER` still counts when determining the end of the historical range.** Suppose `d2` reports 2 A at 10:00:10 and 8 A at 10:00:30. Its final record is a self-test at 10:01:00 with zero voltage. With `INTERVAL(1m)` and `PRE_FILTER(voltage > 0)`, backfill can close the 10:00 minute and average the two valid readings to get 5 A. During live processing, a filtered self-test alone cannot advance the window.

A window that has yet to reach its closing time waits for live data. It sends no historical opening notification even when history notifications are enabled. An explicitly configured [calculation at open](01-trigger-events.md) still runs. When live data closes the window, the calculation covers the full window. Trigger rows start no earlier than the specified backfill start. To apply the same cutoff to a direct source query, also enforce that lower bound in `WHERE`.

## A minute with readings on both sides of stream creation {#history-minute}

Meter `d1` reports 20 A at 10:02:00 on January 1, 2026. You create a stream shortly afterwards and want minute reports from 10:00 that day. The sample timestamps and SQL literals use the same time zone.

```sql
CREATE STREAM meter_history_1m INTERVAL(1m)
  FROM meters PARTITION BY tbname
  STREAM_OPTIONS(FILL_HISTORY_FIRST('2026-01-01 10:00:00'))
  INTO meter_history_report
  AS SELECT _twstart AS ts, AVG(current) AS avg_current FROM %%trows;
```

Before creation, the meter reported 90 A at 09:59:59, 8 and 12 A during the 10:00 minute, 14 and 18 A during 10:01, and only 20 A during 10:02. After backfill finishes, 22 A arrives for 10:02:10 and 26 A for 10:03:00.

**At 100% backfill progress, the report contains only the 10:00 and 10:01 rows.** The reading at 10:02:00 opens the next minute. The window stays open when 22 A arrives at 10:02:10. Only when the 10:03:00 reading arrives does the stream write its first result for 10:02, an average of 21 A. `FILL_HISTORY` gives the same results with this sequence of writes.

![The meter writes 20 A before stream creation and 22 A afterwards. At 10:03, the stream with backfill includes both in the 10:02 average of 21 A. Processing only new writes gives 22 A.](../../assets/stream-history-minute.svg)

| Report minute | With the specified history start | With both options omitted |
| --- | --- | --- |
| 09:59 | Before the start, no row | No row |
| 10:00 | 10 A | No row |
| 10:01 | 16 A | No row |
| 10:02 | (20 + 22) ÷ 2 = 21 A | 22 A |

This comparison uses `%%trows` to show which readings the trigger collected. The [chapter overview](../index.md) instead queries the subtable for the whole minute. That query sees both 20 A and 22 A at 10:02, giving 21 A even without a history option. The two earlier complete minutes still produce no report rows in that case.

After the stream processes the 10:03:00 reading, query the preceding three minutes for this meter. The 26 A reading belongs to the next minute.

```sql
SELECT ts, avg_current FROM meter_history_report
WHERE tag_tbname = 'd1'
  AND ts >= '2026-01-01 09:59:00' AND ts < '2026-01-01 10:03:00'
ORDER BY ts;
```

### Can a count window continue a historical count?

The step matters. With `FILL_HISTORY_FIRST`, suppose the meter writes 8 and 12 A before stream creation, then 16, 20 and 24 A after backfill. Both windows below need three readings.

- `COUNT_WINDOW(3, 1)` advances one reading at a time. The first window spanning creation averages 8, 12 and 16 A to get 12 A.
- `COUNT_WINDOW(3)` defaults to a step of three. In this example the historical batch is incomplete. Live counting starts at 16 A, and the first complete live batch averages 16, 20 and 24 A to get 20 A.

## Do archive writes change a report? {#archive-writes}

A meter reconnects and uploads yesterday's readings. To store them now and correct the report after review, use `INSERT ... ARCHIVE SELECT`. This syntax is available since `v3.4.5.0`. Each statement can target only one existing subtable. The write triggers neither live processing nor automatic recalculation for out-of-order data. Subsequent ordinary writes to that subtable still trigger the stream.

Consider the [minute report](../index.md) for `test.d1`. Its only reading in the 10:00 minute was 8 A at 10:00:10. A reading at 10:01:00 closed that window and the report shows 8 A. In `test`, stage a delayed 12 A reading in a regular table named `meter_buffer` and archive it to `d1`.

```sql
CREATE TABLE meter_buffer (ts TIMESTAMP, current FLOAT, voltage INT, phase FLOAT);
INSERT INTO meter_buffer VALUES ('2026-01-01 10:00:40', 12, 230, 0.4);
INSERT INTO d1 (ts, current, voltage, phase) ARCHIVE
  SELECT ts, current, voltage, phase
  FROM meter_buffer
  WHERE ts >= '2026-01-01 10:00:00' AND ts < '2026-01-01 10:01:00';
```

```sql
SELECT AVG(current) AS source_avg FROM d1
WHERE ts >= '2026-01-01 10:00:00' AND ts < '2026-01-01 10:01:00';

SELECT avg_current FROM motor_current_report
WHERE tag_tbname = 'd1' AND minute_start = '2026-01-01 10:00:00';
```

The first query immediately returns **10 A**. The report still shows **8 A**. After a [manual recalculation](../06-operations/03-manual-recalculation.md#repair-minute) for this minute finishes, the report shows 10 A.

`ARCHIVE` controls how this write triggers a stream. Later calculations that query the source directly see archived rows in their range. Initial backfill, recovery and manual recalculation can also read those rows. Subscriptions still receive archive writes by default. See [Archive Query Insert](../../05-tdengine-sql/03-data-write/01-insert.md#archive-query-insert) for syntax and restrictions.

[Manual Recalculation](../06-operations/03-manual-recalculation.md)

[Runtime Metrics](../06-operations/06-metrics.md)

[Stream SQL Performance Guide](../05-performance.md)

[Full CREATE STREAM syntax](../07-reference/01-create-stream.md)

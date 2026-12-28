---
title: "Out-of-Order and Late Data"
sidebar_position: 2
toc_max_heading_level: 4
---

When a device reconnects, it can upload older readings. Decide **how long to wait before producing the first report** and **how far back to revise an existing report**. Both decisions use sample timestamps within the same group.

| Requirement | Setting |
| --- | --- |
| Wait for readings that usually arrive a few seconds apart | [WATERMARK](#watermark) |
| Automatically revise recent reports only | [EXPIRED_TIME](#expired-time) |
| Leave processed periods unchanged when late readings or updates arrive | [IGNORE_DISORDER](#ignore-disorder) |

## Out-of-Order Data

Suppose a group has processed data through 10:00:50 and then receives a sample stamped 10:00:21. The trigger and options determine whether an earlier result changes.

| Trigger | Late writes and updates to processed periods |
| --- | --- |
| `PERIOD` and standalone `SLIDING` | No automatic recalculation of past ticks. With `PERIOD`, `%%trows` can still include older readings received between scheduled ticks. |
| `COUNT_WINDOW` with a step other than 1 | Ignores out-of-order writes and updates. The default step for `COUNT_WINDOW(3)` is 3. |
| `COUNT_WINDOW` with a step of 1, `INTERVAL`, `SESSION`, `STATE_WINDOW`, `EVENT_WINDOW` | Recalculation is enabled by default. Limit the revision period or ignore out-of-order writes if the report allows it. |

These rules apply to the trigger table. If a stop record triggers a query of a separate meter table, writing a missing meter reading later does not trigger that stop again. Make sure the readings are available when the query runs.

## Expired Data

For live windows that support recalculation, subtract `EXPIRED_TIME` from the event time already processed by the group. A sample **at or before** this boundary does not trigger an automatic correction. This limit does not apply to historical processing at stream creation.

Expiration only determines whether the write triggers a calculation. The reading remains in the source table. Later queries covering that period can still read it. See [Manual Recalculation](../operations/manual-recalculation.md) to revisit older data.

## WATERMARK {#watermark}

`WATERMARK(duration_time)` allows for late arrivals. It defaults to zero. With `WATERMARK(10s)` and a latest timestamp of 10:01:00, the watermark is 10:00:50. An `INTERVAL(1m)` window ending at 10:01:00 normally waits until a sample reaches 10:01:10. Ten seconds of silence do not advance the watermark.

## EXPIRED_TIME {#expired-time}

`EXPIRED_TIME(exp_time)` limits automatic revisions. If omitted, no expiration boundary applies. Use milliseconds, seconds, minutes, hours, or days (`a`, `s`, `m`, `h`, `d`). When both options are set, `EXPIRED_TIME` must be strictly greater than `WATERMARK`. Equal values are rejected.

## IGNORE_DISORDER {#ignore-disorder}

This option is off by default. Enable it to skip automatic recalculation for out-of-order writes and updates to a processed period. Readings that the group has yet to process can still contribute to normal calculations. Leave recalculation enabled if every correction must appear in the report.

### Three corrections from one meter

A report totals current readings per meter and second. Use `WATERMARK(10s) | EXPIRED_TIME(30s)` to absorb short delays and still allow recent corrections to update the report. Suppose the latest sample time for this group is 10:01:00 and processing has advanced to 10:00:50. Three writes arrive at this point, each correcting a different reading from 1 A to 8 A.

The table assumes the initial results for seconds 20 and 21 are already visible before the corrections arrive. A recalculation reads the current source values for the meter and second in question.

```sql
CREATE STREAM meter_second_totals INTERVAL(1s)
  FROM meters PARTITION BY tbname
  STREAM_OPTIONS(WATERMARK(10s) | EXPIRED_TIME(30s) | IGNORE_NODATA_TRIGGER)
  INTO meter_second_report
  AS SELECT _twstart AS ts, SUM(current) AS total_current
     FROM %%tbname WHERE ts >= _twstart AND ts < _twend;
```

Subtract ten seconds from 10:01:00 to obtain the watermark, 10:00:50. Go back another 30 seconds from that watermark to obtain the expiration boundary, 10:00:20. `IGNORE_NODATA_TRIGGER` skips seconds with no readings and leaves both boundaries unchanged.

![With the latest sample at 10:01:00, a correction at 10:00:20 is expired, one at 10:00:21 can recalculate and one at 10:00:58 awaits normal processing.](../../assets/stream-late-readings.svg)

| Sample time of late write | What happens to the report | With `IGNORE_DISORDER` as well |
| --- | --- | --- |
| 10:00:20 | Exactly at the expiration boundary. The write leaves the reported value at 1 A. | Stays at 1 A. |
| 10:00:21 | Already processed, but recent enough to recalculate. The result becomes 8 A. | Skips the correction. Stays at 1 A. |
| 10:00:58 | Still ahead of the processing boundary. When later readings advance the watermark and close this window, the result is 8 A. | Also becomes 8 A. |

These decisions use sample times within the group. Ten seconds on the wall clock alone cannot advance its watermark. Use `IGNORE_DISORDER` for a live display that can discard old corrections. If a report must accept all late revisions, choose a window that supports recalculation and omit both `EXPIRED_TIME` and `IGNORE_DISORDER`.

[Full CREATE STREAM syntax](../reference/create-stream.md)

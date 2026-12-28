---
title: "Scheduled Trigger (PERIOD)"
sidebar_position: 2
toc_max_heading_level: 4
---

## Syntax and behavior

```sql
PERIOD(period_time[, offset_time])
```

`PERIOD` follows the server clock. It can run even when a meter stops sending data. To run only when new rows arrive, specify a trigger table and `IGNORE_NODATA_TRIGGER`. A scheduled trigger has no opening or closing event. The calculation query sets the range to read.

| Parameter | Meaning and limits |
| --- | --- |
| `period_time` | Required. Fixed durations range from `10a` (10 milliseconds) through `3650d`. Calendar ranges are `1n` through `120n` for months, `1q` through `40q` for quarters, and `1y` through `10y` for years. See [Time Units](../../05-tdengine-sql/01-datatype.md#time-units). |
| `offset_time` | Optional, with no shift by default. The offset moves each tick later. It must be nonnegative and shorter than the period. `AUTO` is invalid. When comparing months with days, validation uses 28 days per month. `PERIOD(1n, 27d)` is valid and `PERIOD(1n, 28d)` is rejected. |

### When is the next tick? {#schedule}

**For periods shorter than a day**, the schedule restarts at midnight plus the offset each day. The gap across midnight can be shorter than a full period.

| Expression | Daily schedule |
| --- | --- |
| `PERIOD(330m)` | 00:00, 05:30, 11:00, 16:30, 22:00 |
| `PERIOD(330m, 1m)` | 00:01, 05:31, 11:01, 16:31, 22:01 |

Create the second stream at noon and the remaining ticks that day are 16:31 and 22:01. The first tick the next day is 00:01.

**For periods of a day or more**, alignment uses the time zone and calendar boundaries saved with the stream. Multi-day periods start at 1970-01-01 00:00:00 in that time zone plus the offset. For example, `PERIOD(2d)` aligns to midnight on January 3 and January 5, 1970. Later changes to the client or server time zone do not reschedule an existing stream.

| Expression | Schedule |
| --- | --- |
| `PERIOD(1w)` and `PERIOD(1w, 1d)` | Midnight on Monday and Tuesday, respectively, with `firstDayOfWeek = 1` |
| `PERIOD(1n)` and `PERIOD(1n, 14d)` | Midnight on the first and fifteenth of each month |
| `PERIOD(1q)` | Midnight on the first day of each three-month quarter |
| `PERIOD(1y)` and `PERIOD(1y, 31d)` | Midnight on January 1 and February 1, respectively |

See [CONFIG](../processing/trigger-events.md#config) to set the time zone and first day of the week.

## Count newly received readings

A gateway uploads old readings when it reconnects. An operator wants to know how many readings arrived from each meter. This stream checks once a minute and records a count only when data arrived. The database uses millisecond precision.

```sql
CREATE STREAM meter_arrivals PERIOD(1m)
  FROM meters PARTITION BY tbname
  STREAM_OPTIONS(IGNORE_NODATA_TRIGGER)
  INTO meter_arrival_counts
  AS SELECT CAST(_tlocaltime / 1000000 AS TIMESTAMP) AS report_time,
            COUNT(*) AS samples FROM %%trows;
```

Between the 10:01 and 10:02 ticks the stream receives three new writes for one meter. Their sample times are 09:58:10, 09:59:10 and 10:01:30. The 10:02 result has `samples = 3`. If nothing arrives in the next minute, there is no 10:03 row. Dividing `_tlocaltime` by 1,000,000 converts nanoseconds to milliseconds before the cast.

Only the last reading was **sampled** during the 10:01 minute. To count samples by their timestamps, restrict the source time range as shown below or use a [time window](interval.md).

## Daily averages and hourly reminders {#scheduled-trigger}

Produce one average-current row per meter per day, from the preceding tick (inclusive) to the current tick (exclusive). This example uses a millisecond-precision database. Wall-clock placeholders use nanoseconds. `%%tbname` restricts the calculation to the current meter.

```sql
CREATE STREAM meter_daily_current PERIOD(1d)
  FROM meters PARTITION BY tbname INTO meter_daily_readings
  AS SELECT CAST(_tprev_localtime / 1000000 AS TIMESTAMP) AS ts,
            AVG(current) AS avg_current
     FROM %%tbname
     WHERE ts >= CAST(_tprev_localtime / 1000000 AS TIMESTAMP)
       AND ts < CAST(_tlocaltime / 1000000 AS TIMESTAMP);
```

The same bounds work for weekly, monthly and yearly summaries. Use `PERIOD(1w)` with `CONFIG(firstDayOfWeek = 1)` for a weekly summary on Monday, `PERIOD(1n)` for the start of a month, `PERIOD(1n, 14d)` for settlement on the 15th, or `PERIOD(1y)` for the start of a year. To report by `location` or by `location, groupId`, apply the corresponding tag and time predicates in the calculation.

To send an hourly signal, omit the trigger table and the calculation.

```sql
CREATE STREAM hourly_tick PERIOD(1h)
  NOTIFY('ws://localhost:8080/notify');
```

[Full CREATE STREAM syntax](../reference/create-stream.md)

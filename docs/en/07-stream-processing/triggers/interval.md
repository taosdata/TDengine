---
title: "Time Window (INTERVAL)"
sidebar_position: 4
toc_max_heading_level: 4
---

## Syntax and behavior

```sql
INTERVAL(interval_val[, interval_offset][, col1[, ...]]) [SLIDING(sliding_val)]
```

`INTERVAL` assigns readings to fixed-width windows by sample time. With `INTERVAL(1m)`, the 10:00 window includes 10:00:00 and excludes 10:01:00. With the default settings for live processing, the window closes when a reading in the same group reaches or passes 10:01:00. If readings stop, the server clock alone cannot close it.

| Parameter | Controls | Example |
| --- | --- | --- |
| `interval_val` | Required width of each window | `INTERVAL(5m)` covers five minutes |
| `interval_offset` | Optional shift of the start | `INTERVAL(5m, 1m)` includes starts at 10:01 and 10:06 |
| `col1[, ...]` | Optional virtual columns that select [which source tables advance the window](../sources/trigger-source.md#source-columns) | `INTERVAL(1h, 10m, current, voltage) SLIDING(5m)`. Put the names inside `INTERVAL` |
| `sliding_val` | Optional step between starts, equal to the width by default | `INTERVAL(5m) SLIDING(1m)` starts a five-minute window every minute |

Specify a trigger table. A supertable can use a single group or group by subtable, tags, or hierarchy. During live processing, only readings that pass `PRE_FILTER` advance the window. To advance on sample time and let the query define the reporting range, see [Sliding Trigger (SLIDING)](sliding.md).

### Time units and offsets {#offset}

- Window widths accept milliseconds, seconds, minutes, hours, days, weeks, months, quarters, and years (`a`, `s`, `m`, `h`, `d`, `w`, `n`, `q`, `y`). One quarter is three months. Fixed windows align to the Unix epoch. Calendar boundaries such as days, weeks, and months also use the time zone and first day of the week saved with the stream.
- An explicit step must be positive and use `a`, `s`, `m`, `h`, `d`, or `w`. For consecutive calendar months, write `INTERVAL(1n)`. `INTERVAL(1n) SLIDING(1n)` is invalid. A stream step can be shorter than 1% of the width or longer than the width. A smaller step can include each reading in more windows.
- Specify the offset in `INTERVAL`. A following `SLIDING` clause accepts only a step. The offset must be nonnegative and shorter than the window width. `AUTO` is invalid.
- When comparing offsets in different units, validation uses 28 days per month. `INTERVAL(29d, 1n)`, `PERIOD(1n, 27d)`, and `SLIDING(1q, 83d)` are valid. `INTERVAL(1w, AUTO)`, `PERIOD(1n, 28d)`, and `SLIDING(1q, 84d)` are rejected. The three forms share offset rules but differ in [trigger timing](comparison.md).

## Example: average current per 10 seconds

```sql
CREATE STREAM meter_current_10s INTERVAL(10s)
  FROM meters PARTITION BY tbname INTO meter_current_windows
  AS SELECT _twstart AS ts, AVG(current) AS avg_current
     FROM %%tbname WHERE ts >= _twstart AND ts < _twend;
```

One meter reports 2 A at 10:00:00 and 6 A at 10:00:02. Its next sample at 10:00:10 closes the preceding window. The result at 10:00:00 is 4 A.

`%%tbname` refers to the current meter's subtable. An `INTERVAL` window includes its start and excludes its end, so the query uses `ts >= _twstart AND ts < _twend`. Using `<=` for the upper bound would count the 10:00:10 reading twice across adjacent windows.

## Update a ten-second average every five seconds

```sql
CREATE STREAM meter_rolling_current INTERVAL(10s) SLIDING(5s)
  FROM meters PARTITION BY tbname INTO meter_rolling_report
  AS SELECT _twstart AS ts, AVG(current) AS avg_current
     FROM %%tbname WHERE ts >= _twstart AND ts < _twend;
```

One meter reports 2, 4, 6, 20 and 100 A at seconds 1, 5, 7, 10 and 15. Consider just the windows starting at seconds 0 and 5.

![The window starting at second 0 averages 2, 4 and 6 A to get 4 A. The window starting at second 5 averages 4, 6 and 20 A to get 10 A.](../../assets/stream-interval-overlap.svg)

Both windows use the readings at seconds 5 and 7. Only the second window shown includes the 20 A reading at second 10. The 100 A reading at second 15 falls outside both. Each output `ts` identifies the window start, at second 0 or 5.

With `SLIDING(15s)` the width stays at ten seconds. The first window ends at second 10 and the next one starts at second 15. The 20 A reading at second 10 falls in the gap. To count each reading exactly once, omit `SLIDING`.

## Explicit table reads, intermediate results and notifications

The examples below are independent. The first two report by meter. The third combines all meters and sends notifications.

### Write a result at close {#closed-report}

Each meter produces one average per five-minute window. Use the default close trigger when only the final value matters.

```sql
CREATE STREAM meter_final_current_5m
  INTERVAL(5m)
  FROM meters
  PARTITION BY tbname
  INTO meter_avg_5m
  AS
    SELECT
      _twstart AS ts,
      AVG(current) AS avg_current
    FROM %%tbname
    WHERE ts >= _twstart
      AND ts < _twend;
```

> `%%tbname` reads matching rows from the subtable at calculation time. `%%trows` supplies the rows collected for this trigger. Prefer `%%tbname` with time bounds when both select the same rows. If readings already exist at stream creation or change before the calculation, check that the two queries still select the same rows. See the [Stream SQL Performance Guide](../performance.md#window-rows).

### Refresh a report before close {#early-report}

This stream processes history from the earliest reading before handling live data. While a live window remains open, it recalculates once a minute and again at close. Using the window start as the primary timestamp keeps the updates on the same row. Set [MAX_DELAY](../processing/trigger-events.md#max-delay) only if the report needs early updates.

```sql
CREATE STREAM meter_live_current_5m
  INTERVAL(5m)
  FROM meters
  PARTITION BY tbname
  STREAM_OPTIONS(MAX_DELAY(1m) | FILL_HISTORY_FIRST)
  INTO meter_live_avg_5m
  AS
    SELECT
      _twstart AS ts,
      AVG(current) AS avg_current
    FROM %%tbname
    WHERE ts >= _twstart
      AND ts < _twend;
```

### Send opening and closing notifications {#history-notice}

This stream averages readings across all meters. It sends an event at open and calculates and sends the result at close. `NOTIFY_HISTORY` also sends notifications during backfill. Adjust the historical start to fit the report. For live notifications only, omit the history option and `NOTIFY_OPTIONS(NOTIFY_HISTORY)`. Replace both addresses with those of your receivers.

```sql
CREATE STREAM plant_avg_current_1m
  INTERVAL(1m)
  FROM meters
  STREAM_OPTIONS(FILL_HISTORY_FIRST('2026-01-01 10:00:00'))
  NOTIFY('ws://localhost:8080/notify', 'ws://localhost:8081/notify')
    ON (WINDOW_OPEN | WINDOW_CLOSE) NOTIFY_OPTIONS(NOTIFY_HISTORY)
  INTO plant_current_1m
  AS SELECT _twstart AS ts, _twend AS window_end, AVG(current) AS avg_current
     FROM meters
     WHERE ts >= _twstart AND ts < _twend;
```

Suppose one meter reports 8 and 12 A in the 10:00 minute and another reports 40 A. The closing notification contains `avg_current` of (8 + 12 + 40) ÷ 3 = 20 A. Both receivers get the message.

If the last historical reading is 40 A at 10:00:40, the minute is still open [when backfill ends](../processing/history.md#history-boundary). There is no historical opening notification or early closing result for this minute. A live reading at 10:01:00 from either meter closes the combined window.

[Full CREATE STREAM syntax](../reference/create-stream.md)

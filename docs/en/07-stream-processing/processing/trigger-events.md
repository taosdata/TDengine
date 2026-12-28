---
title: "Trigger Events and Timing"
sidebar_position: 1
toc_max_heading_level: 4
---

Event time is the timestamp on a reading. Processing time is the time observed by the stream task. `INTERVAL` uses event time for its windows, while `PERIOD` and `IDLE_TIMEOUT` use processing time for scheduling and idle detection.

| Requirement | Option |
| --- | --- |
| Calculate at close, at open, or both | [EVENT_TYPE](#event-type) |
| Refresh the report while a window stays open | [MAX_DELAY](#max-delay) |
| Skip windows with no readings | [IGNORE_NODATA_TRIGGER](#ignore-nodata-trigger) |
| Report when a meter goes silent and when it resumes | [IDLE_TIMEOUT](#idle-timeout) |
| Align reports to the plant's time zone and reporting week | [CONFIG](#config) |

## MAX_DELAY {#max-delay}

Use `MAX_DELAY(5s)` to refresh a dashboard while the voltage is above 250 V. Suppose the stream has just processed the 253 V reading sampled at 10:00 and opened the window. While it remains open, the stream can calculate an intermediate result about every five seconds of processing time, even without a new reading. A recovery reading closes the window. To record only the final duration, keep the default close event. With `WATERMARK`, time spent waiting for a reading to reach the window logic does not count toward the five seconds.

![After the window opens, five and ten seconds of processing time can trigger intermediate results. The recovery reading closes the window.](../../assets/stream-max-delay.svg)

`MAX_DELAY(delay_time)` applies to windows that open and close. Standalone `SLIDING` and `PERIOD` ignore it. A literal must use `s`, `m`, `h`, or `d` and be at least three seconds. Use `MAX_DELAY(3s)`. The equivalent millisecond literal `MAX_DELAY(3000a)` is rejected.

- Timing starts when the window actually opens. Allow about one second of scheduling variation. If a calculation takes longer than the configured interval, the stream skips ticks missed during that calculation.
- An intermediate result can arrive before the final window qualifies. With `TRUE_FOR(1m)` and `MAX_DELAY(5s)`, you can see updates before a minute passes even if the final window is too short to qualify.
- Writing every update to the same key in the same subtable replaces the previous result. To retain every update, choose [output keys](../performance.md#output-keys) that distinguish them.

### Different limits for each device {#tag-limits}

Suppose a device supertable also has a `refresh_gap` tag. Device A uses `'5s'` and B uses `'30s'`. Combine `PARTITION BY tbname` with `STREAM_OPTIONS(MAX_DELAY(refresh_gap))` to refresh the devices at different rates.

| Limit | Tag value |
| --- | --- |
| Duration in `MAX_DELAY` or `TRUE_FOR` | A string such as `'5s'` or an integer in the database time unit. In a millisecond database, `5000` means five seconds. |
| A `COUNT` in `TRUE_FOR` | A positive integer. For example, `TRUE_FOR(COUNT min_samples)` reads the required count from the `min_samples` tag. |

Event windows allow tags in `START(...)`, `END(...)`, and combined time and count limits. State window `START(...)` and `END(...)`, local limits on event tree leaves, and nested windows do not accept tag limits.

When grouping includes `tbname`, you can omit the limit tag from the grouping list and later update it with `SET TAG`. Without `tbname`, include the referenced tags explicitly. Explicit grouping tags cannot be changed. A missing or invalid limit logs an error and counts as zero for the affected group. Other groups are unaffected.

## EVENT_TYPE {#event-type}

Window triggers default to `WINDOW_CLOSE`. Separate multiple events with `|`. Regular ticks of standalone `SLIDING` and `PERIOD` have no window open or close. Standalone `SLIDING` can still use `IDLE_TIMEOUT` to detect idle groups and resumed input.

- `WINDOW_OPEN` fires when the window opens. If opening requires consecutive readings, the event waits for confirmation.
- `WINDOW_CLOSE` fires when the window closes. The final row count and duration are then available.
- `IDLE` fires once when a group stops receiving data for the specified time.
- `RESUME` fires once when the idle group receives data again.

Set `IDLE_TIMEOUT` when selecting either `IDLE` or `RESUME`.

For example, `EVENT_TYPE(WINDOW_OPEN | WINDOW_CLOSE)` calculates twice, once at open and once at close. For an opening alert followed by a calculation at close, keep the default calculation event and subscribe to both with `NOTIFY ... ON (WINDOW_OPEN | WINDOW_CLOSE)`. See [Event Notifications](../results/notifications.md).

For example, if backfill ends partway through a one-minute `INTERVAL` window, an explicit opening calculation still runs. The stream suppresses the historical opening notification for that window. See [backfill boundaries](history.md#history-boundary).

## IGNORE_NODATA_TRIGGER {#ignore-nodata-trigger}

For a per-meter `INTERVAL(1m)` rollup, suppose A has no readings during the minute starting at 10:01. When later data advances the windows, `IGNORE_NODATA_TRIGGER` skips that empty minute for A. To detect that A has stopped reporting, use the per-group `IDLE_TIMEOUT` described below.

By default, the stream does not skip a trigger just because it has no input. With `IGNORE_NODATA_TRIGGER`, `INTERVAL` skips empty windows. Standalone `SLIDING` and `PERIOD` with a trigger table skip a tick if there was no input since the preceding tick. A `PERIOD` stream without a trigger table still runs on schedule. The option tests trigger input. It cannot predict whether the calculation query's `WHERE` clause will remove every row.

## IDLE_TIMEOUT {#idle-timeout}

For example, group `meters` by `tbname` and set `IDLE_TIMEOUT(30s) | EVENT_TYPE(IDLE | RESUME)`. If meter A stops reporting for 40 seconds while B keeps reporting, only A emits an `IDLE` event, once. A emits `RESUME` when its next reading arrives at second 40. Include `WINDOW_CLOSE` in `EVENT_TYPE` to receive regular close events as well.

`IDLE_TIMEOUT(duration_time)` measures silence per group using elapsed processing time. A monotonic clock keeps system clock changes from affecting the interval. Use `a`, `s`, `m`, `h`, or `d` for values from one second through ten days. Subscribing to `IDLE` or `RESUME` requires a timeout. Each silent period produces at most one idle event. New input allows another period to begin.

### Notify only when a meter stops and resumes reporting

This stream stores no results and subscribes only to idle and resume events. `IDLE_TIMEOUT` sets the wait. `EVENT_TYPE` selects the events to trigger, and `NOTIFY ... ON` selects the events to deliver. The receiver runs on the `taosd` host.

```sql
CREATE STREAM meter_silence INTERVAL(1m)
  FROM meters PARTITION BY tbname
  STREAM_OPTIONS(IDLE_TIMEOUT(30s) | EVENT_TYPE(IDLE | RESUME))
  NOTIFY('ws://localhost:8080/notify') ON (IDLE | RESUME);
```

![Meter A stops after second 0. It produces one idle event after about 30 seconds and resumes at second 40. Meter B reports every ten seconds and stays active.](../../assets/stream-idle-groups.svg)

The axis shows elapsed processing time. When a meter reconnects and uploads old readings, distinguish their sample times from their arrival times. A receiver can pair the `IDLE` and `RESUME` for one interruption by their shared `triggerId`.

## CONFIG {#config}

For a reporting week starting on Monday in Shanghai, use the configuration below when creating the calendar-week stream. Its week boundaries stay the same when an operator later connects from another timezone.

The stream timezone and first day of week can be set only with `CONFIG` inside `STREAM_OPTIONS`. There is no standalone stream `TIMEZONE` clause, and `ALTER STREAM` cannot change these values. If `CONFIG` is omitted, the system still writes the timezone and first day of week already in effect on the connection that creates the stream. For the full rules, unit support, and upgrade notes, see [Timezone and Natural Time Units](../../05-tdengine-sql/10-time/01-timezone.md#stream-time-configuration).

```sql
STREAM_OPTIONS(CONFIG(timezone = 'Asia/Shanghai', firstDayOfWeek = 1))
```

- `timezone` is a string in the same formats as `SET TIMEZONE`. `firstDayOfWeek` is an integer from `0` to `6` (`0` is Sunday, `1` is Monday).
- Key names are case-insensitive, but only `timezone` and `firstDayOfWeek` are accepted. Aliases such as `tz` or `first_day_of_week` are not valid. `CONFIG()` cannot be empty.
- You can write multiple `CONFIG` blocks. When a key appears more than once, the last value wins. If only one key is written, the other uses the value already in effect on the current connection.
- After creation, both values are written into the stream definition. `SHOW CREATE STREAM` shows one complete `CONFIG` with missing keys filled in. Stop, start, restart, and dump then restore keep the saved values. Changing the current connection or server timezone does not change an existing stream. To change them, drop the stream and create it again.

[Full CREATE STREAM syntax](../reference/create-stream.md)

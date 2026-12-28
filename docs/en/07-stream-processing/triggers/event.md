---
title: "Event Window (EVENT_WINDOW)"
sidebar_position: 7
toc_max_heading_level: 4
---

Use `EVENT_WINDOW` to report the period from a voltage rise through recovery. `START WITH` specifies when the event begins. To include the recovery reading, specify an end condition with `END WITH`. Each meter tracks its own events.

## Record a voltage rise through recovery

```sql
CREATE STREAM meter_voltage_events
  EVENT_WINDOW(START WITH voltage > 250 END WITH voltage <= 250)
  FROM meters PARTITION BY tbname INTO meter_incidents
  AS SELECT _twstart AS ts, _twend AS recovery_time, _twrownum AS samples;
```

Starting at second 0, the meter reports 248, 249, 253, 255 and 249 V at one-second intervals. The 253 V reading at second 2 starts the event. The 255 V reading at second 3 belongs to the same event. The 249 V reading at second 4 ends it. The single result starts at second 2, records recovery at second 4 and has `samples` equal to 3. To count only the two high readings, see [state and event boundaries](comparison.md#state-or-event).

## TRUE_FOR: how many consecutive readings? {#debounce}

Add `TRUE_FOR(START(COUNT 2))` to `START WITH voltage > 250 END WITH voltage <= 250`. The second consecutive high reading confirms opening. The first reading in that streak supplies the window start.

![With readings of 253, 248, 252, 255 and 249 V, the isolated high is ignored. Second 3 confirms a window starting at second 2.](../../assets/stream-event-start-count.svg)

`TRUE_FOR(COUNT 2)` checks the row count of the entire window. Put the threshold inside `START(...)` to require consecutive high readings.

## Syntax and behavior

```sql
EVENT_WINDOW(START WITH start_condition [END WITH end_condition]) [TRUE_FOR(true_for_expr)]
```

### Does the recovery reading count? {#end-condition}

One meter reports 248, 253, 253, and 249 V once a second starting at second 0. Both definitions detect the end when 249 V arrives at second 3, but they record different end times.

| Condition | Readings in the event | `_twend` | `_twrownum` |
| --- | --- | --- | --- |
| `START WITH voltage > 250` | 253, 253 V | Second 2 | 2 |
| `START WITH voltage > 250 END WITH voltage <= 250` | 253, 253, 249 V | Second 3 | 3 |

With a single start condition and no `END WITH`, the event ends when the start condition stops matching. An explicit end condition can use a different recovery threshold. For example, start above 250 V and close at or below 245 V. An intermediate reading of 248 V leaves the event open.

Specify a trigger table. For a supertable, include `tbname` in the grouping. Both conditions can reference columns and tags. `PRE_FILTER` runs first, so keep any rows needed to confirm recovery.

### Choose a voltage limit by workshop {#tag-threshold}

Workshop 1 uses 250 V and the others use 240 V. The `groupId` tag selects the limit. A 245 V reading opens a window in workshop 2 and leaves a window closed in workshop 1.

```sql
CREATE STREAM s_tag_event
  EVENT_WINDOW(
    START WITH voltage > CASE WHEN groupId = 1 THEN 250 ELSE 240 END
    END WITH voltage <= CASE WHEN groupId = 1 THEN 250 ELSE 240 END
  )
  FROM meters
  PARTITION BY tbname
  INTO meters_event_out
  AS
    SELECT
      _twstart AS ts,
      _twend AS te,
      _twrownum AS cnt;
```

### TRUE_FOR Configuration Examples

`TRUE_FOR` can test the whole event or require consecutive readings to confirm opening or closing. Separate the three tests with commas. Each can appear once, in any order. Durations use milliseconds through weeks. See [Time Units](../../05-tdengine-sql/01-datatype.md#time-units).

- A **whole-window** limit tests the duration or number of readings in the event.
- **`START(...)`** delays opening until the start condition holds long enough. `_twstart` refers back to the first consecutive match. The readings used to confirm opening remain in the window.
- **`END(...)`** delays closing until the end condition holds long enough. `_twend` is the first consecutive match. It counts toward the calculation. Later confirmation rows do not. If a nonmatching reading interrupts confirmation, the window stays open and counting restarts.

| Configuration | Meaning |
| --- | --- |
| `TRUE_FOR(1m)` | Filters out windows shorter than 1 minute; the start condition need not remain true throughout the window. |
| `TRUE_FOR(START(1m))` | Confirms opening after the start condition remains true for at least 1 minute. |
| `TRUE_FOR(END(1m))` | Confirms closing after the end condition remains true for at least 1 minute. |
| `TRUE_FOR(START(COUNT 3))` | Confirms opening after 3 consecutive rows satisfy the start condition. |
| `TRUE_FOR(START(1m AND COUNT 3))` | Requires the start condition to remain true for at least 1 minute and at least 3 consecutive rows. |
| `TRUE_FOR(END(10s OR COUNT 3))` | Confirms closing when the end condition remains true for at least 10 seconds or at least 3 consecutive rows. |
| `TRUE_FOR(2m, START(1m), END(COUNT 2))` | Sets separate opening and closing thresholds, and filters out windows whose final duration is less than 2 minutes. |

- Duration is measured using the timestamps of the data evaluated by the window, not elapsed system time. For example, if the first matching row is timestamped `10:00:00`, a later matching row timestamped at least `10:01:00` is needed to satisfy `START(1m)`. Without new data, waiting 1 minute does not confirm opening.
- Consecutive rows must all satisfy the corresponding condition; a fixed sampling interval is not required. An interruption resets both duration and row count, which restart at the next matching row.
- If `START(...)` or `END(...)` is omitted, the first row satisfying the corresponding condition opens or closes the window. Omitting the window-level `limit_expr` adds no filter on the whole window's duration or row count. Commas separate the three parameters; they do not mean logical `OR`.
- `START(...)` / `END(...)` apply to single-level `STATE_WINDOW` and single-condition `EVENT_WINDOW`. They do not support start event trees with multiple conditions described in the next section or nested state windows. A single Boolean start expression containing `AND` / `OR` is still a single start condition.

This temperature alarm confirms opening after the temperature stays at or above 80 for at least 1 minute, confirms closing after 2 consecutive rows below 80, and outputs statistics only on closing:

```sql
CREATE DATABASE true_for_demo;

USE true_for_demo;

CREATE TABLE sensor (
  ts          TIMESTAMP,
  temperature INT
);

CREATE STREAM temperature_alarm
  EVENT_WINDOW(START WITH temperature >= 80 END WITH temperature < 80) TRUE_FOR(START(1m), END(COUNT 2))
  FROM sensor
  STREAM_OPTIONS(EVENT_TYPE(WINDOW_CLOSE))
  INTO temperature_alarm_out
  AS
    SELECT
      _twstart AS ts,
      _twend AS te,
      COUNT(*) AS cnt
    FROM %%trows;
```

After the stream is ready, insert the following data in timestamp order:

```sql
INSERT INTO sensor
VALUES ('2026-01-01 10:00:00', 85)
       ('2026-01-01 10:00:30', 70)
       ('2026-01-01 10:01:00', 85)
       ('2026-01-01 10:01:30', 86)
       ('2026-01-01 10:02:00', 87)
       ('2026-01-01 10:02:10', 70)
       ('2026-01-01 10:02:20', 69);

SELECT
  ts,
  te,
  cnt
FROM temperature_alarm_out;
```

The window is evaluated as follows:

| Data timestamp | Temperature | Window evaluation |
| --- | --- | --- |
| `10:00:00` | 85 | Starts tracking the duration of the start condition. |
| `10:00:30` | 70 | Interrupts the start condition and resets the accumulated values; no window forms. |
| `10:01:00` | 85 | Starts tracking the start condition again. |
| `10:01:30` | 86 | The condition has held for 30 seconds; opening is not yet confirmed. |
| `10:02:00` | 87 | The condition has held for 1 minute; opening is confirmed with `_twstart = 10:01:00`. |
| `10:02:10` | 70 | The first row satisfies the end condition; closing is not yet confirmed. |
| `10:02:20` | 69 | The second consecutive row satisfies the end condition; closing is confirmed with `_twend = 10:02:10`. |

After the stream finishes computing, the expected result is one row: `ts = 2026-01-01 10:01:00.000`, `te = 2026-01-01 10:02:10.000`, and `cnt = 4`. The window includes the four rows from `10:01:00` through `10:02:10`; the `10:02:20` row only confirms closing. Adding a window-level filter with `TRUE_FOR(2m, START(1m), END(COUNT 2))` suppresses this result because the window lasts only 70 seconds.

### Why use COUNT(*) in this example? {#count-confirmed-close}

The report counts the readings used by the calculation, 85, 86, 87 and 70 °C. With `END(COUNT 2)`, the first reading below 80 °C ends the window, and the second confirms it. For these inputs and thresholds, the current version returns 3 for `_twrownum` and 4 for `COUNT(*) FROM %%trows`. Keep `COUNT(*)` to include the reading at the end.

## Event Window Trigger with a Start Event Tree

```sql
EVENT_WINDOW(START WITH start_event_item [END WITH end_condition]) [TRUE_FOR(true_for_expr)]

start_event_item:
    search_condition [TRUE_FOR(limit_expr)]
  | (start_event_item, start_event_item [, ...])
```

Use a start event tree when a report needs both an incident category and the specific condition that matched. `START WITH (a, b)` identifies `a` and `b` separately. If the report only needs to know whether either is true, use `START WITH a OR b`.

- The **outer event (envelope)** covers the incident. It closes when no start condition matches. An optional `END WITH` takes one expression. When it matches, the outer event and all open descendants close.
- A **group** combines conditions in parentheses, separated by commas. Groups can nest. A **leaf** is an individual condition. A group cannot take a local limit such as `START WITH (c1 >= 12, c2 < 215) TRUE_FOR(1s)`.
- Only one path from the outer event to a leaf is active at a time. When multiple leaves match the same row, priority follows depth-first order from left to right. A higher-priority leaf can take over once it satisfies its own limit.
- The outer event and groups use the whole-window `TRUE_FOR`. A leaf can override it with a duration, count, or both combined with `AND` or `OR`. The tree does not support `START(...)` or `END(...)` within `TRUE_FOR`.
- Conditions can still reference tags. As with a single condition, group a supertable by `tbname`. Pre-filtering runs before condition evaluation.

The outer event uses the empty path. At each level, numbering starts at `0` in SQL order. A dot joins levels, as in `0.1`. Different incidents can share the same `conditionPath`. Use `triggerId` in notifications to distinguish them.

```sql
CREATE STREAM s_event_tree
  EVENT_WINDOW(
    START WITH (
      (current >= 12 TRUE_FOR(1s), current >= 10),
      voltage < 215 TRUE_FOR(COUNT 3)
    )
    END WITH voltage < 210
  ) TRUE_FOR(10s)
  FROM meters
  PARTITION BY tbname
  INTO event_tree_out(ts, path COMPOSITE KEY, cnt)
  AS
    SELECT
      _twstart,
      _event_condition_path,
      _twrownum;
```

Suppose `d1` stays at 240 V. Current is 11 A at seconds 0, 5 and 10, then falls to 8 A at second 12. The readings satisfy `current >= 10` for the ten seconds required by the outer `TRUE_FOR(10s)`. At second 12 no start condition holds, so the windows close.

![11 A matches path 0.1. Its group at path 0 and the outer event with an empty path also produce results. Paths 0.0 and 1 do not match.](../../assets/stream-event-path.svg)

Three rows start at second 0, all with `cnt` equal to 3. Their `path` values are `""`, `"0"` and `"0.1"`. The outer event, called the envelope, covers the entire incident. The group identifies the category and the leaf identifies the specific condition. The query reads the count from `_twrownum`. A key based on the start alone could not keep all three rows.

The condition paths in this example are:

| Node | `conditionPath` |
| --- | --- |
| envelope | `""` |
| group `(current >= 12 TRUE_FOR(1s), current >= 10)` | `"0"` |
| `current >= 12 TRUE_FOR(1s)` | `"0.0"` |
| `current >= 10` | `"0.1"` |
| `voltage < 215 TRUE_FOR(COUNT 3)` | `"1"` |

You can write `_event_condition_path` to the output table. It is recommended to use `_twstart` together with `_event_condition_path` to identify output rows, so that envelope, group, and leaf results that share the same `_twstart` do not overwrite each other.

## Event Window Trigger

This workstation uses the virtual table `idmp.vt_envsens02_471544` with primary timestamp `ts` and temperature column `temp`. The window opens above 80 °C and closes at or below 80 °C. For windows lasting at least ten minutes, the query reads the original interval including the recovery row and averages the temperatures. This stream ignores out-of-order triggers.

```sql
CREATE STREAM `idmp`.`ana_temp`
  EVENT_WINDOW(START WITH `temp` > 80 END WITH `temp` <= 80) TRUE_FOR(10m)
  FROM `idmp`.`vt_envsens02_471544`
  STREAM_OPTIONS(IGNORE_DISORDER)
  INTO `idmp`.`ana_temp`
  AS
    SELECT
      _twstart AS output_timestamp,
      AVG(`temp`) AS `avgtemp`
    FROM idmp.`vt_envsens02_471544`
    WHERE ts >= _twstart
      AND ts <= _twend;
```

[Full CREATE STREAM syntax](../reference/create-stream.md)

---
sidebar_label: Stream Syntax
title: Stream Syntax
description: CREATE/SHOW/start/stop stream syntax and parameter descriptions
toc_max_heading_level: 4
---

## Create a Stream

```sql
CREATE STREAM [IF NOT EXISTS] [db_name.]stream_name options [INTO [db_name.]table_name] [NODELAY_CREATE_SUBTABLE] [OUTPUT_SUBTABLE(tbname_expr)] [(column_name1, column_name2 [COMPOSITE KEY][, ...])] [TAGS (tag_definition [, ...])] [AS subquery]

options: {
    trigger_type [FROM trigger_source] [{PARTITION BY col1 [, ...] | ROLLUP BY tag_name}] [STREAM_OPTIONS(stream_option [|...])] [notification_definition]
}

trigger_source: {[db_name.]table_name | TABLE(TIME_ALIGN(TABLE [db_name.]virtual_table [, output_raw] [, 'column_list']))}

trigger_type: {
    PERIOD(period_time[, offset_time])
  | SLIDING(sliding_val[, offset_time][, col1[, ...]])
  | INTERVAL(interval_val[, interval_offset][, col1[, ...]]) [SLIDING(sliding_val)]
  | SESSION(ts_col, session_val)
  | STATE_WINDOW(state_expr [, state_expr ...]) [EXTEND(extend_val)] [ZEROTH_STATE(zeroth_val [, zeroth_val ...])] [TRUE_FOR(true_for_expr)]
  | EVENT_WINDOW(START WITH start_condition END WITH end_condition) [TRUE_FOR(true_for_expr)]
  | EVENT_WINDOW(START WITH start_event_item [END WITH end_condition]) [TRUE_FOR(true_for_expr)]
  | COUNT_WINDOW(count_val[, sliding_val][, col1[, ...]])
  | WINDOW(named_nonleaf_window [, named_nonleaf_window ...], leaf_window)
}

named_nonleaf_window: nested_window_type AS layer_name

leaf_window: nested_window_type [AS layer_name]

nested_window_type: {
    SLIDING(sliding_val[, offset_time])
  | INTERVAL(interval_val[, interval_offset]) [SLIDING(sliding_val)]
  | SESSION(ts_col, session_val)
  | STATE_WINDOW(state_expr [, state_expr ...]) [EXTEND(extend_val)] [ZEROTH_STATE(zeroth_val [, zeroth_val ...])] [TRUE_FOR(true_for_expr)]
  | EVENT_WINDOW(START WITH start_condition END WITH end_condition) [TRUE_FOR(true_for_expr)]
  | EVENT_WINDOW(START WITH start_event_item [END WITH end_condition]) [TRUE_FOR(true_for_expr)]
  | COUNT_WINDOW(count_val[, sliding_val][, col1[, ...]])
}

start_event_item:
    search_condition [TRUE_FOR(limit_expr)]
  | (start_event_item, start_event_item [, ...])

true_for_expr:
    true_for_arg [, true_for_arg [, true_for_arg]]

true_for_arg: {
    limit_expr
  | START(limit_expr)
  | END(limit_expr)
}

limit_expr: {
    duration_time
  | tag_name
  | COUNT count_val
  | COUNT tag_name
  | duration_time AND COUNT count_val
  | duration_time AND COUNT tag_name
  | tag_name AND COUNT count_val
  | tag_name AND COUNT tag_name
  | duration_time OR COUNT count_val
  | duration_time OR COUNT tag_name
  | tag_name OR COUNT count_val
  | tag_name OR COUNT tag_name
}

stream_option: {WATERMARK(duration_time) | EXPIRED_TIME(exp_time) | IGNORE_DISORDER | DELETE_RECALC | DELETE_OUTPUT_TABLE | FILL_HISTORY[(start_time)] | FILL_HISTORY_FIRST[(start_time)] | CALC_NOTIFY_ONLY | LOW_LATENCY_CALC | PRE_FILTER(expr) | FORCE_OUTPUT | MAX_DELAY(delay_time | tag_name) | EVENT_TYPE(event_types) | IGNORE_NODATA_TRIGGER | IDLE_TIMEOUT(duration_time) | FLUSH_ON_OUTER_CLOSE | CONFIG(config_item [, config_item ...])}

config_item: {timezone = timezone_name | firstDayOfWeek = first_day_of_week}

notification_definition:
    NOTIFY([url [, ...]]) [ON (event_types)] [WHERE condition] [NOTIFY_OPTIONS(notify_option[|notify_option])] [NOTIFY_PERSIST('db_name')]

notify_option: NOTIFY_HISTORY

event_types:
    event_type [|event_type]

event_type: {WINDOW_OPEN | WINDOW_CLOSE | IDLE | RESUME}

tag_definition:
    tag_name type_name AS expr
```

An empty URL list (`NOTIFY()`) requires `NOTIFY_PERSIST('db_name')`.

From `v3.4.3`, creating a stream writes the timezone and first day of week into the stream definition. `PERIOD`, `SLIDING`, and `INTERVAL` also extend support for day, week, month, quarter, and year. See [Timezone and Natural Time Units](../05-tdengine-sql/10-time/01-timezone.md#stream-time-configuration).

### TIME_ALIGN trigger tables

A stream can read a local virtual table, virtual child table, or virtual supertable with this trigger source.

```sql
FROM TABLE(TIME_ALIGN(TABLE [db_name.]virtual_table [, output_raw] [, 'column_list']))
```

The stream merges source timestamps for each virtual child, fills each configured column with its most recent non-NULL value, applies `PRE_FILTER`, then evaluates the window. A filtered row can supply the predecessor of a later row. `PREV(8s)` includes a value exactly eight seconds old. An expired value contributes NULL at the next input row. With `output_raw=FALSE` (the default), the configured input columns determine which source timestamps participate. With TRUE, all raw data columns contribute timestamps.

The columns used for alignment, timestamps, grouping and filtering must resolve to local sources when the stream runs. You can recreate the stream if the source table or database of an unused column has been dropped. Trigger rules accept `PREV` and `PREV(duration)`; `NEXT` and `LINEAR` are not supported in stream `TIME_ALIGN`. Ordinary `TIME_ALIGN` queries still support `NEXT`, as well as `LINEAR` and `LINEAR(duration)`. An aligned trigger rejects `%%trows` and the combination of `PERIOD` and `PRE_FILTER`. With `PERIOD` alone, the selected sources determine whether input arrived. In the calculation query, `%%tbname` refers to the actual table when the grouping permits it. Specify TIME_ALIGN and any calculation filter in that query to apply them there.

### Trigger Methods in Stream Processing

Event triggers are the driving mechanism for stream processing. The source of an event trigger can vary—it may come from data being written to a table, from the analytical results of computations on a table, or even from no table at all. When the stream processing engine detects that the user-defined trigger conditions are met, it initiates the computation. The number of times the condition is met corresponds exactly to the number of times computation is triggered. The trigger object and the computation object are independent of each other. Users can flexibly define and use various types of windows to generate trigger events, with support for triggering on window open, window close, or both. Group-based triggering is supported, as well as pre-filtering of trigger data so that only data meeting the criteria will be considered for triggering.

#### Trigger Types

The trigger type is specified using trigger_type and includes: scheduled trigger, sliding trigger, time window trigger, session window trigger, state window trigger, event window trigger, and count window trigger. When using state windows, event windows, or count windows with a supertable, they must be used together with `partition by tbname`.

##### Scheduled Trigger

```sql
PERIOD(period_time[, offset_time])
```

A scheduled trigger is driven by a fixed interval based on the system time, essentially functioning as a scheduled task. It does not belong to the category of window triggers. Parameter definitions are as follows:

- period_time: The scheduling interval. Supported time units are listed in [Time Units](../05-tdengine-sql/01-datatype.md#time-units) (milliseconds through years). The supported range is `[10a, 3650d]`.
- offset_time: (Optional) Shifts the trigger time later from the alignment point. `AUTO` and negative values are not supported, and the offset must be strictly less than `period_time`. The rules match offsets of `INTERVAL` in query statements: when months are compared with days or other units, a month is estimated as 28 days.

Usage Notes:

- When the scheduling interval is less than one day, the base time is calculated as midnight (00:00) plus the scheduling offset. The next trigger time is determined based on this base time and the specified interval. The base time resets to midnight each day. The time between the last trigger of one day and the base time of the next day may be shorter than the scheduling interval. For example:
  - If the scheduling interval is 5 hours 30 minutes, the trigger times for the day will be [00:00, 05:30, 11:00, 16:30, 22:00]. The trigger times for subsequent days will be the same.
  - With the same interval but an offset of 1 minute, the trigger times will be [00:01, 05:31, 11:01, 16:31, 22:01] each day.
  - Under the same conditions, if the stream is created when the system time is 12:00, the trigger times for the current day will be [16:31, 22:01]. From the next day onwards, the trigger times will be [00:01, 05:31, 11:01, 16:31, 22:01].
- When the scheduling interval is greater than or equal to 1 day, the base time is the Unix epoch (1970-01-01 00:00:00) in the timezone saved in the stream definition, plus the scheduling offset, then aligned to the trigger interval. Changing the server or connection timezone after creation does not change an existing stream. The start of a week comes from the `firstDayOfWeek` saved in the stream definition. For example:
  - With a scheduling interval of 2 days, triggers align to times that are integer multiples of 2 days from the epoch (for example 1970-01-03 00:00:00, 1970-01-05 00:00:00).
  - With `firstDayOfWeek = 1`, `PERIOD(1w)` aligns to Monday 00:00:00; `PERIOD(1w, 1d)` fires on Tuesday 00:00:00.
  - `PERIOD(1n)` aligns to the 1st of each month at 00:00:00; `PERIOD(1n, 14d)` fires on the 15th of each month at 00:00:00.
  - `PERIOD(1y)` aligns to January 1 at 00:00:00 each year; `PERIOD(1y, 31d)` fires on February 1 at 00:00:00 each year.
  - For `PERIOD(1q)`, `q` is treated as 3 months and aligns to the first day of a quarter.

Applicable scenarios: Situations requiring scheduled computation driven continuously by system time, such as generating daily statistics every hour, or sending scheduled statistical reports once a day.

##### Sliding Trigger

```sql
SLIDING(sliding_val[, offset_time][, col1[, ...]])
```

A sliding trigger drives execution based on a fixed interval of event time for data written to the trigger table. It is not considered a window trigger. A trigger table must be specified. The trigger times and time offset rules are the same as for scheduled triggers, with the only difference being that the system time is replaced by event time.

Parameter definitions are as follows:

- sliding_val: Required. The sliding duration based on event time.
- offset_time: Optional. Shifts the sliding trigger time later from the alignment point. `AUTO` and negative values are not supported, and the offset must be strictly less than `sliding_val`. The rules match offsets of `INTERVAL` in query statements: when months are compared with days or other units, a month is estimated as 28 days.
- `col1[, ...]`: Optional data columns of a virtual trigger table. Specify the column names after the duration and optional offset to [select the trigger data source by column](#select-trigger-data-source-by-column).

Usage Notes:

- A trigger table must be specified. When the trigger table is a supertable, grouping by tags or subtables is supported, as well as no grouping.
- Supports sliding triggers after processing and filtering the incoming data (conditional triggers).
- `SLIDING` without `INTERVAL` can use month, quarter, and year (`n`/`q`/`y`). Sliding triggers advance by event time and interval; that is not the same as splitting windows with `INTERVAL`. Alignment to natural boundaries such as week and month uses the timezone and first day of week saved on that stream.

Applicable scenarios: Situations where calculations need to be driven continuously and periodically based on event time, such as generating daily statistical data every hour or sending scheduled reports each day.

##### Time Window Trigger

```sql
INTERVAL(interval_val[, interval_offset][, col1[, ...]]) [SLIDING(sliding_val)]
```

A time window trigger refers to triggering based on incoming data written to the trigger table, using event time and a fixed window size that slides over time. The INTERVAL window must be specified. This is a type of window trigger, and a trigger table must be specified.

The starting point for a time window trigger is the beginning of the window. By default, windows are divided starting from Unix time 0 (1970-01-01 00:00:00 UTC). You can change the starting point of the window division by specifying a window time offset. Parameter definitions are as follows:

- interval_val: Required. The duration of the interval window.
- interval_offset: Optional. Shifts the window start later from the alignment point. `AUTO` and negative values are not supported, and the offset must be strictly less than `interval_val`. The rules match offsets of `INTERVAL` in query statements: when months are compared with days or other units, a month is estimated as 28 days.
- `col1[, ...]`: Optional data columns of a virtual trigger table. Specify the column names after the duration and optional offset of `INTERVAL` to [select the trigger data source by column](#select-trigger-data-source-by-column).
- sliding_val: Optional. The sliding step based on event time. If omitted, the step equals the window width and adjacent windows do not overlap.

Usage Notes:

- A trigger table must be specified. When the trigger table is a supertable, grouping by tags or subtables is supported, as well as no grouping.
- Supports conditional time window triggers after processing and filtering the incoming data.
- `interval_val` supports `a`/`s`/`m`/`h`/`d`/`w`/`n`/`q`/`y`. `q` is treated as 3 months. When `sliding_val` is written, only `a`/`s`/`m`/`h`/`d`/`w` are supported, not month, quarter, or year. Therefore `INTERVAL(1n)` is valid and `INTERVAL(1n) SLIDING(1n)` is invalid; to split by calendar month with non-overlapping windows, write `INTERVAL(1n)`. An explicit sliding step in a stream only needs to be greater than 0. It may be larger than the window width (there will be gaps between windows), and it does not need to be at least 1% of the window width. This differs from `INTERVAL ... SLIDING` in query statements.
- Offsets for `PERIOD`, `SLIDING` without `INTERVAL`, and `INTERVAL` follow the same rules. For example, `PERIOD(1n, 27d)`, `SLIDING(1q, 83d)`, and `INTERVAL(29d, 1n)` are valid; `PERIOD(1n, 28d)`, `SLIDING(1q, 84d)`, `INTERVAL(1w, AUTO)`, and any negative offset are invalid. When `INTERVAL` windows use day, week, or month, they use the timezone and first day of week saved on that stream. Even with the same unit, the trigger times of `PERIOD`, `SLIDING` without `INTERVAL`, and `INTERVAL` are not necessarily the same.
- When you write `INTERVAL(...) SLIDING(...)`, `SLIDING` can only take the sliding step. To shift the window start, put the offset in `INTERVAL`: `INTERVAL(interval_val, interval_offset) SLIDING(sliding_val)`.

Applicable Scenarios: Suitable for event-time-based scheduled window calculations, such as generating hourly statistics for that hour, or calculating data within the last 5-minute window every hour.

#### Select Trigger Data Source by Column

Starting from `v3.5.0.0`, when you create a stream, you can specify one or more virtual table data columns in `INTERVAL` or standalone `SLIDING`, for example `INTERVAL(1h, 10m, current, voltage) SLIDING(5m)` or `SLIDING(5m, current)`. If you omit the column list, the existing trigger rules apply.

- The trigger table must be a virtual supertable and must use `PARTITION BY tbname`. Column names must be ordinary data columns of the table; the primary timestamp column, tags, and expressions are not supported. Nested windows and external data sources do not support this column parameter.
- Each virtual child table determines its driving tables from the references of the selected columns. When multiple columns reference the same entity table, writes to that table participate in trigger evaluation only once. If a write updates only other columns of a driving table, or writes `NULL` to the selected columns, that write still participates in trigger evaluation.
- When data is written only to a non-driving table, the event time of that group does not advance, and no out-of-order recalculation is initiated for that write. The input time range of automatic history backfill is determined by the driving tables. Manual recalculation and `DELETE_RECALC` follow their own rules.
- The column list only selects the trigger data source. The calculation query can still read the back-reference result columns in the virtual child table through `FROM %%tbname`.

For example, the raw meter table `meter_raw` stores current, and the result child table `out_meter_v` of the stream stores the hourly average current. First create the result child table, then create the virtual child table that references these two entity tables.

```sql
CREATE DATABASE power;
USE power;

CREATE TABLE meter_raw (ts TIMESTAMP, current FLOAT);
CREATE STABLE hourly_current (ts TIMESTAMP, avg_current DOUBLE)
  TAGS (tag_tbname VARCHAR(270));
CREATE TABLE out_meter_v
  USING hourly_current
  TAGS ('meter_v');

CREATE STABLE meters_v (
  ts                 TIMESTAMP,
  current            FLOAT,
  hourly_avg_current DOUBLE
) TAGS (
  device INT
)
  VIRTUAL 1;
CREATE VTABLE meter_v (
  current FROM power.meter_raw.current,
  hourly_avg_current FROM power.out_meter_v.avg_current
)
  USING meters_v
  TAGS (1);

CREATE STREAM meter_hourly
  INTERVAL(1h, current) SLIDING(1h)
  FROM meters_v
  PARTITION BY tbname
  STREAM_OPTIONS(IGNORE_NODATA_TRIGGER)
  INTO hourly_current
    OUTPUT_SUBTABLE(CONCAT('out_', tbname))
  AS
    SELECT
      _twend + 0s AS ts,
      AVG(current) AS avg_current
    FROM %%tbname
    WHERE ts >= _twstart AND ts < _twend;
```

Writes to `meter_raw` advance the windows of the `meter_v` group. Results written by the stream to `out_meter_v` can be read from `meter_v.hourly_avg_current`. Because the result table and the driving table are separate, writing back results does not trigger that group again.

##### Session Window Trigger

```sql
SESSION(ts_col, session_val)
```

A session window trigger divides the incoming data written to the trigger table into windows based on session boundaries, and triggers when a window starts and/or closes. Parameter definitions are as follows:

- ts_col: The name of the primary key column.
- session_val: The maximum time gap for records to belong to the same session. Records with a time gap less than or equal to session_val are considered part of the same session.

Usage Notes:

- A trigger table must be specified. When the trigger table is a supertable, grouping by tags or subtables is supported, as well as no grouping.
- Supports conditional window triggering after filtering the written data.

Applicable Scenarios: Suitable for use cases where computations and/or notifications need to be driven by session windows.

##### State Window Trigger

```sql
STATE_WINDOW(state_expr [, state_expr ...]) [EXTEND(extend_val)] [ZEROTH_STATE(zeroth_val [, zeroth_val ...])] [TRUE_FOR(true_for_expr)]
```

A state window trigger divides the written data of the trigger table into windows based on one or more state keys. A trigger occurs when a window is opened and/or closed. Parameter definitions are as follows:

- state_expr: One or more state keys. Each state key can be a column reference or a tag column, or an expression such as `CASE WHEN`, `IF`, or `CAST`. The result type must be integer, boolean, or `VARCHAR`.
- extend_val (optional): Specifies the extension strategy for the start and end of a window. `EXTEND(0)` is the default behavior. `EXTEND(1)` keeps the window start unchanged and extends the window end forward to just before the next window starts. `EXTEND(2)` keeps the window end unchanged and extends the window start backward to just after the previous window ends.
- zeroth_val (optional): Specifies the zero state. The number of arguments must match the number of state keys. Any argument other than `NO_ZEROTH` must be a constant and convertible to the corresponding state-key type. `NO_ZEROTH` means the corresponding position does not participate in zero-state matching. A window is filtered only when all constrained positions match their zero-state values.
- true_for_expr (optional): Specifies the filtering condition for windows. Only windows that meet the condition will generate a trigger. Supports the following four modes:
  - `TRUE_FOR(duration_time)`: Filters based on duration only. The window duration must be greater than or equal to `duration_time`.
  - `TRUE_FOR(COUNT n)`: Filters based on row count only. The window row count must be greater than or equal to `n`.
  - `TRUE_FOR(duration_time AND COUNT n)`: Both duration and row count conditions must be satisfied.
  - `TRUE_FOR(duration_time OR COUNT n)`: Either duration or row count condition must be satisfied.

  Where `duration_time` is a positive time value. Supported time units are listed in [Time Units](../05-tdengine-sql/01-datatype.md#time-units) (milliseconds through weeks only). Examples: `TRUE_FOR(10m)`, `TRUE_FOR(COUNT 100)`, `TRUE_FOR(10m AND COUNT 100)`, `TRUE_FOR(10m OR COUNT 100)`.

Usage Notes:

- A trigger table must be specified. When the trigger table is a supertable, grouping by tags or subtables is supported, as well as no grouping.
- State windows support single-key and multi-key definitions. The current window closes when any state key changes.
- When used with a supertable, it must be combined with PARTITION BY tbname.
- Supports conditional window triggering after filtering the written data.
- If all state-key columns are `NULL`, the row follows the existing `NULL` behavior of state windows. If only some state-key columns are `NULL`, consecutive partial-`NULL` rows are handled as a whole and may merge into the previous window, merge into the next window, or become an independent window.
- The table below shows the most common merge outcomes for state-window triggers. In each row, “merge into previous”, “merge into next”, and “independent window” all refer to the consecutive partial-`NULL` rows in the middle:

| Input sequence (state keys) | `EXTEND(0)` | `EXTEND(1)` | `EXTEND(2)` |
| --- | --- | --- | --- |
| `(1, 10) -> (1, NULL) -> (1, 20)` | Merge into previous | Merge into previous | Merge into next |
| `(1, 'a') -> (1, NULL) -> (2, 'a')` | Merge into previous | Merge into previous | Independent window |
| `(1, 'a') -> (NULL, 'b') -> (1, 'b')` | Merge into next | Independent window | Merge into next |
| `(1, 'a') -> (NULL, 'b') -> (2, 'a')` | Independent window | Independent window | Independent window |

- If a consecutive partial-`NULL` run contains all-`NULL` rows in the middle, those all-`NULL` rows are handled together with that run. For example, in `(1, 'a') -> (1, NULL) -> (NULL, NULL) -> (1, NULL) -> (2, 'a')`, the three middle rows are handled together: `EXTEND(0)` and `EXTEND(1)` merge them into the previous window, while `EXTEND(2)` keeps them as an independent window.
- `ZEROTH_STATE(...)` works position by position. A window is filtered only when every participating position equals its configured zero-state value. If a position uses `NO_ZEROTH`, that position is excluded from zero-state matching.
- The state expression can reference tag columns visible in the trigger-table context. For example:

```sql
CREATE STREAM s_tag_state
  STATE_WINDOW(voltage >= 220 + groupId)
  FROM meters
  PARTITION BY tbname
  INTO meters_state_out
  AS
    SELECT
      _twstart AS ts,
      _twend AS te,
      COUNT(*) AS cnt
    FROM %%trows;
```

Multi-key state-window example:

```sql
CREATE STREAM s_multi_state
  STATE_WINDOW(s1, s2) EXTEND(0) ZEROTH_STATE(1, NO_ZEROTH)
  FROM ntb
  PARTITION BY tbname
  INTO result_table
  AS
    SELECT
      _twstart AS ts,
      _twend AS te,
      COUNT(*) AS cnt
    FROM %%trows;
```

The stream above cuts a new window whenever either `s1` or `s2` changes. Zero-state filtering is applied only to `s1 = 1`; `s2` does not participate in zero-state matching.

Applicable Scenarios: Suitable for use cases where computations and/or notifications need to be driven by state windows.

State windows support `TRUE_FOR(START(COUNT 2), END(COUNT 3))`: two consecutive complete rows with the same state qualify a candidate window, and three consecutive valid rows departing from the old state confirm its closure. The split is traced back to the start of the final uninterrupted departure. If the old state returns before confirmation, the excursion rows return to that window with their original values. `TRUE_FOR(5s)` still filters by the duration of the whole window.

`START` and `END` can be configured independently. Each accepts a duration, `COUNT`, duration `AND COUNT`, or duration `OR COUNT`; zero disables the corresponding constraint. An all-NULL key interrupts an unconfirmed streak. A partial key supplies departure evidence only through conflicting known columns and supplies no opening evidence. State projections and `ZEROTH_STATE` use the confirmed representative state, while aggregates use original row values. End of input and `MAX_DELAY` do not force confirmation; they expose only the prefix whose row ownership is determined.

Duration thresholds require reported rows as evidence. If a device reports only changes `A → B → A`, B may last several minutes, but only the first B row provides evidence of departure from A. Time passing alone cannot confirm `END(30s)`; add periodic rows with the same state or choose a rule suited to the data.

State `START`/`END` thresholds do not accept tag references. Stream processing supports these roles only in single-level state windows. Neither leaf nor non-leaf layers of nested windows accept explicit state `START`/`END`, including zero thresholds.

When `TRUE_FOR(START(...))` or `TRUE_FOR(END(...))` has an effective threshold, state expressions and `PRE_FILTER` must be replayable. Non-deterministic functions such as `RAND`, current-time functions, and user-defined functions are rejected so checkpoint recovery evaluates the same rows and state. Zero thresholds, such as `START(COUNT 0)` or `START(0s OR COUNT 2)`, do not impose this restriction.

```sql
CREATE STREAM s_state_debounce
  STATE_WINDOW(status) TRUE_FOR(START(COUNT 2), END(COUNT 3))
  FROM temp_tb_1
  INTO state_debounce_out
  AS SELECT _twstart AS ts, _twend AS te, COUNT(*) AS cnt FROM %%trows;
```

##### Event Window Trigger

```sql
EVENT_WINDOW(START WITH start_condition END WITH end_condition) [TRUE_FOR(true_for_expr)]
```

An event window trigger partitions the incoming data of the trigger table into windows based on defined event start and end conditions, and triggers when the window opens and/or closes. Parameter definitions are as follows:

- start_condition: Definition of the event start condition. It can be any valid conditional expression.
- end_condition: Definition of the event end condition. It can be any valid conditional expression.
- true_for_expr (optional): Specifies window-level filtering conditions and open/close streak thresholds. All three sub-parameters are optional and may appear in any order, at most once each:
  - **Window-level filter (`limit_expr`)**: Only windows meeting the condition will generate a trigger:
    - `TRUE_FOR(duration_time)`: The window duration must be greater than or equal to `duration_time`.
    - `TRUE_FOR(COUNT n)`: The window row count must be greater than or equal to `n`.
    - `TRUE_FOR(duration_time AND COUNT n)`: Both conditions must be satisfied.
    - `TRUE_FOR(duration_time OR COUNT n)`: Either condition must be satisfied.
  - **Open-condition streak threshold (`start(limit_expr)`)**: The `START WITH` expression must be continuously satisfied for the duration or row count specified by `limit_expr` before the window opens. `_twstart` is the timestamp of the first row in that streak, and the rows used to confirm opening are included in the window. A row that fails the start condition resets both the duration and row count.
  - **Close-condition streak threshold (`end(limit_expr)`)**: The `END WITH` expression must be continuously satisfied for the duration or row count specified by `limit_expr` before the window closes. `_twend` is the timestamp of the first row in that streak. That row is included in the window; subsequent rows used to confirm closing are excluded. A row that fails the end condition resets both the duration and row count, and the window remains open.

  Where `duration_time` is a positive time value. Supported time units are listed in [Time Units](../05-tdengine-sql/01-datatype.md#time-units) (milliseconds through weeks only). Examples: `TRUE_FOR(10m)`, `TRUE_FOR(COUNT 100)`, `TRUE_FOR(start(COUNT 2))`, `TRUE_FOR(end(3s))`, `TRUE_FOR(5s, start(COUNT 2), end(COUNT 3))`. For event windows, `start(...)` and `end(...)` require a single opening condition. Single-level `STATE_WINDOW` also supports these roles, with the semantics described under state window triggers.

```sql
CREATE STREAM s_tag_event
  EVENT_WINDOW(START WITH voltage >= 220 + groupId END WITH voltage < 220 + groupId)
  FROM meters
  PARTITION BY tbname
  INTO meters_event_out
  AS
    SELECT
      _twstart AS ts,
      _twend AS te,
      COUNT(*) AS cnt
    FROM %%trows;
```

Usage Notes:

- A trigger table must be specified. When the trigger table is a supertable, grouping by tags or subtables is supported, as well as no grouping.
- When used with a supertable, it must be combined with PARTITION BY tbname.
- Supports conditional window triggering after filtering the written data.
- The start/end condition expressions can reference tag columns visible in the trigger-table context. For example:

Applicable Scenarios: Suitable for use cases where computations and/or notifications need to be driven by event windows.

###### TRUE_FOR Configuration Examples

The window-level filter and the limits inside `START(...)` and `END(...)` all support duration, `COUNT`, `AND COUNT`, and `OR COUNT`:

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
  STREAM_OPTIONS(EVENT_TYPE(WINDOW_CLOSE))
  FROM sensor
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

##### Event Window Trigger with a Start Event Tree

```sql
EVENT_WINDOW(START WITH start_event_item [END WITH end_condition]) [TRUE_FOR(true_for_expr)]

start_event_item:
    search_condition [TRUE_FOR(limit_expr)]
  | (start_event_item, start_event_item [, ...])
```

`START WITH` supports a recursive start event tree. Leaf nodes are ordinary conditional expressions. Group nodes are enclosed in parentheses, and their child nodes are ordered by their SQL order. TDengine assigns a stable condition path to the envelope, group nodes, and leaf nodes in the tree so that each level of an event window can be identified. Parameter definitions are as follows:

- start_event_item: A node in the start event tree. A leaf node is `search_condition [TRUE_FOR(limit_expr)]`; a group node is `(start_event_item, start_event_item [, ...])`.
- search_condition: The event start condition. It can be any valid conditional expression.
- end_condition: The event end condition. When it is satisfied, the current envelope and any open group/leaf windows are closed. This parameter is optional. If `END WITH` is omitted, the envelope closes when no leaf start condition is satisfied.
- true_for_expr (optional): Specifies the window-level filtering condition. For a start event tree, only window-level filters are supported; `start(...)` and `end(...)` are not supported. The following modes are available:
  - `TRUE_FOR(duration_time)`: Filters based on duration only. The window duration must be greater than or equal to `duration_time`.
  - `TRUE_FOR(COUNT n)`: Filters based on row count only. The window row count must be greater than or equal to `n`.
  - `TRUE_FOR(duration_time AND COUNT n)`: Both duration and row count conditions must be satisfied.
  - `TRUE_FOR(duration_time OR COUNT n)`: Either duration or row count condition must be satisfied.

  Where `duration_time` is a positive time value. Supported time units are listed in [Time Units](../05-tdengine-sql/01-datatype.md#time-units) (milliseconds through weeks only). Examples: `TRUE_FOR(10m)`, `TRUE_FOR(COUNT 100)`, `TRUE_FOR(10m AND COUNT 100)`, `TRUE_FOR(10m OR COUNT 100)`.

Usage Notes:

- A trigger table must be specified. When the trigger table is a supertable, grouping by tags or subtables is supported, as well as no grouping.
- When used with a supertable, it must be combined with PARTITION BY tbname.
- Supports conditional window triggering after filtering the written data.
- The start conditions and the optional `end_condition` can reference tag columns visible in the trigger-table context.
- Existing single start conditions and one-level sub-event lists remain compatible, for example `START WITH c1 >= 12` and `START WITH (c1 >= 12, c2 < 215)`.
- A leaf condition can specify a local `TRUE_FOR(limit_expr)`. It applies only to that leaf. Leaves without a local `TRUE_FOR` use the outer `EVENT_WINDOW(...) TRUE_FOR(...)` as the default. Group nodes and the envelope always use the outer `TRUE_FOR`; they do not inherit local settings from child leaves.
- A group node cannot have a `TRUE_FOR` suffix. For example, `START WITH (c1 >= 12, c2 < 215) TRUE_FOR(1s)` is invalid.
- `END WITH` remains a single ordinary condition and does not support recursive nesting.
- At any time, there is at most one active path from the envelope to a leaf. If multiple leaves match the same row, priority is determined by SQL order in depth-first order. A higher-priority leaf can preempt the current lower-priority leaf window after satisfying its own `TRUE_FOR`.
- When a row does not satisfy any leaf start condition, the whole envelope closes. If `END WITH` is present, a row that also satisfies the end condition closes the whole envelope.

Condition path rules:

- The envelope path is the empty string `""`.
- Direct children of the envelope are numbered from `"0"` in SQL order.
- Deeper nodes append the child index to the parent path with `.`, for example `"0.1"` and `"0.1.2"`.
- `conditionPath` represents only the static position in the start event tree. It does not identify a runtime window instance. Different window instances can have the same `conditionPath`; use `triggerId` to distinguish runtime instances.

Example:

```sql
CREATE STREAM s_event_tree
  EVENT_WINDOW(START WITH ((current >= 12 TRUE_FOR(1s), current >= 10), voltage < 215 TRUE_FOR(COUNT 3)) END WITH voltage < 210) TRUE_FOR(10s)
  FROM meters
  PARTITION BY tbname
  INTO event_tree_out(ts, path COMPOSITE KEY, cnt)
  AS
    SELECT
      _twstart,
      _event_condition_path,
      COUNT(*)
    FROM %%trows;
```

The condition paths in this example are:

| Node | conditionPath |
| --- | --- |
| envelope | `""` |
| group `(current >= 12 TRUE_FOR(1s), current >= 10)` | `"0"` |
| `current >= 12 TRUE_FOR(1s)` | `"0.0"` |
| `current >= 10` | `"0.1"` |
| `voltage < 215 TRUE_FOR(COUNT 3)` | `"1"` |

You can write `_event_condition_path` to the output table. It is recommended to use `_twstart` together with `_event_condition_path` to identify output rows, so that envelope, group, and leaf results that share the same `_twstart` do not overwrite each other.

Applicable Scenarios: Suitable for use cases where computations and/or notifications need to be driven by event windows, especially in IoT and industrial data management fields where fine-grained monitoring and analysis of events based on multiple dynamically changing conditions is required. For example, in equipment fault alarms, multiple alarm level conditions (such as "load above 90" and "load above 60") can be defined, and when alarm levels change, the escalation or de-escalation of alarm states can be clearly tracked.

##### Count Window Trigger

```sql
COUNT_WINDOW(count_val[, sliding_val][, col1[, ...]])
```

A count window trigger partitions the written data from the trigger table based on a counting window, and triggers when the window starts and/or closes. It supports column-based triggering, where the trigger occurs only when the specified columns receive data writes. Parameter definitions are as follows:

- count_val: The number of rows in the window. The trigger fires when the number of written rows reaches count_val. The minimum value is 1.
- sliding_val (optional): The number of rows by which the window slides.
- col1 [, ...] (optional): The list of trigger columns for column-based triggering. Only regular columns are supported. A row is considered valid if any column in the list has a non-null value. NULL values are treated as invalid.

Usage Notes:

- A trigger table must be specified. When the trigger table is a supertable, grouping by tags or subtables is supported, as well as no grouping.
- When used with a supertable, it must be combined with PARTITION BY tbname.
- Supports conditional window triggering after filtering the written data.

Applicable Scenarios:

- When each individual data entry needs to be processed, such as fault data writes or sampling data writes.
- When processing is required based on specific values in certain columns, such as abnormal value writes
- When data needs to be processed in batches, for example, calculating the average voltage for every 1,000 rows of voltage data.

##### Nested Window Trigger

```sql
WINDOW(
  nested_window_type AS outer_layer,
  ...,
  nested_window_type [AS leaf_layer]
)
```

A nested window trigger organizes two to eight windows into a chain ordered from the outermost layer to the innermost layer. The outer and intermediate layers define scopes. Only the innermost, or leaf, layer generates computation and notification events. When an outer scope closes, its child layers are reset before rows from the next scope are processed.

All non-leaf layers must have names. Naming the leaf layer is optional. Non-empty layer names must be unique without regard to ASCII letter case and must not conflict with a table name, explicit table alias, or derived-table alias visible in the computation query.

In the computation query, an unqualified trigger placeholder refers to the leaf layer. A named layer can be referenced with a qualified placeholder:

- For a `SLIDING` layer, use `layer_name._tprev_ts`, `layer_name._tcurrent_ts`, or `layer_name._tnext_ts`.
- For other supported window layers, use `layer_name._twstart`, `layer_name._twend`, `layer_name._twduration`, or `layer_name._twrownum`.
- `%%trows` refers to the leaf trigger dataset accepted by every ancestor layer for the current leaf event. It retains the normal `%%trows` usage restrictions.

Business example: calculate SOC changes within each charging order

Charging piles continuously report battery state of charge (SOC). Applications often need to compare adjacent samples from the same charging order. A standalone `COUNT_WINDOW(2, 1)` pairs rows continuously, so the last sample of one order could be paired with the first sample of the next order. The following example first scopes rows by `order_id`, then creates adjacent sample pairs within each order:

```sql
CREATE STREAM order_pairs
  WINDOW(
    STATE_WINDOW(order_id) EXTEND(1) AS order_scope,
    COUNT_WINDOW(2, 1) AS pair
  )
  FROM orders
  STREAM_OPTIONS(EVENT_TYPE(WINDOW_CLOSE))
  INTO order_pair_results
  AS
    SELECT
      _twstart AS ts,
      _twend AS window_end,
      order_scope._twstart AS order_start,
      FIRST(soc) AS previous_soc,
      LAST(soc) AS current_soc,
      LAST(soc) - FIRST(soc) AS soc_delta
    FROM %%trows;
```

The outer `STATE_WINDOW` defines the order boundary. When `order_id` changes, the inner window is reset, so `COUNT_WINDOW` pairs only samples from the same order. Downstream applications can use `soc_delta` to detect SOC jumps or track charging progress. The same structure also applies to adjacent-sample analysis within an online session and fixed-size quality checks within a production batch: the outer layer defines the business boundary, while the leaf layer defines the computation granularity.

Usage Notes:

- Nested plans require an explicit trigger table and do not support external trigger tables or trigger tables with a composite primary key.
- Supported layer types are `SLIDING`, `INTERVAL`, `SESSION`, `STATE_WINDOW`, `EVENT_WINDOW`, and `COUNT_WINDOW`. `PERIOD` and another nested `WINDOW (...)` are not supported as layers.
- A non-leaf `INTERVAL` window cannot overlap. A non-leaf `STATE_WINDOW` must specify `EXTEND(1)` and cannot specify `ZEROTH_STATE` or `TRUE_FOR`. A non-leaf `COUNT_WINDOW` cannot overlap. A non-leaf `EVENT_WINDOW` supports only one `START WITH` condition and cannot specify `TRUE_FOR`.
- With a supertable, a plan containing `STATE_WINDOW`, `EVENT_WINDOW`, or `COUNT_WINDOW` must use `PARTITION BY tbname`. `ROLLUP BY` is supported only when every layer is `SLIDING`, `INTERVAL`, or `SESSION`.
- Stream options are declared once for the whole chain. Input policies such as `WATERMARK`, `EXPIRED_TIME`, and `IGNORE_DISORDER` apply before the root layer; event, calculation, and output policies apply to leaf events.

#### Trigger Actions

After a trigger is activated, different actions can be performed as needed, such as sending an event notification, executing a computation task, or performing both simultaneously.

- Notify only, no computation: Send an event notification to an external application via WebSocket.
- Compute only, no notification: Execute any query and store the results in the stream computing output table.
- Both notify and compute: Execute any query and send the computation results or event notifications to an external application at the same time.

#### Trigger Table and Grouping

In general, one stream computing task corresponds to a single computation — for example, triggering a computation based on one subtable and storing the result in one output table. Following TDengine’s “one device, one table” design philosophy, if you need to compute results separately for all devices, you would traditionally need to create a separate stream computing task for each subtable. This can be inconvenient to manage and inefficient to process. To address this, TDengine TSDB's stream computing supports trigger grouping. A group is the smallest execution unit in stream computing. Logically, you can think of each group as an independent stream computing task, with its own output table and its own event notifications. If no group is specified, or if no trigger table is specified (allowed in the case of scheduled triggers), the entire stream computing task will produce only a single computation — effectively meaning there is only one group, which corresponds to a single output table and a single notification. Since each group operates as an independent stream computing task, their computation progress, output frequency, and other behaviors can differ from one another.

In summary, the number of output tables (subtables or regular tables) produced by a stream computing task equals the number of groups in the trigger table. If no grouping is specified, only one output table (a regular table) is created. The currently supported combinations of trigger types and grouping are as follows:

| Trigger Mechanism                      | Supported Grouping      |
| -------------------------------------- | ----------------------- |
| PERIOD, SLIDING, INTERVAL, and SESSION | Subtable, tag, rollup tag, and none |
| Other                                  | Subtable                |

##### Trigger Tables

A trigger table can be a regular table, supertable, subtable, or virtual table. System tables, views, and queries are not supported. Except for periodic triggers, which can omit specifying a trigger table, all other trigger types must specify one.

```sql
[FROM [db_name.]table_name]
```

##### Trigger Grouping

Specifies the columns used for trigger grouping. Multiple columns are supported, but currently only grouping by subtables and tags is supported.

```sql
[PARTITION BY col1 [, ...]]
```

You can also specify a hierarchical tag rollup grouping column. `ROLLUP BY` is mutually exclusive with `PARTITION BY` and supports only one tag column.

```sql
[ROLLUP BY tag_name]
```

`ROLLUP BY` is intended for tag values that encode a hierarchy, for example `factory.workshop.line`. TDengine uses the fixed separator `.` to expand the string value of `tag_name` into all path prefixes from the root to the current node. Each prefix is an independent trigger group. For example, a tag value `A.B.C` is expanded into `A`, `A.B`, and `A.B.C`; data from that child table participates in all three groups. A parent rollup group includes data from child tables whose full path is the parent path itself or any descendant path.

Usage notes:

- `tag_name` must be a `VARCHAR` or `NCHAR` tag column on the trigger supertable or virtual supertable.
- `ROLLUP BY` supports `PERIOD`, `SLIDING`, `INTERVAL`, and `SESSION` triggers. It does not support state windows, event windows, or count windows.
- `FROM <table_name>` must be specified when using `ROLLUP BY`, even for `PERIOD` triggers.
- If the tag value is `NULL` or an empty string, no rollup group is generated and no trigger or computation occurs for that value.
- Tag values must not contain leading separators, trailing separators, repeated separators, empty path segments, control characters, or leading/trailing whitespace in a path segment. If an invalid path is detected, the stream enters the error state.
- The tag column referenced by `ROLLUP BY` cannot be modified, dropped, or renamed. Dropping a source child table does not drop output subtables that have already been generated.

### Stream Processing Output

By default, the results of a stream are stored in an output table. Each output table contains only the results that have been triggered and computed up to the current time. You can define the structure of the output table, and if grouping is used, you can also specify the tag values for each subtable.

```sql
[INTO [db_name.]table_name] [NODELAY_CREATE_SUBTABLE] [OUTPUT_SUBTABLE(tbname_expr)] [(column_name1, column_name2 [COMPOSITE KEY][, ...])] [TAGS (tag_definition [, ...])]

tag_definition:
  tag_name type_name AS expr
```

Details are as follows:

- `INTO [db_name.]table_name`: Optional. Specifies the output table name as table_name and the database name as db_name.
  - If trigger grouping is used, this table will be a supertable.
  - If no trigger grouping is used, this table will be a regular table.
  - If the trigger only sends notifications without computation, or if computation results are only sent as notifications without being stored, this option does not need to be specified.
- `[NODELAY_CREATE_SUBTABLE]`: Optional. Creates a normal output table during stream creation or precreates group output subtables asynchronously afterward. Output supertables are created during stream creation by default. For an empty group with a virtual trigger table, if `OUTPUT_SUBTABLE` or `TAGS` requires an actual trigger value such as `_twstart`, the first calculation with that value creates the subtable, even if the calculation produces zero rows. To confirm creation, check the output supertable's subtables. Asynchronous creation may still be in progress when the stream shows `Running`. The server logs a warning and skips precreation for a virtual group if its required partition values are missing on every candidate vnode. The server also logs a warning if the stream stops with precreation pending. Resuming from saved WAL progress may skip pending precreation. A new `TIME_ALIGN` round may also skip pending precreation if a reader snapshot becomes invalid during initial precreation. Affected subtables are created on demand during later calculations.
- `[OUTPUT_SUBTABLE(tbname_expr)]`: Optional. Specifies the name of the calculation output table (subtable) for each trigger group. This cannot be specified if there is no trigger grouping. If not specified, a unique output table (subtable) name will be automatically generated for each group. tbname_expr can be any output string expression, and may include trigger group partition columns (from [PARTITION BY col1[, ...]]). When `ROLLUP BY` is used, `%%1` references the full path of the current rollup node and `%%rollup_tag` references the local tag value of the current rollup node; `_trollup_tbcount` cannot be used here. The output length must not exceed the maximum table name length; if it does, it will be truncated. If you do not want different groups to output to the same subtable, you must ensure each group's output table name is unique.
- `[(column_name1, column_name2 [COMPOSITE KEY][, ...])]`: Optional. Specifies the column names for each column in the output table. If not specified, each column name will be the same as the corresponding column name in the calculation result. You can use [COMPOSITE KEY] to indicate that the second column is a primary key column, forming a composite primary key together with the first column.
- `[TAGS (tag_definition [, ...])]`: Optional. Specifies the list of tag column definitions and values for the output supertable. This can only be specified if trigger grouping is present. If not specified, the tag column definitions and values are derived from all grouping columns, and in this case, grouping columns cannot have duplicate names. When grouping by subtable, the default generated tag column name is tag_tbname, with the type VARCHAR(270). When `ROLLUP BY` is used, the default tag value is the full path of the current rollup node. The tag_definition parameters are as follows:
  - `tag_name`: Name of the tag column.
  - `type_name`: Data type of the tag column.
  - `expr`: Tag value calculation expression, which can use any trigger table grouping columns (`from [PARTITION BY col1[, ...]]`). When `ROLLUP BY` is used, `%%1` and `%%rollup_tag` can be used; `_trollup_tbcount` cannot be used.

### Stream Processing Computation Tasks

```sql
[AS subquery]
```

A computation task is the calculation executed by the stream after an event is triggered. It can be a common query statement (table functions `TABLE(...)` are not supported), and can operate on the trigger table or on other databases and tables. Computation tasks are highly flexible and should be carefully designed before creating the stream. Notes:

- **Primary timestamp**. The first result column must be a `TIMESTAMP` with the same precision as the output database. A mismatch prevents stream creation for both automatically created and existing output tables. Rows with a `NULL` first column are discarded at runtime. For example, if an event-time window on a microsecond trigger table outputs `_twstart` first, the output database must also use microsecond precision.
- **Other timestamp columns** retain the integer values from the calculation. Reads use the output database precision, so a unit mismatch changes the instant represented. To preserve the instant, use timestamp expressions that match the output database precision. See [Insert from a Query](../05-tdengine-sql/03-data-write/01-insert.md#insert-from-a-query).
- Each trigger group’s computation results are written into the same output table (subtable or regular table) for that group: If the query also contains a GROUP BY clause, records with the same primary key in the grouped results will overwrite each other. If grouping is required, it is recommended to define a composite primary key for the output table.
- **Table functions are not supported in computation tasks**: A `TABLE(...)` table function cannot be used in the `FROM` clause of a computation task.

A computation query can omit `FROM` when it uses only constants and placeholders available for the trigger. For example, suppose `src` has a timestamp column `ts` and a state column `phase`. The stream below uses `FROM src` to detect state changes. Each time a state window closes, the computation query returns one row with the window start time and the integer `1`, regardless of how many source rows the window contains.

```sql
CREATE STREAM phase_marker STATE_WINDOW(phase) FROM src
  STREAM_OPTIONS(EVENT_TYPE(WINDOW_CLOSE)) INTO phase_events
  AS SELECT _twstart + 0s AS output_timestamp, CAST(1 AS INT) AS flag;
```

Adding `WHERE 1 = 0` to this computation query gives zero rows. A condition that references a source column, such as `WHERE ts > _twstart`, requires a `FROM` clause in the computation query. Stream computation queries that omit `FROM` do not support `CLIENT_VERSION()`, `CURRENT_USER()`, `SERVER_STATUS()`, `SERVER_VERSION()`, or `DATABASE()`.

#### Placeholders

When performing calculations, you may need to use contextual information from the trigger event. In SQL statements, these are represented as placeholders, which are replaced with constant values at execution time for each calculation.

Event-time placeholders such as `_twstart`, `_twend`, and `_tcurrent_ts`, as well as the duration `_twduration`, use the precision of the trigger table. A virtual trigger table uses the precision of its own database. Referencing tables with other precisions in the calculation query does not change these units.

| Trigger Type      | Placeholder      | Description                                                  |
| ----------------- | ---------------- | ------------------------------------------------------------ |
| Scheduled Trigger | _tprev_localtime | System time of previous trigger (nanosecond precision)       |
| Scheduled Trigger | _tnext_localtime | System time of next trigger (nanosecond precision)           |
| Sliding Trigger   | _tprev_ts        | Event time of previous trigger (same precision as record)    |
| Sliding Trigger   | _tcurrent_ts     | Event time of current trigger (same precision as record)     |
| Sliding Trigger   | _tnext_ts        | Event time of next trigger (same precision as record)        |
| Window Trigger    | _twstart         | Start timestamp of current window                            |
| Window Trigger    | _twend           | End timestamp of the current trigger window. On `WINDOW_OPEN`, a single-level, single-START event window with a duration-only whole-window `TRUE_FOR` limit uses `_twstart + duration`. For example, `TRUE_FOR(1m, START(10s), END(10s))` uses `_twstart + 1m`. Other data-driven windows use the start timestamp. Time windows use the known window end. |
| Window Trigger    | `_tpre_wstart`   | Start timestamp of the most recently closed window in the same trigger group when this event fires. `NULL` when no closed window exists. Supports `WINDOW_OPEN`, `WINDOW_CLOSE`, or both. |
| Window Trigger    | `_tpre_wend`     | End timestamp of the most recently closed window in the same trigger group when this event fires. `NULL` when no closed window exists. Supports `WINDOW_OPEN`, `WINDOW_CLOSE`, or both. |
| Window Trigger    | _twduration      | Duration of currently open window. Used only with WINDOW_CLOSE trigger. |
| Window Trigger    | _twrownum        | Number of rows in currently open window. Used only with WINDOW_CLOSE trigger. |
| Event Window Trigger | _event_condition_path | Condition path of the current event-window node in the `START WITH` start event tree. Available only for `EVENT_WINDOW` when `START WITH` contains at least one parenthesized group. |
| Idle Trigger      | _tidlestart      | The time (processing time) of the last data received by the group before it entered idle state. Nanosecond precision Unix epoch. Applicable only for IDLE/RESUME triggers. Cannot be mixed with `_twstart/_twend`. Since output tables are usually millisecond-precision, use `cast(_tidlestart/1000000 as timestamp)` to convert. |
| Idle Trigger      | _tidleend        | The trigger time of the IDLE or RESUME event. Nanosecond precision Unix epoch. Applicable only for IDLE/RESUME triggers. Cannot be mixed with `_twstart/_twend`. Since output tables are usually millisecond-precision, use `cast(_tidleend/1000000 as timestamp)` to convert.|
| All               | _tgrpid          | ID of trigger group (data type BIGINT)                       |
| All               | _tlocaltime      | System time of current trigger (nanosecond precision)        |
| All               | %%n              | Reference to trigger group column<br/>n is the column number in `[PARTITION BY col1[, ...]]`, starting with 1<br/>When `ROLLUP BY` is used, `%%1` is the full path of the current rollup node |
| All               | %%tbname         | Reference to trigger table<br/>Only used with the trigger group contains tbname.<br/>Can be used in queries as `FROM %%tbname` |
| All               | %%trows          | Reference to the trigger dataset of each group in the trigger table (the dataset that satisfies the current trigger).<br/>For scheduled triggers, this refers to the data written to the trigger table between the last and current trigger.<br/>When `ROLLUP BY` is used, it refers to the trigger dataset from child tables associated with the current rollup node path and all descendant paths.<br/>Can only be used as a query table name (FROM %%trows).<br/>Applicable only for WINDOW_CLOSE triggers.<br/>Recommended for use in small data volume scenarios. |
| ROLLUP BY         | %%rollup_tag     | Local tag value of the current rollup node, that is, the last segment of the path. If the path does not contain `.`, it is the full path. |
| ROLLUP BY         | _trollup_tbcount | Number of source child tables associated with the current rollup node at this trigger. |

Usage Restrictions:

- `_tpre_wstart`, `_tpre_wend`: `WINDOW_OPEN` refers to the most recently closed window when the opening event fires; overlapping windows that are still open are excluded. `WINDOW_CLOSE` refers to the most recently closed window before the current window closes. Values can differ between the two events. Neither placeholder supports combinations with `IDLE` or `RESUME`.
- Previous-window placeholders support only ordinary single-layer windows, not nested `WINDOW(...)` plans or event windows with multiple `START WITH` conditions. Such references, including unqualified leaf and layer-qualified references, are rejected when the stream is created.
- When previous-window placeholders are used, automatic recalculation caused by out-of-order inserts, updates, or deletes also refreshes successor windows whose predecessor has changed, even if their own input rows have not changed. After the last closed window is deleted, a future successor's OPEN result is also corrected without waiting for it to close. For windows with data-dependent boundaries, rebuilding predecessor relationships may require replay from the history processing boundary; recalculation cost depends on the replay range.
- %%trows: Can only be used in the FROM clause. Queries that use %%trows do not support WHERE condition filtering or join operations on %%trows.
- %%tbname: Can be used in the FROM, SELECT, and WHERE clauses.
- %%rollup_tag: Available only with `ROLLUP BY`. It can be used in `OUTPUT_SUBTABLE`, `TAGS`, and positions in `AS subquery` where existing trigger placeholders are allowed.
- _trollup_tbcount: Available only with `ROLLUP BY`. It can be used only in `AS subquery`; it cannot be used in `OUTPUT_SUBTABLE` or `TAGS`.
- _event_condition_path: Available only for `EVENT_WINDOW` when `START WITH` uses a sub-event structure with at least one parenthesized group. It is invalid for a single ordinary start condition or any non-event-window trigger.
- Other placeholders: Can only be used in the SELECT and WHERE clauses.
- In a nested window plan, supported unqualified trigger placeholders refer to the leaf layer. Qualified layer placeholders are visible only in the computation query and its subqueries. Nested windows do not support `_tpre_wstart` or `_tpre_wend`.

### Stream Processing Control Options

```sql
[STREAM_OPTIONS(stream_option [|...])]

stream_option: {WATERMARK(duration_time) | EXPIRED_TIME(exp_time) | IGNORE_DISORDER | DELETE_RECALC | DELETE_OUTPUT_TABLE | FILL_HISTORY[(start_time)] | FILL_HISTORY_FIRST[(start_time)] | CALC_NOTIFY_ONLY | LOW_LATENCY_CALC | PRE_FILTER(expr) | FORCE_OUTPUT | MAX_DELAY(delay_time | tag_name) | EVENT_TYPE(event_types) | IGNORE_NODATA_TRIGGER | IDLE_TIMEOUT(duration_time) | FLUSH_ON_OUTER_CLOSE | CONFIG(config_item [, config_item ...])}

config_item: {timezone = timezone_name | firstDayOfWeek = first_day_of_week}
```

Control options are used to manage trigger and computation behavior. Multiple options can be specified. Except for `CONFIG`, an option cannot be specified more than once. `CONFIG` can be written more than once; for the same key, the last value wins. The available options include:

- WATERMARK(duration_time) specifies the tolerance duration for out-of-order data. Data arriving later than this duration is treated as out-of-order and processed according to the out-of-order handling strategy of the trigger type and user configuration. Default: duration_time = 0 (no tolerance).
- EXPIRED_TIME(exp_time) specifies an expiration interval after which data is ignored. If not set, no data is considered expired. This option can be used when data writes or updates older than a certain time range are irrelevant. exp_time defines the expiration interval. Supported time units: milliseconds (a), seconds (s), minutes (m), hours (h), days (d).
- IGNORE_DISORDER ignores out-of-order data in the trigger table. By default, out-of-order data is not ignored. This option is useful in scenarios where timeliness of computation or notification is more important, and where out-of-order data does not affect the result. Out-of-order data includes both newly written late data and updates to previously written data. For count windows whose sliding step is 1, such as `COUNT_WINDOW(1)` and `COUNT_WINDOW(n, 1)`, out-of-order data and updates trigger automatic recalculation unless this option is specified; count windows whose sliding step is not 1 ignore out-of-order data and updates.
- DELETE_RECALC specifies that data deletions in the trigger table (including when a child table is dropped) should trigger automatic recomputation. This can only be set if the trigger type supports automatic recomputation for deletions. By default, deletions are ignored. This is only needed when data deletions in the trigger table may affect computation results. For count windows, only windows whose sliding step is 1, such as `COUNT_WINDOW(1)` and `COUNT_WINDOW(n, 1)`, support this option. Count windows whose sliding step is not 1 do not support it.
- DELETE_OUTPUT_TABLE ensures that when a subtable in the trigger table is deleted, its corresponding output subtable is also deleted. It applies only to streams grouped by subtable and does not apply to `PARTITION BY` tag grouping or `ROLLUP BY` rollup tag grouping. Default: If not specified, deleting a subtable does not delete its output subtable.
- FILL_HISTORY[(start_time)] triggers historical data computation starting from start_time (event time). Default: If not specified, computation starts from the earliest record. If neither FILL_HISTORY nor FILL_HISTORY_FIRST is specified, historical computation is disabled. Cannot be used together with FILL_HISTORY_FIRST. Not supported in PERIOD (scheduled trigger) mode.
- FILL_HISTORY_FIRST[(start_time)] triggers historical data computation with priority, starting from start_time (event time). Default: If not specified, computation starts from the earliest record. Suitable when historical data must be processed strictly in time order, and real-time computation should not begin until historical processing is complete. With effective state-window `START`/`END` thresholds, the entire task's historical state handoff must finish before real-time notifications begin, even when using FILL_HISTORY. Cannot be used together with FILL_HISTORY. Not supported in PERIOD (scheduled trigger) mode.
  For single-level `INTERVAL` and `SLIDING` triggers, both backfill options use the last source timestamp in each group at startup, including rows rejected by `PRE_FILTER`. Backfill closes only windows that are due by that timestamp. Windows still open at the cutoff send no historical open notification. Explicit open calculations still run. When live data advances far enough to close a window that spans the cutoff, the calculation covers the entire window and excludes trigger rows before the specified backfill start.
  At the end of either backfill mode, an eligible non-nested EVENT window still open at the last historical sample closes at that sample. With `FILL_HISTORY`, if the first real-time close triggers recalculation of that window, its end can move. An output table keyed by `_twstart` can update the same row. Using `_twend` as the primary timestamp can produce a second row.
- CALC_NOTIFY_ONLY sends computation results as notifications only, without saving them to the output table. Default: If not specified, results are saved to the output table.
- LOW_LATENCY_CALC ensures low-latency computation or notification after each trigger. Processing starts immediately. This option guarantees the timeliness of real-time stream processing, but at the cost of lower efficiency and potentially higher resource usage. It is recommended only for workloads with strict real-time requirements. By default, if not specified, computation may be deferred and performed in batches to achieve better resource efficiency.
- PRE_FILTER(expr) specifies data filtering on the trigger table before evaluation. Only rows that meet the condition will be considered for triggering. The expr can include columns, tags, constants, and scalar or logical operations. A subquery in this expression raises a compilation error. Example: `col1 > 0` ensures that only rows where col1 is positive will be evaluated. Default: If not specified, no pre-filtering is applied.
- FORCE_OUTPUT forces an output row even when a trigger produces no computation result. In this case, all columns except constants (including constant-treated columns) will be set to NULL. More fill strategies will be added in future releases.
- MAX_DELAY(delay_time) defines the maximum waiting time (processing time) before a window is forcibly triggered if it has not yet closed. Starting from the time a window opens, a trigger will be generated at every interval of delay_time if the window remains open. Non-window triggers automatically ignore this option. If a TRUE_FOR condition is specified and its duration is greater than MAX_DELAY, the MAX_DELAY setting still applies even if the window ultimately does not satisfy the TRUE_FOR condition. delay_time may be a time literal or a duration tag column name. For literals, supported units are seconds (s), minutes (m), hours (h), days (d). Minimum value: 3 seconds, with an accuracy tolerance of about 1 second. If computation time exceeds delay_time, intermediate MAX_DELAY triggers are skipped. Note: WATERMARK is evaluated before window determination. This may cause cases where MAX_DELAY is set but no trigger occurs, because the window never actually opened.
- **TRUE_FOR / MAX_DELAY with tag columns**: In window triggers, `TRUE_FOR` (including event-window `start(...)` and `end(...)` and `AND`/`OR` combinations) may use supertable tag column names instead of `duration_time` or `COUNT n`; state-window `START`/`END` thresholds do not accept tags. `MAX_DELAY` may reference a duration tag the same way. Duration tags accept strings (e.g. `'3s'`) or integers in the database's time precision (`ms`, `us`, or `ns`); count tags must be positive integers. Referenced tags must appear in `PARTITION BY` unless it contains `tbname`. When `PARTITION BY` contains `tbname`, omitted threshold tags are added internally and support `SET TAG` updates; explicitly partitioned tags still reject `SET TAG`. An invalid or null tag value is logged as an error and treated as 0, so processing for that group continues without affecting other groups. Local `TRUE_FOR` on start-event-tree leaves and nested `WINDOW(...)` triggers do not support tag thresholds.
- EVENT_TYPE(event_types) specifies the types of events that can trigger a window. Multiple types may be selected. Default: WINDOW_CLOSE. Not applicable for sliding triggers without INTERVAL or for periodic (PERIOD) triggers (automatically ignored). Options:
  - WINDOW_OPEN: Window start event.
  - WINDOW_CLOSE: Window close event.
  - IDLE: Group idle event. Triggered once when a group has not received any new data for longer than the `IDLE_TIMEOUT` duration. Requires `IDLE_TIMEOUT` to be configured.
  - RESUME: Group resume event. Triggered immediately when an idle group receives new data again. Requires `IDLE_TIMEOUT` to be configured.
- IGNORE_NODATA_TRIGGER ignores triggers when the trigger table has no input data. Applicable for sliding (SLIDING), time window (INTERVAL), and periodic (PERIOD) triggers.
  - Sliding and periodic triggers: If there is no data between two trigger times, the trigger is ignored.
  - Time window triggers: If no data exists in the window, the trigger is ignored.
  - Default: If not specified, triggers will occur even when no input data is present.
- IDLE_TIMEOUT(duration_time) enables group idle detection and specifies the idle timeout duration. When a group has not received any new data for longer than this duration, it is considered idle and an IDLE event is triggered; when the idle group receives new data again, a RESUME event is triggered. Must be used together with `EVENT_TYPE(IDLE)` and/or `EVENT_TYPE(RESUME)`. Supported time units: milliseconds (a), seconds (s), minutes (m), hours (h), days (d). Valid range: `[1s, 10d]`. Idle detection is based on processing time (the time data arrives and is processed by the stream), using a monotonic clock to avoid being affected by system clock adjustments.
- FLUSH_ON_OUTER_CLOSE applies only to nested window plans. By default, unfinished leaf windows are discarded when an ancestor closes. With this option, each unfinished leaf window is closed early using the closing ancestor context, but only when `EVENT_TYPE` includes `WINDOW_CLOSE`. The option does not add event types or bypass the leaf window's `TRUE_FOR` condition; it has no effect when only `WINDOW_OPEN` is enabled.

#### Time Configuration

The stream timezone and first day of week can be set only with `CONFIG` inside `STREAM_OPTIONS`. There is no standalone stream `TIMEZONE` clause, and `ALTER STREAM` cannot change these values. If `CONFIG` is omitted, the system still writes the timezone and first day of week already in effect on the connection that creates the stream. For the full rules, unit support, and upgrade notes, see [Timezone and Natural Time Units](../05-tdengine-sql/10-time/01-timezone.md#stream-time-configuration).

```sql
STREAM_OPTIONS(CONFIG(timezone = 'Asia/Shanghai', firstDayOfWeek = 1))
```

- `timezone` is a string in the same formats as `SET TIMEZONE`. `firstDayOfWeek` is an integer from `0` to `6` (`0` is Sunday, `1` is Monday).
- Key names are case-insensitive, but only `timezone` and `firstDayOfWeek` are accepted. Aliases such as `tz` or `first_day_of_week` are not valid. `CONFIG()` cannot be empty.
- You can write multiple `CONFIG` blocks. When a key appears more than once, the last value wins. If only one key is written, the other uses the value already in effect on the current connection.
- After creation, both values are written into the stream definition. `SHOW CREATE STREAM` shows one complete `CONFIG` with missing keys filled in. Stop, start, restart, and dump then restore keep the saved values. Changing the current connection or server timezone does not change an existing stream. To change them, drop the stream and create it again.

### Notification Mechanism in Stream Processing

Event notifications are optional actions executed after a stream is triggered. Notifications can be sent to applications over the WebSocket protocol. Users define notifications through a notification_definition, which specifies the events to be notified and the target address for receiving messages. The notification content may include the computation results, or, when no result is produced, only the event-related information.

```sql
[notification_definition]

notification_definition:
  NOTIFY([url [, ...]]) [ON (event_types)] [WHERE condition] [NOTIFY_OPTIONS(notify_option[|notify_option])] [NOTIFY_PERSIST('db_name')]

event_types:
  event_type [|event_type]

event_type: {WINDOW_OPEN | WINDOW_CLOSE | IDLE | RESUME}
```

An empty URL list (`NOTIFY()`) requires `NOTIFY_PERSIST('db_name')`.

Details:

- url [, ...]: Specifies the target address(es) for notifications. Each URL must include the protocol, IP or domain, and port; it may also include a path and query parameters. Enclose the entire URL in quotes. Currently, only the WebSocket protocol is supported. Examples: `ws://localhost:8080`, `ws://localhost:8080/notify`, `ws://localhost:8080/notify?key=foo`.
- [ON (event_types)]: Specifies the event types to notify; separate multiple values with `|` (do not use strings or a comma-separated list). For SLIDING (without INTERVAL) and PERIOD triggers, this clause is not required; for other trigger types, it is mandatory. Supported event types:
  - WINDOW_OPEN: Window open event; sent when a group window in the trigger table opens.
  - WINDOW_CLOSE: Window close event; sent when a group window in the trigger table closes.
  - IDLE: Group idle event; sent when a group enters idle state. Requires `IDLE_TIMEOUT` to be configured in `STREAM_OPTIONS`.
  - RESUME: Group resume event; sent when an idle group receives data again. Requires `IDLE_TIMEOUT` to be configured in `STREAM_OPTIONS`.
  - For `PERIOD` and plain `SLIDING` triggers, the notification payload uses `ON_TIME` as its `eventType`. `ON_TIME` is a payload value and cannot be specified in the `ON (...)` list.
- [WHERE condition]: Filters notification content by computation result row, retaining only rows for which the condition is `TRUE`. Rows for which it is `FALSE` or `NULL` are excluded. If no result rows from a computation match, no result notification is sent for that computation. The condition may reference only columns or expressions output by the computation query (including aliases defined in `SELECT`) and constants. It cannot directly reference source columns that the query does not output. A stream using this condition must include an `AS subquery` computation statement.
- [NOTIFY_OPTIONS(notify_option[|notify_option])]: Optional. Specifies notification behavior. The currently supported option is:
  - NOTIFY_HISTORY: Send notifications during historical computation. Default: not sent. A recalculated event window can send another `WINDOW_CLOSE` with the same `triggerId` and a revised `windowEnd`. Consumers tracking the final bounds should update the stored end for that ID.
  - `ON_FAILURE_PAUSE` is not currently supported; see [Rules and Limitations](./02-instructions.md#rules-and-limitations).
- [NOTIFY_PERSIST('db_name')]: Optional. Persists notifications that match the condition to the fixed notification table in database `db_name`, so notifications can be queried later. `db_name` is mandatory and must be an existing database. Persisted timestamps use the target database's own `ms`, `us`, or `ns` precision. When persistence is enabled, an empty URL list is allowed (persist-only, no WebSocket connection). Without persistence, existing notification behavior is unchanged. See [Notification Persistence](#notification-persistence) for details.

Notification URLs support both `ws://` and `wss://`. For `wss://`, the server certificate must be valid, trusted, and match the hostname in the URL. When connecting by IP address, the certificate must include that IP address in its Subject Alternative Name (SAN). Certificate validation does not affect plain `ws://` connections.

For a private notification service, add its CA certificate to the trust store used by libcurl in each taosd runtime environment, including containers. With the bundled libcurl, Linux and macOS use the CA bundle or directory selected when libcurl was built; Windows uses the system root certificate store. Before upgrading, configure trust for private CAs and replace expired certificates or certificates that do not match the notification URL. Untrusted or invalid certificates cause the notification connection to fail; stream notifications do not provide an option to disable certificate validation.

`NOTIFY ... WHERE` filters result notifications without changing trigger windows, the source rows used in computation, or the computed results written to the output table. To base a notification on source column values, first output the column or a derived condition result in the computation query, then reference it in the notification condition. For aggregate queries, specify whether the condition concerns any row, all rows, or the last row in the window. For complete SQL and expected results, see [Filter Notifications by Condition](./03-best-practices.md#notify-where).

Notifications that contain only event information, with no computation for that event, do not pass through this result condition. For example, computation runs only on `WINDOW_CLOSE` by default. With `NOTIFY ... ON(WINDOW_OPEN | WINDOW_CLOSE) WHERE ...`, the `WINDOW_OPEN` notifications that contain only event information are not subject to the result condition. Use `ON(WINDOW_CLOSE)` for alerts based on window computation results.

When a specified event is triggered, taosd sends a POST request to the configured URL. The message body is in JSON format. A single request may contain events from multiple streams, and the event types may vary.
The event information included depends on the window type:

- Time window: on open: start time; on close: start time, end time, computation result.
- State window: on open: start time, previous state key, current state key; on close: start time, end time, computation result, current state key, next state key. State keys are always encoded as arrays ordered the same way as the `STATE_WINDOW` arguments. A single-key state window uses a one-element array, while a multi-key state window uses one element per state key.
- Session window: on open: start time; on close: start time, end time, computation result.
- Event window: on open: start time, triggering data value(s), and condition ID(s); on close: start time, end time, computation result, closing data value(s), and condition ID(s).
- Count window: on open: start time; on close: start time, end time, computation result.

Examples of state-window notification payloads:

```json
{"prevState":[1],"curState":[2]}
```

```json
{"curState":[2, "a"],"nextState":[2, "b"]}
```

An example structure of a notification message is shown below:

```json
{
  "messageId": "unique-message-id-12345",
  "timestamp": 1733284887203,
  "streams": [
    {
      "streamName": "avg_current_stream",
      "events": [
        {
          "tableName": "t_a667a16127d3b5a18988e32f3e76cd30",
          "triggerTableName": "",
          "eventType": "WINDOW_OPEN",
          "eventTime": 1733284887097,
          "triggerId": "window-id-67890",
          "triggerType": "Interval",
          "groupId": "2650968222368530754",
          "windowStart": 1733284800000
        },
        {
          "tableName": "t_a667a16127d3b5a18988e32f3e76cd30",
          "triggerTableName": "",
          "eventType": "WINDOW_CLOSE",
          "eventTime": 1733284887197,
          "triggerId": "window-id-67890",
          "triggerType": "Interval",
          "groupId": "2650968222368530754",
          "windowStart": 1733284800000,
          "windowEnd": 1733284860000,
          "result": {
            "_wstart": 1733284800000,
            "avg(current)": 1.3
          }
        }
      ]
    },
    {
      "streamName": "max_voltage_stream",
      "events": [
        {
          "tableName": "t_96f62b752f36e9b16dc969fe45363748",
          "triggerTableName": "",
          "eventType": "WINDOW_OPEN",
          "eventTime": 1733284887231,
          "triggerId": "window-id-13579",
          "triggerType": "Event",
          "groupId": "7533998559487590581",
          "windowStart": 1733284800000,
          "parentTriggerId": [],
          "triggerCondition": {
            "conditionPath": "",
            "fieldValue": {
              "c1": 10,
              "c2": 15
            }
          }
        },
        {
          "tableName": "t_96f62b752f36e9b16dc969fe45363748",
          "triggerTableName": "",
          "eventType": "WINDOW_CLOSE",
          "eventTime": 1733284887231,
          "triggerId": "window-id-24680",
          "triggerType": "Event",
          "groupId": "7533998559487590581",
          "windowStart": 1733284800000,
          "windowEnd": 1733284810000,
          "parentTriggerId": ["window-id-13579"],
          "triggerCondition": {
            "conditionPath": "0.1",
            "fieldValue": {
              "c1": 20,
              "c2": 3
            }
          },
          "result": {
            "_wstart": 1733284800000,
            "max(voltage)": 220
          }
        }
      ]
    }
  ]
}
```

The following sections describe each field in the notification message.

#### Root-Level Fields

- messageId: String. A unique identifier for the notification message, used to ensure the message can be tracked and de-duplicated.
- timestamp: Long integer. The time the notification message was generated, in milliseconds since 00:00, Jan 1 1970 UTC.
- streams: Array of objects. Contains event information for one or more stream tasks. (See the next section for details.)

#### Fields of the stream Object

- streamName: String. The name of the stream task, used to identify which stream the event belongs to.
- events: Array of objects. The list of events under this stream task, containing one or more event objects. (See the next section for details.)

#### Fields of the event Object

##### Common Fields

These fields are shared by all event objects:

- tableName: String. The name of the target child table associated with the event. When there is no output, this field does not exist.
- triggerTableName: String, always present. For `PARTITION BY tbname`, this is the pure trigger child-table name without a database qualifier, for both physical and virtual child tables. Virtual tables use the virtual child-table name. The value is `""` for tag-only partitions, no `PARTITION BY`, or an unavailable name. This field is independent of the output `tableName`.
- eventType: String. The type of event. Supported values are ON_TIME, WINDOW_OPEN, WINDOW_CLOSE, IDLE, and RESUME.
- eventTime: Long integer. The time the event was generated, in milliseconds since 00:00, Jan 1 1970 UTC.
- triggerId: String. A unique identifier for the trigger event. Ensures that open and close events (if both exist) share the same ID, allowing external systems to correlate them. If taosd crashes and restarts, some events may be resent, but the same event will always retain the same triggerId.
- triggerType: String. The type of trigger. Supported values include the two non-window types Period and SLIDING, as well as the five window types INTERVAL, State, Session, Event, and Count.
- groupId: String. The unique identifier of the group to which the event belongs. If the grouping is by child table, this matches the UID of the corresponding table. When there is no grouping, this field is 0.

##### Fields for Scheduled Triggers

These fields apply when triggerType is Period.

- eventType: Always ON_TIME.
  - result: The computation result, expressed as key–value pairs containing the names of the result columns and their corresponding values.

##### Fields for Sliding Triggers

These fields apply when triggerType is Sliding.

- eventType: Always ON_TIME.
  - result: The computation result, expressed as key–value pairs containing the names of the result columns and their corresponding values.

##### Fields for Time Windows (Interval)

These fields apply when triggerType is Interval.

- If eventType = WINDOW_OPEN, the event object includes:
  - windowStart: Long integer timestamp indicating the window’s start time. Precision matches the time precision of the result table.
- If eventType = WINDOW_CLOSE, the event object includes:
  - windowStart: Long integer timestamp indicating the window’s start time. Precision matches the time precision of the result table.
  - windowEnd: Long integer timestamp indicating the window’s end time. Precision matches the time precision of the result table.

##### Fields for State Windows

These fields apply only when triggerType is State.

- If eventType = WINDOW_OPEN, the event object includes:
  - windowStart: Long integer timestamp indicating the window’s start time. Precision matches the time precision of the result table.
  - prevState: Represents the state key of the previous window, or JSON `NULL` if there is no previous window. When a previous window exists, this field is always a JSON array ordered the same way as the `STATE_WINDOW` arguments. For a single-key state window, the array contains one element. For a multi-key state window, the array contains one element per state key.
  - curState: Represents the state key of the current window. This field is always a JSON array ordered the same way as the `STATE_WINDOW` arguments. For a single-key state window, the array contains one element. For a multi-key state window, the array contains one element per state key.
- If eventType = WINDOW_CLOSE, the event object includes:
  - windowStart: Long integer timestamp indicating the window’s start time. Precision matches the time precision of the result table.
  - windowEnd: Long integer timestamp indicating the window’s end time. Precision matches the time precision of the result table.
  - curState: Represents the state key of the current window. This field is always a JSON array ordered the same way as the `STATE_WINDOW` arguments. For a single-key state window, the array contains one element. For a multi-key state window, the array contains one element per state key.
  - nextState: Represents the state key of the next window. This field is always a JSON array ordered the same way as the `STATE_WINDOW` arguments. For a single-key state window, the array contains one element. For a multi-key state window, the array contains one element per state key.
  - result: The computation result, expressed as key–value pairs containing the names of the result columns and their corresponding values.

##### Fields for Session Windows

These fields apply only when triggerType is Session.

- If eventType = WINDOW_OPEN, the event object includes:
  - windowStart: Long integer timestamp indicating the window’s start time. Precision matches the time precision of the result table.
- If eventType = WINDOW_CLOSE, the event object includes:
  - windowStart: Long integer timestamp indicating the window’s start time. Precision matches the time precision of the result table.
  - windowEnd: Long integer timestamp indicating the window’s end time. Precision matches the time precision of the result table.
  - result: The computation result, expressed as key–value pairs containing the names of the result columns and their corresponding values.

##### Fields for Event Windows

These fields apply only when triggerType is Event.

- If eventType = WINDOW_OPEN, the event object includes:
  - windowStart: Long integer timestamp indicating the window’s start time. Precision matches the time precision of the result table.
  - windowIndex: Integer. The index of a sub-event window within its parent window, starting from 0. For a regular event window or parent window, the value is -1.
  - triggerCondition: Information about the condition that opened the window, including:
    - conditionIndex: Integer. The index of the condition that triggered the window open, starting from 0.
    - fieldValue: Key–value pairs containing the condition column names and their corresponding values.
- If eventType = WINDOW_CLOSE, the event object includes:
  - windowStart: Long integer timestamp indicating the window’s start time. Precision matches the time precision of the result table.
  - windowEnd: Long integer timestamp indicating the window’s end time. Precision matches the time precision of the result table.
  - windowIndex: Integer. The index of a sub-event window within its parent window, starting from 0. For a regular event window or parent window, the value is -1.
  - triggerCondition: Information about the condition that closed the window, including:
    - conditionPath: String. The condition path of the current event-window node in the `START WITH` start event tree.
    - fieldValue: Key–value pairs containing the condition column names and their corresponding values.
  - result: The computation result, expressed as key–value pairs containing the names of the result columns and their corresponding values.

##### Fields for Count Windows

These fields apply only when triggerType is Count.

- If eventType = WINDOW_OPEN, the event object includes:
  - windowStart: Long integer timestamp indicating the window’s start time. Precision matches the time precision of the result table.
- If eventType = WINDOW_CLOSE, the event object includes:
  - windowStart: Long integer timestamp indicating the window’s start time. Precision matches the time precision of the result table.
  - windowEnd: Long integer timestamp indicating the window’s end time. Precision matches the time precision of the result table.
  - result: The computation result, expressed as key–value pairs containing the names of the result columns and their corresponding values.

##### Fields for Idle Triggers

These fields apply only when eventType is IDLE or RESUME.

- If eventType = IDLE, the event object includes:
  - idleStart: Long integer. The time of the last data received by the group before it entered idle state. Nanosecond precision Unix epoch.
  - idleEnd: Long integer. The time the IDLE event was triggered. Nanosecond precision Unix epoch.
  - idleDurationMs: Long integer. The duration of idle time in milliseconds, calculated using the monotonic clock.
- If eventType = RESUME, the event object includes:
  - idleStart: Long integer. The timestamp when the idle period began (same as the idleStart of the corresponding IDLE event). Nanosecond precision Unix epoch.
  - idleEnd: Long integer. The time the RESUME event was triggered. Nanosecond precision Unix epoch.
  - idleDurationMs: Long integer. The total duration from idle start to resume in milliseconds, calculated using the monotonic clock.

The IDLE and RESUME events of the same idle cycle for a group share the same `triggerId`, allowing external systems to correlate the two events.

#### Notification Persistence

`NOTIFY_PERSIST('db_name')` persists event notifications to the notification database so they can be queried with SQL later, without requiring the receiver to be online.

- The target database `db_name` must exist when the stream is created. Creating a stream does not create or alter the database. Persisted timestamps use the target database's own `ms`, `us`, or `ns` precision. If the database does not exist or the stream creator lacks `USE` permission on it, stream creation fails.
- Persist-only: `NOTIFY()` with an empty URL list combined with `NOTIFY_PERSIST` only persists notifications and does not establish a WebSocket connection. `NOTIFY('')` (an empty-string URL) is invalid and is not the persist-only syntax. Without persistence, existing notification behavior is unchanged.
- Each stream maps to one fixed-name child table in the notification database; the super table is always `stream_notifications`. You cannot customize the table name or alter the schema at runtime.
- The notification table schema is fixed: columns are `ts` (`TIMESTAMP`), `messageId` (`VARCHAR(36)`, composite key), and `msg` (`BINARY(32768)`); tags are `stream_name` and `stream_id`. `msg` holds content equivalent to one `streams[]` element in the WebSocket payload, without repeating the outer `messageId`, `timestamp`, or `streams[]`.
- `ts` is the node wall-clock captured just before the batch's first commit and stored using the target database's `ms`, `us`, or `ns` precision. It may repeat, move backward, or arrive late. Multiple rows in a batch may share the same `ts`, distinguished by different `messageId` values; there is no server-side commit watermark.
- The complete UTF-8 encoding of one row's JSON must not exceed 32768 bytes (including `streamName`, key names, escapes, quotes, array brackets, and commas); larger payloads are split on event boundaries. If a single event with its minimal envelope still exceeds the limit, that event's persisted copy is dropped with `notify event too large to persist`; other events and the existing push continue.
- Persistence does not require a result table: notification-only streams without `AS`, streams with `AS` and `CALC_NOTIFY_ONLY` that only persist notification results, and regular streams with `INTO` are all supported.
- A persistence failure does not pause the stream. A successful WebSocket push does not mean the notification has been persisted; an empty query right after receiving a reminder does not prove loss. For querying and backfill, see [Best Practices](./03-best-practices.md#notification-persistence).
- Streams that use `NOTIFY_PERSIST` do not support `RELOAD STREAM` or `RELOAD STREAMS IN`. See [Reload a Stream Plan](#reload-a-stream-plan).

## Preview Stream Output Columns

Prefix a complete `CREATE STREAM` statement with `DESCRIBE` to inspect the calculation query's output columns before creating the stream. The preview reads only the metadata needed to compile the definition. It checks the current user's permissions and compatibility with an existing target table. If compilation fails, it returns the same compilation error as `CREATE STREAM`. To create the stream, process data, and send any configured notifications, run `CREATE STREAM` separately.

With `NOTIFY_PERSIST`, the preview validates the format of the notification database name. The server checks whether the database exists and whether the current user has `USE` permission on it when you run `CREATE STREAM`.

For a `FILE(...)` source, the preview uses the column declaration, which can contain up to 4096 columns. The CSV file is opened and its rows are checked when you run `CREATE STREAM`.

For example, suppose database `db` uses millisecond precision and contains the source table `src(ts TIMESTAMP, v INT)`. The following statement previews the window start and row count for each minute, with `db.dst` as the proposed target table.

```sql
DESCRIBE CREATE STREAM db.s INTERVAL(1m) SLIDING(1m) FROM db.src
INTO db.dst (ts, samples)
AS SELECT _twstart AS window_start, COUNT(*) AS sample_count FROM %%trows;
```

| field | type | length | precision | scale | is_timestamp |
| --- | --- | --- | --- | --- | --- |
| window_start | TIMESTAMP | 8 | 3 | NULL | true |
| sample_count | BIGINT | 8 | NULL | NULL | false |

The result contains one row per visible output column in `SELECT` list order. In the example, `field` contains the query aliases `window_start` and `sample_count`. The `INTO` names `ts` and `samples` identify the target columns. A valid notification-only stream that omits the `AS` query returns zero rows with the same six fields.

| Field | Type | Meaning |
| --- | --- | --- |
| `field` | VARCHAR | Query alias or output column name inferred by the engine. |
| `type` | VARCHAR | SQL base type name, such as `TIMESTAMP` or `DECIMAL`. |
| `length` | INT | Uses the same units as table `DESCRIBE`. Fixed-width types use bytes, `VARCHAR` and `VARBINARY` use the maximum content length in bytes, and `NCHAR` uses characters. |
| `precision` | INT | Total digits `p` for `DECIMAL(p,s)`. For timestamps, the number of fractional second digits is 3, 6, or 9 for millisecond, microsecond, or nanosecond precision. Other types return `NULL`. |
| `scale` | INT | Fractional digits `s` for `DECIMAL(p,s)`, including 0. Other types return `NULL`. |
| `is_timestamp` | BOOL | `true` for every `TIMESTAMP` output column, regardless of its position. |

You can preview a definition using an existing stream name. Even with `IF NOT EXISTS`, the preview fully validates the submitted definition.

## Expired results for bound output subtables

Stream writes to an output subtable that is bound in the current Runner can skip result rows older than the output database's `KEEP` boundary while retaining valid rows in the same submission. A submission containing only expired rows can complete without writing data. The first data batch is also eligible after `NODELAY_CREATE_SUBTABLE` creates and binds the subtable. Rows exactly at the boundary are retained. Server logs record the skipped and retained row counts, table UID, and cutoff.

This behavior is limited to output vgroups with one replica and no learners, matching trigger-window, result-column, and database timestamp precision, row-format data, and full-column writes after the stream creates its output supertable. Filtering requires a verified child UID, parent supertable, and current schema version, with no pending metadata transactions in the vgroup. Explicit column mappings to existing output tables, normal output tables, initial automatic creation, the first binding after a Runner restart, conditional result admission, and tables with a hidden receive-time column retain their existing write behavior. Expired rows can still fail an entire submission in those cases.

Filtering does not trim history, automatic recalculation, or manual recalculation scans. It does not suppress schema errors, malformed rows, duplicate keys, or timestamps above the supported maximum. It uses the output vgroup's applied configuration at admission; errors caused by subsequent clock advancement, configuration changes, or concurrent DDL still follow the existing write path. Mixed-version deployment is not supported; upgrade the participating nodes together before using this behavior.

## Delete a Stream

This operation deletes only the stream processing task. Data written by the stream processing task will not be deleted.

```sql
DROP STREAM [IF EXISTS] [db_name.]stream_name [, [db_name.]stream_name] ...
```

## View Streams

### View Stream Information

Displays the stream processing tasks in the current database or in a specified database. You can use `LIKE` to match stream names. See [SHOW STREAMS](../05-tdengine-sql/09-system-info/03-show.md#show-streams) for the full syntax.

```sql
SHOW [db_name.]STREAMS [LIKE 'pattern'];
```

To display the statement used to create a stream (supported from `v3.4.1.13`):

```sql
SHOW CREATE STREAM [db_name.]stream_name;
```

For more detailed information, query [`INS_STREAMS`](../05-tdengine-sql/09-system-info/01-meta.md#ins_streams):

```sql
SELECT
  stream_name,
  timezone,
  first_day_of_week,
  sql
FROM information_schema.ins_streams;
```

For user streams created in `v3.4.3` or later, `sql` includes a complete `CONFIG`, and `timezone` and `first_day_of_week` are the values saved at creation. User streams that already existed before the upgrade have `NULL` in both columns, keep the original `CREATE STREAM` SQL, and may still follow the environment at runtime. `CREATE TSMA` objects can also have `NULL` in those columns, but their SQL is `CREATE TSMA`. Do not treat them as leftover user streams from before the upgrade.

For recalculation records, see [`INS_STREAM_RECALCULATES`](../05-tdengine-sql/09-system-info/01-meta.md#ins_stream_recalculates).

### View Stream Tasks

When a stream is running, it is executed as multiple tasks. Detailed task information can be obtained from [`INS_STREAM_TASKS`](../05-tdengine-sql/09-system-info/01-meta.md#ins_stream_tasks):

```sql
SELECT *
FROM information_schema.`ins_stream_tasks`;
```

## Start or Stop a Stream

### Start a Stream

```sql
START STREAM [IF EXISTS] [IGNORE UNTREATED] [db_name.]stream_name;
```

Notes:

- If IF EXISTS is not specified and the stream does not exist, an error is returned; if the stream exists, the stream processing is started.
- If IF EXISTS is specified and the stream does not exist, the operation returns success; if the stream exists, the stream processing is started.
- After a stream is created, it starts automatically. Manual start is only required if the stream has been stopped and needs to be resumed.
- Without `IGNORE UNTREATED`, data written but not processed while the stream was stopped is processed as historical data after restart. With `IGNORE UNTREATED`, that untreated data is skipped.

### Stop a Stream

```sql
STOP STREAM [IF EXISTS] [db_name.]stream_name;
```

Notes:

- If IF EXISTS is not specified and the stream does not exist, an error is returned; if the stream exists, the stream processing is stopped.
- If IF EXISTS is specified and the stream does not exist, the operation returns success; if the stream exists, the stream processing is stopped.
- The stop operation is persistent. The stream will not resume until the user explicitly restarts it.

## Reload a Stream Plan

```sql
RELOAD STREAM db_name.stream_name;
RELOAD STREAMS IN db_name;
```

Upgrading the server or stopping and restarting a stream leaves the existing plan in place. Use `RELOAD` to recompile the original stream SQL with the current optimizer. Both commands require the name of the database that owns the stream. You need permission to create streams in that database and the source and destination privileges required by the original definition.

Reload preserves the stream ID, output table, subtable names, watermarks, and checkpoint progress. It skips completed `FILL_HISTORY` work. The new plan may produce different results. If historical processing is incomplete or its progress cannot be verified, let the original stream finish processing historical data and save a usable checkpoint before retrying.

Before reloading, upgrade the client, all mnodes, and the primary and paired snodes that can run the stream's trigger. During a rolling upgrade, also wait until every mnode is upgraded before running `DROP SNODE` on a node that hosts streams. If a running stream's old trigger is outside its configured snode pair, reload copies the handoff checkpoint to both nodes and verifies its contents before stopping the old trigger. If the transfer or verification fails, the old stream keeps running. A later reload ignores provisional copies left by that attempt. The trigger can resume only if its checkpoint is at least as recent as the one accepted by `RELOAD` and contains recoverable progress. Streams with a `PERIOD` trigger cannot be reloaded because the trigger resumes on its wall-clock schedule without loading a checkpoint. Streams that use `NOTIFY_PERSIST` also cannot be reloaded. A single-stream reload returns `NOTIFY_PERSIST streams cannot be reloaded` and keeps the old plan. A database-wide reload still accepts the batch, and the mnode log records that stream as failed.

For streams triggered by an external table, reload checks the source name, type, host and port, the remote database, schema and table, and the timestamp column before reusing the checkpoint. For InfluxDB sources, reload also checks the configured InfluxDB version (1.8 or 3) and any explicit 1.8 retention policy. When the source uses the remote default retention policy, reload cannot detect a change to that default.

The precision of the first result column must match the output database precision. If they differ, recompilation fails and the stream keeps its previous plan. Reload leaves historical rows unchanged. If the previous plan converted other timestamp columns, check their units before reloading to avoid mixing units in a column.

Reload checks the output table name and the original column mapping. If the stream definition contains an output table UID, the current table must also have that UID. For older streams with no recorded normal table UID and streams that automatically create a normal output table after stream creation, the first successful reload records the current table's UID. Until then, a normal table dropped and recreated with the same name and column mapping can pass validation.

### Run a Reload

- `RELOAD STREAM demo.s1;` waits for success or an error. For a running stream, the system checks the new trigger, freezes the old trigger, and retains the old tasks. The new trigger restores the required WAL and window state from the handoff checkpoint. It cannot write results, send notifications, or publish checkpoints until the reload commits and the mnode authorizes it to take over. Subsequent heartbeats retire the old tasks. If the switch fails, the system first tries to resume the frozen trigger. If that instance is gone, it attempts to restore the old plan from the checkpoint. For a stopped stream, reload only updates the plan. Run `START STREAM demo.s1;` to resume processing.
- `RELOAD STREAMS IN demo;` reloads streams owned by the `demo` database one at a time. The command returns success without a result set as soon as the batch is accepted. An empty database returns success immediately. If a stream fails, the batch logs the error and moves on to the next stream.

### Check Progress and Results

Run the following statements in a separate connection. Replace `demo` and `s1` with your database and stream names.

```sql
SHOW TRANSACTIONS;

SELECT stream_id, status, message
FROM information_schema.ins_streams
WHERE db_name = 'demo' AND stream_name = 's1';
```

Use `db`, `stable`, and `oper` in `SHOW TRANSACTIONS` to find the transaction and record its `id`. The batch parent has the operation name `reload-streams`. A single-stream operation may appear truncated as `reload-stream-p`. The parent's `last_action_info` shows progress and the current stream. For a single stream, it shows the handoff phase, wait reason, and elapsed time. While the transaction waits, the stream's `message` column can show the reload or rollback phase and wait reason. Neither the `Running` status nor `ins_stream_tasks.start_time` confirms that the new plan is active.

- `waiting for outstanding WAL Reader reply` means a WAL read request is awaiting a response. `checkpoint WAL replay in progress` means the trigger is replaying WAL records required for checkpoint recovery. Recovery does not wait for the entire real-time backlog to clear.
- If you see transaction retry code `0x3d3`, check `last_action_info` for checkpoint versions, the probe error code (`raw`), and the latest task error (`last task error`), when available. Use the transaction ID and stream ID to find related mnode log entries.

For a batch, search the mnode logs by batch transaction ID. The `reload batch accepted` entry records the database and stream count. Each `reload stream succeeded` (INFO) or `reload stream failed` (ERROR) entry includes the qualified stream name, stream ID, and position in the batch. Failures include an error code and reason. The `reload batch summary` entry reports counts of successful, failed, and skipped streams and elapsed time. Save these results before log rotation removes them.

### Cancel a Reload and Handle Rollback

Pressing Ctrl+C or disconnecting leaves an accepted reload running on the server. Use a connection with the required privileges to run `SHOW TRANSACTIONS`. Check the transaction phase and confirm that `killable` is `yes`. Replace `trans_id` below with the numeric ID of the target transaction. After the server accepts the request, monitor the transaction until it finishes.

```sql
KILL TRANSACTION trans_id;
```

- **Cancel an online reload for one stream.** Target the single-stream transaction before the switch commits to request rollback. If the stream belongs to a batch, the batch continues with the remaining streams.
- **Cancel the entire batch.** Target the parent transaction to stop scheduling streams and request cancellation of the current child transaction if it can still roll back. Committed plans remain in effect. The summary counts unscheduled streams as skipped.

If a single-stream error includes `old plan recovery pending` or a batch log entry includes `rollback pending`, the server is still verifying recovery of the old plan. Conflicting operations on that stream remain blocked while the batch can proceed to the next stream.

**Check the phase before repeating the command.** When a single-stream transaction is in `undoAction`, `last_action_info` shows `confirm old Trigger recovery`, and `killable` is `yes`, the same command requests a safe stop with the old plan. Target that single-stream transaction only if you can leave the stream stopped. After `safe stop requested` appears, the server must still confirm that the relevant triggers have exited and verify the checkpoint. Restore access to any unreachable nodes or unreadable checkpoints. Wait until the transaction disappears and the stream is `Stopped`. Resolve the recovery error, then run `START STREAM demo.s1;` to resume from the retained checkpoint.

## External Sources in Stream Processing

Notes:

- Stream processing can use external sources in triggers and calculations. MySQL, PostgreSQL, InfluxDB 3.x, InfluxDB 1.8, SQL Server, and Oracle are supported. InfluxDB 1.8 works through a native InfluxQL provider and has its own restrictions; see [Use InfluxDB 1.8 as a Trigger Source](#use-influxdb-18-as-a-trigger-source).
- Historical calculation does not yet support external sources.
- External sources perform worse than local databases. Tune the workload for the specific scenario.
- When an external source is the trigger, `EXPIRED_TIME`, `IGNORE_DISORDER`, and `DELETE_RECALC` are not supported.
- Changes to an external source, such as dropping or altering a table or losing connectivity, can leave stream behavior undefined. Delete the stream and create it again before changing the external source.
- `tbname` support:
  - MySQL and PostgreSQL external sources do not support `PARTITION BY tbname` in stream processing.
  - InfluxDB 3.x external sources support `PARTITION BY tbname`. It is converted internally to `PARTITION BY` every tag. `PARTITION BY` a function of `tbname` is not supported.
  - InfluxDB 3.x external sources can use `%%tbname`. It joins every tag into the table name. When the result exceeds the table-name length, the joined string is hashed.
- For an InfluxDB 3.x external source, a tag name longer than 64 characters or a tag value longer than 256 characters returns an error. Correct the data and create the stream again.

### Use InfluxDB 1.8 as a Trigger Source

Starting in `v3.4.3.12`, stream processing supports InfluxDB OSS 1.8 external sources. When you create the external source, explicitly set `version = '1.8'` in `OPTIONS`, use HTTP, and optionally set the retention policy. See [InfluxDB external sources](../05-tdengine-sql/04-data-query/06-federated-query.md#influxdb-parameters) for the external-source syntax and parameters.

Use `<external_source>.<database>.<measurement>` in the stream `FROM` clause. Do not include the retention policy:

```sql
CREATE STREAM stream_db.influx18_high_voltage
  INTERVAL(1m) SLIDING(1m)
  FROM influx18_prod.telegraf.meters
  STREAM_OPTIONS(PRE_FILTER(voltage > 220))
  INTO stream_db.influx18_result
  AS
    SELECT
      _twstart AS ts,
      COUNT(*) AS cnt,
      AVG(voltage) AS avg_voltage
    FROM %%trows;
```

Each InfluxDB 1.8 series has its own subtable identity. `PARTITION BY` determines the trigger groups: without it, one measurement uses one group; with `PARTITION BY tbname`, each series uses its own group; you can also group by measurement tags or a tag subset. To bind a stream to a specific series, create an InfluxDB SERIES virtual table and create the stream from that table. See [InfluxDB SERIES column references](../05-tdengine-sql/04-data-query/06-federated-query.md#influxdb-series-column-references).

`PRE_FILTER` supports `=`, `!=`, `>`, `>=`, `<`, `<=`, and combinations with `AND` and `OR`; other expressions are rejected by `CREATE STREAM`. It filters only trigger-side rows and does not affect the `WHERE` clause of an explicit external calculation table. The InfluxDB 1.8 path refreshes series identity when a new tag key appears, but does not support `FILL_HISTORY`. Several shapes are also rejected for an InfluxDB 1.8 source: a time bound may not use `!=`, and no time condition may appear in an `OR` branch, because the provider intersects the time range of every branch and such a filter would silently return nothing. Tag columns support only `=` and `!=`, and only against string constants (`host = 1` is a type error on the remote server, so every read would fail); the time column may only be compared with a constant, not with another column; and a comparison between two columns is accepted only when both sides are plain fields, because a tag on either side has different NULL semantics on the remote server (`host != zone` would keep the series that lack `zone`).

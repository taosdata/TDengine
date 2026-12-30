---
title: "CREATE STREAM Syntax"
toc_max_heading_level: 4
---

Define a stream in an existing database with an available snode in the cluster. Choose the trigger and grouping, then specify any notification, output table and calculation. The example uses `test.meters` from the quick start.

`test.meters` has columns `ts TIMESTAMP`, `current FLOAT`, `voltage INT` and `phase FLOAT`, and tags `groupId INT` and `location BINARY(24)`. Each meter is a subtable. [Prepare the sample data](../../04-quick-start/07-stream-processing.md)

## Statement structure

Brackets `[ ]` mark optional elements and `...` means repetition. A vertical bar between alternatives in `{ }` means choose one. Within `STREAM_OPTIONS` and event lists, type the vertical bar as a SQL separator. See [clauses and arguments](#clauses-and-arguments) for the definitions.

```text
CREATE STREAM [IF NOT EXISTS] [db_name.]stream_name
  trigger_type [FROM trigger_source]
  [{PARTITION BY partition_item [, ...] | ROLLUP BY tag_name}]
  [STREAM_OPTIONS(stream_option [| stream_option ...])]
  [notification_definition]
  [INTO [db_name.]table_name [NODELAY_CREATE_SUBTABLE]
    [OUTPUT_SUBTABLE(table_name_expr)]
    [(output_column [, output_column ...])]
    [TAGS (tag_definition [, tag_definition ...])]]
  [AS query];
```

Only `PERIOD` can omit the trigger `FROM`. Specify a trigger table before grouping by device. Choose `PARTITION BY` or `ROLLUP BY`, or omit grouping if the trigger allows it.

Choose the end of the statement according to the intended result.

| Intended result | `STREAM_OPTIONS` | `NOTIFY` | `INTO` | `AS` query |
| --- | --- | --- | --- | --- |
| Store a report only | As needed | Omit | Include | Include |
| Send only event times and device information | As needed | Include | Omit | Omit |
| Store and notify | As needed | Include | Include | Include |
| Send calculation results only | Add `CALC_NOTIFY_ONLY` | Include | Omit | Include |

Notifications in this table can go to a WebSocket receiver, a [notification database](../04-results/06-notification-persistence.md), or both. `INTO` controls whether the stream also writes a separate result table.

Stream names are unique within a database. `IF NOT EXISTS` suppresses the duplicate name error and leaves an existing definition unchanged. Prefix the complete statement with [DESCRIBE](03-management-commands.md) to preview the output columns.

## Example: record when voltage rises and recovers on each meter {#example-record-voltage-excursions-per-meter}

```sql
USE test;

CREATE STREAM meter_overvoltage
  EVENT_WINDOW(START WITH voltage > 250 END WITH voltage <= 250)
  FROM meters PARTITION BY tbname
  INTO meter_overvoltage_periods
  AS SELECT _twstart AS start_time, _twend AS end_time;
```

If one meter reports 248, 253, 255 and 249 V in that order, closing the window produces one row, from the time of the 253 V reading to the time of the 249 V reading. Both values come from the trigger; the calculation needs no scan of current or voltage.

## Clauses and arguments

```text
trigger_source: {
    table_reference
  | TABLE(TIME_ALIGN([TABLE] virtual_table [, output_raw] [, 'column_list']))
}
partition_item: group_expression [column_alias]
output_column: column_name [COMPOSITE KEY | PRIMARY KEY]

trigger_type: {
    PERIOD(period_time[, offset_time][, col1[, ...]])
  | SLIDING(sliding_val[, offset_time])
  | INTERVAL(interval_val[, interval_offset][, col1[, ...]]) [SLIDING(sliding_val)]
  | SESSION(ts_col, session_val)
  | STATE_WINDOW(state_expr [, state_expr ...]) [EXTEND(extend_val)] [ZEROTH_STATE(zeroth_val [, zeroth_val ...])] [TRUE_FOR(true_for_expr)]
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
    duration_limit
  | COUNT count_limit
  | duration_limit AND COUNT count_limit
  | duration_limit OR COUNT count_limit
}

duration_limit: {duration_time | tag_name}
count_limit: {count_val | tag_name}

stream_option: {
    WATERMARK(duration_time)
  | EXPIRED_TIME(exp_time) | IGNORE_DISORDER | DELETE_RECALC
  | DELETE_OUTPUT_TABLE | FILL_HISTORY[(start_time)]
  | FILL_HISTORY_FIRST[(start_time)] | CALC_NOTIFY_ONLY | LOW_LATENCY_CALC
  | PRE_FILTER(expr) | FORCE_OUTPUT | MAX_DELAY({delay_time | tag_name})
  | EVENT_TYPE(event_types) | IGNORE_NODATA_TRIGGER | IDLE_TIMEOUT(duration_time)
  | FLUSH_ON_OUTER_CLOSE | CONFIG(config_item [, config_item ...])
}

config_item: {timezone = timezone_name | firstDayOfWeek = first_day_of_week}

notification_definition:
    NOTIFY([url [, ...]]) [ON (event_types)] [WHERE condition]
      [NOTIFY_OPTIONS(NOTIFY_HISTORY)] [NOTIFY_PERSIST('db_name')]

event_types:
    event_type [| event_type ...]

event_type: {WINDOW_OPEN | WINDOW_CLOSE | IDLE | RESUME}

tag_definition:
    tag_name type_name AS expr
```

- `trigger_source` can be a local table, a supported [external table](../01-sources/04-external-sources.md) or a [time-aligned virtual table](../01-sources/03-time-align.md). A `partition_item` can use `tbname` or a tag expression. Put the alias directly after it, as in `PARTITION BY groupId workshop`.
- In single-level `INTERVAL` and standalone `SLIDING`, `col1[, ...]` [selects trigger sources](../01-sources/01-trigger-source.md#source-columns) for a virtual supertable grouped solely by `tbname`. In `COUNT_WINDOW` the list determines [which rows count](../02-triggers/08-count.md).
- `query` follows query syntax. For a result table, select at least two columns. The first must be a `TIMESTAMP` with [the same precision as the output database](../04-results/03-output-tables.md#timestamp-precision). If you list columns after `INTO`, match the query order and count. Only the second column can carry `COMPOSITE KEY` or `PRIMARY KEY` to form a key with the first.
- `TRUE_FOR` accepts one whole-window threshold, one `START` and one `END` in any order. An [event tree](../02-triggers/07-event.md) allows whole-window and leaf-local duration or count thresholds. It does not accept `START` and `END` thresholds. State and event windows have different restrictions on tag references.
- `start_time` accepts an integer timestamp or quoted time string. Quote `timezone_name` and `url`. Leave the keywords in `event_types` unquoted.
- An empty URL list, `NOTIFY()`, requires `NOTIFY_PERSIST('db_name')`. The [notification database](../04-results/06-notification-persistence.md) must already exist.

### Clause reference

- [Compare Trigger Types](../02-triggers/01-comparison.md)
- [Trigger Sources and Pre-filtering](../01-sources/01-trigger-source.md)
- [Trigger Groups and Hierarchical Rollups](../01-sources/02-grouping.md)
- [STREAM_OPTIONS Index](02-stream-options.md)
- [Event Notifications](../04-results/04-notifications.md)
- [Result Tables and Output Subtables](../04-results/03-output-tables.md)
- [Calculation Queries and Input Rows](../04-results/01-calculation.md)
- [Support Matrix](04-support-matrix.md)

From `v3.4.3`, creating a stream writes the timezone and first day of week into the stream definition. `PERIOD`, `SLIDING`, and `INTERVAL` also extend support for day, week, month, quarter, and year. See [Timezone and Natural Time Units](../../05-tdengine-sql/10-time/01-timezone.md#stream-time-configuration).

[Stream SQL Performance Guide](../05-performance.md)

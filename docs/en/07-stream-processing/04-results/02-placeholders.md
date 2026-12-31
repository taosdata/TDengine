---
title: "Trigger Placeholders"
toc_max_heading_level: 4
---

Placeholders make information about a trigger available to the calculation. When the 10:00 minute closes for meter `d1`, `%%tbname` identifies `d1`, `_twstart` is 10:00:00 and `_twend` is 10:01:00. Use `FROM %%tbname WHERE ts >= _twstart AND ts < _twend` to read this meter's samples for that minute.

## Devices, groups and trigger rows {#group}

| Placeholder | Value | Where to use it |
| --- | --- | --- |
| `%%tbname` | Source subtable name for this group | When grouping includes `tbname`, use it as a table name or value, as in `FROM %%tbname`, `SELECT %%tbname` or `WHERE tbname = %%tbname` |
| `%%n` | The nth grouping value, starting at 1 | With `PARTITION BY groupId, tbname`, `%%1` is the workshop ID and `%%2` is the meter name |
| `_tgrpid` | Trigger group ID of type `BIGINT` | Distinguishes trigger groups. Use the grouping value itself for the workshop ID |
| `%%trows` | Rows supplied by this trigger | Only as a `FROM` source. See [restrictions](#trigger-rows) |
| `%%rollup_tag` | Last segment of the current rollup path | With `ROLLUP BY`, available in `OUTPUT_SUBTABLE`, `TAGS` and the calculation query |
| `_trollup_tbcount` | Number of source subtables associated with the node at this trigger | Only in a `ROLLUP BY` calculation query |

For example, at node `A.Shop1` in a [rollup](../01-sources/02-grouping.md), `%%1` is the full path `A.Shop1` and `%%rollup_tag` is `Shop1`. `%%trows` includes the trigger rows from subtables associated with this node and its descendants.

In a stream calculation query, use `=` or `<=>` to compare a tag column with a grouping placeholder `%%n`. For example, when grouping by the `groupId` tag, both `WHERE groupId = %%1` and `WHERE groupId <=> %%1` match subtables whose `groupId` is `NULL` when `%%1` is also `NULL`. If only one side is `NULL`, there is no match. When both values are non-`NULL`, both forms use the usual equality rules. In a regular query, use `IS NULL` to filter for null values.

## Window bounds and counts {#window}

Event times such as `_twstart`, `_twend` and `_tcurrent_ts`, and the duration `_twduration`, use the precision of the trigger database. For a virtual table, use the virtual table’s own database. Reading other databases in the calculation leaves these units unchanged. A four-second window has duration `4000` in milliseconds and `4000000` in microseconds. Check the [primary timestamp precision](03-output-tables.md#timestamp-precision) before writing results. See [system time placeholders](#clock) for their units.

| Placeholder | Meaning |
| --- | --- |
| `_twstart`, `_twend` | Start and end of this window. An `INTERVAL` window excludes its end. For data-driven boundaries, check [which reading ends the window](../02-triggers/07-event.md#end-condition) |
| `_tpre_wstart`, `_tpre_wend` | Start and end of the most recently closed window in this group, or `NULL` if none has closed |
| `_twduration` | Window duration. At millisecond precision, a session from second 0 to second 4 gives 4000 |
| `_twrownum` | Row count of the trigger window. A calculation `WHERE` clause does not change this count |
| `_event_condition_path` | Current node's path in an [event tree](../02-triggers/07-event.md). Requires at least one parenthesized group in `START WITH` |

For the complete count and duration, use `WINDOW_CLOSE`. You can reference `_twrownum` and `_twduration` at open, but more readings may arrive. When consecutive readings confirm closure, `_twrownum` can differ from `COUNT(*) FROM %%trows`. See [counting rows in a temperature alarm](../02-triggers/07-event.md#count-confirmed-close).

At open, `INTERVAL` already has a known `_twend`. Data-driven windows generally use `_twstart` at this point. For a single-level event window with one start condition and a duration-only whole-window `TRUE_FOR`, the opening value of `_twend` is `_twstart` plus that duration. For example, `TRUE_FOR(1m, START(10s), END(10s))` gives `_twstart + 1m`.

In [nested windows](../02-triggers/09-nested.md), unqualified placeholders refer to the innermost layer. Use `layer_name._twstart` and similar references in the calculation query or its subqueries for an outer layer. Nested windows and event windows with multiple start conditions do not support previous-window placeholders.

## Scheduled, sliding and idle times {#clock}

| Trigger | Placeholder | Value |
| --- | --- | --- |
| All | `_tlocaltime` | System time of this trigger in nanoseconds |
| [PERIOD](../02-triggers/02-period.md) | `_tprev_localtime`, `_tnext_localtime` | System time of the previous and next scheduled triggers in nanoseconds |
| [Standalone SLIDING](../02-triggers/03-sliding.md) | `_tprev_ts`, `_tcurrent_ts`, `_tnext_ts` | Event times of the previous, current and next ticks at the precision of the records |
| [IDLE and RESUME](../03-processing/01-trigger-events.md#idle-timeout) | `_tidlestart`, `_tidleend` | Last receipt of data before the group became idle, and the time this idle or resume event fired. Both are system times in nanoseconds |

For example, the last reading arrives at 10:00:00. `IDLE` fires at 10:00:30 and `RESUME` at 10:00:40. Both events have `_tidlestart` equal to 10:00:00. Their `_tidleend` values are 10:00:30 and 10:00:40. For millisecond output, use `CAST(_tidleend / 1000000 AS TIMESTAMP)`.

The two idle placeholders require only `IDLE`, `RESUME` or both. Including either event rules out window bounds, counts, durations and the placeholders specific to scheduled and sliding ticks.

## When can I use %%trows? {#trigger-rows}

Prefer [a bounded query](../05-performance.md) if the device, time and filter conditions identify the same readings. A sample-time query can miss [new arrivals between scheduled triggers](../05-performance.md#arrivals) or include rows outside [the ten readings a count window accepted](../02-triggers/08-count.md#notify-batch). Use `FROM %%trows` in these cases and check how many rows each trigger processes.

- Window triggers require the default close event or `WINDOW_CLOSE` alone. `PERIOD` and standalone `SLIDING` require a trigger table and default events. A `TIME_ALIGN` trigger cannot use `%%trows`. A virtual trigger table with `PRE_FILTER` also rules it out.
- A query on `FROM %%trows` alone cannot add `WHERE`. For filtering source rows, see [calculation inputs](01-calculation.md#input-after-filter).
- The outermost `SELECT` can directly join `%%trows` with one regular table or derived table. INNER, OUTER, SEMI, ANTI, CROSS, ASOF and WINDOW JOIN are supported. A post-join `WHERE` follows the corresponding batch query rules. Bound the other table's time range explicitly.
- This join runs one group at a time. The entire query can reference `%%trows` only once, including derived tables and expression subqueries. Direct joins involving `%%trows` in a nested query, a nested join tree or a `UNION` branch are unsupported.

## Get the previous window's time

A machine may pause between batches. This stream separates sessions using a two-second sample gap and records the previous end without querying the result table again.

```sql
CREATE STREAM meter_session_gaps SESSION(ts, 2s)
  FROM meters PARTITION BY tbname INTO meter_batch_times
  AS SELECT _twstart AS ts, _twend AS end_time, _tpre_wend AS previous_end;
```

One meter reports at seconds 0, 2, 4, 7 and 10. Second 7 closes the first session. Second 10 closes the second.

| `ts` | `end_time` | `previous_end` | Meaning |
| --- | --- | --- | --- |
| Second 0 | Second 4 | `NULL` | No earlier session has closed in this group. |
| Second 7 | Second 7 | Second 4 | The second session has one reading, three seconds after the previous end. |

`_tpre_wend` gives the end of the previous closed window in the same group. For the previous tick, use `_tprev_ts` with [`SLIDING`](../02-triggers/03-sliding.md) or `_tprev_localtime` with [`PERIOD`](../02-triggers/02-period.md). The latter always uses nanoseconds.

`WINDOW_OPEN` sees the latest window already closed at opening time. Overlapping windows that are still open do not count. `WINDOW_CLOSE` sees the latest closed window immediately before this one closes. The two events can therefore have different predecessors.

If an out-of-order insert, update or delete causes automatic recalculation, successor windows whose predecessor changed are refreshed even when their own readings are unchanged. After deletion of the last closed window, a successor's opening result can also be corrected before it closes. For data-driven boundaries this may require recalculating from the start of history processing.

[Full CREATE STREAM syntax](../07-reference/01-create-stream.md)

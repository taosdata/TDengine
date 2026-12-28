---
title: "Trigger and Option Support Matrix"
sidebar_position: 4
toc_max_heading_level: 4
---

Look up grouping and backfill by trigger, then check [option combinations](#option-combinations-and-exceptions). The grouping rules below apply to a local supertable. Regular tables have one input series. For external trigger tables see [external sources](../sources/external-sources.md).

For example, use `INTERVAL` with `PARTITION BY groupId` for minute totals by workshop. To detect high voltage on individual meters, `EVENT_WINDOW` requires `tbname` in the grouping. A group with only `groupId` is rejected.

| Trigger | Trigger table | Supertable grouping | Backfill at creation |
| --- | --- | --- | --- |
| [`PERIOD`](../triggers/period.md) | Optional, required for grouping | None, subtable, tag or hierarchical tag | Rejected |
| [`SLIDING`](../triggers/sliding.md) | Required | None, subtable, tag or hierarchical tag | Supported |
| [`INTERVAL`](../triggers/interval.md) | Required | None, subtable, tag or hierarchical tag | Supported |
| [`SESSION`](../triggers/session.md) | Required | None, subtable, tag or hierarchical tag | Supported |
| [`STATE_WINDOW`](../triggers/state.md) | Required | Must include `tbname` | Supported |
| [`EVENT_WINDOW`](../triggers/event.md) | Required | Must include `tbname` | Supported |
| [`COUNT_WINDOW`](../triggers/count.md) | Required | Must include `tbname` | Supported |
| [`WINDOW`](../triggers/nested.md) | Required | Subject to the nested layer restrictions | Supported |

## Option combinations and exceptions

Rejected combinations prevent creation. An ignored setting can pass validation without changing the relevant behavior. Check a definition with [DESCRIBE CREATE STREAM](management-commands.md).

| Combination | Result | Conditions and alternatives |
| --- | --- | --- |
| `WATERMARK` and `EXPIRED_TIME` | Conditional | Expiration must be strictly longer than the watermark. For example, use a 10-second watermark and 30-second expiration. See [late data](../processing/late-data.md) |
| `PERIOD` with `FILL_HISTORY`, `FILL_HISTORY_FIRST` or `DELETE_RECALC` | Rejected | Scheduled triggers do not replay past ticks |
| `PERIOD` or standalone `SLIDING` with `MAX_DELAY` | Ignored | There is no open window to close. The argument must still be valid |
| `IGNORE_NODATA_TRIGGER` | Conditional | Single triggers support `INTERVAL`, standalone `SLIDING` and `PERIOD`. A `PERIOD` without a trigger table still runs on schedule. A nested leaf must be `INTERVAL` or `SLIDING` |
| `IDLE` or `RESUME` | Conditional | Selecting either event in `EVENT_TYPE` or `NOTIFY ... ON` requires [IDLE_TIMEOUT](../processing/trigger-events.md#idle-timeout) |
| `COUNT_WINDOW` with `DELETE_RECALC` | Conditional | Requires step 1 for every count layer, including nested ones |
| `ROLLUP BY` with `PARTITION BY` or `DELETE_OUTPUT_TABLE` | Rejected | For a hierarchy use `ROLLUP BY` alone with one string tag |
| `FLUSH_ON_OUTER_CLOSE` | Conditional | Only for [nested windows](../triggers/nested.md#layers). Effective for leaf close calculations |
| `FILL_HISTORY` and `FILL_HISTORY_FIRST` | Rejected | Choose one [backfill mode](../processing/history.md). External trigger tables support neither |
| `TIME_ALIGN` trigger with `%%trows` | Rejected | Apply [alignment in the calculation query](../sources/time-align.md). Virtual triggers with `PRE_FILTER` also cannot use `%%trows` |
| Window-open calculations with `%%trows` | Rejected | For `%%trows`, choose default close or `WINDOW_CLOSE` alone. Subscribing only to an open notification is a separate choice |
| `NOTIFY ... WHERE` without an `AS` query | Rejected | Filter the [calculation output](../results/notifications.md#events) |
| Column list in `INTERVAL` or standalone `SLIDING` | Conditional | Only a virtual supertable partitioned solely by `tbname` can [select trigger sources](../sources/trigger-source.md#source-columns). Unavailable in nested windows |
| `TIME_ALIGN` fill in a stream | Conditional | Both [trigger and calculation](../sources/time-align.md) accept only `PREV` and `PREV(duration)` |
| `NOTIFY()` with no URLs | Conditional | Requires [NOTIFY_PERSIST](../results/notification-persistence.md). An empty URL string is invalid |
| Explicit `NOTIFY_OPTIONS(NOTIFY_HISTORY)` in a recalculation command | Conditional | The existing stream must have a [WebSocket URL](../operations/manual-recalculation.md#notify-history) |
| Reload a `PERIOD` stream or a stream with `NOTIFY_PERSIST` | Rejected | A [database batch](../operations/reload.md#batch) counts the failure and continues with other streams |
| First result timestamp has different precision from the output database | Rejected | Check the [first SELECT column](../results/output-tables.md#timestamp-precision) for both new and existing output tables |

### Valid definitions with surprising results {#behavior}

- A count window defaults to a step equal to its size. `COUNT_WINDOW(3)` ignores out-of-order input, updates and deletes. `COUNT_WINDOW(3, 1)` can recalculate after late input or updates by default. Enable delete recalculation explicitly. See [history and live input](../processing/history.md) for counting across stream creation.
- Use [DELETE_OUTPUT_TABLE](../processing/updates-deletes.md#delete-output-table) only for one-to-one source and result subtables. With ungrouped or shared output, dropping a source can remove other devices' results even if stream creation succeeds.
- `PRE_FILTER` does not automatically filter an explicit query on the source table. `NOTIFY ... WHERE` leaves stored rows intact. See [where filtering occurs](../results/notifications.md#where-the-filter-runs).

## Rules and Limitations

- Stream creation requires an existing database, an available snode and [appropriate privileges](../operations/deployment.md). Names are unique within a database.
- The trigger, calculation and output tables can be in different databases. The trigger and calculation may share a table. The destination must be separate from both. One stream's output can trigger another stream. See [nested windows](../triggers/nested.md) for using multiple windows within one stream.
- Existing destinations must match the output schema. Output supertables are created with the stream. Regular tables and subtables are created on demand by default. For precreation, names, tags and keys, see [result tables and output subtables](../results/output-tables.md).

### Temporary Restrictions

- Trigger grouping accepts `tbname` or tag expressions. Regular data columns are unsupported.
- Calculation queries cannot use `_qstart`, `_qend` or `_qduration`. Use [trigger placeholders](../results/placeholders.md#window) for window information.
- Avoid writing `GEOMETRY` columns directly to stream result tables. Even if creation succeeds, output geometry may be invalid.
- `NOTIFY_OPTIONS` currently supports only `NOTIFY_HISTORY`. `ON_FAILURE_PAUSE` is unsupported.

[Complete syntax](create-stream.md) · [Options index](stream-options.md)

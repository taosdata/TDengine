---
title: "Nested Windows (WINDOW)"
sidebar_position: 9
toc_max_heading_level: 4
---

## Syntax and behavior

```sql
WINDOW(
  nested_window_type AS outer_layer,
  ...,
  nested_window_type [AS leaf_layer]
)
```

When a new vehicle connects seconds after the last one leaves, two adjacent readings can come from different vehicles. Group readings by charging order before comparing consecutive samples.

`WINDOW` nests two to eight layers from outermost to innermost. Outer and intermediate layers set the boundaries. Only the innermost layer (the leaf) triggers calculations and notifications. When an outer layer ends, the stream handles unfinished inner windows before starting fresh for the next segment.

All non-leaf layers must have names. Naming the leaf layer is optional. Non-empty layer names must be unique without regard to ASCII letter case and must not conflict with a table name, explicit table alias, or derived-table alias visible in the computation query.

In the computation query, an unqualified trigger placeholder refers to the leaf layer. A named layer can be referenced with a qualified placeholder:

- For a `SLIDING` layer, use `layer_name._tprev_ts`, `layer_name._tcurrent_ts`, or `layer_name._tnext_ts`.
- For other supported window layers, use `layer_name._twstart`, `layer_name._twend`, `layer_name._twduration`, or `layer_name._twrownum`.
- `%%trows` contains only the readings in this innermost window that every outer layer accepted. See [usage restrictions](../results/placeholders.md#trigger-rows).

## Compare consecutive readings within a charging order {#charging-order}

`orders(ts TIMESTAMP, order_id INT, soc DOUBLE)` stores each order ID and battery state of charge (SOC) as a percentage. The outer `STATE_WINDOW(order_id)` separates orders. The inner `COUNT_WINDOW(2, 1)` takes consecutive pairs within an order.

```sql
CREATE STREAM order_pairs
  WINDOW(
    STATE_WINDOW(order_id) EXTEND(1) AS order_scope,
    COUNT_WINDOW(2, 1) AS pair
  )
  FROM orders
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

Order 101 reports 40%, 43%, and 47% at seconds 0, 1, and 2. Order 102 reports 10% and 15% at seconds 3 and 4. `order_scope._twstart` is the start of the order. `_twstart` is the earlier timestamp in the pair.

| Order start | Paired samples | `soc_delta` (percentage points) |
| --- | --- | --- |
| Second 0 | Seconds 0 and 1 | 3 |
| Second 0 | Seconds 1 and 2 | 4 |
| Second 3 | Seconds 3 and 4 | 5 |

The order change prevents 47% and 10% from forming a pair, so no row reports a drop of 37 percentage points.

## Which layers can be combined? {#layers}

- Nested plans require an explicit trigger table and do not support external trigger tables or trigger tables with a composite primary key.
- Supported layer types are `SLIDING`, `INTERVAL`, `SESSION`, `STATE_WINDOW`, `EVENT_WINDOW`, and `COUNT_WINDOW`. `PERIOD` and another nested `WINDOW (...)` are not supported as layers.
- A non-leaf `INTERVAL` window cannot overlap. A non-leaf `STATE_WINDOW` must specify `EXTEND(1)` and cannot specify `ZEROTH_STATE` or `TRUE_FOR`. A non-leaf `COUNT_WINDOW` cannot overlap. A non-leaf `EVENT_WINDOW` supports only one `START WITH` condition and cannot specify `TRUE_FOR`.
- With a supertable, a plan containing `STATE_WINDOW`, `EVENT_WINDOW`, or `COUNT_WINDOW` must use `PARTITION BY tbname`. `ROLLUP BY` is supported only when every layer is `SLIDING`, `INTERVAL`, or `SESSION`.
- Stream options are declared once for the whole chain. Input policies such as `WATERMARK`, `EXPIRED_TIME`, and `IGNORE_DISORDER` apply before the root layer; event, calculation, and output policies apply to leaf events.

## FLUSH_ON_OUTER_CLOSE {#flush-on-outer-close}

Within each voltage state of a meter, start a three-reading window on every reading. Keep the default if only complete triples count. Use the following stream to also keep the short windows still open when the excursion ends.

```sql
CREATE STREAM meter_partial_groups
  WINDOW(STATE_WINDOW(voltage > 250) EXTEND(1) AS band, COUNT_WINDOW(3, 1))
  FROM meters PARTITION BY tbname
  STREAM_OPTIONS(FLUSH_ON_OUTER_CLOSE)
  INTO meter_group_sizes AS SELECT _twstart AS ts, _twrownum AS members;
```

![Two high readings start two count windows. On recovery, the default emits neither. Flushing emits counts of two and one.](../../assets/stream-nested-flush.svg)

At seconds 0, 1 and 2, the meter reports 252, 255 and 249 V. The recovery at second 2 starts a new outer state. In the preceding state the windows starting at seconds 0 and 1 are both short of three readings. The default discards them. Flushing produces two rows with `members` equal to 2 and 1. The recovery reading belongs to the next state.

FLUSH_ON_OUTER_CLOSE applies only to nested window plans. By default, unfinished leaf windows are discarded when an ancestor closes. With this option, each unfinished leaf window is closed early using the closing ancestor context, but only when `EVENT_TYPE` includes `WINDOW_CLOSE`. The option does not add event types or bypass the leaf window's `TRUE_FOR` condition; it has no effect when only `WINDOW_OPEN` is enabled.

[Full CREATE STREAM syntax](../reference/create-stream.md)

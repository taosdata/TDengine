---
title: "Updates and Deletions"
toc_max_heading_level: 4
---

You can correct a meter reading by overwriting it or deleting it. These operations affect existing reports differently. A separate decision applies when you retire a meter and drop its source subtable. Decide whether its result subtable must survive.

## Data Updates

For `meters`, writing to the same subtable at the same timestamp updates the previous reading. The trigger determines whether a processed period can be recalculated.

| Trigger | Update a processed reading | Delete a reading |
| --- | --- | --- |
| `PERIOD`, standalone `SLIDING` | No automatic recalculation of past ticks | No automatic recalculation of past ticks |
| `COUNT_WINDOW` with a step other than 1 | Ignored | Ignored. `DELETE_RECALC` is invalid |
| `COUNT_WINDOW` with a step of 1, `INTERVAL`, `SESSION`, `STATE_WINDOW`, `EVENT_WINDOW` | Treated as an out-of-order write by default | No recalculation by default. Enable `DELETE_RECALC` to request it |

`IGNORE_DISORDER` and `EXPIRED_TIME` can prevent an update from triggering recalculation. See [Out-of-Order and Late Data](02-late-data.md).

When you use [INSERT ... ARCHIVE SELECT](04-history.md#archive-writes) on an existing subtable, the write does not trigger live recalculation even for an existing timestamp. Check the imported data and recalculate manually if the report needs correction.

## Data Deletions

Deleting a reading from the trigger table does not directly delete a report row. Changes to a separate table used only by the calculation query do not trigger this stream either. The next query reads the data visible at that time.

## DELETE_RECALC {#delete-recalc}

Enable `DELETE_RECALC` at creation to request automatic recalculation after a deletion. It also applies when a trigger subtable is dropped. To drop a result subtable along with its source, see [DELETE_OUTPUT_TABLE](#delete-output-table).

### Correct a report after deleting a bad reading

This report should reflect the readings currently stored in the source. Recalculation reads the affected meter and minute and writes back at the same window start.

```sql
CREATE STREAM meter_corrected_1m INTERVAL(1m)
  FROM meters PARTITION BY tbname
  STREAM_OPTIONS(DELETE_RECALC)
  INTO meter_corrected_report
  AS SELECT _twstart AS ts, AVG(current) AS avg_current
     FROM %%tbname WHERE ts >= _twstart AND ts < _twend;
```

Meter `d1` reports 2 A at 10:00:10 and 6 A at 10:00:40. A reading at 10:01:00 closes that minute. Each operation below starts independently from the original 4 A average.

| Operation on the 10:00:40 row | Default | With `DELETE_RECALC` |
| --- | --- | --- |
| Write 10 A at the same timestamp | The update triggers recalculation, giving 6 A | The average becomes 6 A |
| Delete the reading | The deletion alone leaves the report at 4 A | Recalculating with the remaining 2 A gives 2 A |

This example sets neither expiration nor `IGNORE_DISORDER`. Recalculation uses the same 10:00:00 primary timestamp, so it corrects the existing row. Deleting every reading in a window can leave no replacement row. An old result is not automatically removed in that case. For an existing stream without deletion recalculation, [recalculate the affected period manually](../06-operations/03-manual-recalculation.md#repair-minute).

## DELETE_OUTPUT_TABLE {#delete-output-table}

Retiring a meter usually leaves a need for past reports. Dropping a trigger subtable keeps its results by default. Consider `DELETE_OUTPUT_TABLE` only for a dedicated result subtable whose data can be removed with the device. To correct a deleted reading, see [DELETE_RECALC](#delete-recalc).

![Dropping d1 leaves report_d2 intact with separate outputs. If both meters use plant_1_report, the entire shared table is dropped.](../../assets/stream-drop-output.svg)

:::warning

`DELETE_OUTPUT_TABLE` drops an entire table. Use it only when grouping by `tbname` with a one-to-one mapping between source and result subtables.

- Without grouping, dropping one source subtable can remove the entire regular output table. In the current version, dropping another source subtable can also cause the service to exit unexpectedly.
- When groups share an output subtable, dropping one source can remove other groups' history. A composite key distinguishes rows but cannot isolate table drops.
- With tag-only grouping, multiple devices may share a group. Do not rely on this option to clean up device by device. `ROLLUP BY` is incompatible with this option.

:::

Check the mapping with [result names and tags](../04-results/03-output-tables.md). For example, if `d1` writes to `report_d1` and `d2` to `report_d2`, the latter remains available when `d1` is dropped.

[Full CREATE STREAM syntax](../07-reference/01-create-stream.md)

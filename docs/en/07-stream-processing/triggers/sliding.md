---
title: "Sliding Trigger (SLIDING)"
sidebar_position: 3
toc_max_heading_level: 4
---

## Syntax and behavior

```sql
SLIDING(sliding_val[, offset_time][, col1[, ...]])
```

Standalone `SLIDING` follows sample timestamps in each group. For example, update the day's production total whenever event time crosses another hour. If a machine stops sending readings, the server clock alone cannot advance the trigger. Use a [scheduled trigger (PERIOD)](period.md) to run on the hour regardless of incoming data.

- `sliding_val` is the positive step between trigger points. It accepts fixed durations as well as months, quarters, and years (`n`, `q`, `y`).
- `offset_time` is optional. With no offset the points fall at seconds 0, 5, and 10 for a five-second step. `SLIDING(5s, 2s)` shifts them to seconds 2, 7, and 12. The offset must be nonnegative and shorter than the step. `AUTO` is invalid. Validation uses 28 days per month when comparing units. Calendar boundaries use the time zone and first day of the week saved with the stream.
- `col1[, ...]` is optional. In `SLIDING(5m, current)` the table behind `current` advances the trigger. With an offset, use `SLIDING(5m, 10s, current)`. See [Select trigger sources by column](../sources/trigger-source.md#source-columns) for requirements and an example.

Specify a trigger table. A supertable can use one group, or group by subtable, tags, or hierarchy. During live processing, only readings that pass `PRE_FILTER` advance the trigger. During backfill, the [last source timestamp](../processing/history.md#history-boundary) in each group determines which trigger points the stream reaches.

Use `_tprev_ts` and `_tcurrent_ts` for successive standalone trigger points. With `INTERVAL`, `SLIDING` sets the distance between window starts. Use `_twstart` and `_twend` for the window boundaries.

## Which readings belong to a step?

Create the stream before writing the readings in sample-time order. Each five-second calculation excludes the preceding trigger point and includes the current one.

```sql
CREATE STREAM meter_step_readings SLIDING(5s)
  FROM meters PARTITION BY tbname INTO meter_step_report
  AS SELECT _tcurrent_ts AS ts, COUNT(*) AS samples, AVG(current) AS avg_current
     FROM %%tbname
     WHERE ts > _tprev_ts AND ts <= _tcurrent_ts;
```

Starting on a minute boundary, one meter reports 2, 4, 6, 20, 100 and 200 A at seconds 1, 5, 7, 10, 15 and 16. After event time reaches second 16, the first three ticks give the following results.

| `_tprev_ts` | `_tcurrent_ts` | Readings | `avg_current` |
| --- | --- | --- | --- |
| Second 0 | Second 5 | 2, 4 A | 3 A |
| Second 5 | Second 10 | 6, 20 A | 13 A |
| Second 10 | Second 15 | 100 A | 100 A |

The reading at second 5 belongs to the tick at second 5. For a ten-second average at five-second intervals, use [`INTERVAL(10s) SLIDING(5s)`](interval.md). A time window includes its start and excludes its end, which changes how it treats readings on a boundary.

## Read by timestamp or by trigger input? {#sliding-trigger}

The example queries the source by timestamp. To read only the rows collected for this trigger, replace the calculation query’s `FROM` and `WHERE` clauses with `FROM %%trows`. The inputs can differ if data already existed at creation or changed before calculation.

When event time crosses a five-minute step, calculate the mean current after the preceding tick through the current tick. The calculation explicitly bounds the meter and time range.

```sql
CREATE STREAM meter_current_step SLIDING(5m)
  FROM meters PARTITION BY tbname INTO meter_current_steps
  AS SELECT _tcurrent_ts AS ts, AVG(current) AS avg_current
     FROM %%tbname WHERE ts > _tprev_ts AND ts <= _tcurrent_ts;
```

See [time window examples](interval.md) for fixed-width windows and intermediate results, and [grouping](../sources/grouping.md) for rollups.

[Full CREATE STREAM syntax](../reference/create-stream.md)

---
title: "Session Window (SESSION)"
sidebar_position: 5
toc_max_heading_level: 4
---

## Syntax and behavior

```sql
SESSION(ts_col, session_val)
```

Use `SESSION` when a machine reports continuously during a production batch and pauses between batches. The batches can vary in length. TDengine compares the timestamps of consecutive qualifying readings in the same group.

- `ts_col` is the primary timestamp column.
- `session_val` is the maximum gap within one session. An exact match keeps the readings together. A larger gap ends the previous session at the previous reading and starts another at the current reading.

Specify a trigger table. A supertable can use a single group or group by subtable, tags, or hierarchy. With `PRE_FILTER`, gaps are measured between consecutive readings that pass the filter. Calculation defaults to session close. You can also select the [opening event](../processing/trigger-events.md).

## Example: separate sessions by the sampling gap

```sql
CREATE STREAM meter_sessions SESSION(ts, 2s)
  FROM meters PARTITION BY tbname INTO meter_session_bounds
  AS SELECT _twstart AS ts, _twend AS end_time;
```

One meter reports at seconds 0, 2 and 5. The first gap is exactly 2 seconds, so both samples belong to one session. The third sample arrives after a 3-second gap and closes the first session, whose boundaries are seconds 0 and 2.

Suppose the reading at second 2 was a self-test. If `PRE_FILTER` removes it, the first two qualifying readings occur at seconds 0 and 5. Only the reading at second 0 belongs to the first session.

## How long can a session with a two-second gap last?

Now suppose the same meter reports at seconds 0, 2, 4 and 7. Only the gap between consecutive timestamps matters. The first two gaps are both two seconds, so the first three samples belong to a single session spanning four seconds.

![Readings at seconds 0, 2 and 4 form one session. A three-second gap before the reading at second 7 closes that session and starts another.](../../assets/stream-session-gap.svg)

The reading at second 7 causes one result with `ts` at second 0 and `end_time` at second 4. The new reading belongs to the next session. If the meter stops reporting at second 4, two seconds passing on the server clock alone will not close the session. Use [idle detection](../processing/trigger-events.md#idle-timeout) to detect a silent meter.

[Full CREATE STREAM syntax](../reference/create-stream.md)

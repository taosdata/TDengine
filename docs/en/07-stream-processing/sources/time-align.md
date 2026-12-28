---
title: "Virtual Tables and Time Alignment"
sidebar_position: 3
toc_max_heading_level: 4
---

A voltage sensor reports 220 V at second 0 and a current sensor reports 2 A at second 1. If voltage stays constant between readings, `TIME_ALIGN` can pair the last voltage with the new current to give 440 W. Set a maximum age if an old voltage would make that result unreliable.

A stream can align readings from a local virtual table, virtual subtable, or virtual supertable.

```sql
FROM TABLE(TIME_ALIGN(TABLE [db_name.]virtual_table [, output_raw] [, 'column_list']))
```

In `'voltage:PREV(2s):_p;current_a:PREV:_p'`, each rule lists a column, a fill method, and an output suffix. Separate rules with a semicolon.

| Setting | Effect |
| --- | --- |
| `voltage:PREV(2s):_p` | Creates `voltage_p` from the most recent non-`NULL` voltage. A reading exactly two seconds old qualifies. An older one yields `NULL`. |
| `current_a:PREV:_p` | Creates `current_a_p` from the most recent non-`NULL` current, with no age limit. |
| `output_raw` | By default (`FALSE`), the columns selected for alignment determine the timestamps. With `TRUE`, all raw columns contribute timestamps and remain available. Use `current_a IS NOT NULL` to identify a new current reading. |

For each virtual subtable, the stream merges timestamps and fills values before applying `PRE_FILTER` and evaluating the window. A voltage-only row can provide a value for the next current reading even when the filter excludes the row.

**Specify alignment separately in the calculation query.** When you group by `tbname`, `%%tbname` refers to the underlying table for the group. Repeat `TIME_ALIGN` and the relevant `WHERE` conditions in `AS SELECT` if the report needs the same alignment and filtering.

- Both the trigger and the calculation query in a stream support only `PREV` and `PREV(duration)`. [Ordinary TIME_ALIGN queries](../../05-tdengine-sql/04-data-query/03-function.md#time_align) also support `NEXT`, `LINEAR` and `LINEAR(duration)`.
- An aligned trigger rejects `%%trows` and the combination of `PERIOD` with `PRE_FILTER`. With `PERIOD` alone, the selected sources determine whether input arrived.
- Columns that supply values, timestamps, grouping keys, or filters must resolve to local sources. You can recreate the stream if the source table or database of an unused column has been dropped.

## Average power from asynchronous readings

Use a database with millisecond precision and a running stream node. The Unix timestamps below start at 2026-01-01 00:00:00 UTC. Set retention to cover the example data.

```sql
CREATE DATABASE manual_align_power PRECISION 'ms' KEEP 3650;
USE manual_align_power;
CREATE TABLE volts (ts TIMESTAMP, value DOUBLE);
CREATE TABLE amps (ts TIMESTAMP, value DOUBLE);
CREATE VTABLE meter (ts TIMESTAMP, voltage DOUBLE FROM volts.value,
                     current_a DOUBLE FROM amps.value);

CREATE STREAM power_10s INTERVAL(10s)
FROM TABLE(TIME_ALIGN(TABLE meter, TRUE, 'voltage:PREV:_p;current_a:PREV:_p'))
PARTITION BY tbname INTO power_10s_out AS
SELECT _twstart AS ws, COUNT(voltage_p * current_a_p) AS samples,
       AVG(voltage_p * current_a_p) AS power_avg
FROM TABLE(TIME_ALIGN(TABLE %%tbname, TRUE, 'voltage:PREV:_p;current_a:PREV:_p'))
WHERE ts >= _twstart AND ts < _twend;

SELECT status FROM information_schema.ins_stream_tasks
WHERE stream_name = 'power_10s' AND type = 'Trigger';
```

When the trigger reports `Running`, write the readings and query the first window after it closes.

```sql
INSERT INTO volts VALUES (1767225600000, 220);
INSERT INTO amps VALUES (1767225601000, 2) (1767225602000, 3);
INSERT INTO amps VALUES (1767225611000, 4);
SELECT CAST(ws AS BIGINT) AS start_ms, samples, power_avg
FROM power_10s_out WHERE ws = 1767225600000;
```

The reading at 11 seconds closes the first ten-second window. The voltage at second zero has no matching current yet. The two later currents yield 220 × 2 and 220 × 3, giving `1767225600000 | 2 | 550` for the first window.

### Limit the age of a voltage reading

Continue in the same database. Count only new current readings with an aligned voltage of 220 V. `PRE_FILTER` controls which rows advance the window. Repeat `voltage_p = 220 AND current_a IS NOT NULL` in the query to keep readings at other voltages and voltage-only updates out of the average.

```sql
DROP STREAM power_10s;
CREATE STREAM bounded_power INTERVAL(10s)
FROM TABLE(TIME_ALIGN(TABLE meter, TRUE, 'voltage:PREV(2s):_p;current_a:PREV:_p'))
PARTITION BY tbname
STREAM_OPTIONS(PRE_FILTER(voltage_p = 220 AND current_a IS NOT NULL))
INTO bounded_power_out AS
SELECT _twstart AS ws, COUNT(voltage_p * current_a_p) AS samples,
       AVG(voltage_p * current_a_p) AS power_avg
FROM TABLE(TIME_ALIGN(TABLE %%tbname, TRUE, 'voltage:PREV(2s):_p;current_a:PREV:_p'))
WHERE ts >= _twstart AND ts < _twend
  AND voltage_p = 220 AND current_a IS NOT NULL;
SELECT status FROM information_schema.ins_stream_tasks
WHERE stream_name = 'bounded_power' AND type = 'Trigger';
```

Once the trigger reports `Running`, write one current reading exactly two seconds after the voltage and another one millisecond later.

```sql
INSERT INTO volts VALUES (1767225660000, 220);
INSERT INTO amps VALUES (1767225662000, 2) (1767225662001, 3);
INSERT INTO volts VALUES (1767225671000, 220);
INSERT INTO amps VALUES (1767225672000, 4);
SELECT CAST(ws AS BIGINT) AS start_ms, samples, power_avg
FROM bounded_power_out WHERE ws = 1767225660000;
```

The voltage-only row seeds the next current reading even though the trigger filter excludes it. At exactly two seconds the voltage still applies. At 2.001 seconds it has expired. The query returns `1767225660000 | 1 | 440`.

![The 220 V reading at second 0 pairs with 2 A at second 2 for 440 W. At 2.001 seconds the previous voltage has expired, so 3 A has no match.](../../assets/stream-align-expiry.svg)

Here `PREV(2s)` sets how long the voltage remains usable. `INTERVAL(10s)` sets the reporting period. The two current samples are only one millisecond apart in the same window, yet only the first has a matching voltage.

### Switch the voltage source

The replacement table already contains a 100-volt reading. The following stream selects current readings whose aligned voltage is 100.

```sql
DROP STREAM bounded_power;
CREATE TABLE replacement (ts TIMESTAMP, value DOUBLE);
INSERT INTO replacement VALUES (1767225700000, 100);
CREATE STREAM rebound_power INTERVAL(10s)
FROM TABLE(TIME_ALIGN(TABLE meter, TRUE, 'voltage:PREV:_p;current_a:PREV:_p'))
PARTITION BY tbname
STREAM_OPTIONS(PRE_FILTER(voltage_p = 100 AND current_a IS NOT NULL))
INTO rebound_power_out AS
SELECT _twstart AS ws, COUNT(voltage_p * current_a_p) AS samples,
       AVG(voltage_p * current_a_p) AS power_avg
FROM TABLE(TIME_ALIGN(TABLE %%tbname, TRUE, 'voltage:PREV:_p;current_a:PREV:_p'))
WHERE ts >= _twstart AND ts < _twend AND voltage_p = 100 AND current_a IS NOT NULL;
SELECT status FROM information_schema.ins_stream_tasks
WHERE stream_name = 'rebound_power' AND type = 'Trigger';
```

Once the trigger reports `Running`, write to the original source, switch the voltage reference and send two more current readings.

```sql
INSERT INTO volts VALUES (1767225701000, 220);
INSERT INTO amps VALUES (1767225702000, 2);
ALTER VTABLE meter ALTER COLUMN voltage SET replacement.value;
INSERT INTO amps VALUES (1767225721000, 3);
INSERT INTO replacement VALUES (1767225722000, 100);
INSERT INTO amps VALUES (1767225731000, 4);
SELECT CAST(ws AS BIGINT) AS start_ms, samples, power_avg
FROM rebound_power_out WHERE ws = 1767225720000;
```

The current at 121 seconds uses the replacement voltage. The calculation excludes the voltage-only update at 122 seconds. The current at 131 seconds closes the window. The query returns `1767225720000 | 1 | 300`.

## Initialization and recalculation for TIME_ALIGN

Even without `FILL_HISTORY`, the first trigger row can use an earlier non-NULL value. The lookup itself emits no window. With history enabled, the start time selects the first eligible trigger row. An earlier reading can still supply its predecessor. The stream looks up the last eligible value before the scan starts, then updates it as it reads rows across windows. Both reads follow the same visibility rules as other streams. The calculation query takes its own snapshot.

`DELETE_RECALC`, `IGNORE_DISORDER`, `EXPIRED_TIME` and the window type determine which changes qualify for automatic recalculation. When deletion recalculation is off, an ordinary deletion leaves counts already consumed by an open window in place. When a change qualifies, one source reading can affect several later heartbeats and windows. Recalculation can overwrite a row with the same output key. A previously written row can remain if its old window produces no replacement.

A new historical scan or recalculation reads the available source history. If a source sample has been overwritten, deleted, or expired, a new scan can produce a different predecessor. `DELETE_RECALC` controls whether a deletion triggers recalculation.

If an accepted correction still needs later input to close a nested window, the stream saves the recalculation progress for that group. After a restart, new input can finish the correction. A correction that had already expired before the restart stays ignored.

When a late write overlaps input that a still-open nested window has already consumed, a checkpoint can preserve the window’s start, row count, and parent. With the same source binding, the window can then continue after a restart even if the source now contains a replacement value. Checkpoints written by older versions can recover only the window information they saved.

On rebinding, the next calculation uses the new reference. A calculation already in progress keeps its snapshot. On recovery, the stream rebuilds its predecessors from the history currently visible to it. Edits and retention can therefore change the first value after recovery. Budget for predecessor lookups when source data is sparse and for one candidate per required source column per active virtual child. Use participating nodes that support aligned stream triggers.

### Checks before rebinding or a rolling upgrade

Every source column visible to the trigger must still reference local data after a virtual table changes. This includes columns omitted from the trigger expression. During a rolling upgrade, each participating Reader must support metadata validation for aligned `PERIOD` triggers and the new physical width when a binding widens.

Before creating an aligned stream, upgrade every management node that can become leader. Upgrade every participating Reader and every node that can host the Trigger, including a dedicated Trigger node. For non-`PERIOD` aligned streams, also upgrade every node eligible to run the top-level Runner after deployment, migration or failover. Non-`PERIOD` bindings require Readers that can preserve physical WAL timestamps when source and virtual table precisions differ. Older nodes reject these aligned tasks during deployment.

For non-`PERIOD` aligned streams, upgrade every replica that can become leader of a result vgroup before the first result write. Include vgroups in a separate result database. An older result leader rejects the conditional submit at write time, even if deployment succeeded. An upgraded result leader checks the result with the Trigger before queuing the write.

[Full CREATE STREAM syntax](../reference/create-stream.md)

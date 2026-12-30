---
title: "Schema Changes and Compatibility"
sidebar_position: 5
toc_max_heading_level: 4
---

## Database and Table Operations

Before a change, use `SHOW CREATE STREAM` to check the trigger table, the tables read by the calculation, and the destination. They can be in different databases. A successful schema change does not guarantee that the stream can still read and write its data.

| Operation | Effect and checks |
| --- | --- |
| Add a subtable to the trigger supertable and write data | The subtable joins an existing group or creates a group. For a virtual supertable, write to the source referenced by the new virtual subtable and check the corresponding group in the output |
| Drop a trigger subtable | Results are retained by default. See [DELETE_RECALC and DELETE_OUTPUT_TABLE](../processing/updates-deletes.md#delete-recalc) to recalculate affected windows or drop a dedicated output subtable. Avoid `DELETE_OUTPUT_TABLE` for ungrouped streams or shared outputs. `ROLLUP BY` keeps existing output subtables |
| Drop the local table directly bound to a stream | The running stream enters `Failed` when it confirms that the original table was dropped. Dropping a child table of a trigger supertable does not fail streams bound to that supertable. Streams bound directly to the dropped child table fail. See [Dropped Trigger Table](../04-observability.md#dropped-trigger-table) |
| Change a subtable tag | Tags used as trigger grouping keys cannot be changed. Changing another tag does not itself trigger a calculation. See [updating a threshold](#update-threshold) |
| Drop the trigger or calculation source table, or add, remove or change columns | The query is not rewritten. Reads can fail if required columns are missing or incompatible. Check the columns and tags in use and verify [task status](metrics.md) after the change |
| Change or drop the result table | Incompatible schemas cause write errors. A missing table can be recreated on a later write. This does not restore deleted rows |
| Split a vgroup | Restrictions apply to trigger and calculation source databases and when streams use virtual tables for triggers or calculations |
| Drop a database | A stream in another database that depends on a trigger or calculation table in the target database blocks the operation. Virtual-table streams in other databases can also restrict it |

`SPLIT VGROUP N FORCE` and `DROP DATABASE name FORCE` can force these operations. Check dependencies, including the underlying tables of virtual sources, to avoid disconnecting streams from their inputs.

### Update a Calculation Threshold at Runtime {#update-threshold}

Store the alarm limit in the `hi` tag and compare `vol > hi` in the query to change the limit while the stream runs.

- `hi` cannot be a `PARTITION BY` or `ROLLUP BY` grouping key. Otherwise `ALTER TABLE ... SET TAG` fails with `Col/Tag referenced by stream`.
- Changing a tag does not trigger a calculation. Later calculations read the new value. Existing results are unchanged. To apply the new limit to past results on supported streams, use [manual recalculation](manual-recalculation.md).
- To separate the two batches unambiguously, wait for the first calculation to finish before changing the tag. Previously written readings still awaiting calculation can use the new value.

The threshold can be stored in either of two ways:

- **The threshold is a tag of the trigger child table.** Change that child table's tag directly, for example `ALTER TABLE d1 SET TAG hi = 100.0`.
- **Thresholds are kept together in a configuration table.** The virtual table uses a [tag reference](../../05-tdengine-sql/02-ddl/04-virtualtable.md#virtual-table-reference-capabilities) (tag-ref) to a tag on the configuration table, and the stream uses the virtual supertable as the trigger table. After the configuration-table tag changes, the next calculation reads the new value. The threshold value is stored in the configuration table, so the statement does not modify a grouping column of the stream.

For an example, see [Use a Tag as a Runtime-Modifiable Threshold](#dynamic-threshold).

## Use a Tag as a Runtime-Modifiable Threshold {#dynamic-threshold}

A device reports 90 twice. With a limit of 80, the first reading should raise an alarm. With a new limit of 100 the second should be normal. This example stores readings in `src` and a separately managed limit in the `hi` tag of `cfg_d1`. Virtual subtable `v1` brings the reading and tag together.

With an snode available, create the tables and stream. `COUNT_WINDOW(1)` triggers once per reading. `WHERE ts = _twend` selects the reading that fired this trigger. When 90 and 70 arrive together, an unbounded `LAST(vol)` can return 70 twice and miss the first alarm.

```sql
CREATE DATABASE thresh_demo
  VGROUPS 1
  PRECISION 'ms';

USE thresh_demo;

CREATE STABLE src (
  ts  TIMESTAMP,
  vol DOUBLE
) TAGS (
  device VARCHAR(32)
);

CREATE TABLE d1
  USING src
  TAGS ('d1');

CREATE STABLE cfg (
  ts    TIMESTAMP,
  dummy INT
) TAGS (
  hi DOUBLE
);

CREATE TABLE cfg_d1
  USING cfg
  TAGS (80.0);

INSERT INTO cfg_d1
VALUES (NOW, 0);

CREATE STABLE vst (
  ts  TIMESTAMP,
  vol DOUBLE
) TAGS (
  device VARCHAR(32),
  hi     DOUBLE
)
  VIRTUAL 1;

CREATE VTABLE v1 (
  vol FROM d1.vol
)
  USING vst
  TAGS ('d1', cfg_d1.hi);

CREATE STREAM s_hi
  COUNT_WINDOW(1)
  FROM vst
  PARTITION BY tbname
  INTO thresh_alarm
AS SELECT ts, vol, hi, CASE WHEN vol > hi THEN 1 ELSE 0 END AS over_limit
     FROM %%tbname
     WHERE ts = _twend;
```

Wait for `s_hi` to be `Running` before writing the first batch. The stream groups by virtual subtable, using `hi` only in the calculation.

```sql
SELECT stream_name, status FROM information_schema.ins_streams
WHERE db_name = 'thresh_demo' AND stream_name = 's_hi';
```

```sql
INSERT INTO d1 VALUES ('2026-01-01 00:00:00', 90) ('2026-01-01 00:00:01', 70);

SELECT ts, vol, hi, over_limit FROM thresh_alarm ORDER BY ts;
```

Wait for two rows with `over_limit` equal to 1 and 0 in that order. Then raise the limit to 100 and insert a third reading.

```sql
ALTER TABLE cfg_d1 SET TAG hi = 100.0;
INSERT INTO d1 VALUES ('2026-01-01 00:00:02', 90);
```

Query `thresh_alarm` again after the calculation. The first two rows retain the earlier limit.

| `ts` | `vol` | `hi` | `over_limit` |
| --- | --- | --- | --- |
| 2026-01-01 00:00:00.000 | 90 | 80 | 1 |
| 2026-01-01 00:00:01.000 | 70 | 80 | 0 |
| 2026-01-01 00:00:02.000 | 90 | 100 | 0 |

If the threshold is a tag of the trigger child table itself, for example a `hi` tag defined on `src`, and the stream is grouped by `tbname` with `src` as the trigger table, change it with `ALTER TABLE d1 SET TAG hi = 100.0`. The same rules apply. If the stream is written as `PARTITION BY hi`, that change is rejected.

## Compatibility Notes

**These cleanup steps apply only when migrating from the old stream framework.** TDengine introduced the current framework in `v3.3.7.0`. When upgrading from `v3.3.6` or earlier, existing streams cannot be reused directly. Save the stream and TSMA definitions, back up data to retain, and check the target version's upgrade notes.

1. Drop the old streams. `DROP STREAM` retains their existing result data.
2. Drop the old TSMAs. Dropping a TSMA also removes its result supertable.
3. Drop old snodes while each snode and its replica are online.
4. Check the old configuration and remove the snode directories. These include the snode directory under `dataDir` (default `/var/lib/taos/snode`) and the directory specified by `checkpointBackupDir` (default `/var/lib/taos/backup/checkpoint/`).

Leaving old objects and directories in place can prevent `taosd` from starting. **Stream result tables can be retained.** After upgrading, deploy new snodes and recreate the streams with the new syntax. Check the schema and keys before reusing a result table to avoid overwriting historical results.

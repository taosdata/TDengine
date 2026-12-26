---
sidebar_label: Read Cache
title: Read Cache
description: Persist the latest subtable data in a per-vnode last.db to accelerate LAST / LAST_ROW queries
toc_max_heading_level: 4
---

Read cache persists the most recent data of each subtable in a per-vnode `last.db` file, so `LAST` / `LAST_ROW` queries can read recent values directly without scanning historical data on disk.

Typical use cases include dashboards that show the latest device readings and per-table latest status. For write cache, metadata cache, or WAL-related caching, see [Data Caching](../../15-internals/07-cache.md).

## LAST and LAST_ROW

Read cache is mainly used with the following two aggregate functions. Their semantics differ:

| Function | Semantics (summary) | Full reference |
| --- | --- | --- |
| `LAST` | The last non-NULL value written for a column (can be taken per column) | [LAST](./03-function.md#last) |
| `LAST_ROW` | The last row of a table / supertable (column values on that row may be NULL) | [LAST_ROW](./03-function.md#last_row) |

The difference is in NULL handling:

```sql
-- Suppose d001's last two rows are:
--   ts=10:00  current=1.5  phase=NULL
--   ts=10:05  current=NULL phase=0.3

-- LAST takes the latest non-NULL value per column:
-- current comes from 1.5 at ts=10:00, phase from 0.3 at ts=10:05
SELECT LAST(current), LAST(phase) FROM power.d001;

-- LAST_ROW takes the whole row with the largest timestamp:
-- current=NULL, phase=0.3 (from the row at ts=10:05)
SELECT LAST_ROW(current), LAST_ROW(phase) FROM power.d001;
```

## How Read Cache Works

- Each vnode maintains an append-only file at `<vnode>/tsdb/last/last.db` that stores the latest row of each subtable and the latest non-NULL value of each column.
- Regardless of `CACHEMODEL`, every commit updates this file, and no cache option or import step is required.
- `LAST` / `LAST_ROW` queries merge memtable and `last.db` results, and unflushed in-memory data takes precedence; the read path is independent of `CACHEMODEL`.
- When `last.db` is complete, keys that are still missing return an empty result and do not fall back to raw data.
- When `last.db` is missing or incomplete (for example after an upgrade or before a rebuild finishes), missing keys are computed from raw data and returned without being written back to `last.db`.

### CACHEMODEL and CACHESIZE

`CACHEMODEL`, `CACHESIZE`, and `CACHESHARDBITS` are still accepted in `CREATE DATABASE` / `ALTER DATABASE` for compatibility with existing scripts and configurations, but they no longer control an in-memory LRU, RocksDB engine, or `last.db` read/write behavior. The `sLastCache*` dnode parameters are deprecated and have no effect.

`SHOW CREATE DATABASE` still displays the original values of these parameters, and `cacheload` in `SHOW VGROUPS` no longer represents in-memory cache usage. The [`INS_LAST_CACHE_STATS`](../09-system-info/01-meta.md#ins_last_cache_stats) system table is retained, but its legacy RocksDB statistics fields are fixed at zero.

### Generating last.db After an Upgrade

Data written by older versions has no corresponding `last.db`. After an upgrade, the first query returns correct results through the raw-data fallback, but with higher latency than a complete cache. Run a database-level rebuild to generate a complete file for all vnodes:

```sql
-- Migrate the legacy RocksDB cache if present and fill gaps from raw data; otherwise build from raw data
REBUILD DATABASE power LAST CACHE;
```

Rebuild jobs run asynchronously and support progress monitoring and cancellation:

```sql
SHOW REBUILDS;
SHOW REBUILD 1;
KILL REBUILD 1;
```

New writes continue to append to the original `last.db` during a rebuild, and the delta is merged into the new file before it replaces the old one. Cancellation or failure deletes the temporary file and keeps the original `last.db`; a cancelled rebuild does not resume, and a new run starts from the beginning. The legacy `cache.rdb` directory is opened read-only for migration and is never modified or deleted.

For field details, see [SHOW REBUILDS](../09-system-info/03-show.md#show-rebuilds) and the [`INS_LAST_CACHE_BUILDS`](../09-system-info/01-meta.md#ins_last_cache_builds) and [`INS_LAST_CACHE_BUILD_DETAILS`](../09-system-info/01-meta.md#ins_last_cache_build_details) system tables.

## Practice Example

The following example uses smart-meter data to show how to generate `last.db` after an upgrade and verify query results.

### Prepare Test Data

Generate about 100 million rows with `taosBenchmark`: 10,000 subtables, 10,000 rows each, starting at `2020-09-13T20:26:40+08:00` with a 10-second interval.

```shell
taosBenchmark -d power -Q \
  --start-timestamp=1600000000000 \
  --tables=10000 \
  --records=10000 \
  --time-step=10000 \
  -y
```

### Generate last.db

```sql
taos> REBUILD DATABASE power LAST CACHE;
Query OK, 0 row(s) affected

taos> SHOW REBUILDS;
     job_id      |  db_name  |  source  |  status   | progress | ...
==========================================================================
           1     | power     | auto     | running   |       35 | ...
```

When the job finishes, its record is removed automatically; `SHOW REBUILDS` and `SHOW REBUILD 1` no longer return it. Check the complete flag of each vnode's `last.db` or run `last()` / `last_row()` queries to verify the result.

### Query Recent Values

```sql
taos> SELECT LAST(ts, current) FROM power.meters;
        last(ts)         |    last(current)     |
=================================================
 2020-09-15 00:13:10.000 |            1.1294620 |
Query OK, 1 row(s) in set

taos> SELECT LAST_ROW(ts, current) FROM power.meters;
      last_row(ts)       |  last_row(current)   |
=================================================
 2020-09-15 00:13:10.000 |            1.1294620 |
Query OK, 1 row(s) in set
```

### Real-Time Device Status Queries

The most typical use case is a monitoring dashboard that reads the latest value of every device:

```sql
-- Latest complete row of every subtable in the supertable
SELECT tbname, LAST_ROW(ts) AS last_ts,
       LAST_ROW(current)   AS current_a,
       LAST_ROW(voltage)   AS voltage_v,
       LAST_ROW(phase)     AS phase
FROM power.meters
PARTITION BY tbname;

-- Latest non-NULL value of each column per device (even if the last row has NULLs)
SELECT tbname,
       LAST(ts)      AS last_ts,
       LAST(current) AS current_a,
       LAST(voltage) AS voltage_v,
       LAST(phase)   AS phase
FROM power.meters
PARTITION BY tbname;
```

## Related Documents

- [LAST](./03-function.md#last) / [LAST_ROW](./03-function.md#last_row): function semantics
- [REBUILD DATABASE](../02-ddl/01-database.md#rebuild-last-cache): rebuild commands and parameters
- [SHOW REBUILDS](../09-system-info/03-show.md#show-rebuilds): rebuild job progress
- [Data Caching](../../15-internals/07-cache.md): write cache, last.db, WAL, and other cache types
- [Ingesting Data Efficiently](../../10-developer-guide/05-high-throughput.md): write path and performance tuning

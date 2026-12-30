---
sidebar_label: Read Cache
title: Read Cache
description: Persist recent subtable data in the read cache to accelerate LAST / LAST_ROW queries
toc_max_heading_level: 4
---

Read cache stores the most recent data of each subtable, so `LAST` / `LAST_ROW` queries can read recent values directly without scanning historical data on disk. Starting with `v3.4.5`, the read cache is persisted and does not need to be warmed up after a restart.

Typical use cases include dashboards that show the latest device readings and per-table latest status. For write cache, metadata cache, or WAL-related caching, see [Data Caching](../../15-internals/07-cache.md).

## LAST and LAST_ROW

Read cache is mainly used with the following two aggregate functions. Their semantics differ, so choose the cache model that matches the query:

| Function | Semantics (summary) | Full reference |
| --- | --- | --- |
| `LAST` | The last non-NULL value written for a column (can be taken per column) | [LAST](./03-function/08-selection.md#last) |
| `LAST_ROW` | The last row of a table / supertable (column values on that row may be NULL) | [LAST_ROW](./03-function/08-selection.md#last_row) |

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

- Each `vnode` persists the latest row of each subtable and the latest non-`NULL` value of each column.
- Regardless of the `CACHEMODEL` setting, every commit updates the read cache. No extra import step is required.
- When `CACHEMODEL` is `last_row`, `last_value`, or `both`, eligible `LAST` / `LAST_ROW` queries merge memtable data with the read cache, and unflushed in-memory data takes precedence. With the default `none`, queries scan raw data.
- When the read cache is complete, a missing key returns an empty result and does not fall back to raw data.
- When the read cache is missing or incomplete (after an upgrade from an older version, or while a rebuild is unfinished), a missing key is computed from raw data and the result is not written back to the read cache.

## Configure Read Cache

Read cache is controlled by the database parameter `CACHEMODEL`. You can set it in `CREATE DATABASE` or change it with `ALTER DATABASE`. The default is `none`, in which case `LAST` / `LAST_ROW` scan raw data.

### CACHEMODEL

| Value | Meaning | Main acceleration |
| --- | --- | --- |
| `none` | Do not use the read cache (default) | — |
| `last_row` | Cache the latest row of each subtable | `LAST_ROW` |
| `last_value` | Cache the latest non-NULL value of each column | `LAST` without `WHERE`, `ORDER BY`, `GROUP BY`, `INTERVAL`, or similar modifiers |
| `both` | Cache both the latest row and the latest non-NULL value of each column | `LAST_ROW` and `LAST` under the conditions above |

:::note

- `LAST` with filters, sorting, grouping, or windows often cannot fully use the `last_value` cache.
- The read cache is maintained on the write path. `CACHEMODEL` controls whether queries use the cache. In high-throughput scenarios, choose `last_row` or `last_value` according to the queries you need. See [Ingesting Data Efficiently](../../10-developer-guide/05-high-throughput.md).

:::

### CACHESIZE and CACHESHARDBITS

`CACHEMODEL` controls whether queries use the read cache. The default is `none`. `CACHESIZE` and `CACHESHARDBITS` are still accepted in `CREATE DATABASE` / `ALTER DATABASE` for compatibility with existing scripts and configurations, but they no longer control the in-memory LRU, the RocksDB engine, or read-cache maintenance. The `sLastCache*` dnode parameters are deprecated and have no effect.

`SHOW CREATE DATABASE` still displays the original values of these parameters. `cacheload` in `SHOW VGROUPS` is a compatibility field and is fixed at 0 in the current version. The [`INS_LAST_CACHE_STATS`](../09-system-info/01-meta.md#ins_last_cache_stats) system table is retained, but its legacy statistics fields are fixed at zero.

For parameter values and other database options, see [CACHEMODEL](../02-ddl/01-database.md#cachemodel) and [CACHESIZE](../02-ddl/01-database.md#cachesize).

### Create and Modify Examples

```sql
-- Enable at creation: cache both the latest row and the latest non-NULL value of each column
CREATE DATABASE power
  CACHEMODEL 'both';

-- Enable on an existing database
ALTER DATABASE power CACHEMODEL 'both';
```

Confirm that the parameter has taken effect:

```sql
taos> SHOW CREATE DATABASE power \G;
*************************** 1.row ***************************
       Database: power
Create Database: CREATE DATABASE `power` BUFFER 256 CACHEMODEL 'both' ...
Query OK, 1 row(s) in set
```

### Rebuild the Read Cache After an Upgrade

Historical data written by older versions is not loaded into the current read cache automatically. An old-format `last.db` is discarded and rewritten as an empty file when the server starts after an upgrade; queries then return correct results through the raw-data fallback, but with higher latency than a complete cache. Run a database-level rebuild:

```sql
REBUILD DATABASE power LAST CACHE;
```

Rebuild jobs run asynchronously and support progress monitoring and cancellation:

```sql
SHOW REBUILDS;
SHOW REBUILD 1;
KILL REBUILD 1;
```

New writes continue to update the read cache during a rebuild. Cancellation or failure does not destroy the existing cache; a cancelled rebuild does not resume, and a new run starts from the beginning. For field details, see [SHOW REBUILDS](../09-system-info/03-show.md#show-rebuilds) and the [`INS_LAST_CACHE_BUILDS`](../09-system-info/01-meta.md#ins_last_cache_builds) and [`INS_LAST_CACHE_BUILD_DETAILS`](../09-system-info/01-meta.md#ins_last_cache_build_details) system tables.

## Practice Example

The following example uses smart-meter data to compare `LAST` / `LAST_ROW` latency before and after enabling the read cache.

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

The default `CACHEMODEL` is `none`.

### Query Without Read Cache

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

### Enable Read Cache

```sql
taos> ALTER DATABASE power CACHEMODEL 'both';
Query OK, 0 row(s) affected
```

If the data comes from an upgrade, run `REBUILD DATABASE power LAST CACHE` first and wait for the rebuild to finish before comparing latency.

### Query After Enabling Read Cache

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

Actual results depend on data volume, hardware, and concurrent load.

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

- [LAST](./03-function/08-selection.md#last) / [LAST_ROW](./03-function/08-selection.md#last_row): function semantics
- [CACHEMODEL](../02-ddl/01-database.md#cachemodel): parameter details
- [REBUILD DATABASE](../02-ddl/01-database.md#rebuild-last-cache): rebuild commands and parameters
- [SHOW REBUILDS](../09-system-info/03-show.md#show-rebuilds): rebuild job progress
- [Data Caching](../../15-internals/07-cache.md): write cache, metadata cache, WAL, and other cache types
- [Ingesting Data Efficiently](../../10-developer-guide/05-high-throughput.md): write-path impact and tuning

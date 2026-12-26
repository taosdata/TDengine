---
description: TDengine write-cache, read-cache, metadata-cache, and file-system-cache mechanisms
sidebar_label: Data Caching
title: Data Caching
toc_max_heading_level: 4
---

In modern Internet of Things (IoT) and Industrial Internet of Things (IIoT) applications, efficient data management is crucial for system performance and user experience. To address the real-time read and write demands in high concurrency environments, TDengine has designed a complete caching mechanism, including write cache, read cache, metadata cache, and file system cache. These caching mechanisms are closely integrated to optimize data query response speed and improve data writing efficiency, while ensuring data reliability and high system availability. By flexibly configuring cache parameters, TDengine offers users the best balance between performance and cost.

For read-cache configuration steps and verification examples, see [Read Cache](../05-tdengine-sql/04-data-query/09-cache-query.md). For parameter details, see [Databases](../05-tdengine-sql/02-ddl/01-database.md). For flush behavior and last-cache loading at the implementation level, see [Architecture: Cache and Persistence](./01-arch.md#cache-and-persistence).

## Cache Types Overview

| Type | Role | Key parameters | Typical scenarios | See also |
| --- | --- | --- | --- | --- |
| Write cache | Prioritize newly written data in cache; batch-flush earliest data when the threshold is reached | `BUFFER`, `VGROUPS` | Recent read/write, write throughput | Below, [BUFFER](../05-tdengine-sql/02-ddl/01-database.md#buffer) |
| Read cache | Persist the most recent subtable data to accelerate current-value queries | `last.db` (maintained automatically) | `LAST`, `LAST_ROW` | [Read Cache](../05-tdengine-sql/04-data-query/09-cache-query.md), below |
| Metadata cache | Cache metadata previously accessed by the vnode | `PAGES`, `PAGESIZE` | Metadata access | Below, [PAGES](../05-tdengine-sql/02-ddl/01-database.md#pages) |
| File system cache | WAL sequential appends rely on the file system cache; `fsync` controls when data is forced to disk | `WAL_LEVEL`, `WAL_FSYNC_PERIOD` | Write performance vs. durability | Below, [WAL_LEVEL](../05-tdengine-sql/02-ddl/01-database.md#wal_level) |

## Write Cache

TDengine employs an innovative time-driven cache management strategy, also known as write-driven cache management mechanism. This strategy differs from the traditional read-driven cache model, with the core idea being to prioritize the storage of newly written data in the cache. When the cache capacity reaches a preset threshold, the system will batch write the earliest stored data to the disk, thus achieving a dynamic balance between the cache and the disk.

In IoT data applications, users often focus most on the most recently generated data, i.e., the current status of the devices. TDengine takes full advantage of this business characteristic by prioritizing the storage of the most recently arrived current status data in the cache, allowing users to quickly access the information they need.

To achieve distributed storage and high availability of data, TDengine introduces the concept of virtual nodes (vnode). Each vnode can have up to 3 replicas, which together form a vnode group, abbreviated as vgroup. When creating a database, users need to determine the write cache size for each vnode to ensure reasonable data distribution and efficient storage.

The two key parameters `vgroups` and `buffer` during database creation determine how many vgroups handle the data in the database and how much write cache is allocated to each vnode. By properly configuring these two parameters, users can adjust the database's performance and storage capacity according to actual needs, thereby achieving optimal performance and cost benefits.

For example, the following SQL creates a database containing 10 vgroups, each vnode using 256MB of memory.

```sql
CREATE DATABASE POWER
  VGROUPS 10
  BUFFER 256
  CACHEMODEL 'NONE'
  PAGES 128
  PAGESIZE 16;
```

The larger the cache, the better, but increasing the cache beyond a certain threshold no longer helps improve writing performance. For parameter meanings, see [VGROUPS](../05-tdengine-sql/02-ddl/01-database.md#vgroups) and [BUFFER](../05-tdengine-sql/02-ddl/01-database.md#buffer).

## Read Cache

TDengine's read cache accelerates `LAST` and `LAST_ROW` queries. The current version no longer uses an in-memory LRU or RocksDB; instead, each vnode persists the data in a per-vnode `last.db` file:

- Regardless of `CACHEMODEL`, every commit appends the latest row and the latest non-NULL value of each column of each subtable to `<vnode>/tsdb/last/last.db`.
- Queries merge memtable and `last.db` results, and the data is available immediately after a restart without warming up memory.
- When `last.db` is complete, keys that are still missing do not fall back to raw data.
- When `last.db` is missing or incomplete (for example after an upgrade or before a rebuild finishes), missing keys are computed from raw data and returned without being written back to `last.db`.

`CACHEMODEL`, `CACHESIZE`, and `CACHESHARDBITS` are still accepted for compatibility, but they no longer control an in-memory cache, the query read path, or persistence behavior. The `sLastCache*` parameters are deprecated and have no effect. The [`INS_LAST_CACHE_STATS`](../05-tdengine-sql/09-system-info/01-meta.md#ins_last_cache_stats) system table is retained, but its legacy RocksDB statistics fields are fixed at zero.

For configuration steps and verification examples, see [Read Cache](../05-tdengine-sql/04-data-query/09-cache-query.md). For `LAST` / `LAST_ROW` semantics, see [LAST](../05-tdengine-sql/04-data-query/03-function.md#last) and [LAST_ROW](../05-tdengine-sql/04-data-query/03-function.md#last_row). For file format and implementation details, see [Architecture: last/last_row Cache](./01-arch.md#lastlast_row-cache).

### Generating last.db After an Upgrade

Historical data written by older versions has no `last.db`. Queries still return correct results through the raw-data fallback, but with higher latency. To generate a complete file, run a database-level rebuild:

```sql
REBUILD DATABASE power LAST CACHE; -- migrate legacy RocksDB if present, otherwise build from raw data
```

Rebuild jobs support progress monitoring and cancellation:

```sql
SHOW REBUILDS;
SHOW REBUILD 1;
KILL REBUILD 1;
```

A rebuild writes to a temporary file on each vnode and does not replace the active `last.db` until it completes; cancellation or failure removes the temporary file and keeps the original. Progress is available through `SHOW REBUILD` or the [`INS_LAST_CACHE_BUILDS`](../05-tdengine-sql/09-system-info/01-meta.md#ins_last_cache_builds) and [`INS_LAST_CACHE_BUILD_DETAILS`](../05-tdengine-sql/09-system-info/01-meta.md#ins_last_cache_build_details) system tables. A legacy `cache.rdb` directory is opened read-only for migration and is never modified or deleted.

## Metadata Cache

To enhance the efficiency of query and write operations, each vnode is equipped with a caching mechanism for storing metadata it has previously accessed. The size of this metadata cache is determined by two parameters set during database creation: pages and pagesize. The pagesize parameter is in KB and specifies the size of each cache page. The following SQL creates a metadata cache for each vnode in the database power with 128 pages, each page being 16KB

```sql
CREATE DATABASE POWER
  PAGES 128
  PAGESIZE 16;
```

For defaults and value ranges, see [PAGES](../05-tdengine-sql/02-ddl/01-database.md#pages) and [PAGESIZE](../05-tdengine-sql/02-ddl/01-database.md#pagesize).

## File System Cache

TDengine uses WAL technology as a basic data reliability guarantee. WAL is an advanced data protection mechanism designed to ensure rapid data recovery in the event of a failure. Its core principle is that before data is actually written to the data storage layer, it is first recorded in a log file. Thus, even if the cluster encounters a crash or other failure, data safety can still be ensured.

TDengine uses these log files to recover the state before the failure. During the writing process to WAL, data is written to disk files in a sequential append mode. Therefore, the file system cache plays a crucial role in this process, significantly impacting writing performance. To ensure data is truly written to disk, the system calls the fsync function, which is responsible for forcibly writing data from the file system cache to the disk.

Database parameters wal_level and wal_fsync_period together determine the behavior of WAL saving.

- wal_level: This parameter controls the level of WAL saving. Level 1 means data is only written to the WAL, but the fsync function is not immediately executed; level 2 means that the fsync function is executed simultaneously with the WAL write. By default, wal_level is set to 1. Although executing the fsync function can enhance data durability, it can also reduce write performance.
- wal_fsync_period: When wal_level is set to 2, this parameter controls the frequency of executing fsync. Setting it to 0 means fsync is executed immediately after each write, which can ensure data safety but may sacrifice some performance. When set to a value greater than 0, it represents the fsync period, with a default of 3000, ranging from [1, 180000], in milliseconds.

```sql
CREATE DATABASE POWER
  WAL_LEVEL 2
  WAL_FSYNC_PERIOD 3000;
```

When creating a database, users can choose different parameter settings according to their needs to find the best balance between performance and reliability:

- Performance priority: Write data to the WAL, but do not immediately execute the fsync operation; the newly written data is only saved in the file system cache and has not yet been synchronized to the disk. This configuration can significantly improve write performance.
- Reliability priority: Write data to the WAL and execute the fsync operation simultaneously, immediately synchronizing the data to the disk, ensuring data persistence and higher reliability.

For full details, see [WAL_LEVEL](../05-tdengine-sql/02-ddl/01-database.md#wal_level) and [WAL_FSYNC_PERIOD](../05-tdengine-sql/02-ddl/01-database.md#wal_fsync_period).

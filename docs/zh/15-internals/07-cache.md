---
description: TDengine 写缓存、读缓存与元数据缓存机制
sidebar_label: 数据缓存
title: 数据缓存
toc_max_heading_level: 4
---

在现代物联网（IoT）和工业互联网（IIoT）应用中，数据的高效管理对系统性能和用户体验至关重要。为了应对高并发环境下的实时读写需求，TDengine 设计了一套完整的缓存机制，包括写缓存、读缓存、元数据缓存和文件系统缓存。这些缓存机制紧密结合，既能优化数据查询的响应速度，又能提高数据写入的效率，同时保障数据的可靠性和系统的高可用性。通过灵活配置缓存参数，TDengine 为用户提供了性能与成本之间的最佳平衡。

读缓存的配置步骤与效果验证见 [读缓存](../05-tdengine-sql/04-data-query/09-cache-query.md)；参数细则见 [数据库](../05-tdengine-sql/02-ddl/01-database.md)。实现层面的落盘与 last 缓存加载策略，另见 [整体架构：缓存与持久化](./01-arch.md#缓存与持久化)。

## 缓存类型一览

| 类型 | 作用 | 关键参数 | 适用场景 | 详见 |
| --- | --- | --- | --- | --- |
| 写缓存 | 最新写入优先保存在缓存中，达到临界值后最早数据批量落盘 | `BUFFER`、`VGROUPS` | 近期数据读写、写入吞吐 | 下文、[BUFFER](../05-tdengine-sql/02-ddl/01-database.md#buffer) |
| 读缓存 | 持久化子表最近数据，加速当前值查询 | `last.db`（自动维护） | `LAST`、`LAST_ROW` | [读缓存](../05-tdengine-sql/04-data-query/09-cache-query.md)、下文 |
| 元数据缓存 | 缓存 vnode 曾经获取过的元数据 | `PAGES`、`PAGESIZE` | 元数据相关访问 | 下文、[PAGES](../05-tdengine-sql/02-ddl/01-database.md#pages) |
| 文件系统缓存 | WAL 顺序追加写入时依赖文件系统缓存；`fsync` 控制何时强制落盘 | `WAL_LEVEL`、`WAL_FSYNC_PERIOD` | 写入性能与可靠性权衡 | 下文、[WAL_LEVEL](../05-tdengine-sql/02-ddl/01-database.md#wal_level) |

## 写缓存

TDengine 采用了一种创新的时间驱动缓存管理策略，亦称为写驱动的缓存管理机制。这一策略与传统的读驱动的缓存模式有所不同，其核心思想是将最新写入的数据优先保存在缓存中。当缓存容量达到预设的临界值时，系统会将最早存储的数据批量写入硬盘，从而实现缓存与硬盘之间的动态平衡。

在物联网数据应用中，用户往往最关注最近产生的数据，即设备的当前状态。TDengine 充分利用了这一业务特性，将最近到达的当前状态数据优先存储在缓存中，以便用户能够快速获取所需信息。

为了实现数据的分布式存储和高可用性，TDengine 引入了虚拟节点（vnode）的概念。每个 vnode 可以拥有多达 3 个副本，这些副本共同组成一个 vnode group，简称 vgroup。在创建数据库时，用户需要确定每个 vnode 的写入缓存大小，以确保数据的合理分配和高效存储。

创建数据库时的两个关键参数 `vgroups` 和 `buffer` 分别决定了数据库中的数据由多少个 vgroup 进行处理，以及为每个 vnode 分配多少写入缓存。通过合理配置这两个参数，用户可以根据实际需求调整数据库的性能和存储容量，从而实现最佳的性能和成本效益。

例如，下面的 SQL 创建了包含 10 个 vgroup、每个 vnode 占用 256MB 内存的数据库。

```sql
CREATE DATABASE POWER
  VGROUPS 10
  BUFFER 256
  CACHEMODEL 'NONE'
  PAGES 128
  PAGESIZE 16;
```

缓存越大越好，但超过一定阈值后再增加缓存对写入性能提升并无帮助。参数含义见 [VGROUPS](../05-tdengine-sql/02-ddl/01-database.md#vgroups)、[BUFFER](../05-tdengine-sql/02-ddl/01-database.md#buffer)。

## 读缓存

TDengine 的读缓存用于加速 `LAST` 与 `LAST_ROW` 查询。当前版本不再使用内存 LRU 和 RocksDB，而是由每个 vnode 的持久化文件 `last.db` 承担：

- 无论 `CACHEMODEL` 如何设置，commit 时都会把子表最近一行和每列最近的非 NULL 值追加到 `<vnode>/tsdb/last/last.db`；
- 查询时合并 memtable 与 `last.db` 的结果，重启后无需预热即可直接使用；
- `last.db` 完整时，未命中的 key 不会回退到原始数据；
- `last.db` 缺失或不完整时（旧版本升级、重建未完成），未命中的 key 从原始数据计算并返回，结果不写入 `last.db`。

`CACHEMODEL`、`CACHESIZE`、`CACHESHARDBITS` 仍可解析以保持兼容，但不再控制内存缓存、查询读路径或持久化行为；`sLastCache*` 系列参数已废弃，不再生效。系统表 [`INS_LAST_CACHE_STATS`](../05-tdengine-sql/09-system-info/01-meta.md#ins_last_cache_stats) 仍保留，但其中的旧 RocksDB 统计字段固定为 0。

关于读缓存的配置步骤与效果验证，请看 [读缓存](../05-tdengine-sql/04-data-query/09-cache-query.md)；`LAST` / `LAST_ROW` 函数语义见 [LAST](../05-tdengine-sql/04-data-query/03-function.md#last)、[LAST_ROW](../05-tdengine-sql/04-data-query/03-function.md#last_row)；文件格式与实现见 [整体架构：last/last_row 缓存](./01-arch.md#lastlast_row-缓存)。

### 升级后生成 last.db

旧版本升级后，历史数据没有对应的 `last.db`，查询会通过原始数据回退得到正确结果，但延迟高于完整缓存。可以在数据库级执行重建生成完整文件：

```sql
REBUILD DATABASE power LAST CACHE; -- 有旧 RocksDB 则优先迁移，否则从原始数据生成
```

重建任务支持进度查询与取消：

```sql
SHOW REBUILDS;
SHOW REBUILD 1;
KILL REBUILD 1;
```

重建在 vnode 侧写入临时文件，完成前不替换正式 `last.db`，取消或失败会删除临时文件并保留原文件。任务进度可通过 `SHOW REBUILD` 或系统表 [`INS_LAST_CACHE_BUILDS`](../05-tdengine-sql/09-system-info/01-meta.md#ins_last_cache_builds)、[`INS_LAST_CACHE_BUILD_DETAILS`](../05-tdengine-sql/09-system-info/01-meta.md#ins_last_cache_build_details) 查看。旧版本目录中的 `cache.rdb` 只会被只读迁移，不会修改或删除。

## 元数据缓存

为了提升查询和写入操作的效率，每个 vnode 都配备了缓存机制，用于存储其曾经获取过的元数据。这一元数据缓存的大小由创建数据库时的两个参数 pages 和 pagesize 共同决定。其中，pagesize 参数的单位是 KB，用于指定每个缓存页的大小。如下 SQL 会为数据库 power 的每个 vnode 创建 128 个 page、每个 page 16KB 的元数据缓存

```sql
CREATE DATABASE POWER
  PAGES 128
  PAGESIZE 16;
```

默认与取值范围见 [PAGES](../05-tdengine-sql/02-ddl/01-database.md#pages)、[PAGESIZE](../05-tdengine-sql/02-ddl/01-database.md#pagesize)。

## 文件系统缓存

TDengine 采用 WAL 技术作为基本的数据可靠性保障手段。WAL 是一种先进的数据保护机制，旨在确保在发生故障时能够迅速恢复数据。其核心原理在于，在数据实际写入数据存储层之前，先将其变更记录到一个日志文件中。这样一来，即便集群遭遇崩溃或其他故障，也能确保数据安全无损。

TDengine 利用这些日志文件实现故障前的状态恢复。在写入 WAL 的过程中，数据是以顺序追加的方式写入硬盘文件的。因此，文件系统缓存在此过程中发挥着关键作用，对写入性能产生显著影响。为了确保数据真正落盘，系统会调用 fsync 函数，该函数负责将文件系统缓存中的数据强制写入硬盘。

数据库参数 wal_level 和 wal_fsync_period 共同决定了 WAL 的保存行为。

- wal_level：此参数控制 WAL 的保存级别。级别 1 表示仅将数据写入 WAL，但不立即执行 fsync 函数；级别 2 则表示在写入 WAL 的同时执行 fsync 函数。默认情况下，wal_level 设为 1。虽然执行 fsync 函数可以提高数据的持久性，但相应地也会降低写入性能。
- wal_fsync_period：当 wal_level 设置为 2 时，这个参数控制执行 fsync 的频率。设置为 0 则表示每次写入后立即执行 fsync，这可以确保数据的安全性，但可能会牺牲一些性能。当设置为大于 0 的数值时，则表示 fsync 周期，默认为 3000，范围是[1， 180000]，单位毫秒。

```sql
CREATE DATABASE POWER
  WAL_LEVEL 2
  WAL_FSYNC_PERIOD 3000;
```

在创建数据库时，用户可以根据需求选择不同的参数设置，以在性能和可靠性之间找到最佳平衡：

- 性能优先：将数据写入 WAL，但不立即执行 fsync 操作，此时新写入的数据仅保存在文件系统缓存中，尚未同步到磁盘。这种配置能够显著提高写入性能。
- 可靠性优先：将数据写入 WAL 的同时执行 fsync 操作，将数据立即同步到磁盘，确保数据持久化，可靠性更高。

完整说明见 [WAL_LEVEL](../05-tdengine-sql/02-ddl/01-database.md#wal_level)、[WAL_FSYNC_PERIOD](../05-tdengine-sql/02-ddl/01-database.md#wal_fsync_period)。

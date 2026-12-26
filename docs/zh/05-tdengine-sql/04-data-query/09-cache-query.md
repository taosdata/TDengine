---
sidebar_label: 读缓存
title: 读缓存
description: 通过每个 vnode 的 last.db 持久化子表最近数据，加速 LAST / LAST_ROW 查询
toc_max_heading_level: 4
---

读缓存把每个子表的最近数据持久化到 vnode 本地的 `last.db` 文件，让 `LAST` / `LAST_ROW` 查询直接读取最近值，无需扫描磁盘上的历史数据。

适用场景包括：监控看板取设备最新读数、按表取最新状态等。若还需了解写缓存、元数据缓存或 WAL 相关缓存，参见 [数据缓存](../../15-internals/07-cache.md)。

## LAST 与 LAST_ROW

读缓存主要配合以下两个函数使用，二者语义不同：

| 函数 | 语义 | 完整说明 |
| --- | --- | --- |
| `LAST` | 指定列最后写入的**非 NULL** 值（可按列分别取） | [LAST](./03-function.md#last) |
| `LAST_ROW` | 表 / 超级表的最后一条记录（该行上的列值可为 NULL） | [LAST_ROW](./03-function.md#last_row) |

两者的区别体现在 NULL 处理上：

```sql
-- 假设 d001 最后写入的两行为：
--   ts=10:00  current=1.5  phase=NULL
--   ts=10:05  current=NULL phase=0.3

-- LAST 对每列独立取最近非 NULL 值
-- current 取 ts=10:00 那行的 1.5，phase 取 ts=10:05 那行的 0.3
SELECT LAST(current), LAST(phase) FROM power.d001;

-- LAST_ROW 取时间戳最大的整行
-- current=NULL，phase=0.3（来自 ts=10:05 那行）
SELECT LAST_ROW(current), LAST_ROW(phase) FROM power.d001;
```

## 读缓存如何工作

- 每个 vnode 在 `<vnode>/tsdb/last/last.db` 维护一份追加式文件，保存每张子表的最近一行和每列最近的非 NULL 值。
- 无论 `CACHEMODEL` 如何设置，每次 commit 都会更新该文件，也不需要额外的导入过程。
- 查询 `LAST` / `LAST_ROW` 时，vnode 合并 memtable 与 `last.db` 的结果，内存中尚未落盘的数据优先；读路径不受 `CACHEMODEL` 影响。
- `last.db` 完整时，未命中的 key 直接返回空结果，不再回退到原始数据。
- `last.db` 缺失或不完整时（旧版本升级、重建未完成），未命中的 key 从原始数据计算后返回，结果不会写回 `last.db`。

### CACHEMODEL 与 CACHESIZE

`CACHEMODEL`、`CACHESIZE`、`CACHESHARDBITS` 仍可在 `CREATE DATABASE` / `ALTER DATABASE` 中指定，以兼容已有脚本和配置，但不再控制内存 LRU、RocksDB 引擎或 `last.db` 的读写行为。`sLastCache*` 系列 dnode 参数已废弃，配置后不会生效。

`SHOW CREATE DATABASE` 仍会显示这些参数的原值；`SHOW VGROUPS` 中的 `cacheload` 不再代表内存缓存占用。系统表 [`INS_LAST_CACHE_STATS`](../09-system-info/01-meta.md#ins_last_cache_stats) 保留，但旧 RocksDB 统计字段固定为 0。

### 升级后生成 last.db

旧版本写入的数据没有对应的 `last.db`。升级后第一次查询会通过原始数据回退得到正确结果，但延迟高于完整缓存。可以在数据库级执行重建，为全部 vnode 生成完整文件：

```sql
-- 有旧 RocksDB 缓存则优先迁移，缺失部分回退原始数据；否则直接从原始数据生成
REBUILD DATABASE power LAST CACHE;
```

重建任务异步执行，可以查看进度或取消：

```sql
SHOW REBUILDS;
SHOW REBUILD 1;
KILL REBUILD 1;
```

重建期间新的写入仍会追加到原 `last.db`，完成后会把增量合并进新文件。取消或失败会删除临时文件，原 `last.db` 保持不变；取消不支持断点续传，重新执行会从头开始。旧版本目录中的 `cache.rdb` 只会被只读迁移，不会被修改或删除。

更多字段说明见 [SHOW REBUILDS](../09-system-info/03-show.md#show-rebuilds) 与系统表 [`INS_LAST_CACHE_BUILDS`](../09-system-info/01-meta.md#ins_last_cache_builds)、[`INS_LAST_CACHE_BUILD_DETAILS`](../09-system-info/01-meta.md#ins_last_cache_build_details)。

## 实践示例

以下用智能电表数据演示升级后生成 `last.db` 并验证查询结果。

### 准备测试数据

用 `taosBenchmark` 生成约 1 亿条记录：10000 个子表，每表 10000 条，起始时间戳 `2020-09-13T20:26:40+08:00`，采集间隔 10 秒。

```shell
taosBenchmark -d power -Q \
  --start-timestamp=1600000000000 \
  --tables=10000 \
  --records=10000 \
  --time-step=10000 \
  -y
```

### 生成 last.db

```sql
taos> REBUILD DATABASE power LAST CACHE;
Query OK, 0 row(s) affected

taos> SHOW REBUILDS;
     job_id      |  db_name  |  source  |  status   | progress | ...
==========================================================================
           1     | power     | auto     | running   |       35 | ...
```

任务完成后记录自动从内存中删除，`SHOW REBUILDS` 与 `SHOW REBUILD 1` 不再返回该任务；可检查各 vnode `last.db` 的 complete 标记或直接执行 `last()` / `last_row()` 查询确认结果。

### 查询最近值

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

### 实时设备状态查询

读缓存最典型的应用场景是监控看板，对每个设备取当前最新读数：

```sql
-- 取超级表所有子表的最新一条完整记录
SELECT tbname, LAST_ROW(ts) AS last_ts,
       LAST_ROW(current)   AS current_a,
       LAST_ROW(voltage)   AS voltage_v,
       LAST_ROW(phase)     AS phase
FROM power.meters
PARTITION BY tbname;

-- 取各设备每列最近的非 NULL 值（即使最后一行某列为 NULL）
SELECT tbname,
       LAST(ts)      AS last_ts,
       LAST(current) AS current_a,
       LAST(voltage) AS voltage_v,
       LAST(phase)   AS phase
FROM power.meters
PARTITION BY tbname;
```

## 相关文档

- [LAST](./03-function.md#last) / [LAST_ROW](./03-function.md#last_row)：函数语义
- [REBUILD DATABASE](../02-ddl/01-database.md#重建-last-缓存)：重建命令与参数
- [SHOW REBUILDS](../09-system-info/03-show.md#show-rebuilds)：重建任务进度
- [数据缓存](../../15-internals/07-cache.md)：写缓存、last.db 与 WAL 等其他缓存类型
- [高吞吐写入](../../10-developer-guide/05-high-throughput.md)：写入路径与性能调优

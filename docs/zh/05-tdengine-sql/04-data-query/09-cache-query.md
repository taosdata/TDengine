---
sidebar_label: 读缓存
title: 读缓存
description: 通过读缓存持久化子表最近数据，加速 LAST / LAST_ROW 查询
toc_max_heading_level: 4
---

读缓存保存每个子表的最近数据，让 `LAST` / `LAST_ROW` 查询直接读取最近值，无需扫描磁盘上的历史数据。自 `v3.4.5` 起，读缓存会持久化保存，重启后无需重新预热。

适用场景包括：监控看板取设备最新读数、按表取最新状态等。若还需了解写缓存、元数据缓存或 WAL 相关缓存，参见 [数据缓存](../../15-internals/07-cache.md)。

## LAST 与 LAST_ROW

读缓存主要配合以下两个函数使用，二者语义不同，配置时需对应选择：

| 函数 | 语义 | 完整说明 |
| --- | --- | --- |
| `LAST` | 指定列最后写入的**非 NULL** 值（可按列分别取） | [LAST](./03-function/08-selection.md#last) |
| `LAST_ROW` | 表 / 超级表的最后一条记录（该行上的列值可为 NULL） | [LAST_ROW](./03-function/08-selection.md#last_row) |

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

- 每个 `vnode` 持久化保存每张子表的最近一行和每列最近的非 `NULL` 值。
- 无论 `CACHEMODEL` 如何设置，每次 commit 都会更新读缓存，也不需要额外的导入过程。
- 当 `CACHEMODEL` 为 `last_row`、`last_value` 或 `both` 时，符合条件的 `LAST` / `LAST_ROW` 查询会合并 memtable 与读缓存的结果，内存中尚未落盘的数据优先。默认值 `none` 下，查询扫描原始数据。
- 读缓存完整时，未命中的 key 直接返回空结果，不再回退到原始数据。
- 读缓存缺失或不完整时（旧版本升级、重建未完成），未命中的 key 从原始数据计算后返回，结果不会写回读缓存。

## 配置读缓存

读缓存由数据库参数 `CACHEMODEL` 控制，可在 `CREATE DATABASE` 时指定，也可用 `ALTER DATABASE` 修改。默认值为 `none`，此时 `LAST` / `LAST_ROW` 扫描原始数据。

### CACHEMODEL

| 取值 | 含义 | 主要加速 |
| --- | --- | --- |
| `none` | 不使用读缓存（默认） | — |
| `last_row` | 缓存每个子表的最近一行 | `LAST_ROW` |
| `last_value` | 缓存每个子表每列的最近非 NULL 值 | 无 `WHERE`、`ORDER BY`、`GROUP BY`、`INTERVAL` 等修饰时的 `LAST` |
| `both` | 同时缓存最近行与每列最近非 NULL 值 | `LAST_ROW` 与上述条件下的 `LAST` |

:::note

- 带过滤、排序、分组或窗口的 `LAST` 往往无法充分利用 `last_value` 缓存。
- 读缓存会在写入路径维护。`CACHEMODEL` 控制查询是否走缓存；高吞吐场景可按查询需要选择 `last_row` 或 `last_value`，参见 [高吞吐写入](../../10-developer-guide/05-high-throughput.md)。

:::

### CACHESIZE 与 CACHESHARDBITS

`CACHEMODEL` 控制查询是否使用读缓存，默认 `none`。`CACHESIZE`、`CACHESHARDBITS` 仍可在 `CREATE DATABASE` / `ALTER DATABASE` 中指定，以兼容已有脚本和配置，但不再控制内存 LRU、RocksDB 引擎或读缓存的维护行为。`sLastCache*` 系列 dnode 参数已废弃，配置后不会生效。

`SHOW CREATE DATABASE` 仍会显示这些参数的原值。`SHOW VGROUPS` 中的 `cacheload` 为兼容保留字段，当前版本固定为 0。系统表 [`INS_LAST_CACHE_STATS`](../09-system-info/01-meta.md#ins_last_cache_stats) 保留，但旧统计字段固定为 0。

参数取值与其他数据库选项的完整说明见 [CACHEMODEL](../02-ddl/01-database.md#cachemodel)、[CACHESIZE](../02-ddl/01-database.md#cachesize)。

### 创建与修改示例

```sql
-- 创建时启用：同时缓存最近行与每列最近非 NULL 值
CREATE DATABASE power
  CACHEMODEL 'both';

-- 已有数据库上启用
ALTER DATABASE power CACHEMODEL 'both';
```

启用后确认参数已生效：

```sql
taos> SHOW CREATE DATABASE power \G;
*************************** 1.row ***************************
       Database: power
Create Database: CREATE DATABASE `power` BUFFER 256 CACHEMODEL 'both' ...
Query OK, 1 row(s) in set
```

### 升级后重建读缓存

旧版本写入的历史数据不会自动进入当前版本的读缓存。旧格式的 `last.db` 在升级启动时会直接丢弃并重建为空文件，之后查询回退到原始数据并返回正确结果，但延迟高于完整缓存。可以在数据库级执行重建：

```sql
REBUILD DATABASE power LAST CACHE;
```

重建任务异步执行，可以查看进度或取消：

```sql
SHOW REBUILDS;
SHOW REBUILD 1;
KILL REBUILD 1;
```

重建期间新的写入仍会更新读缓存。取消或失败不会破坏已有缓存；取消后重新执行会从头开始。更多字段说明见 [SHOW REBUILDS](../09-system-info/03-show.md#show-rebuilds) 与系统表 [`INS_LAST_CACHE_BUILDS`](../09-system-info/01-meta.md#ins_last_cache_builds)、[`INS_LAST_CACHE_BUILD_DETAILS`](../09-system-info/01-meta.md#ins_last_cache_build_details)。

## 实践示例

以下用智能电表数据对比开启读缓存前后的 `LAST` / `LAST_ROW` 时延。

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

默认 `CACHEMODEL` 为 `none`。

### 未启用读缓存时查询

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

### 启用读缓存

```sql
taos> ALTER DATABASE power CACHEMODEL 'both';
Query OK, 0 row(s) affected
```

若数据来自旧版本升级，可先执行 `REBUILD DATABASE power LAST CACHE`，待重建完成后再比较时延。

### 启用后再次查询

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

实际效果与数据规模、硬件配置和并发负载有关。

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

- [LAST](./03-function/08-selection.md#last) / [LAST_ROW](./03-function/08-selection.md#last_row)：函数语义
- [CACHEMODEL](../02-ddl/01-database.md#cachemodel)：参数说明
- [REBUILD DATABASE](../02-ddl/01-database.md#重建-last-缓存)：重建命令与参数
- [SHOW REBUILDS](../09-system-info/03-show.md#show-rebuilds)：重建任务进度
- [数据缓存](../../15-internals/07-cache.md)：写缓存、元数据缓存与 WAL 等其他缓存类型
- [高吞吐写入](../../10-developer-guide/05-high-throughput.md)：读缓存对写入的影响与调优

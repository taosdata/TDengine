---
sidebar_label: 读缓存
title: 读缓存
description: 通过 CACHEMODEL 缓存子表最近数据，加速 LAST / LAST_ROW 查询
toc_max_heading_level: 4
---

读缓存把每个子表的最近数据缓存在内存中，让 `LAST` / `LAST_ROW` 查询直接命中内存，无需扫描磁盘上的历史数据。

适用场景包括：监控看板取设备最新读数、按表取最新状态等。若还需了解写缓存、元数据缓存或 WAL 相关缓存，参见 [数据缓存](../../15-internals/07-cache.md)。

## LAST 与 LAST_ROW

读缓存主要配合以下两个函数使用，二者语义不同，配置时需对应选择：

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

## 配置读缓存

读缓存由数据库参数 `CACHEMODEL` 与 `CACHESIZE` 控制，可在 `CREATE DATABASE` 时指定，也可用 `ALTER DATABASE` 修改。

### CACHEMODEL

| 取值 | 含义 | 主要加速 |
| --- | --- | --- |
| `none` | 不缓存（默认） | — |
| `last_row` | 缓存每个子表的最近一行 | `LAST_ROW` |
| `last_value` | 缓存每个子表每列的最近非 NULL 值 | 无 `WHERE`、`ORDER BY`、`GROUP BY`、`INTERVAL` 等修饰时的 `LAST` |
| `both` | 同时缓存最近行与每列最近非 NULL 值 | `LAST_ROW` 与上述条件下的 `LAST` |

:::note

- 频繁切换 `CACHEMODEL` 可能导致短期内 `LAST` / `LAST_ROW` 结果不准确，请谨慎操作。
- 带过滤、排序、分组或窗口的 `LAST` 往往无法充分利用 `last_value` 缓存。
- 开启读缓存会在写入路径维护缓存，对写入性能有一定影响。高吞吐场景可将 `both` 调整为 `last_row` 或 `last_value`，参见 [高吞吐写入](../../10-developer-guide/05-high-throughput.md)。

:::

### CACHESIZE

`CACHESIZE` 指定每个 vnode 用于缓存子表最近数据的内存大小，默认 `1`，范围 `[1, 65536]`，单位 MB。按机器内存与子表规模合理设置；评估方法与容量判断步骤见 [修改 CACHESIZE](../02-ddl/01-database.md#修改-cachesize)。

参数取值与其他数据库选项的完整说明见 [CACHEMODEL](../02-ddl/01-database.md#cachemodel)、[CACHESIZE](../02-ddl/01-database.md#cachesize)。

### 创建与修改示例

```sql
-- 创建时启用：同时缓存最近行与每列最近非 NULL 值
CREATE DATABASE power
  CACHEMODEL 'both'
  CACHESIZE 16;

-- 已有数据库上启用
ALTER DATABASE power CACHEMODEL 'both';

-- 调整缓存容量
ALTER DATABASE power CACHESIZE 32;
```

启用后确认参数已生效：

```sql
taos> SHOW CREATE DATABASE power \G;
*************************** 1.row ***************************
       Database: power
Create Database: CREATE DATABASE `power` BUFFER 256 CACHESIZE 16 CACHEMODEL 'both' ...
Query OK, 1 row(s) in set
```

查看各 vgroup 的当前缓存占用（`cacheload` 单位为字节）：

```sql
taos> SHOW power.VGROUPS;
  vgroup_id  | ...  | cacheload  | ...
===========================================
           2 | ...  |    8388608 | ...
           3 | ...  |    8192000 | ...
Query OK, 2 row(s) in set
```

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
Query OK, 1 row(s) in set (0.353207s)

taos> SELECT LAST_ROW(ts, current) FROM power.meters;
      last_row(ts)       |  last_row(current)   |
=================================================
 2020-09-15 00:13:10.000 |            1.1294620 |
Query OK, 1 row(s) in set (0.344090s)
```

### 启用读缓存

```sql
taos> ALTER DATABASE power CACHEMODEL 'both';
Query OK, 0 row(s) affected
```

### 启用后再次查询

首次查询会填充缓存，后续查询直接命中内存：

```sql
taos> SELECT LAST(ts, current) FROM power.meters;
        last(ts)         |    last(current)     |
=================================================
 2020-09-15 00:13:10.000 |            1.1294620 |
Query OK, 1 row(s) in set (0.044131s)

taos> SELECT LAST_ROW(ts, current) FROM power.meters;
      last_row(ts)       |  last_row(current)   |
=================================================
 2020-09-15 00:13:10.000 |            1.1294620 |
Query OK, 1 row(s) in set (0.043867s)
```

本例中时延从约 353 ms / 344 ms 降至约 44 ms（约 8 倍提升）。实际效果与数据规模、硬件配置和并发负载有关。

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
- [CACHEMODEL](../02-ddl/01-database.md#cachemodel) / [CACHESIZE](../02-ddl/01-database.md#cachesize)：参数说明
- [数据缓存](../../15-internals/07-cache.md)：写缓存、元数据缓存与 WAL 等其他缓存类型
- [高吞吐写入](../../10-developer-guide/05-high-throughput.md)：读缓存对写入的影响与调优

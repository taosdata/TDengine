---
title: "流的生命周期"
sidebar_position: 2
toc_max_heading_level: 4
---

建流成功后，系统自动启动流。`CREATE STREAM` 返回成功时，任务可能还在启动。以[电机电流报表](../index.md)为例，在流所在库执行以下查询，等状态变为 `Running` 再写入要实时处理的读数。

```sql
SELECT stream_name, status, message FROM information_schema.ins_streams
WHERE db_name = DATABASE() AND stream_name = 'motor_current_1m';
```

| 需要做什么 | 操作 | 如何核对 |
| --- | --- | --- |
| 暂停生成报表，保留流定义和结果 | `STOP STREAM` | 等状态变为 `Stopped` |
| 从已保存进度继续处理 | `START STREAM` | 等状态变为 `Running`，再核对停流期间的结果 |
| 不再运行这条流 | [DROP STREAM](../reference/management-commands.md#删除流式计算) | 流定义消失，已经写出的结果仍在 |
| 只修复已出报表的一个时段 | [RECALCULATE STREAM](manual-recalculation.md) | 跟踪重算请求并核对该时段的结果 |
| 升级后用当前优化器重新编译原 SQL | [RELOAD STREAM](reload.md) | 核对单流返回值或整库批次日志，再核对下一次输出 |

`DATABASE()` 返回当前连接选中的库名。流在另一个库时，改用实际库名，并在管理命令中写出 `库名.流名`。

## 操作流式计算

### 启动操作

```sql
START STREAM [IF EXISTS] [IGNORE UNTREATED] [db_name.]stream_name;
```

启动已停止的流时，系统从已保存的进度继续处理。当前版本接受 `IGNORE UNTREATED` 语法，但不会据此跳过停流期间的写入。

### 停止操作

```sql
STOP STREAM [IF EXISTS] [db_name.]stream_name;
```

停止状态会保留，直到显式执行 `START STREAM`。停止和启动命令都可加 `IF EXISTS`，此时流不存在也会返回成功。省略它时，流不存在会报错。

`STOP STREAM` 返回成功后，系统异步停止各节点上的任务。即使 `ins_streams` 已显示 `Stopped`，且 `ins_stream_tasks` 已查不到该流的任务，已分发的计算仍可能写入结果表。此时立即执行 `DELETE`，刚删除的行可能再次出现。

## 停流期间写入的读数会怎样？

假设 [电机电流报表](../index.md) 已经处理到 2026 年 1 月 1 日 10:01:00。执行下面的命令暂停报表。设备仍可写入源表。

```sql
STOP STREAM motor_current_1m;
```

确认流为 `Stopped` 后，电表 `d1` 在 10:02:10 和 10:02:40 上报 8 A 和 12 A，随后在 10:03:00 上报 30 A。停流期间不会写出 10:02 这一分钟的报表。恢复后，等流处理到 10:03:00，再查询对应的一行。

```sql
START STREAM motor_current_1m;
```

再次查询状态。`Running` 表示流已恢复运行，处理停流期间的积压还需要时间。

```sql
SELECT minute_start, avg_current FROM motor_current_report
WHERE tag_tbname = 'd1'
  AND minute_start = '2026-01-01 10:02:00';
```

在输入记录仍可读取的情况下，10:02 这一行的均值为 10 A。即使使用 `START STREAM IGNORE UNTREATED motor_current_1m;`，这个例子仍会得到同一行。若看板只显示恢复后的新时段，可在查询报表时按 `minute_start` 限定起点。

首次建流时是否计算已有数据，由 [历史计算选项](../processing/history.md) 决定。

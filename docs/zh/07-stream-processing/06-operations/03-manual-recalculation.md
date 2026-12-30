---
title: "手动重算"
toc_max_heading_level: 4
---

## 重新计算

源表里的错误读数已经改正，报表却还保留着旧值时，可对受影响的时段发起手动重算。先区分三种需要。

| 需求 | 处理方式 |
| --- | --- |
| 读数通常会迟到几秒，想等一等再关窗 | 用 [WATERMARK](../03-processing/02-late-data.md#watermark) 延后触发 |
| 希望后续补传、更新或删除自动修正结果 | 检查流的[乱序处理](../03-processing/02-late-data.md)和[更新、删除策略](../03-processing/03-updates-deletes.md) |
| 需要修正一个已知时段，且自动处理没有覆盖它 | 用 `RECALCULATE STREAM` 指定该时段 |

重算会重新判断窗口并执行查询，使用当前能读到的数据和标签值。结果按主键写回，**不会先清空原来的结果**。例如，修改读数后窗口起点从 10:00:10 变为 10:00:12，若用起点作主键，旧行可能仍在。重算前先核对[主键](../05-performance.md#output-keys)，也要检查 `NOW()` 或可变阈值是否会改变计算含义。

### 手动重算

在流所在的库执行，或在流名前指定库名。

```sql
RECALCULATE STREAM [db_name.]stream_name FROM start_time [TO end_time]
  [NOTIFY_OPTIONS(NOTIFY_HISTORY)];
```

- 时间范围按事件时间指定，包含 `FROM`，不含 `TO`。省略 `TO` 时，按流已有的处理进度确定终点。重算不会持续等待未来的写入。
- 以完整窗口为单位选择范围。窗口边界由读数决定时，可能还需要读取相邻数据。计数窗口重新分组后，结果主键也可能变化。
- `PERIOD` 不支持手动重算。外部触发表也不支持，已接受的请求会进入 `Failed`。
- 命令成功只表示请求已受理。用 `recalc_id` 跟踪后台作业，在 `Pending` 或 `Running` 时避免重复提交。

### 重算时要不要再发一次通知？ {#notify-history}

例如，值班员漏收了[平均电流告警](../04-results/04-notifications.md#notify-where)。原流 `notify_demo.avg_alarm` 没有开启历史通知。只改报表时，按默认方式重算即可。要补发这一次告警，可在命令末尾加上 `NOTIFY_OPTIONS(NOTIFY_HISTORY)`。执行前先确认接收端可以处理重复告警。

```sql
RECALCULATE STREAM notify_demo.avg_alarm
  FROM '2025-12-09 00:00:00' TO '2025-12-09 00:00:20'
  NOTIFY_OPTIONS(NOTIFY_HISTORY);
```

原流在每个 10 秒窗口关闭时计算，条件是 `avg_current > 20`。前两个窗口的均值分别为 15 A 和 40 A。两行结果都会重算，只有 00:00:10 开始的窗口再次发出通知。

| 命令末尾 | 本次重算使用的规则 |
| --- | --- |
| 省略 | 继承流的 `NOTIFY_HISTORY` 设置。若建流时已开启，省略仍会通知 |
| 指定 `NOTIFY_OPTIONS(NOTIFY_HISTORY)` | 只为本次重算开启通知。沿用流的 WebSocket 地址、事件类型和过滤条件，不修改流定义 |

显式指定选项要求原流已配置 WebSocket 地址。没有通知地址的流，包括用 `NOTIFY()` [只保存通知](../04-results/06-notification-persistence.md)的流，都不能在重算命令中指定该选项。

## 修正已结算的一分钟 {#repair-minute}

假设使用 [首页的电机电流报表](../index.md)，建流时没有启用 `DELETE_RECALC`。2026 年 1 月 1 日 10:00 这一分钟，`d1` 先后上报了 2 A 和 6 A。报表写入 4 A 后，操作员从源表删除了误采的 6 A。确认源表只剩 2 A，且该流已处理到 10:01:00 之后，再提交重算。

```sql
RECALCULATE STREAM motor_current_1m
  FROM '2026-01-01 10:00:00' TO '2026-01-01 10:01:00';
```

这条命令针对流的指定时段。它会涉及该时段的其他分组，下面的查询只核对 `d1`。使用下一节的查询跟踪本次 `recalc_id`，等状态为 `Finished` 后再查看报表。

```sql
SELECT minute_start, avg_current FROM motor_current_report
WHERE tag_tbname = 'd1' AND minute_start = '2026-01-01 10:00:00';
```

预期只有一行，`avg_current` 为 2 A。若记录仍为 4 A，先核对重算状态、源表中实际保留的读数和查询使用的时区。重复提交同一请求会增加计算工作量。

## 查看手动重算

以下查询只看当前库的 `motor_current_1m`。先用请求时间和范围找出本次作业，记下 `recalc_id`。进度来自手动重算视图，`ins_streams.history_progress_pct` 只反映建流时的历史计算。

```sql
SELECT
  stream_name,
  recalc_id,
  `start`,
  `end`,
  progress,
  status,
  request_time,
  message
FROM information_schema.ins_stream_recalculates
WHERE stream_id = (
  SELECT stream_id FROM information_schema.ins_streams
  WHERE db_name = DATABASE() AND stream_name = 'motor_current_1m'
)
ORDER BY request_time DESC, recalc_id;
```

| 状态 | 含义 |
| --- | --- |
| `Pending` | 请求已接受，重算尚未开始 |
| `Running` | 重算已经开始，但尚未完成 |
| `Finished` | 重算已经完成，进度为 `100%` |
| `Failed` | 发生不可恢复错误，重算无法完成 |

滚动升级期间，如果旧版本任务只能提供重算进度，`status` 可能为 `NULL`，但 `progress` 仍可用。

`request_time` 是 mnode 接受请求的时间。若为 `Failed`，先检查 `message` 中的原因，修正后再决定是否重新提交。

- 未完成的请求在服务重启、流任务重启或重新部署后恢复执行。临时失败会自动重试。
- 已结束的记录从 mnode 首次观察到终态起保留 1 小时，每个流最多保留 100 条。终态记录只在内存中保存，进程重启后可能消失。`Pending` 和 `Running` 不计入这 100 条。

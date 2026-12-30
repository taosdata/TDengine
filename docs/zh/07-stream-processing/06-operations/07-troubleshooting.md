---
title: "故障诊断"
toc_max_heading_level: 4
---

先判断缺少的是源读数、计算结果，还是通知。排查时选定一个流、一个设备和一个具体时段，避免用整个集群的速率判断某一行是否丢失。

| 现象 | 先查什么 |
| --- | --- |
| 建流失败 | 用 [DESCRIBE CREATE STREAM](../07-reference/03-management-commands.md) 检查 SQL、字段和目标表，再确认 [snode 和权限](01-deployment.md) |
| 流不在 `Running` 状态 | 查 `ins_streams.status` 和 `message`。`Stopped` 需要[显式启动](02-lifecycle.md)，有错误信息时据此检查关联表和任务 |
| 触发表已删除 | 若 `status` 为 `Failed`，且 `message` 包含 `Stream trigger table was dropped`，按[触发表已删除](#触发表已删除)处理 |
| 流在运行，报表缺一行 | 按下例核对同一设备的触发时间、过滤条件和结果主键 |
| 报表越来越晚 | 连续观察 [运行指标](06-metrics.md) 和任务状态。外部源的 `realtime_lag_ms` 为 `NULL`，需要另查来源进度 |
| 报表有行，接收端没有通知 | 查[订阅的事件、通知条件和地址](#missing-notice) |
| 已收到推送，通知表里却查不到 | 核对[流 ID 和通知子表](../04-results/06-notification-persistence.md#table)，按提交前的节点时间查询。稍后重查，再排查[目标失效、过期或超限](../04-results/06-notification-persistence.md#retention) |
| 历史结果未修正 | 区分[建流补历史](../03-processing/04-history.md)、[自动重算](../03-processing/03-updates-deletes.md)与[手动重算请求](03-manual-recalculation.md) |
| 重算完成，最早的结果仍缺失 | 比较结果主时间戳与输出库的 `KEEP` 下界，核对日志中[跳过的过期行](../04-results/03-output-tables.md#expired-results) |
| 整库重载成功，但个别流仍使用旧计划 | 用父事务 ID 查 [mnode 批次日志](04-reload.md#progress)，对照失败流、失败原因和跳过数量 |

## 触发表已删除

如果 `SHOW STREAMS` 或 `information_schema.ins_streams` 中的 `status` 为 `Failed`，且 `message` 包含 `Stream trigger table was dropped`，请核对消息中的表名和流定义中的触发表。停止期间删除触发表，流保持 `Stopped`，不新增删表错误。执行 `START STREAM` 后，流在恢复读取时检查原表，请再次查询 `status` 和 `message`。

同名重建的表具有新的 UID，原流不会自动绑定新表。请先用 `SHOW CREATE STREAM` 保存流定义，确认新表结构、输出表和历史补算范围，再用 `DROP STREAM` 删除旧流并按保存的定义重新建流。

## 流在运行，为什么报表还没有这一行？ {#missing-minute}

以 [电机电流报表](../index.md) 为例。`test.meters` 的子表 `d1` 在 10:00:10 和 10:00:40 上报了 8 A、12 A，但报表里找不到 10:00 的结果。先确认流、源表和结果表属于同一套示例。以下查询使用 `test` 库，核对 2026 年 1 月 1 日的读数。

```sql
SELECT stream_id, status, message, realtime_lag_ms,
       input_rows_per_sec_1m, output_rows_per_sec_1m, history_progress_pct
FROM information_schema.ins_streams
WHERE db_name = 'test' AND stream_name = 'motor_current_1m';
```

若查不到记录，核对库名和流名。若状态为 `Running`，检查这块电表自己的最新采样时间，再看结果表中的分钟起点。

```sql
SELECT ts, current FROM test.d1
WHERE ts >= '2026-01-01 10:00:00' AND ts < '2026-01-01 10:01:00'
ORDER BY ts;

SELECT LAST_ROW(ts) FROM test.d1;

SELECT minute_start, avg_current FROM test.motor_current_report
WHERE tag_tbname = 'd1' AND minute_start = '2026-01-01 10:00:00';
```

| 查到的情况 | 判断与下一步 |
| --- | --- |
| `d1` 最新读数为 10:00:40，`d2` 已经上报到 10:01:20 | 该流按电表分组，`d2` 不能关闭 `d1` 的窗口。等 `d1` 的采样时间推进到 10:01:00。 |
| `d1` 在流正常运行后依次写入这两条及 10:01:00 的下一条读数 | 默认关窗后应看到 `minute_start` 为 10:00:00、均值为 10 A 的一行。写入和计算是异步的，检查延迟是否持续增加。 |
| 两条读数都在建流前写入 | 默认不补历史。查看 [历史数据计算](../03-processing/04-history.md) 或 [手动重算](03-manual-recalculation.md) 的适用条件。 |
| 自定义的流启用了 `WATERMARK` 或 `PRE_FILTER` | 检查 [水位线](../03-processing/02-late-data.md#watermark) 是否已推进以及用于关窗的行是否通过了 [预过滤](../01-sources/01-trigger-source.md#pre-filter)。 |

如果报表里只有其他设备的结果，检查是否自定义了 `OUTPUT_SUBTABLE`，让多组写进同一张表。若各组只用分钟起点作主键，同一时刻的结果会相互覆盖。参见[结果表主键](../05-performance.md#output-keys)。

如果确认应该产出结果但延迟持续增长，查看任务最近一次上报的状态。不同数据库可以有同名流，使用上一步的 `stream_id` 区分。

```sql
SELECT stream_id, type, node_id, status, last_update, message
FROM information_schema.ins_stream_tasks
WHERE stream_id = (
  SELECT stream_id FROM information_schema.ins_streams
  WHERE db_name = 'test' AND stream_name = 'motor_current_1m'
)
ORDER BY type, node_id;
```

`last_update` 很久没有变化时，先确认对应节点和任务状态，再解释上次上报的 [运行指标](06-metrics.md)。新启动的任务尚未形成完整的一分钟统计时，速率可能为 `NULL`。

## 结果表有行，为什么没收到通知？ {#missing-notice}

1. 用 `SHOW CREATE STREAM` 检查 `NOTIFY` 和地址。首页的 `motor_current_1m` 只写结果表。`NOTIFY()` 配合 [NOTIFY_PERSIST](../04-results/06-notification-persistence.md) 只保存通知，接收端不会收到推送。
2. 核对 `ON` 与实际事件。订阅关窗的接收端在开窗时不会收到消息。历史计算默认不发送通知。手动重算时还要核对[本次请求的通知选项](03-manual-recalculation.md#notify-history)。
3. 用结果行核对 [NOTIFY ... WHERE](../04-results/04-notifications.md#notify-where)。例如平均电流正好为 20 A 时，`avg_current > 20` 不成立，报表仍正常保存。
4. 检查运行 `taosd` 的主机能否连接到[接收地址](../04-results/04-notifications.md#endpoint)。若接收端已有消息，逐层检查 [streams 和 events](../04-results/05-notification-payload.md#read-result)，确认是否漏读了同一消息中的其他事件。

三个系统视图的完整字段定义见[系统信息](../../05-tdengine-sql/09-system-info/01-meta.md#ins_streams)。

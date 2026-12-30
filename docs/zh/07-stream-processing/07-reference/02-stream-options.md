---
title: "流选项索引"
toc_max_heading_level: 4
---

`STREAM_OPTIONS` 位于触发方式和分组之后、`NOTIFY` 和 `INTO` 之前。省略时使用各项默认值。以下片段放在 `INTERVAL` 流中，表示允许读数迟到 10 秒，同时只在最近 30 秒的处理范围内接受自动修正。

```sql
STREAM_OPTIONS(WATERMARK(10s) | EXPIRED_TIME(30s))
```

选项之间用 `|` 分隔。同一选项只能写一次，只有 `CONFIG` 可重复。单击选项名查看参数范围和示例。

## 输入、乱序与更正

| 选项 | 解决什么问题 | 默认行为或关键限制 |
| --- | --- | --- |
| [`PRE_FILTER`](../01-sources/01-trigger-source.md#pre-filter) | 筛选哪些读数参与触发判断 | 默认接受全部读数。查原表时另写 `WHERE` |
| [`WATERMARK`](../03-processing/02-late-data.md#watermark) | 等一等迟到的读数，延后触发判断 | 默认为 0，按采样时间推进 |
| [`EXPIRED_TIME`](../03-processing/02-late-data.md#expired-time) | 限制多早的补传还能自动修正结果 | 默认不设过期边界。与水位线同用时须比它长 |
| [`IGNORE_DISORDER`](../03-processing/02-late-data.md#ignore-disorder) | 已处理的时段忽略补传和更新 | 默认关闭。开启后相应读数不触发自动重算 |
| [`DELETE_RECALC`](../03-processing/03-updates-deletes.md#delete-recalc) | 删除错误读数后重算窗口 | 默认不因删除而重算。检查窗口类型和计数步长 |
| [`DELETE_OUTPUT_TABLE`](../03-processing/03-updates-deletes.md#delete-output-table) | 删除源子表时删除它的结果子表 | 默认保留。仅用于一一对应的专属子表，共用表有数据丢失风险 |

## 触发时机

| 选项 | 解决什么问题 | 默认行为或关键限制 |
| --- | --- | --- |
| [`EVENT_TYPE`](../03-processing/01-trigger-events.md#event-type) | 选择开窗、关窗、空闲或恢复时计算 | 窗口触发默认关窗计算。通知另用 `ON` 选择 |
| [`MAX_DELAY`](../03-processing/01-trigger-events.md#max-delay) | 窗口尚未关闭时定期刷新 | 默认不刷新。按处理时间计时 |
| [`IGNORE_NODATA_TRIGGER`](../03-processing/01-trigger-events.md#ignore-nodata-trigger) | 跳过没有触发输入的窗口或触发点 | 默认不跳过。与计算查询是否返回行无关 |
| [`IDLE_TIMEOUT`](../03-processing/01-trigger-events.md#idle-timeout) | 设置多久没收到数据算停报 | 选用 `IDLE` 或 `RESUME` 时必须指定 |
| [`FLUSH_ON_OUTER_CLOSE`](../02-triggers/09-nested.md#flush-on-outer-close) | 外层关窗时处理尚未完成的最内层窗口 | 仅嵌套窗口。默认丢弃未完成的窗口 |
| [`CONFIG`](../03-processing/01-trigger-events.md#config) | 保存时区和每周起始日 | 默认沿用创建时的连接配置 |

## 历史计算和结果交付

| 选项 | 解决什么问题 | 默认行为或关键限制 |
| --- | --- | --- |
| [`FILL_HISTORY`](../03-processing/04-history.md#fill-history) | 补算建流前的数据，实时处理也可进行 | 默认不补历史。可指定起点 |
| [`FILL_HISTORY_FIRST`](../03-processing/04-history.md#fill-history-first) | 先完成历史计算，再处理实时数据 | 与 `FILL_HISTORY` 互斥 |
| [`LOW_LATENCY_CALC`](../04-results/01-calculation.md#low-latency-calc) | 触发后尽快开始计算或通知 | 默认可合并处理。不会提前关窗 |
| [`FORCE_OUTPUT`](../04-results/01-calculation.md#force-output) | 计算无结果时也留一行 | 默认不补行。不能补出未触发的窗口 |
| [`CALC_NOTIFY_ONLY`](../04-results/04-notifications.md#calc-notify-only) | 把计算结果放进通知，省略结果表 | 配合 `NOTIFY` 和 `AS`，省略 `INTO` |

建流时用 [NOTIFY_OPTIONS(NOTIFY_HISTORY)](../04-results/04-notifications.md#events) 开启历史通知，手动重算还可以[单次开启](../06-operations/03-manual-recalculation.md#notify-history)。要用 SQL 查告警，在 `NOTIFY` 子句中配置 [NOTIFY_PERSIST](../04-results/06-notification-persistence.md)。这两项都写在 `STREAM_OPTIONS` 之外。

建流前可查[触发方式与选项矩阵](04-support-matrix.md)，或回到[完整建流语法](01-create-stream.md)。

---
title: "触发方式与选项矩阵"
toc_max_heading_level: 4
---

先按触发方式查能否分组和补历史，再看下方的[选项组合](#选项组合与例外)。以下分组规则针对本地超级表。普通表只有一个输入序列，外部触发表另见[外部数据源](../01-sources/04-external-sources.md)。

例如，按车间汇总每分钟读数可选 `INTERVAL` 和 `PARTITION BY groupId`。若要逐台判断高压事件，`EVENT_WINDOW` 的分组必须包含 `tbname`，仅写 `groupId` 会被拒绝。

| 触发方式 | 触发表 | 超级表分组 | 建流时补历史 |
| --- | --- | --- | --- |
| [`PERIOD`](../02-triggers/02-period.md) | 可省略，分组时需要 | 无分组、子表、标签或层级标签 | 拒绝 |
| [`SLIDING`](../02-triggers/03-sliding.md) | 需要 | 无分组、子表、标签或层级标签 | 支持 |
| [`INTERVAL`](../02-triggers/04-interval.md) | 需要 | 无分组、子表、标签或层级标签 | 支持 |
| [`SESSION`](../02-triggers/05-session.md) | 需要 | 无分组、子表、标签或层级标签 | 支持 |
| [`STATE_WINDOW`](../02-triggers/06-state.md) | 需要 | 必须包含 `tbname` | 支持 |
| [`EVENT_WINDOW`](../02-triggers/07-event.md) | 需要 | 必须包含 `tbname` | 支持 |
| [`COUNT_WINDOW`](../02-triggers/08-count.md) | 需要 | 必须包含 `tbname` | 支持 |
| [`WINDOW`](../02-triggers/09-nested.md) | 需要 | 取决于各层，见嵌套窗口限制 | 支持 |

## 选项组合与例外

“拒绝”表示无法按该组合建流。“忽略”表示即使语句通过校验，该设置也不会改变相应行为。可先用 [DESCRIBE CREATE STREAM](03-management-commands.md) 核对流定义。

| 组合 | 结果 | 条件与替代方案 |
| --- | --- | --- |
| `WATERMARK` 与 `EXPIRED_TIME` | 有条件支持 | 过期时长必须严格大于水位线时长，例如分别为 10 秒和 30 秒，见[乱序处理](../03-processing/02-late-data.md) |
| `PERIOD` 与 `FILL_HISTORY`、`FILL_HISTORY_FIRST` 或 `DELETE_RECALC` | 拒绝 | 定时触发不重放过去的调度点 |
| `PERIOD` 或独立 `SLIDING` 使用 `MAX_DELAY` | 忽略 | 没有待关闭的窗口。参数本身仍须合法 |
| `IGNORE_NODATA_TRIGGER` | 有条件支持 | 单层限 `INTERVAL`、独立 `SLIDING` 和 `PERIOD`。`PERIOD` 省略触发表时仍按时执行。嵌套时最内层须为 `INTERVAL` 或 `SLIDING` |
| `IDLE` 或 `RESUME` | 有条件支持 | 无论在 `EVENT_TYPE` 还是 `NOTIFY ... ON` 中选用，都要配置 [IDLE_TIMEOUT](../03-processing/01-trigger-events.md#idle-timeout) |
| `COUNT_WINDOW` 与 `DELETE_RECALC` | 有条件支持 | 步长须为 1。嵌套时每个计数层都要满足 |
| `ROLLUP BY` 与 `PARTITION BY` 或 `DELETE_OUTPUT_TABLE` | 拒绝 | 按路径汇总时，单独使用 `ROLLUP BY` 和一个字符串标签 |
| `FLUSH_ON_OUTER_CLOSE` | 有条件支持 | 只用于[嵌套窗口](../02-triggers/09-nested.md#layers)。叶层需要关窗计算时才生效 |
| `FILL_HISTORY` 与 `FILL_HISTORY_FIRST` | 拒绝 | 两种[历史计算模式](../03-processing/04-history.md)只能选一种。外部触发表两种都不能用 |
| 对齐触发源 `TIME_ALIGN` 与 `%%trows` | 拒绝 | 在[计算侧显式指定对齐](../01-sources/03-time-align.md)。虚拟触发表使用 `PRE_FILTER` 时也不能用 `%%trows` |
| 窗口开窗事件与 `%%trows` | 拒绝 | 窗口计算使用 `%%trows` 时选默认关窗或单独的 `WINDOW_CLOSE`。仅订阅开窗通知与开窗计算不同 |
| `NOTIFY ... WHERE` 但没有 `AS` 查询 | 拒绝 | 筛选条件要引用[计算输出](../04-results/04-notifications.md#events) |
| `INTERVAL` 或独立 `SLIDING` 指定列名 | 有条件支持 | 仅限按 `tbname` 单独分组的虚拟超级表。列名[选择触发数据源](../01-sources/01-trigger-source.md#source-columns)，不能用于嵌套窗口 |
| 流中用 `TIME_ALIGN` 填充 | 有条件支持 | [触发和计算两侧](../01-sources/03-time-align.md)都只允许 `PREV` 和 `PREV(duration)` |
| `NOTIFY()` 省略地址 | 有条件支持 | 必须同时配置 [NOTIFY_PERSIST](../04-results/06-notification-persistence.md)，空字符串地址无效 |
| 手动重算命令指定 `NOTIFY_OPTIONS(NOTIFY_HISTORY)` | 有条件支持 | 原流必须有 [WebSocket 地址](../06-operations/03-manual-recalculation.md#notify-history) |
| `PERIOD` 流或启用 `NOTIFY_PERSIST` 的流执行 `RELOAD` | 拒绝 | [按库重载](../06-operations/04-reload.md#batch)时，该流计入失败，继续处理其余流 |
| 结果首列时间精度与输出库不同 | 拒绝 | 核对 [SELECT 第一列](../04-results/03-output-tables.md#timestamp-precision)，自动建表与已有表规则相同 |

### 能建流但结果可能不符合预期 {#behavior}

- 计数窗口的默认步长等于窗口大小。`COUNT_WINDOW(3)` 忽略乱序、更新和删除。`COUNT_WINDOW(3, 1)` 默认可因乱序或更新而重算，删除重算需显式开启。跨建流时刻的计数见[历史与实时数据](../03-processing/04-history.md)。
- 仅当源子表和结果子表一一对应时才使用 [DELETE_OUTPUT_TABLE](../03-processing/03-updates-deletes.md#delete-output-table)。未分组或多组共用结果表时，即使建流成功，删除源子表也可能丢失其他设备的结果。
- `PRE_FILTER` 不会自动筛选显式查询的原表，`NOTIFY ... WHERE` 也不会删除结果表中的行。参见[三处过滤](../04-results/04-notifications.md#区分三处过滤)。

## 规则和限制

- 建流需要已有数据库、可用的 snode 和[相应权限](../06-operations/01-deployment.md)。同一库内流名唯一。
- 触发表、计算表、结果表可以跨库。触发表与计算表可以相同，结果表必须与两者分开。可以用一条流的结果表触发另一条流，这与一条流内的[嵌套窗口](../02-triggers/09-nested.md)不同。
- 已有结果表须与输出结构匹配。输出超级表在建流时创建，普通输出表和子表默认按需创建。预建、命名、标签和主键见[结果表与输出子表](../04-results/03-output-tables.md)。

### 短期使用限制

- 触发分组不能使用普通数据列。可用 `tbname` 或标签表达式。
- 计算查询不能使用 `_qstart`、`_qend`、`_qduration`。需要窗口信息时，使用[触发占位符](../04-results/02-placeholders.md#window)。
- 不要直接把 `GEOMETRY` 列写入流结果表。即使建流通过，也不能保证几何值正确写出。
- `NOTIFY_OPTIONS` 目前只支持 `NOTIFY_HISTORY`，不支持 `ON_FAILURE_PAUSE`。

[完整建流语法](01-create-stream.md) · [选项索引](02-stream-options.md)

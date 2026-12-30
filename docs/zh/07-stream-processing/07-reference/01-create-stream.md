---
title: "完整建流语法"
toc_max_heading_level: 4
---

在已有数据库中定义流。集群中须有可用的 snode。先确定触发方式和分组，再指定通知、结果表及其计算。以下示例使用快速入门的 `test.meters`。

`test.meters` 的列为 `ts TIMESTAMP`、`current FLOAT`、`voltage INT`、`phase FLOAT`，标签为 `groupId INT`、`location BINARY(24)`。每块电表对应一个子表。[准备示例数据](../../04-quick-start/07-stream-processing.md)

## 语句结构

方括号 `[ ]` 表示可选，`...` 表示可重复，`{ }` 中的竖线表示几种写法任选其一。`STREAM_OPTIONS` 和事件列表里面的竖线是实际的 SQL 分隔符。下方[子句与参数](#子句与参数)展开各项语法。

```text
CREATE STREAM [IF NOT EXISTS] [db_name.]stream_name
  trigger_type [FROM trigger_source]
  [{PARTITION BY partition_item [, ...] | ROLLUP BY tag_name}]
  [STREAM_OPTIONS(stream_option [| stream_option ...])]
  [notification_definition]
  [INTO [db_name.]table_name [NODELAY_CREATE_SUBTABLE]
    [OUTPUT_SUBTABLE(table_name_expr)]
    [(output_column [, output_column ...])]
    [TAGS (tag_definition [, tag_definition ...])]]
  [AS query];
```

只有 `PERIOD` 可以省略触发侧的 `FROM`。需要按设备分组时，先指定触发表。`PARTITION BY` 与 `ROLLUP BY` 二选一，也可按触发方式允许的范围省略分组。

`NOTIFY`、`INTO` 和 `AS` 有以下常见组合。选择一行即可确定语句后半段该写什么。

| 要得到的结果 | `STREAM_OPTIONS` | `NOTIFY` | `INTO` | `AS` 查询 |
| --- | --- | --- | --- | --- |
| 只记录报表 | 按需 | 省略 | 写 | 写 |
| 只发送事件时间和设备信息 | 按需 | 写 | 省略 | 省略 |
| 保存报表并发送通知 | 按需 | 写 | 写 | 写 |
| 只发送计算结果 | 加 `CALC_NOTIFY_ONLY` | 写 | 省略 | 写 |

表中的通知既可以推送到 WebSocket 地址，也可以[保存到通知库](../04-results/06-notification-persistence.md)供 SQL 查询。`INTO` 只决定是否另存一张结果表。

流名在所属库中唯一。`IF NOT EXISTS` 可避免同名流已存在时报错，但不会替换已有定义。建流前可以在完整语句前加 [DESCRIBE](03-management-commands.md) 预览输出列。

## 示例：记录每块电表电压升高到恢复的时间 {#示例记录各块电表的越限时段}

```sql
USE test;

CREATE STREAM meter_overvoltage
  EVENT_WINDOW(START WITH voltage > 250 END WITH voltage <= 250)
  FROM meters PARTITION BY tbname
  INTO meter_overvoltage_periods
  AS SELECT _twstart AS start_time, _twend AS end_time;
```

同一块电表依次上报 248、253、255、249 V，关窗时输出一行，起点取 253 V 的采样时刻，终点取 249 V 的采样时刻。两列均由触发窗口提供，计算侧无需再扫描电流或电压。

## 子句与参数

```text
trigger_source: {
    table_reference
  | TABLE(TIME_ALIGN([TABLE] virtual_table [, output_raw] [, 'column_list']))
}
partition_item: group_expression [column_alias]
output_column: column_name [COMPOSITE KEY | PRIMARY KEY]

trigger_type: {
    PERIOD(period_time[, offset_time][, col1[, ...]])
  | SLIDING(sliding_val[, offset_time])
  | INTERVAL(interval_val[, interval_offset][, col1[, ...]]) [SLIDING(sliding_val)]
  | SESSION(ts_col, session_val)
  | STATE_WINDOW(state_expr [, state_expr ...]) [EXTEND(extend_val)] [ZEROTH_STATE(zeroth_val [, zeroth_val ...])] [TRUE_FOR(true_for_expr)]
  | EVENT_WINDOW(START WITH start_event_item [END WITH end_condition]) [TRUE_FOR(true_for_expr)]
  | COUNT_WINDOW(count_val[, sliding_val][, col1[, ...]])
  | WINDOW(named_nonleaf_window [, named_nonleaf_window ...], leaf_window)
}

named_nonleaf_window: nested_window_type AS layer_name

leaf_window: nested_window_type [AS layer_name]

nested_window_type: {
    SLIDING(sliding_val[, offset_time])
  | INTERVAL(interval_val[, interval_offset]) [SLIDING(sliding_val)]
  | SESSION(ts_col, session_val)
  | STATE_WINDOW(state_expr [, state_expr ...]) [EXTEND(extend_val)] [ZEROTH_STATE(zeroth_val [, zeroth_val ...])] [TRUE_FOR(true_for_expr)]
  | EVENT_WINDOW(START WITH start_event_item [END WITH end_condition]) [TRUE_FOR(true_for_expr)]
  | COUNT_WINDOW(count_val[, sliding_val][, col1[, ...]])
}

start_event_item:
    search_condition [TRUE_FOR(limit_expr)]
  | (start_event_item, start_event_item [, ...])

true_for_expr:
    true_for_arg [, true_for_arg [, true_for_arg]]

true_for_arg: {
    limit_expr
  | START(limit_expr)
  | END(limit_expr)
}

limit_expr: {
    duration_limit
  | COUNT count_limit
  | duration_limit AND COUNT count_limit
  | duration_limit OR COUNT count_limit
}

duration_limit: {duration_time | tag_name}
count_limit: {count_val | tag_name}

stream_option: {
    WATERMARK(duration_time)
  | EXPIRED_TIME(exp_time) | IGNORE_DISORDER | DELETE_RECALC
  | DELETE_OUTPUT_TABLE | FILL_HISTORY[(start_time)]
  | FILL_HISTORY_FIRST[(start_time)] | CALC_NOTIFY_ONLY | LOW_LATENCY_CALC
  | PRE_FILTER(expr) | FORCE_OUTPUT | MAX_DELAY({delay_time | tag_name})
  | EVENT_TYPE(event_types) | IGNORE_NODATA_TRIGGER | IDLE_TIMEOUT(duration_time)
  | FLUSH_ON_OUTER_CLOSE | CONFIG(config_item [, config_item ...])
}

config_item: {timezone = timezone_name | firstDayOfWeek = first_day_of_week}

notification_definition:
    NOTIFY([url [, ...]]) [ON (event_types)] [WHERE condition]
      [NOTIFY_OPTIONS(NOTIFY_HISTORY)] [NOTIFY_PERSIST('db_name')]

event_types:
    event_type [| event_type ...]

event_type: {WINDOW_OPEN | WINDOW_CLOSE | IDLE | RESUME}

tag_definition:
    tag_name type_name AS expr
```

- `trigger_source` 可以是本地表、[外部触发表](../01-sources/04-external-sources.md)或[时间对齐的虚拟表](../01-sources/03-time-align.md)。`partition_item` 可用 `tbname` 或标签表达式。别名直接跟在表达式后，例如 `PARTITION BY groupId workshop`。
- 单层 `INTERVAL` 和独立的 `SLIDING` 中，`col1[, ...]` 通过虚拟列[选择触发数据源](../01-sources/01-trigger-source.md#source-columns)，要求虚拟超级表按 `tbname` 单独分组。`COUNT_WINDOW` 中的列清单用于[决定哪些行计数](../02-triggers/08-count.md)。
- `query` 使用查询语法。要写入结果表，请至少选择两列，第一列必须是 `TIMESTAMP`，且[时间精度与输出库一致](../04-results/03-output-tables.md#timestamp-precision)。`INTO` 后的列名列表按查询顺序对应，列数要一致。只有第二列可附加 `COMPOSITE KEY` 或 `PRIMARY KEY`，和第一列组成复合主键。
- `TRUE_FOR` 的全窗门限、`START` 和 `END` 各最多出现一次，顺序可变。[多条件事件树](../02-triggers/07-event.md)可对整个窗口或叶子条件设置时长、条数门限，不支持 `START` 和 `END` 门限。状态窗口和事件窗口允许的标签引用不同。
- `start_time` 可用整数时间戳或带引号的时间字符串。`timezone_name` 和 `url` 都是带引号的字符串。`event_types` 中的关键字不加引号。
- `NOTIFY()` 省略地址时必须写 `NOTIFY_PERSIST('db_name')`。通知库须已存在，详见[通知持久化](../04-results/06-notification-persistence.md)。

### 按子句查详细说明

- [触发方式对照](../02-triggers/01-comparison.md)
- [触发源与预过滤](../01-sources/01-trigger-source.md)
- [触发分组与层级汇总](../01-sources/02-grouping.md)
- [流选项索引](02-stream-options.md)
- [事件通知](../04-results/04-notifications.md)
- [结果表与输出子表](../04-results/03-output-tables.md)
- [计算查询与数据范围](../04-results/01-calculation.md)
- [触发方式与选项矩阵](04-support-matrix.md)

从 `v3.4.3` 起，创建流时会把时区和一周起始日写入流定义；`PERIOD`、`SLIDING`、`INTERVAL` 对日、周、月、季、年的支持范围也有扩展。详见 [时区与自然时间单位](../../05-tdengine-sql/10-time/01-timezone.md#流式计算时间配置)。

[流计算性能指南](../05-performance.md)

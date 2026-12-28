---
title: "嵌套窗口 WINDOW"
sidebar_position: 9
toc_max_heading_level: 4
---

## 语法与行为

```sql
WINDOW(
  nested_window_type AS outer_layer,
  ...,
  nested_window_type [AS leaf_layer]
)
```

一辆车充电结束后，下一辆车也许只隔几秒就开始充电。比较相邻两次电量时，如果不按订单分段，就会把两辆车的读数配成一对。

`WINDOW` 把 2 至 8 层窗口从外到内排列。外层和中间层规定在哪一段数据内计算。只有最内层（叶层）触发计算和通知。外层结束时，流先处理尚未结束的内层窗口，再为下一段重新开始计数或判断状态。

所有非叶层必须命名，叶层名称可选。所有非空层名按 ASCII 字母大小写不敏感规则唯一，并且不能与计算查询中可见的表名、显式表别名或派生表别名冲突。

在计算查询中，未限定的触发占位符引用叶层。命名层可以通过层名限定占位符：

- `SLIDING` 层可使用 `layer_name._tprev_ts`、`layer_name._tcurrent_ts` 和 `layer_name._tnext_ts`。
- 其他受支持的窗口层可使用 `layer_name._twstart`、`layer_name._twend`、`layer_name._twduration` 和 `layer_name._twrownum`。
- `%%trows` 只包含通过各层筛选、属于本次最内层窗口的记录。使用条件见[触发占位符](../results/placeholders.md#trigger-rows)。

## 按充电订单计算相邻两次采样的电量变化 {#charging-order}

`orders(ts TIMESTAMP, order_id INT, soc DOUBLE)` 记录订单编号和电池荷电状态（SOC，单位为百分比）。外层 `STATE_WINDOW(order_id)` 按订单分段。内层 `COUNT_WINDOW(2, 1)` 每次取同一订单中相邻的两条记录。

```sql
CREATE STREAM order_pairs
  WINDOW(
    STATE_WINDOW(order_id) EXTEND(1) AS order_scope,
    COUNT_WINDOW(2, 1) AS pair
  )
  FROM orders
  INTO order_pair_results
  AS
    SELECT
      _twstart AS ts,
      _twend AS window_end,
      order_scope._twstart AS order_start,
      FIRST(soc) AS previous_soc,
      LAST(soc) AS current_soc,
      LAST(soc) - FIRST(soc) AS soc_delta
    FROM %%trows;
```

第 0 至 2 秒，订单 101 的读数依次为 40%、43%、47%。第 3、4 秒，订单 102 的读数为 10%、15%。`order_scope._twstart` 表示订单开始时刻，`_twstart` 表示这对读数中较早的时刻。

| 订单起点 | 配对时刻 | `soc_delta`（百分点） |
| --- | --- | --- |
| 第 0 秒 | 第 0、1 秒 | 3 |
| 第 0 秒 | 第 1、2 秒 | 4 |
| 第 3 秒 | 第 3、4 秒 | 5 |

切换订单时，47% 和 10% 不会配对，因此不会出现 −37 个百分点的变化。

## 哪些窗口可以嵌套？ {#layers}

- 嵌套窗口必须显式指定触发表，不支持外部触发表，也不支持具有复合主键的触发表。
- 层类型支持 `SLIDING`、`INTERVAL`、`SESSION`、`STATE_WINDOW`、`EVENT_WINDOW` 和 `COUNT_WINDOW`。层内不支持 `PERIOD` 或另一个嵌套 `WINDOW (...)`。
- 非叶 `INTERVAL` 窗口不能重叠；非叶 `STATE_WINDOW` 必须指定 `EXTEND(1)`，且不能指定 `ZEROTH_STATE` 或 `TRUE_FOR`；非叶 `COUNT_WINDOW` 不能重叠；非叶 `EVENT_WINDOW` 只支持一个 `START WITH` 条件，且不能指定 `TRUE_FOR`。
- 触发表为超级表时，只要窗口链包含 `STATE_WINDOW`、`EVENT_WINDOW` 或 `COUNT_WINDOW`，就必须使用 `PARTITION BY tbname`。只有所有层均为 `SLIDING`、`INTERVAL` 或 `SESSION` 时才支持 `ROLLUP BY`。
- 整条窗口链只声明一份流选项。`WATERMARK`、`EXPIRED_TIME` 和 `IGNORE_DISORDER` 等输入策略在数据进入根层前应用；事件、计算和输出策略作用于叶层事件。

## FLUSH_ON_OUTER_CLOSE {#flush-on-outer-close}

按同一电表的电压状态分段，每三条采样形成一个窗口，步长为一条。如果要统计完整的三条采样，沿用默认行为。如果还要保留电压恢复时不足三条的尾段，使用下面的流。

```sql
CREATE STREAM meter_partial_groups
  WINDOW(STATE_WINDOW(voltage > 250) EXTEND(1) AS band, COUNT_WINDOW(3, 1))
  FROM meters PARTITION BY tbname
  STREAM_OPTIONS(FLUSH_ON_OUTER_CLOSE)
  INTO meter_group_sizes AS SELECT _twstart AS ts, _twrownum AS members;
```

![两条高于 250 V 的读数分别开启一个计数窗。恢复时默认无结果，启用提前关闭后输出样本数 2 和 1。](../../assets/stream-nested-flush.svg)

在第 0、1、2 秒依次写入 252、255、249 V。第 2 秒的恢复读数开始一个新的外层状态。上一个状态中有两个尚未收满三条的窗口，分别从第 0 秒和第 1 秒开始。默认两者均被丢弃；启用该选项后，两行的 `members` 分别是 2 和 1。恢复读数属于下一状态。

`FLUSH_ON_OUTER_CLOSE` 只适用于嵌套窗口。默认情况下，祖先窗口关闭时会丢弃尚未完成的叶层窗口。启用该选项后，仅当 `EVENT_TYPE` 包含 `WINDOW_CLOSE` 时，才使用即将关闭的祖先上下文提前关闭每个未完成的叶层窗口。该选项不会增加事件类型，也不会绕过叶层的 `TRUE_FOR` 条件；仅启用 `WINDOW_OPEN` 时该选项不生效。

[查看完整建流语法](../reference/create-stream.md)

---
title: "计算查询与数据范围"
toc_max_heading_level: 4
---

`AS` 后面的查询决定每次触发计算什么。触发表决定何时触发，计算查询可以读触发表，也可以读其他库表。先判断从本次触发能否直接取得所需结果。

| 要得到什么 | 计算查询怎么写 |
| --- | --- |
| 窗口起止时间、触发窗口的记录数 | 直接选取[占位符](02-placeholders.md)，省略计算侧的 `FROM` |
| 本电表在指定时间段的电流 | 触发按 `tbname` 分组，查询 `FROM %%tbname` 并限定时间 |
| 另一张表中的数据 | 明确写出表名、设备条件和时间范围。需要对齐时，在计算侧使用 [TABLE(TIME_ALIGN(...))](../01-sources/03-time-align.md) |
| 两次定时触发之间新写入的读数 | 源表未保存写入时刻时，使用 [FROM %%trows](../05-performance.md#arrivals) |

## 只用触发信息生成一行 {#no-from}

记录每次电压高于 250 V 的起止时间和读数条数。只要这些信息，就不必再查电表。下面只有触发侧的 `FROM meters`。

```sql
CREATE STREAM voltage_log
  EVENT_WINDOW(START WITH voltage > 250 END WITH voltage <= 250)
  FROM meters PARTITION BY tbname INTO voltage_events
  AS SELECT _twstart AS ts, _twend AS recovery_time, _twrownum AS samples;
```

同一块电表依次上报 253、255、249 V。恢复正常的 249 V 关闭事件，查询返回一行，`samples` 为 3。若在查询末尾加上 `WHERE _twrownum >= 4`，本次返回零行。

- 省略计算侧的 `FROM` 时，可以使用常量和当前触发可用的占位符。引用 `current` 等源列时必须指定查询表。无 `FROM` 的计算查询不支持 `CLIENT_VERSION()`、`CURRENT_USER()`、`SERVER_STATUS()`、`SERVER_VERSION()` 和 `DATABASE()`。
- 写入[结果表](03-output-tables.md)时，第一列必须是 `TIMESTAMP`。类型不符时建流失败，运行时第一列为 `NULL` 的行会被丢弃。若 `JOIN` 或 `GROUP BY` 在同一张表的同一时刻返回多行，要保留它们需设计唯一的[复合主键](../05-performance.md#output-keys)。

## 预过滤后，计算能读到哪些行？ {#input-after-filter}

在 [电表自检的例子](../01-sources/01-trigger-source.md#valid-readings) 里，同一分钟写入了 8、40、12 A，只有中间一条是自检读数。`PRE_FILTER(voltage > 0)` 在判断窗口前排除了 40 A。计算查询用 `%%tbname` 限定电表，用时间条件和 `AND voltage > 0` 选出 8 A 和 12 A，得到 10 A。

如果维护人员希望自检读数不参与触发，但要计入平均值，可以保留 `PRE_FILTER`，查询子表时 **只限定时间**。下图比较这种写法和直接使用触发数据 `%%trows` 的结果。

![使用触发数据只得到 8 和 12 A，平均 10 A。子表查询只限定时间时还会读到 40 A，平均 20 A。](../../assets/stream-filter-input.svg)

```sql
CREATE STREAM meter_all_current INTERVAL(1m)
  FROM meters PARTITION BY tbname
  STREAM_OPTIONS(PRE_FILTER(voltage > 0))
  INTO all_readings
  AS SELECT _twstart AS ts, AVG(current) AS avg_current
     FROM %%tbname WHERE ts >= _twstart AND ts < _twend;
```

`all_readings` 的结果为 (8 + 40 + 12) ÷ 3 = 20 A。`%%tbname` 只限定哪张表，查询的 `WHERE` 决定读哪些行。`PRE_FILTER` 不会自动给原表查询添加条件。

## LOW_LATENCY_CALC {#low-latency-calc}

默认情况下，多块电表同时恢复正常，系统可以把多次关窗的计算或通知合并处理。日报通常可以接受这段等待。控制台需要尽快显示每次恢复时，可在 `STREAM_OPTIONS` 中指定 `LOW_LATENCY_CALC`。逐次处理可能需要更多资源。

该选项只影响触发后的等待时间。例如，设置连续两次电压高于 250 V 才开窗，第一条读数到达时仍不会触发。

## FORCE_OUTPUT {#force-output}

每次电压从高于 250 V 恢复正常时，都要记录这段时间内电压超过 300 V 时的第一个非空电流值。如果从未超过 300 V，也要留下一行供值班员核对。

```sql
CREATE STREAM voltage_peaks
  EVENT_WINDOW(START WITH voltage > 250 END WITH voltage <= 250)
  FROM meters PARTITION BY tbname
  STREAM_OPTIONS(FORCE_OUTPUT)
  INTO peak_readings
  AS SELECT _twstart AS ts, FIRST(current) AS amps
     FROM %%tbname
     WHERE ts >= _twstart AND ts <= _twend AND voltage > 300;
```

| 同一电表的一次事件 | 默认结果 | 使用 `FORCE_OUTPUT` |
| --- | --- | --- |
| 252、255、249 V | 无行 | 一行，`ts` 为事件起点，`amps` 为 `NULL` |
| 260、301、249 V，301 V 时电流为 12 A | 一行，`amps` 为 12 A | 仍是一行，`amps` 为 12 A |

`FORCE_OUTPUT` 只在已经触发、计算却返回零行时补一行。常量和本次触发已确定的值（如 `_twstart`）保留，其他列填 `NULL`。要写入结果表，第一列还必须能在没有输入行时给出有效时间戳，例如 `_twstart`。对时间窗口流，如果 [IGNORE_NODATA_TRIGGER](../03-processing/01-trigger-events.md#ignore-nodata-trigger) 已跳过一次触发，便不会补行。

## 按需选择计算输入

写时间范围前，先看结束时间代表哪一刻。`INTERVAL(1m)` 的 10:00 窗口不含 10:01:00，要写 `ts < _twend`。如果结束时间就是最后一条要统计的读数，则要写 `ts <= _twend`。

下面的事件窗口以 `meters` 为触发表，按 `tbname` 分组。关窗时计算同一块电表的平均电流，包含触发关窗的那条读数，因此使用 `ts <= _twend`。

```sql
AS SELECT _twstart AS ts, AVG(current) AS avg_current
   FROM %%tbname WHERE ts >= _twstart AND ts <= _twend
```

[流计算性能指南](../05-performance.md)

[查看完整建流语法](../07-reference/01-create-stream.md)

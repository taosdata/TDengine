---
title: "触发源与预过滤"
toc_max_heading_level: 4
---

流里可以出现两个 `FROM`。触发方式后面的 `FROM` 指定 **哪张表的写入能触发计算**。`AS SELECT` 中的 `FROM` 指定 **计算时读取哪些数据**。例如，电机停机时统计前 5 分钟的电流，触发表是设备状态表，计算时读取的是电表读数表。

```sql
[FROM [db_name.]table_name]
```

本地触发表可以是普通表、子表、超级表或虚拟表。系统表、视图和子查询不能用作触发表。多路信号需要按时间配对时，参见 [虚拟表与时间对齐](03-time-align.md)。从其他系统读取数据时，参见 [外部数据源](04-external-sources.md)。

只有 [定时触发](../02-triggers/02-period.md) 可以省略触发表。例如每小时发一次通知，只需按时钟触发。如果要按电表分组，或用 `%%trows` 取得两次定时触发之间写入的读数，仍需指定触发表。

## PRE_FILTER {#pre-filter}

默认情况下，触发表的所有读数都进入触发判断。指定 `STREAM_OPTIONS(PRE_FILTER(expr))` 后，只有条件为真的行参与判断。`expr` 可以使用列、标签、常量以及标量和逻辑运算，不能包含子查询。

实时处理时，被过滤的行不会推进窗口。建流时若启用了历史计算，单层 `INTERVAL` 和独立的 `SLIDING` 仍会使用这些行的时间戳来确定[回填的结束时间](../03-processing/04-history.md#history-boundary)。

先判断一条记录能否影响窗口，再决定在哪里过滤。

| 需求 | 条件放在哪里 |
| --- | --- |
| 自检读数不能推进窗口 | `PRE_FILTER(voltage > 0)` |
| 读数可以关窗，但不应参与平均值 | 在计算查询中读原表，用 `WHERE` 排除该行 |
| 所有结果都要保存，只通知平均电流大于 20 A 的窗口 | `NOTIFY ... WHERE avg_current > 20` |

例如，电压高于 250 V 时开窗，降到 250 V 或以下时关窗。若加上 `PRE_FILTER(voltage > 250)`，恢复正常的读数也会被过滤，`END WITH voltage <= 250` 就无法关窗。应保留恢复读数，在[事件窗口](../02-triggers/07-event.md)中分别写出开始和结束条件。

## 剔除传感器自检时的读数 {#valid-readings}

本例的电表在自检时把 `voltage` 记为 0，电流值也不可信。按这类电表的上报约定，只有电压大于 0 的读数才能推动窗口前进，也只有这些读数参与每分钟平均电流的计算。

```sql
CREATE STREAM meter_valid_current INTERVAL(1m)
  FROM meters PARTITION BY tbname
  STREAM_OPTIONS(PRE_FILTER(voltage > 0))
  INTO valid_readings
  AS SELECT _twstart AS ts, AVG(current) AS avg_current
     FROM %%tbname
     WHERE ts >= _twstart AND ts < _twend
       AND voltage > 0;
```

`voltage > 0` 在这里有两个作用。`PRE_FILTER` 在判断窗口前排除自检读数，`WHERE` 在查询原表时排除自检读数。如果只要求平均值不含自检读数，保留 `WHERE` 即可。

| 时间 | 电压 | 电流 | 是否参加 10:00 的计算 |
| --- | --- | --- | --- |
| 10:00:10 | 230 V | 8 A | 参加 |
| 10:00:20 | 0 V | 40 A | 在判断窗口前排除 |
| 10:00:40 | 235 V | 12 A | 参加 |
| 10:01:00 | 240 V | 20 A | 关闭上一窗口，进入下一分钟 |

`valid_readings` 在 10:00 对应的行中记录 10 A。若只去掉查询中的 `AND voltage > 0`，原表中的 40 A 也会参与计算，平均值变为 20 A。参见 [计算查询与数据范围](../04-results/01-calculation.md#input-after-filter)。

## 按列选择触发数据源 {#source-columns}

看板要在同一张虚拟表中查看电表读数和每分钟的均值。原始读数来自 `d1`，均值来自流写入的 `report_vm1`。只希望采样推进窗口，怎样避免报表写回后又触发自己？

从 `v3.4.5.0` 起，可以在 `INTERVAL` 或独立的 `SLIDING` 中指定虚拟列。**列名用来找到驱动窗口的实体表。** 以下示例使用 `test.meters` 的子表 `d1`。因为虚拟子表需要引用报表列，先创建结果子表，再把它和 `d1` 的列映射到 `vm1`。

![current 和 voltage 来自 d1，写入 d1 可以推进窗口。报表的均值可在 vm1 中读取，写回报表不会再次触发。](../../assets/stream-trigger-sources.svg)

```sql
USE test;

CREATE STABLE current_minutes (ts TIMESTAMP, avg_current DOUBLE)
  TAGS (tag_tbname VARCHAR(270));
CREATE TABLE report_vm1 USING current_minutes TAGS ('vm1');

CREATE STABLE meter_views (ts TIMESTAMP, current FLOAT, voltage INT, minute_avg DOUBLE)
  TAGS (device INT) VIRTUAL 1;
CREATE VTABLE vm1 (
  current FROM test.d1.current,
  voltage FROM test.d1.voltage,
  minute_avg FROM test.report_vm1.avg_current
) USING meter_views TAGS (1);

CREATE STREAM meter_minute_view INTERVAL(1m, current)
  FROM meter_views PARTITION BY tbname
  STREAM_OPTIONS(IGNORE_NODATA_TRIGGER)
  INTO current_minutes OUTPUT_SUBTABLE(CONCAT('report_', tbname))
  AS SELECT _twstart AS ts, AVG(current) AS avg_current
     FROM %%tbname WHERE ts >= _twstart AND ts < _twend;
```

`INTERVAL(1m, current)` 在 `vm1` 上找到 `current` 引用的 `d1`。等流进入 `Running` 状态后，按下表的顺序写入，观察第一个窗口。

| 写入 | 对 `vm1` 分组的影响 |
| --- | --- |
| `d1` 在 10:00:10 和 10:00:40 写入 8 A、12 A | 收集到两条电流读数 |
| `d1` 在 10:01:00 只写电压 | 即使 `current` 为 `NULL`，也能关闭上一分钟，流写出 (8 + 12) ÷ 2 = 10 A |
| 流将 10 A 写到 `report_vm1`，时间为 10:00:00 | 从 `vm1.minute_avg` 能读到 10 A，这次写入不会推进窗口，也不会触发乱序重算 |

要复现上表，可在测试库选择一段没有其他数据的时间。写入后等流完成计算，再查询 `vm1`，10:00:00 这一行的 `minute_avg` 应为 10。

```sql
INSERT INTO d1 (ts, current) VALUES
  ('2026-01-01 10:00:10', 8) ('2026-01-01 10:00:40', 12);
INSERT INTO d1 (ts, voltage) VALUES ('2026-01-01 10:01:00', 240);

SELECT ts, minute_avg FROM vm1
WHERE ts = '2026-01-01 10:00:00';
```

### 列清单、行过滤和计算范围

- 触发表必须是虚拟超级表，且分组键只能是 `tbname`。每张虚拟子表都按自己的列映射选择实体表。只能写普通数据列名，不能写主时间戳、标签或表达式。嵌套窗口和外部数据源不支持此参数。
- 列名写在时长及可选偏移量之后。例如 `SLIDING(5m, current)`。搭配时间窗口时写成 `INTERVAL(1h, 10m, current, voltage) SLIDING(5m)`。若两列都来自 `d1`，同一次写入只判断一次。省略清单时沿用默认的触发规则。
- 要求电流非空才推进窗口时，另加 `PRE_FILTER(current IS NOT NULL)`。列清单不限制查询能读取的列，`FROM %%tbname` 仍可读到 `minute_avg`。
- 自动回填的时间范围取决于选中的实体表。[手动重算](../06-operations/03-manual-recalculation.md)和 [DELETE_RECALC](../03-processing/03-updates-deletes.md) 仍按各自规则执行。

[事件通知](../04-results/04-notifications.md)

[查看完整建流语法](../07-reference/01-create-stream.md)

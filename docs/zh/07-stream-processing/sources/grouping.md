---
title: "触发分组与层级汇总"
sidebar_position: 2
toc_max_heading_level: 4
---

一条流就能为每块电表分别计算。`PARTITION BY` 把触发表的读数分给各组，每组独立判断何时触发。两块电表的上报进度不同时，一块电表可以已经生成报表，另一块仍在等下一条读数。

按组写入时，默认每组有自己的结果子表。多个分组也可以共用一张子表，此时应检查同一时刻的结果是否会互相覆盖。参见 [结果表与输出子表](../results/output-tables.md)。

## 触发分组

以下限制针对本地超级表。普通表只有一个输入序列。

| 触发方式 | 分组选择 |
| --- | --- |
| `PERIOD`、独立 `SLIDING`、`INTERVAL`、`SESSION` | 可按子表、标签、层级路径分组，也可以不分组。不分组时所有读数一起判断触发。 |
| `STATE_WINDOW`、`EVENT_WINDOW`、`COUNT_WINDOW` | `PARTITION BY` 必须包含 `tbname`，避免把不同设备的状态、事件或计数混在一起。 |
| 嵌套 `WINDOW` | 需要同时满足[各层的限制](../triggers/nested.md)。 |

`PARTITION BY` 支持 `tbname` 和标签，可以列出多项。按 `groupId, location` 分组时，两个标签都相同的读数才属于一组。不能直接按 `current` 等普通数据列分组。

```sql
[PARTITION BY group_expression [column_alias] [, ...]]
```

分组表达式可以使用标签，例如 `PARTITION BY SUBSTR(location, 1, 2)`。别名直接写在表达式之后，如 `PARTITION BY groupId workshop`，不加 `AS`。

要按路径逐级汇总，可改用 `ROLLUP BY`。它只接受一个标签列，与 `PARTITION BY` 互斥。

```sql
[ROLLUP BY tag_name]
```

`ROLLUP BY` 用于标签值包含层级路径的场景，例如 `factory.workshop.line`。系统使用固定分隔符 `.` 将 `tag_name` 的字符串值展开为从根到当前节点的所有路径前缀，每个路径前缀都是一个独立的触发分组。例如标签值为 `A.B.C` 时，会展开为 `A`、`A.B`、`A.B.C` 三个分组；该子表的数据同时参与这三个分组的触发和计算。父级分组的数据集合包含本级路径以及所有后代路径的子表数据。

使用说明：

- `tag_name` 必须是触发超级表或虚拟超级表上的 `VARCHAR` 或 `NCHAR` 类型标签列。
- `ROLLUP BY` 支持 `PERIOD`、`SLIDING`、`INTERVAL`、`SESSION` 四类触发；不支持状态窗口、事件窗口和计数窗口。
- 使用 `ROLLUP BY` 时必须显式指定 `FROM <table_name>`，即使触发类型为 `PERIOD`。
- 标签值为 `NULL` 或空字符串时，不产生 rollup 分组，不触发、不计算。
- 标签值不能包含前导分隔符、尾随分隔符、连续分隔符、空路径段、控制字符或路径段首尾空白。检测到非法路径时，流进入错误状态。
- 被 `ROLLUP BY` 引用的标签列不允许修改、删除或重命名；删除源子表不会删除已经生成的输出子表。

## 按电表算，还是按车间算？ {#meter-or-shop}

假设 `groupId` 表示车间编号，`d1` 和 `d2` 都在 1 号车间。10:00 这一分钟，`d1` 在第 10 秒和第 40 秒上报 8 A 和 12 A，`d2` 在第 20 秒上报 40 A。两块电表随后都在 10:01:00 上报了下一条读数。

| 报表想看什么 | 分组写法 | 10:00 这一分钟的结果 |
| --- | --- | --- |
| 每台设备的平均电流 | `PARTITION BY tbname` | 两行。`d1` 为 10 A，`d2` 为 40 A。 |
| 每个车间全部采样的平均电流 | `PARTITION BY groupId` | 一行。1 号车间为 (8 + 12 + 40) ÷ 3 = 20 A。 |
| 整个工厂全部采样的平均电流 | 省略分组 | 一行。其他车间如果也有数据，会一起参与计算。 |

按车间汇总时，`%%1` 代表第一个分组项 `groupId` 的当前值。假设每块电表都有车间编号，先建流再写入上述读数。计算查询要限定车间和时间，只写时间条件会把其他车间也算进去。

```sql
CREATE STREAM shop_current_1m INTERVAL(1m)
  FROM meters PARTITION BY groupId INTO shop_report
  AS SELECT _twstart AS minute_start, AVG(current) AS avg_current
     FROM meters
     WHERE groupId = %%1 AND ts >= _twstart AND ts < _twend;
```

这里每条采样各占一份权重。若先对每台设备求平均，再让每台设备各占一份权重，结果为 (10 + 40) ÷ 2 = 25 A。采样频率不同的设备混合统计时，要先确认报表需要哪一种均值。

按设备汇总时，`%%tbname` 直接指向一块电表的子表。按车间汇总时，一个分组可以包含多块电表，不能用单张子表代替整个车间。

分组还影响关窗时间。若只有 `d1` 上报了 10:01:00 的读数，按电表分组时，`d2` 自己的 10:00 窗口还在等待。按车间分组时，这条读数已经推进了整个 1 号车间的采样时间。

<details>
<summary>用两块电表复现 10 A、40 A 和 20 A 三个结果</summary>

在有可用 snode 的集群上，用一个尚未使用的示例库名。这里的 `meters` 与快速入门同名同结构，数据与已有的 `test` 库分开。

```sql
CREATE DATABASE stream_group_demo PRECISION 'ms' KEEP 3650;
USE stream_group_demo;

CREATE STABLE meters (ts TIMESTAMP, current FLOAT, voltage INT, phase FLOAT)
  TAGS (groupId INT, location BINARY(24));
CREATE TABLE d1 USING meters TAGS (1, 'A.Shop1.Line1');
CREATE TABLE d2 USING meters TAGS (1, 'A.Shop1.Line2');

CREATE STREAM device_current_1m INTERVAL(1m)
  FROM meters PARTITION BY tbname INTO device_report
  AS SELECT _twstart AS minute_start, AVG(current) AS avg_current
     FROM %%tbname
     WHERE ts >= _twstart AND ts < _twend;

CREATE STREAM shop_current_1m INTERVAL(1m)
  FROM meters PARTITION BY groupId INTO shop_report
  AS SELECT _twstart AS minute_start, AVG(current) AS avg_current
     FROM meters
     WHERE groupId = %%1 AND ts >= _twstart AND ts < _twend;

SELECT stream_name, status FROM information_schema.ins_streams
WHERE db_name = 'stream_group_demo';
```

确认两个流都显示 `Running` 后再写入。只运行一次下面的写入语句，避免把重复写入当成新的采样。

```sql
INSERT INTO d1 VALUES ('2026-01-01 10:00:10', 8, 230, 0.4)
                      ('2026-01-01 10:00:40', 12, 235, 0.4);
INSERT INTO d2 VALUES ('2026-01-01 10:00:20', 40, 232, 0.4);
INSERT INTO d1 VALUES ('2026-01-01 10:01:00', 20, 240, 0.4);
INSERT INTO d2 VALUES ('2026-01-01 10:01:00', 22, 240, 0.4);
```

分别查两张结果表。流异步写入结果，若暂时为空，稍后重试查询即可。第一张表按电表返回 10 A 和 40 A，第二张表按车间返回 20 A。

```sql
SELECT tag_tbname, avg_current FROM device_report
WHERE minute_start = '2026-01-01 10:00:00' ORDER BY tag_tbname;

SELECT groupId, avg_current FROM shop_report
WHERE minute_start = '2026-01-01 10:00:00';
```

</details>

## 按地点层级汇总电流

- `meters` 超级表的 `location` 标签使用 `.` 表示位置层级。每小时计算各层级节点的平均电流。若某个子表的 `location = 'A.Shop1.Line1'`，该子表的数据会同时参与 `A`、`A.Shop1` 和 `A.Shop1.Line1` 三个分组。

```sql
CREATE STREAM rollup_avg_current
  INTERVAL(1h)
  FROM meters
  ROLLUP BY location
  INTO rollup_avg
    OUTPUT_SUBTABLE(CONCAT(REPLACE(%%1, '.', '_'), '_avg'))
    TAGS (location VARCHAR(256) AS %%1, node_name VARCHAR(64) AS %%rollup_tag)
  AS
    SELECT
      _twstart AS hour_start,
      AVG(current) AS avg_current,
      _trollup_tbcount AS meter_count
    FROM %%trows;
```

这里用 `%%trows` 一起读取当前路径和所有下级路径的触发数据。只查 `location = %%1` 会漏掉下级产线的读数。

这是一个独立的小时报表示例。假设这个小时只有 8、12、40 A 三条读数，`d1` 的位置为 `A.Shop1.Line1`，`d2` 为 `A.Shop1.Line2`，两块电表在下一个整点继续上报。两条路径共享工厂和车间，结果只有 4 个分组。

![1 号产线的电表上报 8 和 12 A，2 号产线上报 40 A。车间和工厂都汇总三条读数，各得到 20 A。](../../assets/stream-rollup-groups.svg)

查询某个层级时，用完整路径区分不同车间里同名的产线。

```sql
SELECT tbname, location, node_name, meter_count, avg_current
FROM rollup_avg WHERE location = 'A.Shop1'
ORDER BY hour_start DESC LIMIT 1;
```

该小时对应 `A_Shop1_avg` 子表。`%%1` 得到完整路径 `A.Shop1`，`%%rollup_tag` 得到末级名称 `Shop1`。`meter_count` 为 2，表示关联了两张源子表，实际参与求均值的读数有 3 条。

示例位置的每一段只含字母和数字。`REPLACE` 把路径中的点替换成下划线后再拼接子表名。若路径段本身可能含下划线，`A.B_C` 与 `A_B.C` 会生成相同名称。此时可省略 `OUTPUT_SUBTABLE`，由系统生成子表名，保留 `location` 标签供查询。

[查看完整建流语法](../reference/create-stream.md)

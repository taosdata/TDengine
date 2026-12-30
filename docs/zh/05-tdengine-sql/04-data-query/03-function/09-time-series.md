---
sidebar_label: 时序计算函数
title: 时序计算函数
description: 序列分析、时序特殊聚合与插值函数的语法与使用说明
---

## 序列分析函数

序列分析函数均为 **集合函数**，也均为 **管道函数**，按输入行序对序列进行逐行变换或滑动计算。

当输入结果集中不存在任何 `TIMESTAMP` 类型列时，`DIFF`、`CSUM`、`MAVG`、`STATECOUNT`、`LAG`、`LEAD`、`FILL_FORWARD` 支持按上游查询算子的输入行序执行。如果需要稳定的行序结果，应在子查询中显式使用 `ORDER BY`；否则行序由执行计划的自然输出顺序决定，不保证跨执行、跨版本或跨数据分布稳定。

### CSUM

```sql
CSUM(expr)
CSUM(expr) OVER(window_spec)
```

**函数分类**：管道集合函数。

**窗口用法**：`CSUM(expr) OVER(window_spec)` 必须在窗口中指定 `ORDER BY`，在每个窗口分区内独立累加。仅支持 `ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW` 帧；省略帧时自动使用该帧。`window_spec` 的完整语法和限制见 [窗口函数](../07-window-function.md)。以下说明适用于不带 `OVER` 的调用。

**功能说明**：累加和（Cumulative sum），忽略 NULL 值。

与 `PARTITION BY` 一起使用时，`CSUM` 在每个分区中独立累加，累加状态不会跨分区延续。分区内按照有效时间线顺序累加；如果输入中不存在 `TIMESTAMP` 类型列，则按照上游输入行序累加。需要稳定行序时，应在子查询中显式使用 `ORDER BY`。

例如，以下查询分别计算每个子表的电流累加值。查询允许时，分区表达式也可以是标签或普通列。

```sql
SELECT
  tbname,
  ts,
  CSUM(current) AS cumulative_current
FROM meters
PARTITION BY tbname
ORDER BY tbname, ts;
```

**返回结果类型**：输入列如果是整数类型返回值为长整型（bigint），浮点数返回值为双精度浮点数（double）。无符号整数类型返回值为无符号长整型（unsigned bigint）。

**适用数据类型**：数值类型。

**嵌套子查询支持**：适用于内层查询和外层查询。

**适用于**：表和超级表。

**使用说明**

- 不支持 +、-、*、/ 运算，如 csum(col1) + csum(col2)。
- 不能与聚合（Aggregation）函数一起使用。该函数可以应用在普通表和超级表上。
- 当有效时间线为自选时间线时，csum 不依赖时间值，按行顺序累积，结果有意义。对真正的（非 NULL）重复时间戳仍报错；NULL 时间行不参与重复时间戳判断。
- 当输入结果集中不存在任何 `TIMESTAMP` 类型列时，`CSUM` 按输入行序累积。

**示例**

```sql
taos> SELECT ts, current, CSUM(current) FROM power.d001;
           ts            |  current  |  csum(current)  |
=========================================================
 2018-10-03 14:38:05.000 |    10.200 |          10.200 |
 2018-10-03 14:38:15.000 |    10.300 |          20.500 |
 2018-10-03 14:38:25.000 |    10.400 |          30.900 |
Query OK, 3 row(s) in set
```

### DERIVATIVE

```sql
DERIVATIVE(expr, time_interval, ignore_negative)

ignore_negative: {
    0
  | 1
}
```

**函数分类**：管道集合函数。

**功能说明**：统计表中某列数值的单位变化率。其中单位时间区间的长度可以通过 time_interval 参数指定，最小可以是 1 秒（1s）；ignore_negative 参数的值可以是 0 或 1，为 1 时表示忽略负值。对于存在复合主键的表的查询，若时间戳相同的数据存在多条，则只有对应的复合主键最小的数据参与运算。

**返回结果类型**：`DOUBLE`。

**适用数据类型**：数值类型。

**适用于**：表和超级表。

**使用说明**

- 可以与选择相关联的列一起使用。例如 `select \_rowts, DERIVATIVE(col1, 1s, 1) from tb1`。
- 当有效时间线为自选时间线时，遇到重复时间戳行输出 NULL（避免除以零），不更新前值；遇到 NULL 时间行也输出 NULL。输出行数始终保持 N-1。
- 当有效时间线乱序时，derivative 仍可执行，但由于时间差正负交替，斜率结果无物理意义。用户应通过 `ORDER BY` 保证时间线有序。
- 在 `CREATE STREAM ... AS SELECT` 中，`time_interval` 可以直接引用原生测点的 Tag，例如 `DERIVATIVE(current, rate_interval, 0)`。超级表触发须按 `tbname` 分区；固定子表触发可省略分区。支持 `%%tbname`、`%%trows` 及原样透传 Tag 的单源子查询，普通 `SELECT` 不支持 Tag 参数。第二参数不接受普通列或 Tag 计算表达式，`ignore_negative` 仍须为字面量 `0` 或 `1`。
- 字符串 Tag（`VARCHAR`、`BINARY`、`NCHAR`）使用带单位的正整数时长，支持 `b`、`u`、`a`、`s`、`m`、`h`、`d`、`w`；整型 Tag 使用源数据库精度下的时间刻度。时长须至少为 1 秒，能以源精度准确表示，且换算后不超过 `INT64_MAX`。时间单位不改变窗口宽度：相同输入使用 `'2s'` 的结果为使用 `'1s'` 时的两倍。
- Tag 参数适用于单层 `INTERVAL`、`SESSION`、`COUNT_WINDOW`、`STATE_WINDOW` 和 `EVENT_WINDOW`，不适用于父子窗口、多个 START 条件、`PERIOD` 或纯 `SLIDING`。非法 Tag 值使引用它的变化率结果为 NULL，其他合法结果列和测点继续计算。未显式作为分区键的时间间隔 Tag 可通过 `SET TAG` 修改，后续计算采用生效后的值；修改本身不主动重算历史结果。活跃流引用的时间间隔 Tag 不能直接删除。

**示例**

```sql
taos> SELECT ts, current, DERIVATIVE(current, 1s, 0) FROM power.d001;
           ts            |  current  |  derivative(current, 1s, 0)  |
======================================================================
 2018-10-03 14:38:15.000 |    10.300 |                       0.010 |
 2018-10-03 14:38:25.000 |    10.400 |                       0.010 |
Query OK, 2 row(s) in set
```

### DIFF

```sql
DIFF(expr [, ignore_option])

ignore_option: {
    0
  | 1
  | 2
  | 3
}
```

**函数分类**：管道集合函数。

**功能说明**：统计表中特定列与之前行的当前列有效值之差。ignore_option 取值为 0-3，可以不填，默认值为 0。

- `0` 表示 diff 结果不忽略负值不忽略 null 值
- `1` 表示 diff 结果的负值作为 null 值
- `2` 表示 diff 结果不忽略负值但忽略 null 值
- `3` 表示 diff 结果忽略负值且忽略 null 值
- 对于存在复合主键的表的查询，若时间戳相同的数据存在多条，则只有对应的复合主键最小的数据参与运算。

**返回结果类型**：bool、时间戳及整型数值类型均返回 bigint，浮点类型返回 double，若 diff 结果溢出则返回溢出后的值。

**适用数据类型**：数值类型、时间戳和 bool 类型。

**适用于**：表和超级表。

**使用说明**

- diff 是计算本行特定列与同列的前一个有效数据的差值，同列的前一个有效数据：指的是同一列中时间戳较小的最临近的非空值。
- 数值类型 diff 结果为对应的算术差值；时间戳类型根据数据库的时间戳精度进行差值计算；bool 类型计算差值时 true 视为 1，false 视为 0。
- 如当前行数据为 null 或者没有找到同列前一个有效数据时，diff 结果为 null。
- 忽略负值时（ignore_option 设置为 1 或 3），如果 diff 结果为负值，则结果设置为 null，然后根据 null 值过滤规则进行过滤。
- 当 diff 结果发生溢出时，结果是否是 `应该忽略的负值` 取决于逻辑运算结果是正数还是负数，例如 9223372036854775800  - (-9223372036854775806) 的值超出 BIGINT 的范围，diff 结果会显示溢出值 -10，但并不会被作为负值忽略。
- 单个语句中可以使用单个或者多个 diff，并且每个 diff 可以指定相同或不同的 ignore_option，当单个语句中存在多个 diff 时当且仅当某行所有 diff 的结果都为 null，并且 ignore_option 都设置为忽略 null 值，该行才从结果集中剔除。
- 可以选择与相关联的列一起使用。例如 `select _rowts, DIFF() from`。
- 当没有复合主键时，如果不同的子表有相同时间戳的数据，会提示 "Duplicate timestamps not allowed"。
- 当使用复合主键时，不同子表的时间戳和主键组合可能相同，使用哪一行取决于先找到哪一行，这意味着在这种情况下多次运行 diff() 的结果可能会不同。
- 当有效时间线为自选时间线时，遇到重复时间戳行输出 NULL，不更新前值（下一非重复行用上一有效行计算）；遇到 NULL 时间行也输出 NULL。输出行数始终保持 N-1。
- 当输入结果集中不存在任何 `TIMESTAMP` 类型列时，`DIFF` 按输入行序计算相邻行差值，输出行数仍为 N-1。

**示例**

```sql
taos> SELECT ts, current, DIFF(current) FROM power.d001;
           ts            |  current  |   diff(current)   |
==========================================================
 2018-10-03 14:38:05.000 |    10.200 |              NULL |
 2018-10-03 14:38:15.000 |    10.300 |             0.100 |
 2018-10-03 14:38:25.000 |    10.400 |             0.100 |
Query OK, 3 row(s) in set
```

### FILL_FORWARD

```sql
FILL_FORWARD(expr)
```

**函数分类**：管道集合函数。

**功能说明**：遇到空值时使用上一个非空值，如果之前的数据均为空值，则保持空值不变。

**返回结果类型**：与输入类型一致。

**适用数据类型**：数值类型，字符串类型。

**适用于**：表和超级表。

**使用说明**

- 支持 +、-、*、/ 运算，如 fill_forward(col1) + fill_forward(col2);
- 当输入结果集中不存在任何 `TIMESTAMP` 类型列时，`FILL_FORWARD` 按输入行序使用前一个非 NULL 值填充。

**示例**

```sql
-- 准备测试数据
taos> CREATE TABLE fill_demo (ts TIMESTAMP, f1 INT, f2 FLOAT);
Query OK, 0 row(s) affected

taos> INSERT INTO fill_demo VALUES
      ('2025-12-02 01:01:01', 1, 2.0) ('2025-12-02 01:01:02', NULL, 4.0)
      ('2025-12-02 01:01:03', 5, NULL) ('2025-12-02 01:01:04', 7, 8.0);
Query OK, 4 row(s) affected

taos> SELECT
        _rowts,
        f1,
        f2,
        FILL_FORWARD(f1),
        FILL_FORWARD(f2),
        FILL_FORWARD(f1) * FILL_FORWARD(f2)
      FROM fill_demo;
         _rowts          |     f1      |          f2          | fill_forward(f1) |   fill_forward(f2)   | fill_forward(f1) * fill_forward(f2) |
===============================================================================================================================================
 2025-12-02 01:01:01.000 |           1 |                    2 |                1 |                    2 |                                   2 |
 2025-12-02 01:01:02.000 | NULL        |                    4 |                1 |                    4 |                                   4 |
 2025-12-02 01:01:03.000 |           5 | NULL                 |                5 |                    4 |                                  20 |
 2025-12-02 01:01:04.000 |           7 |                    8 |                7 |                    8 |                                  56 |
Query OK, 4 row(s) in set
```

### LAG

```sql
LAG(expr, offset[, default_val])
```

**函数分类**：管道集合函数。

**功能说明**：返回当前行之前第 `offset` 行的 `expr` 值。

**返回结果类型**：与 `expr` 的数据类型一致。

**适用数据类型**：全部数据类型。

**适用于**：表和超级表。

**使用说明**

- `offset` 必须为大于 0 的整数。作为 SQL 标准窗口函数配合 `OVER` 子句使用时，`offset` 可以为 0，表示当前行，详见 [窗口函数](../07-window-function.md#取值类窗口函数)。
- `default_val` 可选；当目标行不存在时返回该值，未指定时返回 `NULL`。
- `default_val` 需要与 `expr` 类型兼容。
- `LAG` 按输入结果集的行序计算；可以结合 `ORDER BY` 改变计算顺序。
- 当输入结果集中不存在任何 `TIMESTAMP` 类型列时，`LAG` 仍按输入行序取前第 `offset` 行。
- 支持与 `_rowts`、`tbname`、标签列等一起查询，也支持在子查询和 `PARTITION BY` 场景中使用。
- 与窗口一起使用时，`LAG` 仅在当前窗口内部按窗口内结果顺序计算，不会跨窗口继承上一窗口的状态。

**示例**

```sql
taos> SELECT ts, current, LAG(current, 1) FROM power.d001;
           ts            |  current  |  lag(current, 1)  |
==========================================================
 2018-10-03 14:38:05.000 |    10.200 |              NULL |
 2018-10-03 14:38:15.000 |    10.300 |            10.200 |
 2018-10-03 14:38:25.000 |    10.400 |            10.300 |
Query OK, 3 row(s) in set
```

### LEAD

```sql
LEAD(expr, offset[, default_val])
```

**函数分类**：管道集合函数。

**功能说明**：返回当前行之后第 `offset` 行的 `expr` 值。

**返回结果类型**：与 `expr` 的数据类型一致。

**适用数据类型**：全部数据类型。

**适用于**：表和超级表。

**使用说明**

- `offset` 必须为大于 0 的整数。作为 SQL 标准窗口函数配合 `OVER` 子句使用时，`offset` 可以为 0，表示当前行，详见 [窗口函数](../07-window-function.md#取值类窗口函数)。
- `default_val` 可选；当目标行不存在时返回该值，未指定时返回 `NULL`。
- `default_val` 需要与 `expr` 类型兼容。
- `LEAD` 按输入结果集的行序计算；可以结合 `ORDER BY` 改变计算顺序。
- 当输入结果集中不存在任何 `TIMESTAMP` 类型列时，`LEAD` 仍按输入行序取后第 `offset` 行。
- 支持与 `_rowts`、`tbname`、标签列等一起查询，也支持在子查询和 `PARTITION BY` 场景中使用。
- 与窗口一起使用时，`LEAD` 仅在当前窗口内部按窗口内结果顺序计算，不会跨窗口读取下一窗口的数据。

**示例**

```sql
taos> SELECT ts, current, LEAD(current, 1) FROM power.d001;
           ts            |  current  |  lead(current, 1)  |
===========================================================
 2018-10-03 14:38:05.000 |    10.200 |             10.300 |
 2018-10-03 14:38:15.000 |    10.300 |             10.400 |
 2018-10-03 14:38:25.000 |    10.400 |               NULL |
Query OK, 3 row(s) in set
```

### MAVG

```sql
MAVG(expr, k)
```

**函数分类**：管道集合函数。

**功能说明**：计算连续 k 个值的移动平均数（moving average）。如果输入行数小于 k，则无结果输出。参数 k 的合法输入范围是 1≤ k ≤ 1000。

**返回结果类型**：`DOUBLE`。

**适用数据类型**：数值类型。

**嵌套子查询支持**：适用于内层查询和外层查询。

**适用于**：表和超级表。

**使用说明**

- 不支持 +、-、*、/ 运算，如 mavg(col1, k1) + mavg(col2, k1);
- 只能与普通列，选择（Selection）、投影（Projection）函数一起使用，不能与聚合（Aggregation）函数一起使用；
- 当输入结果集中不存在任何 `TIMESTAMP` 类型列时，`MAVG` 按输入行序滑动计算移动平均。
- 与窗口一起使用时，`MAVG` 仅在当前窗口内部按样本顺序计算，不会跨窗口延续上一窗口的样本状态。

**示例**

```sql
taos> SELECT ts, current, MAVG(current, 3) FROM power.d001;
           ts            |  current  |  mavg(current, 3)  |
===========================================================
 2018-10-03 14:38:25.000 |    10.400 |          10.300000 |
 2018-10-03 14:38:35.000 |    10.500 |          10.400000 |
Query OK, 2 row(s) in set
```

### STATECOUNT

```sql
STATECOUNT(expr, oper, val)
```

**函数分类**：管道集合函数。

**功能说明**：返回满足某个条件的连续记录的个数，结果作为新的一列追加在每行后面。条件根据参数计算，如果条件为 true 则加 1，条件为 false 则重置为 -1，如果数据为 NULL，跳过该条数据。

**参数范围**

- oper："LT" (小于)、"GT"（大于）、"LE"（小于等于）、"GE"（大于等于）、"NE"（不等于）、"EQ"（等于），不区分大小写。
- val：数值型

**返回结果类型**：`INT`。EGER。

**适用数据类型**：数值类型。

**嵌套子查询支持**：适用于内层查询和外层查询。

**适用于**：表和超级表。

**使用说明**

- 当输入结果集中不存在任何 `TIMESTAMP` 类型列时，`STATECOUNT` 按输入行序计算连续状态计数。
- 与窗口一起使用时，`STATECOUNT` 仅统计当前窗口内部的连续记录，不会跨窗口累计。

**示例**

```sql
taos> SELECT ts, current, STATECOUNT(current, 'GT', 10.3) FROM power.d001;
           ts            |  current  |  statecount(current, 'gt', 10.3)  |
==========================================================================
 2018-10-03 14:38:15.000 |    10.300 |                      -1 |
 2018-10-03 14:38:25.000 |    10.400 |                       1 |
 2018-10-03 14:38:35.000 |    10.500 |                       2 |
Query OK, 3 row(s) in set
```

### STATEDURATION

```sql
STATEDURATION(expr, oper, val, unit)
```

**函数分类**：管道集合函数。

**功能说明**：返回满足某个条件的连续记录的时间长度，结果作为新的一列追加在每行后面。条件根据参数计算，如果条件为 true 则加上两个记录之间的时间长度（第一个满足条件的记录时间长度记为 0），条件为 false 则重置为 -1，如果数据为 NULL，跳过该条数据。

**参数范围**

- oper：`'LT'` (小于)、`'GT'`（大于）、`'LE'`（小于等于）、`'GE'`（大于等于）、`'NE'`（不等于）、`'EQ'`（等于），不区分大小写，但需要用 `''` 包括。
- val：数值型
- unit：时间长度的单位，可取值时间单位：1b(纳秒)、1u(微秒)、1a(毫秒)、1s(秒)、1m(分)、1h(小时)、1d(天)、1w(周)。如果省略，默认为当前数据库精度。

**返回结果类型**：`INT`。EGER。

**适用数据类型**：数值类型。

**嵌套子查询支持**：不支持应用在子查询上。

**适用于**：表和超级表。

**使用说明**

- 与窗口一起使用时，`STATEDURATION` 仅统计当前窗口内部满足条件的连续时长，不会跨窗口累计。
- 当有效时间线为自选时间线时，NULL 时间行输出 -1（不参与时间差计算）。
- 当有效时间线乱序时，stateduration 仍可执行，但由于时间差可能为负，持续时间结果可能出现负值或方向突变，无物理意义。用户应通过 `ORDER BY` 保证时间线有序。

**示例**

```sql
taos> SELECT ts, current, STATEDURATION(current, 'GT', 10.3, 1s) FROM power.d001;
           ts            |  current  |  stateduration(current, 'gt', 10.3, 1s)  |
==================================================================================
 2018-10-03 14:38:15.000 |    10.300 |                                        -1 |
 2018-10-03 14:38:25.000 |    10.400 |                                         0 |
 2018-10-03 14:38:35.000 |    10.500 |                                        10 |
Query OK, 3 row(s) in set
```

## 时序特殊聚合函数

时序特殊聚合函数均为 **聚合函数**，计算结果依赖输入数据的时间戳分布（如时间权重、时间区间长度或瞬时变化率）。

### ELAPSED

```sql
ELAPSED(ts_primary_key [, time_unit])
```

**函数分类**：聚合函数。

**功能说明**：`elapsed` 函数表达了统计周期内连续的时间长度，和 twa 函数配合使用可以计算统计曲线下的面积。在通过 INTERVAL 子句指定窗口的情况下，统计在给定时间范围内的每个窗口内有数据覆盖的时间范围；如果没有 INTERVAL 子句，则返回整个给定时间范围内的有数据覆盖的时间范围。注意，ELAPSED 返回的并不是时间范围的绝对值，而是绝对值除以 time_unit 所得到的单位个数。

**返回结果类型**：`DOUBLE`。

**适用数据类型**：TIMESTAMP。

**适用于**：表、超级表、嵌套查询的外层查询。

**说明**

- `ts_primary_key` 参数可以是主键列，也可以是子查询输出的普通 TIMESTAMP 列。当子查询未输出主键列时，elapsed 可以使用自选时间线列（输出 schema 中第一个 TIMESTAMP 列）作为参数。
- elapsed 可以指定与当前有效时间线不同的 TIMESTAMP 列作为参数，此时 elapsed 按指定列计算时间跨度，不影响同一查询中其他函数的时间线选择。
- 返回值的时间单位由 `time_unit` 参数指定，最小是数据库的时间分辨率。`time_unit` 参数未指定时，以数据库的时间分辨率为时间单位。支持的时间单位 `time_unit` 如下：1b(纳秒)、1u(微秒)、1a(毫秒)、1s(秒)、1m(分)、1h(小时)、1d(天)、1w(周)。
- 可以和 interval 组合使用，返回每个时间窗口的时间戳差值。需要特别注意的是，除第一个时间窗口和最后一个时间窗口外，中间窗口的时间戳差值均为窗口长度。
- order by asc/desc 不影响差值的计算结果。
- 对于超级表，需要和 group by tbname 子句组合使用，不可以直接使用。
- 对于普通表，不支持和 group by 子句组合使用。
- 对于嵌套查询，当内层查询输出 TIMESTAMP 列时，elapsed 可以使用该列作为参数。如果内层查询未输出任何 TIMESTAMP 列，则 elapsed 无法使用。
- 当有效时间线为乱序自选时间线时，elapsed 的结果取决于输入行顺序中首末行的时间差，可能不等于实际时间跨度。用户应通过 `ORDER BY` 保证时间线有序。
- 不支持与 leastsquares、diff、derivative、top、bottom、last_row、interp 等函数混合使用。

**示例**

```sql
taos> SELECT ELAPSED(ts, 1s) FROM power.d001;
   elapsed(ts, 1s)   |
=====================
                  30 |
Query OK, 1 row(s) in set

taos> SELECT _wstart, ELAPSED(ts, 1s) FROM power.d001 INTERVAL(10s);
        _wstart         |  elapsed(ts, 1s)  |
=============================================
 2018-10-03 14:38:00.000 |               10 |
 2018-10-03 14:38:10.000 |               10 |
 2018-10-03 14:38:20.000 |               10 |
Query OK, 3 row(s) in set
```

### IRATE

```sql
IRATE(expr)
```

**函数分类**：聚合函数。

**功能说明**：计算瞬时增长率。使用时间区间中最后两个样本数据来计算瞬时增长速率；如果这两个值呈递减关系，那么只取最后一个数用于计算，而不是使用二者差值。对于存在复合主键的表的查询，若时间戳相同的数据存在多条，则只有对应的复合主键最小的数据参与运算。

**返回结果类型**：`DOUBLE`。

**适用数据类型**：数值类型。

**适用于**：表和超级表。

**使用说明**

- 当有效时间线为自选时间线时，遇到重复时间戳点跳过；所有时间戳相同时返回 0。遇到 NULL 时间行跳过，不参与计算。
- irate 内部按时间值取最大的两个不同时间点计算斜率，不依赖输入行顺序，因此在乱序场景下结果仍有意义。

**示例**

```sql
taos> SELECT IRATE(current) FROM power.d001;
   irate(current)   |
====================
           0.010000 |
Query OK, 1 row(s) in set
```

### TWA

```sql
TWA(expr)
```

**函数分类**：聚合函数。

**功能说明**：时间加权平均函数。统计表中某列在一段时间内的时间加权平均。对于存在复合主键的表的查询，若时间戳相同的数据存在多条，则只有对应的复合主键最小的数据参与运算。

**返回结果类型**：`DOUBLE`。

**适用数据类型**：数值类型。

**适用于**：表和超级表。

**使用说明**

- 当有效时间线为自选时间线时，遇到重复时间戳点跳过（面积贡献为 0）；遇到 NULL 时间行跳过不参与加权计算。
- 当有效时间线乱序时，twa 仍可执行，但由于时间差可能为负导致权重为负，加权平均结果可能偏离真实均值，无物理意义。用户应通过 `ORDER BY` 保证时间线有序。

**示例**

```sql
taos> SELECT TWA(current) FROM power.d001;
    twa(current)     |
=====================
         10.350000  |
Query OK, 1 row(s) in set
```

### TWAVG_LINEAR/TWAVG_LOCF

```sql
TWAVG_LINEAR(expr)
TWAVG_LOCF(expr)
```

**函数分类**：聚合函数。

**版本**：v3.4.3.0。

**功能说明**：时间加权平均函数，即时间积分 `∫v dt` 除以时间跨度。两者区别仅在于相邻两点 `[t0,t1]`（值 `v0→v1`）之间及窗口边界处的取值方式：`TWAVG_LINEAR` 采用线性插值（梯形，`(t1-t0)(v0+v1)/2`），`TWAVG_LOCF` 采用前值保持（LOCF，最近观测值保持不变，矩形 `v0*(t1-t0)`）。`TWAVG_LINEAR` 与 `TWA` 完全等价。

**返回数据类型**：DOUBLE。

**适用数据类型**：数值类型（含 DECIMAL）。

**适用于**：表和超级表。

**使用说明**：

- 支持 `INTERVAL ... FILL` 窗口，`_linear` 在窗口边界做线性插值，`_locf` 在窗口边界保持前一个点的值。
- 单点窗口返回该点自身的值；时间线退化/乱序时的处理与 `TWA` 一致。
- 输入 DECIMAL 类型时按 DOUBLE 参与计算，返回类型仍为 DOUBLE（不同于 `AVG` 保留 DECIMAL 输出）。

### TWSUM_LINEAR/TWSUM_LOCF

```sql
TWSUM_LINEAR(expr [, time_unit])
TWSUM_LOCF(expr [, time_unit])
```

**函数分类**：聚合函数。

**版本**：v3.4.3.0。

**功能说明**：时间加权求和函数，即时间积分 `∫v dt`。`_linear` 使用梯形积分，`_locf` 使用前值保持（矩形）积分。结果带时间量纲：可选参数 `time_unit` 指定输出的时间单位（如 `1s`、`1m`、`1a`），缺省为 1 秒（`1s`）。

**返回数据类型**：DOUBLE。

**适用数据类型**：数值类型（含 DECIMAL）；`time_unit` 为时间单位（`1b`/`1u`/`1a`/`1s`/`1m`/`1h`/`1d`/`1w`），且不得小于数据库时间精度。

**适用于**：表和超级表。

**使用说明**：

- 与 `TWAVG` 不同，`TWSUM` 不除以时间跨度，因此结果随所选 `time_unit` 缩放。
- 单点窗口的时间跨度为 0，返回 0；`INTERVAL ... FILL` 与边界插值行为同 `TWAVG`。
- 输入 DECIMAL 类型时按 DOUBLE 参与计算，返回类型仍为 DOUBLE。

### TWVAR_LINEAR/TWVAR_LOCF

```sql
TWVAR_LINEAR(expr)
TWVAR_LOCF(expr)
```

**函数分类**：聚合函数。

**版本**：v3.4.3.0。

**功能说明**：时间加权总体方差函数，`Var = (1/T)·∫(v-μ)² dt = (1/T)∫v² dt - μ²`，其中 `μ` 为对应的时间加权平均（`TWA`）。`_linear` 每段积分 `∫v²dt = (t1-t0)(v0²+v0v1+v1²)/3`；`_locf` 每段 `∫v²dt = v0²·(t1-t0)`。

**返回数据类型**：DOUBLE。

**适用数据类型**：数值类型（含 DECIMAL）。

**适用于**：表和超级表。

**使用说明**：

- 为总体方差（除以总时间跨度 `T`），非样本方差。
- 单点窗口返回 0；`INTERVAL ... FILL` 与边界插值行为同 `TWAVG`。
- 输入 DECIMAL 类型时按 DOUBLE 参与计算，返回类型仍为 DOUBLE。

### BIT_DURATION

```sql
BIT_DURATION(expr [, mask [, flag]])
```

**函数分类**：聚合函数。

**版本**：v3.4.3.7。

**功能说明**：统计整型测点的二进制位持续时长。`mask` 默认值为 `1`，取值范围为 `1` 至 `INT64_MAX`；`flag` 默认值为 `0`。

- `flag=0`：累计掩码状态为非 0 的持续时长。
- `flag=1`：累计掩码状态为 0 的持续时长。
- `flag=2`：返回第一条有效记录到最后一条有效记录的总时长。

**返回数据类型**：BIGINT。

**适用数据类型**：TINYINT、SMALLINT、INT、BIGINT、对应无符号类型和 BOOL。

**适用于**：表和超级表。

**使用说明**：

- 返回值单位为数据库时间精度。
- 时间窗口以 LOCF 方式把窗口左边界之前的上一条有效状态延续到窗口起点。普通非窗口执行计划不提供范围外前驱时，从聚合输入中第一条有效记录开始计算。
- 时间窗口存在右侧边界记录时，以 LOCF 方式把最后状态延续到窗口结束边界；边界掩码直接使用原始整型值计算，不经过浮点转换。窗口、分组和超级表子表之间不共享状态。
- NULL 行会被跳过，不改变前一条有效状态。空表不输出结果行；普通聚合有输入但全为 NULL 时返回 0。窗口有有效前驱时，按窗口边界的状态延续规则计算。
- `flag=2` 仅返回首末有效时间戳差，`mask` 仅为保持参数形式一致而接受，不影响结果；有效记录少于两条时返回 0。
- `mask` 和 `flag` 必须为常量；`mask` 不能为 0，`flag` 只能为 0、1 或 2。浮点、字符串、二进制、JSON 和时间戳输入不支持。
- 输入必须按时间戳升序排列；降序或其他非法时间线会报错。

### VALUE_CHANGES

```sql
VALUE_CHANGES(expr [, ignore_null])

ignore_null: {
    0
  | 1
}
```

**函数分类**：聚合函数。

**版本**：v3.4.3.0。

**功能说明**：统计一列在有效时间线上相邻取值发生变化的次数。沿时间戳升序逐行与前一个参与比较的值比对，不相等则计 1，首行不计数。可选参数 `ignore_null` 控制 NULL 的处理，缺省为 `1`。

- `1`（默认）：忽略 NULL，仅在相邻的两个非空值之间比较，NULL 行透明跳过。
- `0`：NULL 参与比较，非空值↔NULL 视为一次变化，NULL↔NULL 不计为变化。

**返回数据类型**：BIGINT。

**适用数据类型**：全部类型（数值类型、时间戳、BOOL、VARCHAR、NCHAR、VARBINARY、DECIMAL）。

**适用于**：表和超级表。

**使用说明**：

- 首行没有前驱，不计入变化次数；`n` 行至多产生 `n-1` 次变化。
- 相等性比较复用引擎内建的按类型比较：浮点采用 epsilon 容差相等，相邻的 `NaN` 与 `NaN` 视为未变化，`NaN` 与数值互相视为变化；字符串与 VARBINARY 按字节比较；BOOL 按 0/1 比较；DECIMAL 经 DOUBLE 比较。
- 与窗口（`INTERVAL`/`STATE_WINDOW`/`SESSION`/`EVENT_WINDOW`/`COUNT_WINDOW`）一起使用时，各窗口独立计数，窗口首行不与上一窗口末行比较。
- 用于 `PARTITION BY`/`GROUP BY` 时各分组独立计数，不跨分组比较。
- 对于存在复合主键的表的查询，若时间戳相同的数据存在多条，则只有对应的复合主键最小的数据参与运算；无复合主键时遇到重复时间戳会提示 "Duplicate timestamps not allowed"。
- 当有效时间线乱序时报错，应在子查询中通过 `ORDER BY ts` 保证时间线有序后再计算。
- 不能用于系统表。

**举例**：

```sql
taos> SELECT tbname, VALUE_CHANGES(current)
      FROM meters
      PARTITION BY tbname;
             tbname             | value_changes(current) |
==========================================================
 d001                           |                      4 |
 d002                           |                      2 |
 d003                           |                      1 |
Query OK, 3 row(s) in set

taos> SELECT tbname, VALUE_CHANGES(current, 0)
      FROM meters
      PARTITION BY tbname;
             tbname             | value_changes(current, 0) |
============================================================
 d001                           |                         4 |
 d002                           |                         2 |
 d003                           |                         1 |
Query OK, 3 row(s) in set
```

本例数据中 `current` 没有 NULL，因此 `ignore_null` 取 `0` 或 `1` 结果相同；实际行序由执行计划决定，不保证固定。

:::note
直接查询超级表且各子表存在相同时间戳时，会提示 `Duplicate timestamps not allowed`。跨子表统计应使用 `PARTITION BY tbname`，或直接查询单个子表。
:::

### BIT_CHANGES

```sql
BIT_CHANGES(expr [, mask [, flag]])

mask: 非负整型常量，范围为 0 至 INT64_MAX，默认值为 1

flag: {
    0
  | 1
  | 2
}
```

**函数分类**：聚合函数。

**版本**：v3.4.3.0。

**功能说明**：统计整型测点指定二进制位的变化次数。函数先对每行的 `expr` 执行 `expr & mask`，再将当前掩码值与前一个有效行的掩码值比较，并按照 `flag` 统计变化方向。第一行没有前值，不计入结果。

**参数说明**：

- `expr`：必选，支持 `TINYINT`、`SMALLINT`、`INT`、`BIGINT`、对应无符号整型以及 `BOOL`。
- `mask`：可选，必须是整型常量，默认值为 `1`，表示只检查最低位。`mask=0` 时所有掩码结果均为 0，函数返回 0。
- `flag`：可选，必须是常量 `0`、`1` 或 `2`，默认值为 `0`。
  - `0`：统计掩码值从 `0` 变为非 `0` 的变化（0→非 0）。
  - `1`：统计掩码值从非 `0` 变为 `0` 的变化（非 0→0）。
  - `2`：两个方向的变化都统计。

**返回数据类型**：BIGINT。

**适用于**：表和超级表。

**使用说明**：

- NULL/None 行会被跳过，不参与比较，也不会重置前一个有效值。例如 `1, NULL, 0` 在 `flag=2` 下只统计一次变化。
- `n` 行最多产生 `n-1` 次比较；空表不返回结果行，单行或全 NULL 输入返回 0。
- 与 `PARTITION BY` 或 `GROUP BY` 一起使用时，每个分组独立计数，不跨分组比较。
- 与窗口一起使用时，每个窗口独立计数，窗口首行不与上一窗口末行比较。
- `mask` 和 `flag` 必须是常量，不能使用列引用、字符串或浮点表达式。
- 非整型 `expr`、非法 `mask`/`flag` 或系统表输入会报错。

**举例**：

以下示例使用 `meters` 的整型列 `voltage`。若表中有专门的状态位整型列（如 `status_bits`），把 `voltage` 替换为该列即可，也可先用 `CAST(expr AS INT)` 把其它整型转换后传入。

```sql
-- 检查低 4 位，两个方向都统计
taos> SELECT tbname, BIT_CHANGES(voltage, 15, 2)
      FROM meters
      PARTITION BY tbname;
             tbname             | bit_changes(voltage, 15, 2) |
================================================================
 d002                           |                           2 |
 d003                           |                           1 |
 d001                           |                           4 |
Query OK, 3 row(s) in set
```

按时间窗口分别统计：

```sql
-- 每个 10 分钟窗口独立统计
SELECT
  _wstart,
  tbname,
  BIT_CHANGES(voltage, 1, 2) AS low_bit_changes
FROM meters
PARTITION BY tbname
INTERVAL(10m);
```

## 插值函数

### INTERP

```sql
INTERP(expr [, ignore_null_values])

ignore_null_values: {
    0
  | 1
}
```

**函数分类**：集合函数。

**功能说明**：返回指定时间截面上指定列的记录值或插值。`ignore_null_values` 取值可为 `0` 或 `1`：为 `1` 时忽略 `NULL` 值，缺省为 `0`。当 `ignore_null_values` 为 `1` 时，插值会忽略采样数据中的其他 `NULL` 值。

**返回结果类型**：与字段类型相同。

**适用数据类型**：数值类型。

**适用于**：表和超级表。

**使用说明**

- `INTERP` 不能与其他集合函数混用；必须配合 `RANGE` / `EVERY` / `FILL` 子句。
- `INTERP` 用于在指定时间断面获取指定列的记录值，使用时有专用语法（`interp_clause`），详见 [INTERP 子句](../01-query.md#interp-子句)。
- 当指定时间断面不存在符合条件的行数据时，`INTERP` 会根据 [FILL 子句](../01-query.md#fill-子句) 的设定进行插值。
- `INTERP` 作用于超级表时，会将该超级表下所有子表数据按主键列排序后插值；也可搭配 `PARTITION BY tbname`，将结果规约到单条时间线。
- `INTERP` 在 `FILL PREV` / `NEXT` / `NEAR` 时，与窗口查询行为有所不同：寻找相邻有效数据时会受 `ignore_null_values` 影响；若忽略 `NULL`，则不会使用相邻 `NULL` 插值，而是继续向周围寻找非 `NULL` 值。
- `INTERP` 可与伪列 `_irowts` 一起使用，返回插值点对应的时间戳（`v3.0.2.0` 以后支持）。
- `INTERP` 可与伪列 `_isfilled` 一起使用，标识结果是原始记录还是插值结果（`v3.0.3.0` 以后支持）。
- 当有效时间线为自选时间线时，`NULL` 时间行会被跳过，改用非 `NULL` 时间行插值。时间线乱序时 `INTERP` 仍可执行，但因相邻点时间不连续，线性插值结果可能无物理意义。应在子查询中通过 `ORDER BY` 保证时间线有序。
- 仅在 `FILL PREV` / `NEXT` / `NEAR` 模式下可使用伪列 `_irowts_origin`，用于返回插值所用原始数据的时间戳；范围内无值时返回 `NULL`。`_irowts_origin` 自 `v3.3.4.9` 起支持。
- 对带复合主键的表，若存在相同时间戳的数据，仅复合主键最小的那一行参与运算。

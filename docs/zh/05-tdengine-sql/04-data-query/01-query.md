---
sidebar_label: 基础查询
title: 基础查询
description: SELECT 语句语法、常用子句与查询示例
---

## 语法

```sql
SELECT {DATABASE() | CLIENT_VERSION() | SERVER_VERSION() | SERVER_STATUS() | NOW() | TODAY() | TIMEZONE() | CURRENT_USER() | USER() }

SELECT [hints] [DISTINCT] [TAGS] [SCALAR | AGG] select_list
    [from_clause]
    [WHERE condition]
    [partition_by_clause]
    [interp_clause]
    [window_clause]
    [group_by_clause]
    [having_clause]
    [order_by_clause]
    [SLIMIT limit_val [SOFFSET offset_val]]
    [LIMIT limit_val [OFFSET offset_val]]
    [>> export_file]

hints: /*+ [hint_option] ... */

hint_option:
    hint([hint_param_list])

hint:
    BATCH_SCAN | NO_BATCH_SCAN | SORT_FOR_GROUP | PARTITION_FIRST
  | PARA_TABLES_SORT | SMALLDATA_TS_SORT | SMALLDATA_SCAN_SORT
  | FAST_INTERVAL | EX_INTERVAL | INTERVAL_LIMIT | JOIN_ALGO
  | HASH_JOIN | MERGE_JOIN | NO_CONCURRENT_LAST_SCAN
  | NO_DECORRELATE

select_list:
    select_expr [, select_expr] ...

select_expr: {
    *
  | query_name.*
  | [schema_name.] {table_name | view_name} .*
  | t_alias.*
  | expr [[AS] c_alias]
}

from_clause: {
    table_reference [, table_reference] ...
  | table_reference join_clause [, join_clause] ...
}

table_reference:
    table_expr t_alias

table_expr: {
    table_name
  | view_name
  | ( subquery )
  | TEXT(column_list) VALUES (val [, ...]) [(...)] ...
  | FILE('file_path', 'column_list' [, header=true] [, delimiter='char'])
  | TABLE(table_function_call)
}

column_list:
    col_name type_name [, col_name type_name] ...

join_clause: {
    [INNER] JOIN table_reference ON condition
  | {LEFT|RIGHT|FULL} [OUTER] JOIN table_reference ON condition
  | {LEFT|RIGHT} {SEMI|ANTI} JOIN table_reference ON condition
  | CROSS JOIN table_reference
  | {LEFT|RIGHT} ASOF JOIN table_reference [ON condition] [JLIMIT jlimit_num]
  | {LEFT|RIGHT} WINDOW JOIN table_reference [ON condition] WINDOW_OFFSET(start_offset, end_offset) [JLIMIT jlimit_num]
}

window_clause: {
    SESSION(ts_col, tol_val)
    | STATE_WINDOW(state_expr [, state_expr ...]) [EXTEND(extend_val)] [ZEROTH_STATE(zeroth_val [, zeroth_val ...])] [TRUE_FOR(true_for_expr)]
  | INTERVAL(interval_val [, interval_offset]) [SLIDING (sliding_val)] [fill_clause]
  | EXTERNAL_WINDOW((subquery) window_alias) [fill_clause]
  | EVENT_WINDOW START WITH start_trigger_condition END WITH end_trigger_condition [TRUE_FOR(true_for_expr)]
  | COUNT_WINDOW(count_val[, sliding_val][, col_name ...])
}

interp_clause:
    RANGE(ts_val [, ts_val]) EVERY(every_val) fill_clause

fill_clause:
    FILL(fill_mode_and_val) [SURROUND(surrounding_time_val [, fill_vals])]

fill_mode_and_val:
    NONE
  | NULL|NULL_F
  | VALUE|VALUE_F [, fill_vals]
  | PREV|NEXT|NEAR
  | LINEAR

partition_by_clause:
    PARTITION BY partition_by_expr [, partition_by_expr] ...

partition_by_expr:
    {expr | position | c_alias}

group_by_clause:
    GROUP BY group_by_expr [, group_by_expr] ...

group_by_expr:
    {expr | position | c_alias}

having_clause:
    HAVING condition

order_by_clause:
    ORDER BY order_expr [, order_expr] ...

order_expr:
    {expr | position | c_alias} [DESC | ASC] [NULLS FIRST | NULLS LAST]

true_for_expr:
    true_for_arg [, true_for_arg [, true_for_arg]]

true_for_arg: {
    limit_expr
  | START(limit_expr)
  | END(limit_expr)
}

limit_expr: {
    duration_time
  | COUNT count_val
  | duration_time AND COUNT count_val
  | duration_time OR COUNT count_val
}
```

### 部分字段说明

- select_expr: 选择列表达式，可以为常量、列、运算、函数以及它们的混合运算，不支持聚合函数的嵌套。
- from_clause: 指定查询的数据源，可以是单个表（超级表、子表、普通表、虚拟表），也可以是视图或表函数结果，也支持多表关联查询。
- table_reference: 指定单个表（含视图）的名称，可选指定表的别名。
- table_expr: 指定查询数据源，可以为表名、视图名、子查询、表函数结果（`TABLE(...)`），或内联数据源（`TEXT` 或 `FILE`）。详见 [TABLE 表函数数据源](#table-表函数数据源)、[TEXT 内联数据源](#text-内联数据源) 和 [FILE CSV 文件数据源](#file-csv-文件数据源)。
- column_list: `TEXT` 和 `FILE` 共用的列定义语法，每项为 `col_name type_name`。支持 JSON、GEOMETRY、BLOB 之外的其他类型。
- join_clause: 连接查询。普通 JOIN 支持子表、普通表、超级表、虚拟表、表函数结果和子查询。WINDOW JOIN 必须指定 `WINDOW_OFFSET(start_offset, end_offset)`，设置窗口边界相对驱动表主键时间戳的偏移；时间单位见 [时间单位](../01-datatype.md#时间单位)（不支持月/季/年）。`JLIMIT` 限制每行最多匹配的行数，取值范围为 `[0, 1024]`；省略时，ASOF JOIN 默认最多匹配 1 行，WINDOW JOIN 匹配窗口内的全部行。ASOF/WINDOW 的输入限制和详细语法见 [关联查询](05-join.md)。
- window_clause: 指定数据按照窗口进行切分并进行聚合，是时序数据库特色查询。详见 [特色查询](04-distinguished.md)。
  - SESSION: 会话窗口，ts_col 指定时间戳主键列，tol_val 指定时间间隔，正值，时间单位参见 [时间单位](../01-datatype.md#时间单位)（仅支持毫秒至周），如 SESSION(ts, 12s)。
  - STATE_WINDOW: 状态窗口，使用一个或多个状态键划分窗口（从 `v3.4.2.0` 版本开始支持多个状态键）。可以配置 `EXTEND` 参数指定窗口边界扩展策略，配置 `ZEROTH_STATE` 参数指定零状态过滤，配置 `TRUE_FOR` 参数指定窗口过滤条件。
  - INTERVAL: 时间窗口，interval_val 指定窗口大小，sliding_val 指定窗口滑动时间，大小限制在 interval_val 范围内，interval_val 和 sliding_val 时间范围为正值，精度参见 [时间单位](../01-datatype.md#时间单位)，如 interval_val(2d)、SLIDING(1d)。
  - EVENT_WINDOW: 事件窗口，使用 start_trigger_condition、end_trigger_condition 指定开始结束条件，支持任意表达式，可以指定不同的列。可以配置 `TRUE_FOR` 参数指定窗口过滤条件，以及 `start(...)` / `end(...)` 指定开窗/关窗连续满足门限。
  - COUNT_WINDOW: 计数窗口，指定按行数划分窗口，count_val 窗口包含最大行数，范围为[2,2147483647]。sliding_val 窗口滑动数量，范围为[1,count_val]。col_name 在 `v3.3.7.0` 之后开始支持，指定一列或者多列，在 count_window 窗口计数时，窗口中的每行数据，指定列中至少有一列非空，否则该行数据不包含在计数窗口内。如果没有指定 col_name，表示没有限制。
    - EXTERNAL_WINDOW: 外部窗口，窗口的时间范围由子查询显式给出，而非由内建规则自动划分。subquery 的前两列必须为 timestamp 类型，分别表示窗口开始时间和结束时间；第 3 列及之后的列为窗口属性列，可通过 window_alias.column_name 引用。外部查询在每个窗口范围内独立计算聚合结果。支持 PARTITION BY 分组对齐、HAVING 过滤、嵌套调用，以及对空窗口使用 `FILL`。详细说明参见 [特色查询](04-distinguished.md#外部窗口)。
- interp_clause: interp 子句，与 interp 函数搭配使用，指定时间截面的记录值或者插值，可以指定插值的时间范围，输出时间间隔，插值类型。
  - RANGE: 指定单个或者开始结束时间值，结束时间须大于开始时间，ts_val 为标准时间戳类型，surrounding_time_val 可选，指定时间范围，为正值，时间单位参见 [时间单位](../01-datatype.md#时间单位)（不支持月/季/年）。如 ```RANGE('2023-10-01T00:00:00.000')``` 、```RANGE('2023-10-01T00:00:00.000', '2023-10-01T23:59:59.999')```。
  - EVERY: 时间间隔范围，every_val 为正值，时间单位参见 [时间单位](../01-datatype.md#时间单位)（不支持月/季/年），如 EVERY(1s)。
- SCALAR | AGG：窗口查询模式关键字（`v3.4.2.0` 版本开始支持）。当窗口查询的 SELECT 列表中包含列表达式或不定行函数时，自动进入 **窗口投影模式**，每个窗口输出其全部原始行；当 SELECT 列表只包含聚合函数时，进入 **窗口聚合模式**，每个窗口输出一行聚合结果。当 SELECT 列表仅包含伪列、标签列、tbname、常量、分组键（group key）和状态键（state key）时，INTERVAL、SESSION、STATE_WINDOW、EVENT_WINDOW、COUNT_WINDOW 默认选择聚合模式，而 EXTERNAL_WINDOW 默认选择投影模式。此时可使用 `SCALAR` 或 `AGG` 关键字显式指定模式。详见 [特色查询](04-distinguished.md#窗口投影模式)。
- fill_clause: fill 子句，可以与 interp 函数、INTERVAL 窗口或 EXTERNAL_WINDOW 搭配使用，用于指定数据缺失时的数据填充方法。不同上下文支持的模式有所区别。
- group_by_expr: 指定数据分组聚合规则，支持表达式、函数、位置、列、别名。使用位置语法时必须出现在选择列中，如```select ts, current from meters order by ts desc,2```，2 对应 current 列。
- partition_by_expr: 指定数据切片条件，切片内的数据独立进行计算。支持表达式、函数、位置、列、别名。使用位置语法时必须出现在选择列中，如```select current from meters partition by 1```，1 对应 current 列。
- order_expr: 指定输出数据排序规则，默认不排序。支持表达式、函数、位置、列、别名，可以在单列或者多列中每列使用不同的排序规则，可以指定空值排序在前或者在后。
- SLIMIT: 指定输出分片数量，limit_val 指定输出数量，offset_val 指定偏移开始位置，offset_val 可选，二者均为正值。它与 `PARTITION BY`、`GROUP BY` 或由 `HAVING` 产生的隐式分区配合使用。使用 `ORDER BY` 子句时只输出一个分片。
- LIMIT: 指定输出数据数量，limit_val 指定输出数量，offset_val 指定偏移开始位置，offset_val 可选，limit_val 和 offset_val 均为正值。使用 PARTITION BY 子句时控制的是每个分片的数量。

## Hints

Hints 用于控制单条语句的查询优化。当 Hint 不适用于当前查询语句时会被自动忽略，规则如下：

- Hints 语法以 `/*+` 开始，以 `*/` 结束，前后可有空格。
- Hints 只能紧跟在 `SELECT` 关键字之后。
- 每个 Hints 可以包含多个 Hint，Hint 之间以空格分隔；多个 Hint 冲突或相同时，以先出现的为准。
- 当某个 Hint 出错时，出错之前的有效 Hint 仍然生效，当前及之后的 Hint 会被忽略。
- `hint_param_list` 是每个 Hint 的参数，随 Hint 不同而不同。

目前支持的 Hints 如下：

| Hint | 参数 | 说明 | 适用范围 |
| --------------------- | --- | --- | --- |
| `BATCH_SCAN`          | 无 | 采用批量读表方式 | 超级表 `JOIN` 语句 |
| `NO_BATCH_SCAN`       | 无 | 采用顺序读表方式 | 超级表 `JOIN` 语句 |
| `SORT_FOR_GROUP`      | 无 | 采用 sort 方式分组，与 `PARTITION_FIRST` 冲突 | `PARTITION BY` 列表含普通列时 |
| [`PARTITION_FIRST`](#partition_first) | 无 | 先将同一组的记录集中，再计算结果，与 `SORT_FOR_GROUP` 冲突 | 含普通列的 `PARTITION BY`；自 v3.4.3.0 起支持按标签或 `tbname` 分区的状态窗口，自 v3.4.5 起也支持分组键含普通列的简单 `GROUP BY` 和 `PARTITION BY` 聚合。少量组的数据频繁交错时可尝试 |
| `PARA_TABLES_SORT`    | 无 | 超级表按时间戳排序时不使用临时磁盘空间，仅使用内存；子表多、行长大时可能 OOM | 超级表按时间戳排序时 |
| `SMALLDATA_TS_SORT`   | 无 | 超级表按时间戳排序时，查询列长度大于等于 256 但行数不多，可提升性能 | 超级表按时间戳排序时 |
| `SMALLDATA_SCAN_SORT` | 无 | 超级表需要按时间戳有序扫描输出时，用普通表扫描加排序代替表合并扫描；每 vnode 数据量较小时更优。适用于引擎会用表合并扫描产生时间戳有序输出的场景，包括 `ORDER BY ts`，以及会话窗口 `SESSION`、状态窗口 `STATE_WINDOW`（无需显式 `ORDER BY`）；对时间窗口 `INTERVAL`（本身不使用表合并扫描）以及按非时间戳列的 `ORDER BY` 无效 | 小数据量超级表需要时间戳有序时 |
| `SKIP_TSMA`           | 无 | 显式禁用 TSMA 查询优化 | 带聚合函数的查询语句 |
| [`FAST_INTERVAL`](#fast_interval) | 无 | 对符合条件的固定窗口 `INTERVAL` 聚合查询启用 partial 或 merge FAST 执行路径 | 支持无分区、按标签分区、按 `tbname` 及其他标签分区，以及符合条件的 TSMA 改写计划；窗口和分区限制见下文 |
| `EX_INTERVAL`         | 无 | 对符合条件的固定窗口 `INTERVAL` 聚合查询启用 EX 执行路径 | 满足 `FAST_INTERVAL` 的基础窗口条件，且无 `PARTITION BY`、`LIMIT`、`SLIMIT`；查询仅有一个表扫描、所有 vgroup 位于同一 dnode，选择列表仅支持 `_wstart`、`_wend`、`_wduration`、`COUNT`、`SUM` 和 `AVG` 的受限组合 |
| [`INTERVAL_LIMIT`](#interval_limit) | 无 | 对符合条件的 `INTERVAL` 查询按子表裁剪后续扫描，减少获取前几个窗口所需的工作量，默认关闭 | 带正数 `LIMIT`、窗口直接读取 Table Scan 且扫描与窗口输出顺序一致的查询；完整限制见下文 |
| `JOIN_ALGO` | `HASH`、`MERGE` 或 `THETA`，仅一个参数 | 自 `v3.4.3.0` 起支持，指定 JOIN 算法偏好，不适用时回退；详见 [JOIN 算法与 Hint](./05-join.md#join-算法与-hint) | 普通 JOIN |
| `HASH_JOIN` | 无 | 已有写法，对应 `JOIN_ALGO(HASH)` | 普通 JOIN |
| `MERGE_JOIN` | 无 | 自 `v3.4.3.0` 起支持，对应 `JOIN_ALGO(MERGE)` | 普通 JOIN |
| [`NO_CONCURRENT_LAST_SCAN`](#no_concurrent_last_scan) | 无 | 禁用缓存与普通扫描的并发拆分 | 数据库已启用相应的 `cachemodel`，且查询同时包含可使用缓存的 `LAST`/`LAST_ROW` 与需要普通扫描的聚合函数 |
| [`NO_DECORRELATE`](#no_decorrelate) | 无 | 禁用相关标量子查询默认的 JOIN 改写，改为逐行执行 | 最外层 `SELECT` 或其直接包含的相关标量子查询 |

示例：

```sql
SELECT /*+ BATCH_SCAN() */ a.ts
FROM stable1 a, stable2 b
WHERE a.tag0 = b.tag0
  AND a.ts = b.ts;

SELECT
  /*+ SORT_FOR_GROUP() */ COUNT(*),
  c1
FROM stable1
PARTITION BY c1;

SELECT
  /*+ PARTITION_FIRST() */ COUNT(*),
  c1
FROM stable1
GROUP BY c1;

SELECT
  /*+ PARTITION_FIRST() */ gid,
  _wstart,
  COUNT(*)
FROM meters
PARTITION BY gid
STATE_WINDOW(status);

SELECT
  /*+ PARTITION_FIRST() */ category,
  _wstart,
  COUNT(*)
FROM meters
PARTITION BY category
STATE_WINDOW(status);

SELECT /*+ PARA_TABLES_SORT() */ *
FROM stable1
ORDER BY ts;

SELECT /*+ SMALLDATA_TS_SORT() */ *
FROM stable1
ORDER BY ts;

SELECT /*+ SMALLDATA_SCAN_SORT() */ *
FROM stable1
ORDER BY ts;

SELECT
  /*+ FAST_INTERVAL() */ _wstart,
  COUNT(*),
  SUM(c1)
FROM stable1
WHERE ts >= '2024-01-01 00:00:00'
  AND ts < '2024-01-01 01:00:00'
INTERVAL(10s);

SELECT
  /*+ EX_INTERVAL() */ _wstart,
  COUNT(*),
  SUM(c1),
  AVG(c2)
FROM stable1
WHERE ts >= '2024-01-01 00:00:00'
  AND ts < '2024-01-01 01:00:00'
INTERVAL(10s);

SELECT
  /*+ INTERVAL_LIMIT() */ _wstart,
  MAX(c1)
FROM stable1
INTERVAL(1m)
LIMIT 5;
```

### PARTITION_FIRST

#### 无窗口分组聚合

自 v3.4.5 起，对单张普通表、子表或超级表执行简单的 `GROUP BY` 或 `PARTITION BY` 聚合时，如果分组键包含普通列，可以使用 `PARTITION_FIRST()` 先集中同组记录，再逐组聚合。普通列可以与标签或 `tbname` 组合。仅按标签、`tbname` 或两者组合分组时，加 Hint 对这类聚合没有影响。

查询可以带 `WHERE`，选择列表只能包含分组键和受支持的聚合结果。带 `DISTINCT`、`HAVING`、`ORDER BY`、`LIMIT`、`SLIMIT` 或子查询时，以及同时返回极值所在行的其他列时，这项优化不生效。

:::tip

不同组的记录频繁交错（如 A、B、A、B）、每组行数较多且分组数据能放入内存时，可以尝试 `PARTITION_FIRST()`。同组记录连续出现、每组行数很少或分组数据需要落盘时，通常使用默认设置即可。可用 `EXPLAIN ANALYZE` 比较同一查询加 Hint 和不加 Hint 的耗时。

:::

#### 超级表状态窗口

`PARTITION BY … STATE_WINDOW(…)` 始终在每个分区内按时间顺序计算状态窗口。

- **分区键包含普通列**（可同时包含标签或 `tbname`）：同一子表的记录可能属于不同分区。无论是否使用 `PARTITION_FIRST()`，都会先按键值将记录分区。
- **分区键仅含标签、`tbname` 或两者**：同一子表的所有记录都属于同一分区。默认可按子表所属分区直接计算窗口。自 v3.4.3.0 起，使用 `PARTITION_FIRST()` 可要求先集中同一分区的记录，再计算窗口。分区多且每个分区行数少时，可以尝试该 Hint。

以下两条语句用于比较按电表分区的状态窗口计划；第二条指定 Hint，但不改变窗口的计算结果：

```sql
EXPLAIN
SELECT
  _wstart,
  tbname,
  COUNT(*)
FROM meters
PARTITION BY tbname
STATE_WINDOW(voltage);

EXPLAIN
SELECT
  /*+ PARTITION_FIRST() */ _wstart,
  tbname,
  COUNT(*)
FROM meters
PARTITION BY tbname
STATE_WINDOW(voltage);
```

### FAST_INTERVAL

`FAST_INTERVAL()` 可用于符合条件的超级表窗口聚合，以及 TSMA 改写后符合条件的窗口计算。它可能只优化 partial 阶段，也可能同时优化 merge 阶段；最终采用哪条路径取决于执行计划中的分区方式、聚合函数和中间结果大小。

适用条件包括：

- 查询时间范围的上下界确定，使用固定时长的滚动窗口，滑动步长等于窗口长度，且没有窗口偏移和 `FILL`。
- 窗口不使用 `d`、`w`、`n`、`y` 自然时间单位；窗口数量须满足执行路径限制。
- 分区可以包含 `tbname` 和其他标签，但不能包含普通数据列。分区不含 `tbname` 时，只支持直接标签列，不支持分区表达式，并且不能带 `LIMIT` 或 `SLIMIT`。

例如，以下查询按标签 `tag0` 分区：

```sql
SELECT
  /*+ FAST_INTERVAL() */ tag0,
  _wstart,
  AVG(c1)
FROM stable1
WHERE ts >= '2024-01-01 00:00:00'
  AND ts < '2024-01-01 01:00:00'
PARTITION BY tag0
INTERVAL(10m);
```

TSMA 场景还需要已有可用的预聚合并启用 TSMA 查询优化；此 Hint 不会创建 TSMA。TSMA 改写可能改变 FAST 的适用性，因此应分别核对单独使用和组合使用时的计划。使用 `EXPLAIN VERBOSE TRUE` 检查窗口算子是否显示 `mode=fast`，再通过 `EXPLAIN ANALYZE` 比较整条查询的耗时。

### INTERVAL_LIMIT

`INTERVAL_LIMIT()` 不接收参数，默认不启用。将它紧跟在包含 `INTERVAL` 和 `LIMIT` 的同一层 `SELECT` 后；外层查询的 Hint 不会启用子查询中的扫描裁剪。带参数的写法（例如 `INTERVAL_LIMIT(1)`）不会启用此优化。

启用后，每张子表完整保留前 `LIMIT + OFFSET` 个非空输入窗口，并在确认最后一个保留窗口完整后跳过该子表的后续数据。其他子表仍会参与聚合，查询结果保持原有语义。`LIMIT 5 OFFSET 20` 对应保留前 25 个窗口。

当前适用范围与限制：

- 普通非重叠 `INTERVAL` 聚合，`LIMIT` 大于 0，窗口直接读取 Table Scan，且扫描顺序与窗口输出顺序一致。
- 支持 `COUNT`、`SUM`、`AVG`、`MIN`、`MAX`，以及相应的窗口伪列和分组键。
- 不适用于虚拟表和流计算。
- 不满足条件时保留原执行路径，包括带 `HAVING`、`FILL`、重叠滑动窗口、按聚合值排序，或者窗口与扫描之间存在独立 `Partition` 等情况。扫描仍为升序而输出要求降序时，也不会启用裁剪。

可通过详细执行计划验证是否启用，例如：

```sql
EXPLAIN VERBOSE TRUE
SELECT
  /*+ INTERVAL_LIMIT() */ _wstart,
  MAX(c1)
FROM stable1
INTERVAL(1m)
LIMIT 5
OFFSET 20;
```

计划中的 Table Scan 出现 `interval_limit=25` 表示已启用对应裁剪。对于分别满足条件的查询，可以在同一注释中组合 `FAST_INTERVAL()` 与 `INTERVAL_LIMIT()`，例如 `/*+ FAST_INTERVAL() INTERVAL_LIMIT() */`。

该优化主要适合只需少量窗口的查询。`LIMIT` 较大或无法减少扫描时，额外的窗口跟踪可能增加开销；建议通过 `EXPLAIN ANALYZE` 对比启用前后的扫描行数和查询耗时，按需使用。

### NO_CONCURRENT_LAST_SCAN

符合缓存扫描资格的分组及非分组混合聚合默认将缓存扫描与普通扫描并发执行。
在所属 `SELECT` 后指定 `/*+ NO_CONCURRENT_LAST_SCAN() */`，
可关闭该项并发拆分，恢复共享扫描路径。
该 Hint 使用空括号写法，不接收参数，名称不区分大小写。
省略括号或带参数的写法会被忽略，保持默认并发行为。

```sql
-- 默认允许并发扫描
SELECT
  tbname,
  COUNT(*),
  LAST(current)
FROM meters
PARTITION BY tbname;

-- 显式关闭分组并发拆分
SELECT
  /*+ NO_CONCURRENT_LAST_SCAN() */ tbname,
  COUNT(*),
  LAST(current)
FROM meters
PARTITION BY tbname;

-- 显式关闭非分组并发拆分
SELECT
  /*+ NO_CONCURRENT_LAST_SCAN() */ COUNT(*),
  LAST(current)
FROM meters;
```

Hint 仅控制所属 `SELECT`，外层 Hint 不会关闭子查询或其他 `UNION`
分支的并发拆分。

当普通扫描本身很快时，分支调度、数据传输和结果合并的固定开销可能占比较高。
此时可尝试使用该 Hint，让混合聚合共用一次普通扫描，以降低完整查询耗时。
以下场景可优先对比：

- 对于按 `tbname` 分组的 `COUNT(*)` 与 `LAST` 混合聚合，
  每组历史数据在几百行以内、分组数在几千个以内时，推荐尝试添加该 Hint。
- 不分组、参与查询的子表较少且总扫描量很小的混合聚合。

上述数据量仅用于选择对比场景，不是固定的启用阈值。应同时考虑参与查询的子表数、
每组历史行数、行宽、聚合函数、数据是否落盘、缓存状态及硬件条件。
当每组达到上千行或更多时，缓存分支减少历史列读取的收益通常更明显，
宜优先保留默认并发路径。

## SELECT 列表

查询语句可以指定部分或全部列作为返回结果。数据列和标签列都可以出现在选择列表中。

### 通配符

通配符 \* 可以用于代指全部列。对于普通表和子表，结果中只有普通列。对于超级表，还包含了 TAG 列。

```sql
SELECT *
FROM d1001;
```

通配符支持表名前缀，以下两个 SQL 语句均为返回全部的列：

```sql
SELECT *
FROM d1001;

SELECT d1001.*
FROM d1001;
```

在 JOIN 查询中，带表名前缀的\*和不带前缀\*返回的结果有差别， \*返回全部表的所有列数据（不包含标签），而带表名前缀的通配符，则只返回该表的列数据。

```sql
SELECT *
FROM d1001, d1003
WHERE d1001.ts = d1003.ts;

SELECT d1001.*
FROM d1001, d1003
WHERE d1001.ts = d1003.ts;
```

上面的查询语句中，前者返回 d1001 和 d1003 的全部列，而后者仅返回 d1001 的全部列。

在使用 SQL 函数来进行查询的过程中，部分 SQL 函数支持通配符操作。其中的区别在于：
`count(*)`函数只返回一列。`first`、`last`、`last_row`函数则是返回全部列。

### 标签列

在超级表和子表的查询中可以指定 _标签列_，且标签列的值会与普通列的数据一起返回。

```sql
SELECT
  location,
  groupid,
  current
FROM d1001
LIMIT 2;
```

### 别名

别名的命名规则与列相同，支持直接指定 UTF-8 编码格式的中文别名。

例如，为采样时间和电流与电压的乘积指定别名，并按采样时间返回前三行：

```sql
SELECT
  ts AS sample_time,
  current * voltage AS power
FROM d1001
ORDER BY sample_time
LIMIT 3;
```

### 结果去重

`DISTINCT` 关键字可以对结果集中的一列或多列进行去重，去除的列既可以是标签列也可以是数据列。

对标签列去重：

```sql
SELECT DISTINCT tag_name [, tag_name ...] FROM stb_name;
```

对数据列去重：

```sql
SELECT DISTINCT col_name [, col_name ...] FROM tb_name;
```

:::info

1. 配置文件中的参数 `maxNumOfDistinctRes` 将对 DISTINCT 能够输出的数据行数进行限制。其最小值是 100000，最大值是 100000000，默认值是 10000000。如果实际计算结果超出了这个限制，那么会仅输出这个数量范围内的部分。
2. 由于浮点数天然的精度机制原因，在特定情况下，对 FLOAT 和 DOUBLE 列使用 DISTINCT 并不能保证输出值的完全唯一性。

:::

以下查询返回不重复的地点和分组编号组合，而不是分别对两列去重：

```sql
SELECT
  DISTINCT location,
  groupId
FROM meters
ORDER BY location, groupId;
```

### 标签查询

当查询的列只有标签列时，`TAGS` 关键字可以指定返回所有子表的标签列。每个子表只返回一行标签列。

返回所有子表的标签列：

```sql
SELECT TAGS tag_name [, tag_name ...] FROM stb_name
```

### 结果集列名

`SELECT`子句中，如果不指定返回结果集合的列名，结果集列名称默认使用`SELECT`子句中的表达式名称作为列名称。此外，用户可使用`AS`来重命名返回结果集合中列的名称。例如：

```sql
SELECT
  ts,
  ts AS primary_key_ts
FROM d1001;
```

但是针对`first(*)`、`last(*)`、`last_row(*)`不支持针对单列的重命名。

### 伪列

**伪列**：伪列的行为与普通数据列相似，但并不实际存储在表中。可以查询伪列，但不能插入、更新或删除。伪列类似无参数的函数。可用伪列如下：

**TBNAME**
`TBNAME` 可以视为超级表中一个特殊的标签，代表子表的表名。

获取一个超级表所有的子表名及相关的标签信息：

```sql
SELECT
  TAGS TBNAME,
  location
FROM meters;
```

建议用户使用 INFORMATION_SCHEMA 下的 INS_TAGS 系统表来查询超级表的子表标签信息，例如获取超级表 meters 所有的子表名和标签值：

```sql
SELECT
  table_name,
  tag_name,
  tag_type,
  tag_value
FROM information_schema.ins_tags
WHERE stable_name = 'meters';
```

统计超级表下辖子表数量：

```sql
SELECT COUNT(*)
FROM (
  SELECT DISTINCT TBNAME
  FROM meters
);
```

以上两个查询均只支持在 WHERE 条件子句中添加针对标签（TAGS）的过滤条件。

**`_QSTART` / `_QEND`**

`_qstart` 和 `_qend` 表示用户输入的查询时间范围，即 `WHERE` 子句中主键时间戳条件所限定的时间范围。如果 `WHERE` 子句中没有有效的主键时间戳条件，则时间范围为 `[-2^63, 2^63-1]`。

`_qstart` 和 `_qend` 不能用于 `WHERE` 子句中。

**`_WSTART` / `_WEND` / `_WDURATION`**

`_wstart` 表示窗口起始时间戳，`_wend` 表示窗口结束时间戳，`_wduration` 表示窗口持续时长。

这三个伪列只能用于时间窗口切分查询，且要出现在窗口切分子句之后。

**`_c0` / `_ROWTS`**

TDengine 中，所有表的第一列都必须是时间戳类型，并作为主键。`_rowts` 和 `_c0` 均代表该列的值。相比直接使用主键时间戳列，伪列更灵活、语义也更标准，例如可以与 `max` / `min` 等函数一起使用。

```sql
SELECT
  _rowts,
  MAX(current)
FROM meters;
```

**`_RECV_TIME`**

`_recv_time` 表示数据到达服务端的时间，类型为 `TIMESTAMP`。只有开启了表选项 [`RECORD_RECV_TIME`](../02-ddl/02-table.md#记录接收时间) 的表才有该伪列，未开启时引用会报错，而不是返回 `NULL`。

```sql
-- 查看每行数据的接收时间
SELECT ts, current, _recv_time FROM meters;

-- 查询某个时间段内到达服务端的数据
SELECT COUNT(*) FROM meters
  WHERE _recv_time >= '2026-11-20 00:00:00'
    AND _recv_time < '2026-11-20 01:00:00';
```

- 接收时间与数据自身的时间戳 `ts` 无关：`ts` 由写入端决定，实时写入时二者接近，历史数据补录时可能相差很大；判断链路延迟时应同时限定 `ts` 与 `_recv_time` 的范围。查询示例见 [乱序数据分析与排查](../../12-operations-and-tooling/02-operations/13-analysis-and-debug/07-disorder-analysis.md)。
- 同一写入请求内所有行的取值相同；相同主键覆盖写入时，更新为新请求的接收时间。
- 开启之前写入的历史行读出 `NULL`。
- `SELECT *`、`DESCRIBE` 不显示该列；隐藏列由服务端生成，用户不能写入。
- 取值为 leader 节点的本地时钟，精度与数据库一致（微秒、纳秒精度库中实际为毫秒分辨率）；不包含 Raft 同步与写入存储的耗时，不代表数据已经可以查询。
- 可用于 `SELECT` 列表、`WHERE`、`ORDER BY`；超级表、子表、普通表均可使用。

**`_IROWTS`**

`_irowts` 伪列只能与 `INTERP` 函数一起使用，用于返回插值结果对应的时间戳列。

```sql
SELECT
  _irowts,
  INTERP(current)
FROM meters
RANGE ('2020-01-01 10:00:00', '2020-01-01 10:30:00')
EVERY(1s)
FILL(linear);
```

**`_IROWTS_ORIGIN`**

`_irowts_origin` 伪列只能与 `INTERP` 函数一起使用，且仅适用于 `FILL` 类型为 `PREV` / `NEXT` / `NEAR` 的场景，用于返回插值所使用的原始数据时间戳。若范围内无值，则返回 `NULL`。

```sql
SELECT
  _irowts_origin,
  INTERP(current)
FROM meters
RANGE ('2020-01-01 10:00:00', '2020-01-01 10:30:00')
EVERY(1s)
FILL(NEXT);
```

## FROM 子句

`FROM` 关键字后可以是一个或多个表（含超级表）引用、子查询结果、`TABLE` 表函数结果，或 `TEXT` / `FILE` 内联数据源（见下文）。
如果未指定当前数据库，可以在表名前加数据库名做跨库引用，例如 `power.d1001`。

内连接支持 `FROM` 表列表与 `WHERE` 条件组合，也支持显式 `JOIN ... ON ...`。自 `v3.4.3.0` 起，普通 JOIN 可以按业务列、表达式、范围或组合布尔条件关联，不要求额外添加主时间戳等值条件。JOIN 两侧均可使用子查询；ASOF JOIN 和 Window JOIN 仍遵循各自的时间匹配与时间线规则。不支持与 `FILL` 子句混合使用。

更多连接类型与用法参见 [关联查询](05-join.md)。

## JOIN 子句

`JOIN` 用于多表关联查询。自 `v3.3.0.0` 起，TDengine 除内连接外，还支持 `LEFT` / `RIGHT` / `FULL` / `SEMI` / `ANTI` 等传统连接，以及时序场景中的 `ASOF JOIN`、`WINDOW JOIN`。自 `v3.4.3.0` 起，普通 JOIN 支持业务列等值、表达式、范围和组合布尔条件，不再要求主时间戳等值；可在子表、普通表、超级表、虚拟表以及子查询之间关联。该版本同时支持显式 CROSS JOIN 和无 WHERE 的逗号连接；ASOF/WINDOW 的适用范围保持专用限制。详见 [普通 JOIN 的条件支持](./05-join.md#普通-join-的条件支持) 和 [JOIN 算法与 Hint](./05-join.md#join-算法与-hint)。

完整语法、连接类型与限制说明参见 [关联查询](05-join.md)。

### 示例

普通表与普通表之间的连接：

```sql
SELECT *
FROM temp_tb_1 t1, pressure_tb_1 t2
WHERE t1.ts = t2.ts;
```

超级表之间的 `LEFT JOIN`：

```sql
SELECT *
FROM temp_stable t1
LEFT JOIN temp_stable t2
       ON t1.ts = t2.ts
      AND t1.deviceid = t2.deviceid
      AND t1.status = 0;
```

子表与超级表之间的 `LEFT ASOF JOIN`：

```sql
SELECT *
FROM temp_ctable t1
LEFT ASOF JOIN temp_stable t2
            ON t1.ts = t2.ts
           AND t1.deviceid = t2.deviceid;
```

## TEXT 内联数据源

`TEXT` 允许将行数据直接内嵌在 SQL 语句中，作为临时表源使用，无需预先建表。

### 语法

```sql
TEXT(column_list)
  VALUES (val [, val] ...) [(val [, val] ...)] ...
  [alias]
```

### 说明

- 列 Schema 必须显式声明，不支持类型推断。
- 每个 `VALUES` 组代表一行数据，所有行必须与 Schema 列数一致。
- 支持 NULL 值，使用关键字 `NULL` 表示。
- 可选 alias 为该数据源指定表别名，便于 JOIN 或子查询中引用。
- `TEXT` 数据源可用于 `FROM` 子句、子查询、JOIN、窗口查询、`INSERT INTO … SELECT` 以及 EXTERNAL_WINDOW 子查询定义。
- 支持 JSON、GEOMETRY、BLOB 之外的其他类型。
- 首列必须为 `TIMESTAMP` 类型（作为主键），不要求输入有序。

### 数据量限制

| 限制项 | 上限 |
|---|---|
| 最大行数 | 10,000 行 |
| 最大列数 | 4,096 列 |
| 最大单元格数（rows × cols） | 1,000,000 个 |
| 单次内联文本大小 | 8 MB |

### 示例

```sql
-- 基本查询：查询内联电表读数
SELECT
  ts,
  current,
  voltage
FROM TEXT(ts TIMESTAMP, current FLOAT, voltage INT) VALUES ('2024-01-01 08:00:00', 10.2, 220) ('2024-01-01 09:00:00', 10.8, 221) t1;

-- 带条件过滤：筛选电压超标的读数
SELECT
  ts,
  current,
  voltage
FROM TEXT(ts TIMESTAMP, current FLOAT, voltage INT) VALUES ('2024-01-01 08:00:00', 10.2, 220) ('2024-01-01 09:00:00', 10.8, 221) ('2024-01-01 10:00:00', 11.5, 219) t2
WHERE voltage > 220;

-- 作为子查询：对内联读数进行二次过滤
SELECT *
FROM (
  SELECT
    ts,
    current,
    voltage
  FROM TEXT(ts TIMESTAMP, current FLOAT, voltage INT) VALUES ('2024-01-01 08:00:00', 10.2, 220) ('2024-01-01 09:00:00', 10.8, 221) readings
) sub
WHERE current > 10.5;

-- 窗口聚合：按 6 小时统计平均电流和最大电压
SELECT
  _wstart,
  AVG(current),
  MAX(voltage)
FROM TEXT(ts TIMESTAMP, current FLOAT, voltage INT) VALUES ('2024-01-01 08:00:00', 10.2, 220) ('2024-01-01 09:00:00', 10.8, 221) ('2024-01-01 10:00:00', 11.5, 219) ('2024-01-01 14:00:00', 9.8, 218) t3
INTERVAL(6h);

-- JOIN：用内联校准数据关联真实电表
SELECT
  m.ts,
  m.current,
  cal.factor
FROM meters m
JOIN TEXT(ts TIMESTAMP, factor FLOAT) VALUES ('2024-01-01 08:00:00', 1.02) ('2024-01-01 09:00:00', 0.98) cal
  ON m.ts = cal.ts;
```

## FILE CSV 文件数据源

`FILE` 将本地 CSV 文件作为查询表源，无需导入数据库即可直接查询。

### 语法

```sql
FILE('file_path', 'column_list' [, header=true] [, delimiter='char'])
  [alias]
```

### 说明

- 当前仅支持 CSV 文本格式。
- `file_path`：CSV 文件路径，由 **执行查询规划的进程**（通常为客户端进程，如 `taos` 命令行或客户端驱动）读取。支持相对路径（相对于该进程的工作目录）和绝对路径。
- 第二个参数为 Schema 声明字符串，列定义以逗号分隔；列顺序与 CSV 列顺序对应。
- CSV 中超出 Schema 声明列数的列会被忽略，可通过 Schema 只读取文件中的部分列。
- `header=true`：CSV 首行为列名头部，读取时跳过。启用后按列名匹配（而非按位置），Schema 可以任意顺序声明文件列的子集。默认为 `false`。
- `delimiter`：字段分隔符，单个字符，默认为 `,`。
- 支持 NULL 值（CSV 中的空字段解析为 NULL）。
- 文件路径和 Schema 必须为字面量字符串，不支持运行时表达式。
- `FILE` 可用于与 `TEXT` 相同的场景：`FROM` 子句、子查询、JOIN、窗口查询、UNION、`INSERT INTO … SELECT` 以及 EXTERNAL_WINDOW 子查询定义。
- 支持的列类型：与 `TEXT` 相同。支持 JSON、GEOMETRY、BLOB 之外的其他类型。
- Schema 声明的首列必须为 `TIMESTAMP` 类型（作为主键），不要求输入有序。

### 数据量限制

与 `TEXT` 相同：最大 10,000 行、4,096 列、1,000,000 单元格、单次读取不超过 8 MB。

### 示例

```sql
-- 读取 CSV 文件中的全部列（电表四列读数）
SELECT
  ts,
  current,
  voltage,
  phase
FROM FILE('./meter_readings.csv', 'ts TIMESTAMP, current FLOAT, voltage INT, phase FLOAT') f;

-- CSV 有 4 列，只读取其中 2 列（电流和电压）
SELECT
  ts,
  current
FROM FILE('./meter_readings.csv', 'ts TIMESTAMP, current FLOAT, voltage INT, phase FLOAT') f;

-- CSV 带列名头部，跳过首行
SELECT
  ts,
  current,
  voltage,
  phase
FROM FILE('./meter_readings_with_header.csv', 'ts TIMESTAMP, current FLOAT, voltage INT, phase FLOAT', header = true) f;

-- 作为子查询：对 CSV 读数进行过滤聚合
SELECT
  AVG(current),
  MAX(voltage)
FROM (
  SELECT
    ts,
    current,
    voltage
  FROM FILE('./meter_readings.csv', 'ts TIMESTAMP, current FLOAT, voltage INT, phase FLOAT') src
) sub
WHERE voltage BETWEEN 200 AND 250;

-- JOIN：用 CSV 校准数据关联真实电表
SELECT
  m.ts,
  m.current,
  cal.factor
FROM meters m
JOIN FILE('./calibration.csv', 'ts TIMESTAMP, factor FLOAT') cal
  ON m.ts = cal.ts;

-- 窗口聚合：按小时统计 CSV 电表数据
SELECT
  _wstart,
  AVG(current),
  MAX(voltage)
FROM FILE('./meter_readings.csv', 'ts TIMESTAMP, current FLOAT, voltage INT, phase FLOAT') f
INTERVAL(1h);
```

## TABLE(...) 表函数数据源

`TABLE` 将表函数的计算结果作为查询表源。表函数返回一个行集，其参数由具体函数定义；具体函数列表、参数和输出列见 [内置函数](03-function/11-table.md#表函数)。

### 语法

```sql
TABLE (table_function_call)
```

### 说明

- `TABLE(...)` 是表函数数据源的固定写法；括号内的表函数调用（函数名、参数个数、参数类型和写法）由具体表函数定义，详见 [内置函数](03-function/11-table.md#表函数)。
- 可以为表函数结果指定表别名，用于 `JOIN` 或子查询中引用列，例如在 `TABLE(...)` 后写别名 `a`，再用 `a.column` 引用列。
- `TABLE(...)` 只能出现在 `FROM` 子句中，可以用于 `FROM` 表源、`JOIN` 的一侧、子查询的 `FROM` 和 `UNION` 的一侧。
- 表函数返回的行集可以继续参与 `WHERE`、`GROUP BY`、聚合函数、窗口、`ORDER BY`、`LIMIT` 等查询操作。
- 表函数结果不是持久化表，不支持写入、`ALTER`、删除、订阅、流式计算，也不能直接作为 `CREATE VTABLE` 的列引用或 `CREATE TABLE ... AS` 的数据源。

### 示例

以下查询将插值后的电压列作为普通表源继续过滤、排序和取行。`voltage_p` 由 `TIME_ALIGN` 按前值填充生成，外层 `WHERE` 只过滤其输出，不改变参与插值的输入：

```sql
SELECT
  t.ts,
  t.voltage_p
FROM TABLE (TIME_ALIGN(d1001, 'voltage:PREV:_p')) t
WHERE t.ts >= '2026-01-01 00:00:00'
  AND t.ts < '2026-01-01 00:01:00'
ORDER BY t.ts
LIMIT 3;
```

## INTERP 子句

`interp` 子句是 [INTERP 函数](03-function/09-time-series.md#interp) 的专用语法。当 SQL 语句中存在 `interp` 子句时，只能查询 `INTERP` 函数，不能与其他函数一起使用；同时 `interp` 子句也不能与窗口子句（`window_clause`）、分组子句（`group_by_clause`）同时使用。`INTERP` 需要与 `RANGE`、`EVERY` 和 `FILL` 子句一起使用。

- INTERP 的输出时间范围根据 RANGE(timestamp1, timestamp2) 字段来指定，需满足 timestamp1 \<= timestamp2。其中 timestamp1 为输出时间范围的起始值，即如果 timestamp1 时刻符合插值条件则 timestamp1 为输出的第一条记录，timestamp2 为输出时间范围的结束值，即输出的最后一条记录的 timestamp 不能大于 timestamp2。
- INTERP 根据 EVERY(time_unit) 字段来确定输出时间范围内的结果条数，即从 timestamp1 开始每隔固定长度的时间（time_unit 值）进行插值，time_unit 参见 [时间单位](../01-datatype.md#时间单位)（仅支持毫秒至周，不支持月/季/年）。例如 EVERY(500a) 将对于指定数据每 500 毫秒间隔进行一次插值。
- INTERP 根据 FILL 字段来决定在每个符合输出条件的时刻如何进行插值。关于 FILL 子句如何使用请参考 [FILL 子句](#fill-子句)。注意：插值时所使用的采样数据并非限制于 RANGE 字段的约束，而是满足 WHERE 子句条件的全部数据，如果没有指定 WHERE 子句，则为全表数据；FILL 子句的参数为 PREV/NEXT/NEAR 时，会使用相邻的有效数据进行插值，NULL 数据能否被认定为有效数据，取决于 INTERP 函数的 ignore_null_values 参数。若想限制采样数据的范围，可以使用 SURROUND 子句。
- INTERP 与 PARTITION BY 联用时，如果分组键包含普通列或普通列表达式，只有经过 WHERE 过滤后、在 RANGE 范围内至少存在一条源数据的组才参与输出；仅在 RANGE 两侧存在数据的组不会输出。如果分组键仅由标签、TBNAME 等静态键组成，候选组由满足 WHERE 条件的数据确定，因此 RANGE 内没有数据的组也可能输出。该组最终能否产生结果仍取决于 FILL 模式及可用的相邻参照数据。（v3.4.3.0 及以后支持）
- INTERP 可以在 RANGE 字段中只指定唯一的时间戳对单个时间点进行插值，在这种情况下，EVERY 字段可以省略。例如 `SELECT INTERP(col) FROM tb RANGE('2023-01-01 00:00:00') FILL(linear)`。
- INTERP 查询支持 NEAR FILL 模式，即当需要 FILL 时，使用距离当前时间点最近的有效数据进行插值，当前后时间戳与当前时间断面一样近时，FILL 前一行的值。此模式在窗口查询中不支持。例如 `SELECT INTERP(col) FROM tb RANGE('2023-01-01 00:00:00', '2023-01-01 00:10:00') FILL(NEAR)` (`v3.3.4.9` 及以后支持)。

以下查询从指定起点每秒输出一个线性插值结果，包含满足插值条件的结束时刻：

```sql
SELECT
  _irowts,
  INTERP(current) AS interpolated_current
FROM d1001
RANGE ('2026-01-01 00:00:00', '2026-01-01 00:00:04')
EVERY(1s)
FILL(LINEAR);
```

只查询一个时刻的最近采样值时，可以省略 `EVERY`。前后采样与目标时刻距离相等时取前值：

```sql
SELECT
  _irowts,
  INTERP(current) AS nearest_current
FROM d1001
RANGE ('2026-01-01 00:00:06')
FILL(NEAR);
```

## FILL 子句

`FILL` 子句用于指定 `INTERVAL` 窗口、`EXTERNAL_WINDOW` 或 `INTERP` 查询结果中数据缺失时的填充模式，包括以下几种：

1. 不进行填充：`NONE`（默认填充模式）。
2. `VALUE` 填充：固定值填充，需要指定填充数值。例如 `FILL(VALUE, 1.23)`。最终填充值受对应列类型影响，如列类型为 `INT` 时，`1.23` 会按整数填充为 `1`。若选择列表中有多列需要 `FILL`，则需要为每一列指定 `VALUE`，例如 `SELECT _wstart, min(c1), max(c1) FROM ... FILL(VALUE, 0, 0)`。注意：选择列表中只有普通列才需要指定 `FILL VALUE`；`_wstart`、`_wstart+1a`、`now`、`1+1`，以及使用 `PARTITION BY` 时的分组键（如 `tbname`）不需要指定；而 `timediff(last(ts), _wstart)` 这类表达式需要指定。
3. `NULL` 填充：使用 `NULL` 填充。例如 `FILL(NULL)`。
4. `PREV` 填充：使用前一个有效数据填充。例如 `FILL(PREV)`。
5. `NEXT` 填充：使用下一个有效数据填充。例如 `FILL(NEXT)`。
6. `NEAR` 填充：使用距离当前时间点最近的有效数据填充。例如 `FILL(NEAR)`。在窗口查询中不支持。
7. `LINEAR` 填充：根据前后距离最近的有效数据做线性插值填充。例如 `FILL(LINEAR)`。

以上所有填充模式中，除了 NONE 模式默认不填充值外，其他模式若在查询的整个时间范围内没有数据，则 FILL 子句不会生效，不会产生填充值，查询结果为空。对于 PREV、NEXT、LINEAR 等模式，这是合理的，因为在这些模式下，没有有效数据就无法进行填充。

“有效数据”的定义在 INTERVAL 子句和 INTERP 子句中有所不同：在 INTERVAL 子句中，扫描出的数据均为有效数据，例如 FILL(PREV) 即使用相邻前一窗口的数据进行填充；在 INTERP 子句中，NULL 值是否有效取决于 INTERP 函数的 ignore_null_values 参数，例如 FILL(PREV) 且 NULL 值无效，则略过所有 NULL，不断向前寻找 non-NULL 数据，若所有数据均为 NULL，则不进行填充。在 INTERP 子句中，PREV、NEXT 和 NEAR 模式下，会在 WHERE 条件范围内持续向前/向后/前后寻找有效数据，若所有数据均为 NULL，则不进行填充。

对另外一些模式（NULL、VALUE）来说，理论上是可以产生填充数值的，至于需不需要输出填充数值，取决于应用的需求。所以为了满足这类需要强制填充数据或 NULL 的应用的需求，同时不破坏现有填充模式的行为兼容性，从 `v3.0.3.0` 开始，增加了两种新的填充模式：

1. NULL_F：强制填充 NULL 值
1. VALUE_F：强制填充 VALUE 值

NULL、NULL_F、VALUE、VALUE_F 这几种填充模式针对不同场景区别如下：

- INTERVAL 子句：NULL_F、VALUE_F 为强制填充模式；NULL、VALUE 为非强制模式。在这种模式下下各自的语义与名称相符
- 流计算中的 INTERVAL 子句：NULL_F 与 NULL 行为相同，均为非强制模式；VALUE_F 与 VALUE 行为相同，均为非强制模式。即流计算中的 INTERVAL 没有强制模式
- INTERP 子句：NULL 与 NULL_F 行为相同，均为强制模式；VALUE 与 VALUE_F 行为相同，均为强制模式。即 INTERP 中没有非强制模式。

对于 EXTERNAL_WINDOW 查询，支持的模式为 `NONE`、`NULL`、`NULL_F`、`VALUE`、`VALUE_F`、`PREV`、`NEXT`，暂不支持 `LINEAR`、`NEAR` 和 `SURROUND`。

对于窗口投影模式（SELECT 列表包含列表达式或不定行函数），FILL 仅支持 `NONE`、`NULL`、`NULL_F`、`VALUE`、`VALUE_F`，不支持 `PREV`、`NEXT`、`LINEAR` 和 `NEAR`。

:::info

1. 使用 FILL 语句的时候可能生成大量的填充输出，务必指定查询的时间区间。针对每次查询，系统可返回不超过 1 千万条具有插值的结果。
2. FILL 具有连续性，例如一列数据中仅第一条不为 NULL，则 FILL(PREV) 会为后续所有行填充该值。
3. 当不定行函数（如 CSUM、DIFF、DERIVATIVE、MAVG、STATECOUNT、STATEDURATION、LAG、LEAD、FILL_FORWARD）与 INTERVAL 查询一起使用时，仅支持 FILL(NONE)、FILL(NULL)、FILL(NULL_F)、FILL(VALUE) 和 FILL(VALUE_F)。不支持 FILL(PREV)、FILL(NEXT)、FILL(LINEAR) 和 FILL(NEAR)。

:::

### SURROUND 子句

用于限制 FILL 子句的填充范围，只能在 PREV、NEXT、NEAR（仅 INTERP 查询支持）模式下使用。

SURROUNDING_TIME_VAL 参数指定有效数据需要满足的时间范围，取值为正数，单位可选除月（n）、季度（q）、年（y）外的时间单位。
在 INTERVAL 窗口查询中，其值必须大于等于 INTERVAL 窗口的时间长度。

在 INTERP 查询中，当有效数据行与当前行的时间差超过该参数值时，不使用该行数据，转而使用 FILL_VALS 进行填充。
在 INTERVAL 窗口查询中，当有效数据窗口与当前窗口的时间差（窗口起始时间戳差值）超过该参数值时，不使用该窗口数据，转而使用 FILL_VALS 填充。

FILL_VALS 参数用于指定填充的值，数目和格式均与 FILL 子句的 VALUE 填充模式相同，可以为常量或常量表达式，不支持子查询。

### 示例

```sql
taos> SELECT *
      FROM fill_example;
           ts            |   c1        |
========================================
 2026-01-01 00:00:00.000 | 2026        |
 2026-01-01 00:00:01.000 | NULL        |
 2026-01-01 00:00:02.000 | NULL        |
 2026-01-01 00:00:03.000 | NULL        |
 2026-01-01 00:00:04.000 | NULL        |
 2026-01-01 00:00:05.000 | NULL        |
 2026-01-01 00:00:06.000 | 6202        |
Query OK, 7 row(s) in set

taos> SELECT
        _irowts AS ts,
        INTERP(c1)
      FROM fill_example
      RANGE ('2026-01-01 00:00:01', '2026-01-01 00:00:05')
      EVERY(1s)
      FILL(near);
           ts            |   c1        |
========================================
 2026-01-01 00:00:01.000 | 2026        |
 2026-01-01 00:00:02.000 | 2026        |
 2026-01-01 00:00:03.000 | 2026        |
 2026-01-01 00:00:04.000 | 6202        |
 2026-01-01 00:00:05.000 | 6202        |
Query OK, 5 row(s) in set

taos> SELECT
        _irowts AS ts,
        INTERP(c1)
      FROM fill_example
      RANGE ('2026-01-01 00:00:01', '2026-01-01 00:00:05')
      EVERY(1s)
      FILL(near) SURROUND(2s, 0);
           ts            |   c1        |
========================================
 2026-01-01 00:00:01.000 | 2026        |
 2026-01-01 00:00:02.000 | 2026        |
 2026-01-01 00:00:03.000 | 0           |
 2026-01-01 00:00:04.000 | 6202        |
 2026-01-01 00:00:05.000 | 6202        |
Query OK, 5 row(s) in set

taos> SELECT
        _wstart,
        _wend,
        AVG(c1),
        LAST(c1)
      FROM fill_example
      WHERE ts BETWEEN "2026-01-01 00:00:00" AND "2026-01-01 00:00:06"
      INTERVAL(1s)
      FILL(prev) SURROUND(5s, 0, 0);
         _wstart         |          _wend          |  avg(c1)   |  last(c1)   |
===============================================================================
 2026-01-01 00:00:00.000 | 2026-01-01 00:00:01.000 |       2026 |        2026 |
 2026-01-01 00:00:01.000 | 2026-01-01 00:00:02.000 |       2026 |        2026 |
 2026-01-01 00:00:02.000 | 2026-01-01 00:00:03.000 |       2026 |        2026 |
 2026-01-01 00:00:03.000 | 2026-01-01 00:00:04.000 |       2026 |        2026 |
 2026-01-01 00:00:04.000 | 2026-01-01 00:00:05.000 |       2026 |        2026 |
 2026-01-01 00:00:05.000 | 2026-01-01 00:00:06.000 |       2026 |        2026 |
 2026-01-01 00:00:06.000 | 2026-01-01 00:00:07.000 |       6202 |        6202 |
Query OK, 7 row(s) in set

taos> SELECT
        _wstart,
        _wend,
        AVG(c1),
        LAST(c1)
      FROM fill_example
      WHERE ts BETWEEN "2026-01-01 00:00:00" AND "2026-01-01 00:00:06"
      INTERVAL(1s)
      FILL(next) SURROUND(2s, 0, 0);
         _wstart         |          _wend          |  avg(c1)   |  last(c1)   |
===============================================================================
 2026-01-01 00:00:00.000 | 2026-01-01 00:00:01.000 |       2026 |        2026 |
 2026-01-01 00:00:01.000 | 2026-01-01 00:00:02.000 |          0 |           0 |
 2026-01-01 00:00:02.000 | 2026-01-01 00:00:03.000 |          0 |           0 |
 2026-01-01 00:00:03.000 | 2026-01-01 00:00:04.000 |          0 |           0 |
 2026-01-01 00:00:04.000 | 2026-01-01 00:00:05.000 |       6202 |        6202 |
 2026-01-01 00:00:05.000 | 2026-01-01 00:00:06.000 |       6202 |        6202 |
 2026-01-01 00:00:06.000 | 2026-01-01 00:00:07.000 |       6202 |        6202 |
Query OK, 7 row(s) in set
```

## GROUP BY

如果在语句中同时指定了 GROUP BY 子句，那么 SELECT 列表只能包含如下表达式：

1. 常量
2. 聚集函数
3. 与 GROUP BY 后表达式相同的表达式。
4. 包含前面表达式的表达式

GROUP BY 子句对每行数据按 GROUP BY 后的表达式的值进行分组，并为每个组返回一行汇总信息。

GROUP BY 子句中可以通过指定表或视图的列名来按照表或视图中的任何列分组，这些列不需要出现在 SELECT 列表中。

GROUP BY 子句中可以使用位置语法，位置标识为正整数，从 1 开始，表示使用 SELECT 列表的第几个表达式进行分组。

GROUP BY 子句中可以使用结果集列名，表示使用 SELECT 列表的指定表达式进行分组。

GROUP BY 子句中在使用位置语法和结果集列名进行分组时，其对应的 SELECT 列表中的表达式不能是聚集函数。

该子句对行进行分组，但不保证结果集的顺序。若要对分组进行排序，请使用 ORDER BY 子句

以下查询使用选择列表位置分组，按地点计算平均电压；结果排序单独由 `ORDER BY` 指定：

```sql
SELECT
  location,
  AVG(voltage) AS avg_voltage
FROM meters
GROUP BY 1
ORDER BY avg_voltage DESC;
```

## PARTITION BY

`PARTITION BY` 是 TDengine 3.0 引入的特色语法，用于按指定表达式列表对数据切分，并在每个分片中独立计算。

它与 `GROUP BY` 类似，都按指定列表分组后再计算；不同的是，`PARTITION BY` 没有 `GROUP BY` 对 `SELECT` 列表的限制，组内可进行常量、聚合、标量、表达式等任意运算。因此 `PARTITION BY` 在用法上兼容 `GROUP BY`，使用 `GROUP BY` 的地方通常可替换为 `PARTITION BY`；但在非聚合查询中，两者结果可能不同。

由于 `PARTITION BY` 不要求每组只返回一行聚合结果，还可支持分组后的各类窗口运算；所有需要先分组再做窗口计算的场景，都只能使用 `PARTITION BY`。

详见 [特色查询](04-distinguished.md)。

## HAVING

`HAVING` 子句用于在分组、分区或窗口计算后筛选结果。它可以和 `GROUP BY`、`PARTITION BY` 或窗口子句一起使用。当本查询层没有这些子句和窗口关联时，也可以使用 `HAVING`；此时 TDengine 将全部输入视为一个隐式分区，其语义等价于按照取值恒定的列执行 `PARTITION BY`。

`WHERE` 在分组、分区或窗口计算前筛选输入行，而 `HAVING` 筛选这些计算产生的结果。`HAVING` 后的条件表达式可以使用普通列或聚合函数：普通列表达式按列值筛选，聚合表达式按聚合结果筛选。

`HAVING` 的过滤单位取决于本查询层的计算单位。以分组为计算单位时（`GROUP BY`，以及 `PARTITION BY` 与 `GROUP BY` 组合），每个分组只输出一行结果，`HAVING` 的判断作用于整个分组：满足条件时整组保留，不满足时整组丢弃。以分区或窗口为计算单位时（`PARTITION BY`、窗口、`PARTITION BY` 与窗口组合，以及无分组时的隐式分区），`HAVING` 作用于分区或窗口输出的每一行：满足条件的行保留，不满足的行丢弃；输出多行时逐行判断，某一行不满足不会导致整个分区或窗口被丢弃。

使用 `HAVING` 时需注意以下限制：

1. 对于聚合查询和窗口查询，`HAVING` 中未聚合的普通列必须是分组键、分区键或窗口键，非键列不能用于筛选。这类查询包括 `GROUP BY` 查询，以及使用 `PARTITION BY` 或窗口子句执行聚合或窗口计算的查询。对于非聚合查询，即仅使用 `PARTITION BY` 切分数据、但不执行聚合或窗口计算的查询，分区内的行不会合并，因此 `HAVING` 可以引用任意普通列，包括非分区键列。
2. 不使用 `GROUP BY`、`PARTITION BY`、窗口子句或窗口关联时，普通列表达式和聚合表达式可以分别使用，但不能在同一查询层混用。TDengine 会将全部输入视为一个隐式分区，其分区键是常量。例如，`SELECT current FROM meters HAVING COUNT(*) > 5` 中，`SELECT` 列表的普通列 `current` 与 `HAVING` 中的聚合表达式冲突；`SELECT COUNT(*) FROM meters HAVING COUNT(*) > 5 AND current > 10` 中，`HAVING` 的普通列表达式 `current > 10` 与聚合表达式冲突，这两条语句均非法。
3. 窗口关联仅支持在 `HAVING` 中使用聚合函数筛选，不支持标量筛选。详细限制参见 [Left/Right Window Join](05-join.md#leftright-window-join)。

以下示例分别展示聚合查询、非聚合查询和隐式分区查询中的合法用法：

```sql
-- 聚合查询：普通列 location 是分组键
SELECT
  location,
  COUNT(*)
FROM meters
GROUP BY location
HAVING location = 'California.SanFrancisco'
  AND COUNT(*) > 10;

-- 非聚合 PARTITION BY 查询：current 不是分区键，也可以用于筛选
SELECT
  ts,
  current
FROM meters
PARTITION BY location
HAVING current > 10;

-- 隐式分区查询：仅使用普通列表达式
SELECT
  ts,
  current
FROM meters
HAVING current > 10;

-- 隐式分区查询：仅使用聚合表达式
SELECT
  COUNT(*),
  AVG(current)
FROM meters
HAVING COUNT(*) > 100;
```

## ORDER BY

ORDER BY 子句对结果集排序。如果没有指定 ORDER BY，无法保证同一语句多次查询的结果集返回顺序一致。

ORDER BY 后可以使用位置语法，位置标识为正整数，从 1 开始，表示使用 SELECT 列表的第几个表达式进行排序。

ASC 表示升序，DESC 表示降序。

NULLS 语法用来指定 NULL 值在排序中输出的位置。默认情况下，升序使用 NULLS FIRST，降序使用 NULLS LAST。

下面第一条按电压降序排列，默认将 NULL 放在末尾；第二条显式将 NULL 放在开头。电压相同时再按时间升序排列：

```sql
SELECT
  ts,
  voltage
FROM d1001
ORDER BY voltage DESC, ts;

SELECT
  ts,
  voltage
FROM d1001
ORDER BY voltage DESC NULLS FIRST, ts;
```

## 窗口函数

从 `v3.4.2.0` 起，TDengine 支持标准 SQL 的 `OVER` 子句与窗口函数。窗口函数会为结果集中的 **每一行** 计算一个值，计算时可引用同一窗口内的其他行，但不会把多行折叠成一行。这与 [特色查询](./04-distinguished.md) 中的时间窗口不同：时间窗口会把窗口内多行聚合成一行，而窗口函数保留每一行原始结果，并追加计算列。

窗口函数调用的基本形式如下：

```sql
function_name ( [ arguments ] ) OVER (
  [ PARTITION BY expr [, ...] ]
    [ ORDER BY expr [ ASC | DESC ] [, ...] ]
    [ { ROWS | RANGE } frame_extent ]
)
```

窗口函数既支持已有聚合 / 选择函数（如 `avg`、`sum`、`first`）配合 `OVER` 子句使用，也支持专用窗口函数，例如 `row_number`、`rank`、`dense_rank`、`percent_rank`、`cume_dist`、`lag`、`lead`、`first_value`、`last_value`、`nth_value`。窗口函数只能出现在 `SELECT` 列表和 `ORDER BY` 中。完整语法、框架规则、命名窗口与函数列表见 [窗口函数](./07-window-function.md)。

以下查询保留每条采样记录，同时计算全表合计、截至当前行的累计值，以及当前行与前一行的合计。`ROWS` 表示行数范围，而不是固定时间长度：

```sql
SELECT
  ts,
  current,
  SUM(current) OVER() AS total_current,
  SUM(current) OVER(ORDER BY ts ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW) AS cumulative_current,
  SUM(current) OVER(ORDER BY ts ROWS BETWEEN 1 PRECEDING AND CURRENT ROW) AS rolling_current
FROM d1001
ORDER BY ts;
```

以下查询分别对每块电表按电压降序编号，不把各电表的记录合并成一行。`OVER` 内的排序用于计算编号，外层 `ORDER BY` 决定最终显示顺序：

```sql
SELECT
  tbname,
  ts,
  voltage,
  ROW_NUMBER() OVER(PARTITION BY tbname ORDER BY voltage DESC, ts) AS rn
FROM meters
ORDER BY tbname, rn;
```

## LIMIT

LIMIT 控制输出条数，OFFSET 指定从第几条之后开始输出。LIMIT/OFFSET 对结果集的执行顺序在 ORDER BY 之后。`LIMIT 5 OFFSET 2` 可以简写为 `LIMIT 2, 5`，都输出第 3 行到第 7 行数据。

在有 PARTITION BY/GROUP BY 子句时，LIMIT 控制的是每个切分的分片中的输出，而不是总的结果集输出。

从 `v3.4.2.0` 起，`OFFSET N` 可以单独使用、不必搭配 `LIMIT`，便于跳过 [窗口函数](./07-window-function.md) 计算后的预热行。

以下查询按时间排序后跳过一行，再返回两行：

```sql
SELECT
  ts,
  current
FROM d1001
ORDER BY ts
LIMIT 2
OFFSET 1;
```

带 `PARTITION BY` 时，以下查询每块电表最多返回两行，而不是所有电表合计两行：

```sql
SELECT
  tbname,
  ts,
  current
FROM meters
PARTITION BY tbname
LIMIT 2;
```

单独使用 `OFFSET` 可以跳过移动平均结果的前两行；这两行仍参与后续行的窗口计算：

```sql
SELECT
  ts,
  AVG(current) OVER(ORDER BY ts ROWS BETWEEN 2 PRECEDING AND CURRENT ROW) AS moving_avg
FROM d1001
ORDER BY ts
OFFSET 2;
```

## SLIMIT

SLIMIT 和 `PARTITION BY`、`GROUP BY` 子句一起使用，用于控制输出分片的数量。由 `HAVING` 产生的隐式分区也支持 SLIMIT。`SLIMIT 5 SOFFSET 2` 可以简写为 `SLIMIT 2, 5`，均表示输出第 3 个到第 7 个分片。

需要注意，如果有 ORDER BY 子句，则输出只有一个分片。

下面最多输出两个电表分片，每个分片最多两行。未指定 `ORDER BY`，不应依赖具体选中了哪些分片或其全局输出顺序：

```sql
SELECT
  tbname,
  ts,
  current
FROM meters
PARTITION BY tbname
SLIMIT 2
LIMIT 2;
```

## 常用时间范围表达式

时序查询通常会在 `WHERE` 子句中限定主键时间戳列的范围。建议优先使用左闭右开的时间区间（`ts >= start AND ts < end`），避免相邻区间之间重复统计边界数据。

常见写法如下：

```sql
-- 最近 1 小时
SELECT *
FROM meters
WHERE ts >= NOW() - 1h;

-- 今天
SELECT *
FROM meters
WHERE ts >= TODAY()
  AND ts < TODAY() + 1d;

-- 昨天
SELECT *
FROM meters
WHERE ts >= TODAY() - 1d
  AND ts < TODAY();

-- 本周以来
SELECT *
FROM meters
WHERE ts >= TIMETRUNCATE(NOW(), 1w);

-- 本月以来
SELECT *
FROM meters
WHERE ts >= TIMETRUNCATE(NOW(), 1n);

-- 指定时间范围
SELECT *
FROM meters
WHERE ts >= '2024-01-01 00:00:00'
  AND ts < '2024-02-01 00:00:00';
```

其中，[NOW()](03-function/04-datetime.md#now) 返回当前时间，[TODAY()](03-function/04-datetime.md#today) 返回当前日期零点，[TIMETRUNCATE()](03-function/04-datetime.md#timetruncate) 用于按指定时间单位截断时间戳。时间字符串的解析和显示受当前连接时区影响，详见 [时区](../10-time/01-timezone.md)。

## 无 FROM 的特殊查询

部分特殊的查询功能可以不使用 FROM 子句执行。

### 获取当前数据库

下面的语句可以获取当前数据库。如果登录时未指定默认数据库，且未使用 `USE` 切换数据库，则返回 `NULL`。

```sql
SELECT DATABASE();
```

### 获取服务器和客户端版本号

```sql
SELECT CLIENT_VERSION();

SELECT SERVER_VERSION();
```

### 获取服务器状态

服务器状态检测语句。服务器正常时返回一个数字（例如 `1`）；异常时返回错误码。该语法可兼容连接池与第三方工具对数据库服务器状态的检查，并避免因心跳检测 SQL 写错而导致连接池连接丢失。

```sql
SELECT SERVER_STATUS();
```

### 获取当前时间

```sql
SELECT NOW();
```

### 获取当前日期

```sql
SELECT TODAY();
```

### 获取当前时区

```sql
SELECT TIMEZONE();
```

### 获取当前用户

```sql
SELECT CURRENT_USER();
```

## 正则表达式过滤

### 语法

```txt
WHERE (column|tbname) match/MATCH/nmatch/NMATCH _regex_
```

### 正则表达式规范

确保使用的正则表达式符合 POSIX 的规范，具体规范内容可参见[Regular Expressions](https://pubs.opengroup.org/onlinepubs/9699919799/basedefs/V1_chap09.html)

### 使用限制

只能针对表名（`tbname`）以及 `BINARY` / `NCHAR` 类型值进行正则表达式过滤。

正则匹配字符串长度不能超过 128 字节。可通过客户端配置参数 `maxRegexStringLen` 调整上限，修改后需要重启客户端才能生效。

正则匹配使用连接字符集。Linux 和 macOS 服务端需要安装与连接字符集对应的 locale，否则查询会报错。Windows 按连接字符集解码，遇到无效编码时查询会报错。

### 示例

匹配表名为 d1001 或 d1002 的子表，并查询不以 California 开头的地点：

```sql
SELECT DISTINCT tbname FROM meters WHERE tbname MATCH '^d100[12]$' ORDER BY tbname;

SELECT DISTINCT location
FROM meters
WHERE location NMATCH '^California'
ORDER BY location;
```

## CASE 表达式

### 语法

```sql
CASE value
  WHEN compare_value THEN result
  [WHEN compare_value THEN result ...]
  [ELSE result]
END

CASE
  WHEN condition THEN result
  [WHEN condition THEN result ...]
  [ELSE result]
END
```

### 说明

`CASE` 表达式用于在 SQL 中表达 `IF ... THEN ... ELSE` 逻辑。

第一种语法返回第一个 `value` 等于 `compare_value` 的 `result`；若都不匹配，则返回 `ELSE` 后的结果；若没有 `ELSE`，则返回 `NULL`。

第二种语法返回第一个 `condition` 为真的 `result`；若都不匹配，则返回 `ELSE` 后的结果；若没有 `ELSE`，则返回 `NULL`。

`CASE` 的返回类型以第一个 `WHEN ... THEN` 的 `result` 类型为准，其余 `WHEN ... THEN` 与 `ELSE` 的结果类型都需要可转换到该类型，否则会报错。

### 示例

某设备有三个状态码，显示其状态，语句如下：

```sql
SELECT
  CASE dev_status
    WHEN 1 THEN 'Running'
    WHEN 2 THEN 'Warning'
    WHEN 3 THEN 'Downtime'
    ELSE 'Unknown'
  END
FROM dev_table;
```

统计智能电表的电压平均值，当电压小于 200 或大于 250 时认为是统计有误，修正其值为 220，语句如下：

```sql
SELECT AVG(
  CASE
    WHEN voltage < 200 OR voltage > 250 THEN 220
    ELSE voltage
  END)
FROM meters;
```

## 时间线

自 `v3.4.3.0` 起，普通 JOIN 不强制要求主键时间戳列作为连接条件，优化器会根据条件与输入顺序自动选择适用算法。这个放宽仅涉及 JOIN 的执行，不取消后续时间线函数和窗口算子的时间线要求，详见 [JOIN 的主键时间线](./05-join.md#主键时间线)。

依赖时间值或时间差的函数（如 `DERIVATIVE`、`TWA`、`ELAPSED`）和窗口算子（如 `INTERVAL`、`SESSION`、`STATE_WINDOW`）需要一条有效时间线才能执行。只依赖行序的函数可以在无时间线模式下计算，见下文。

直接查询物理表或虚拟表时，系统时间列（主键列 `ts`/`_rowts`，以及窗口伪列 `_wstart` 等派生列）自动作为有效时间线，用户无需额外操作。

当外层查询的输入来自子查询，且子查询结果中不存在系统时间列、或系统时间列不有序时，系统会自动选择输出列中第一个 `TIMESTAMP` 类型列作为 **自选时间线**。

如果不存在任何 `TIMESTAMP` 列，查询进入 **无时间线** 模式，按输入行序计算。`FIRST`、`LAST`、`LAST_ROW`、`DIFF`、`CSUM`、`MAVG`、`STATECOUNT`、`LAG`、`LEAD`、`FILL_FORWARD` 和 `UNIQUE` 按输入行顺序计算。需要时间值、时间差、时间加权或窗口边界的函数和窗口算子仍然报错，例如 `DERIVATIVE`、`TWA`、`ELAPSED`、`STATEDURATION`、`INTERP` 和 `INTERVAL`。需要稳定行序时，在子查询中显式使用 `ORDER BY`。各函数的具体行为见 [序列分析函数](./03-function/09-time-series.md#序列分析函数)，`UNIQUE` 见 [UNIQUE](./03-function/08-selection.md#unique)。

```sql
-- 子查询未输出系统时间列 ts，event_time 成为自选时间线
SELECT DIFF(val)
FROM (
  SELECT
    event_time,
    val
  FROM sensor_data
  ORDER BY event_time
);
```

```sql
-- 结果中没有 TIMESTAMP 列时，按子查询的 ORDER BY 计算相邻差值
SELECT DIFF(avg_v)
FROM (
  SELECT
    groupId,
    AVG(voltage) AS avg_v
  FROM meters
  GROUP BY groupId
  ORDER BY groupId
);
```

**注意**：自选时间线的数据质量由用户负责。如果自选时间线乱序，依赖时间差的函数（`DERIVATIVE`、`TWA`、`ELAPSED`、`STATEDURATION`、`INTERP`）结果可能无物理意义。用户应在子查询中通过 `ORDER BY` 保证自选时间线有序。无时间线模式下，不写 `ORDER BY` 时输入行顺序不保证每次相同。

## 子查询

### FROM 子查询

“嵌套查询”即在一条 SQL 语句中，内层查询的结果可作为外层查询的数据源。

从 `v2.2.0.0` 版本开始，TDengine 支持在 `FROM` 子句中使用非关联子查询（子查询不引用父查询中的参数）。也即在普通 `SELECT` 语句的表引用位置，用括号括起的独立 `SELECT` 语句代替。完整写法形如：

```sql
SELECT ... FROM (SELECT ... FROM ...) ...;
```

:::info

- 内层查询的返回结果将作为“虚拟表”供外层查询使用，此虚拟表建议起别名，以便于外层查询中方便引用。
- 外层查询支持直接通过列名或\`列名\`的形式引用内层查询的列或伪列。
- 内层和外层查询都支持普通 JOIN；子查询结果也可参与关联。ASOF/WINDOW 的输入限制见 [关联查询](./05-join.md)。
- 内层查询支持的功能特性与非嵌套的查询语句能力是一致的。
  - 如果内层排序不用于 `LIMIT` 取行，也不用于满足后续时间线运算的顺序要求，一般建议省略内层 `ORDER BY`，避免不必要的排序开销。需要最终结果有序时，应在外层指定 `ORDER BY`。
  - 内层查询同时使用 `ORDER BY` 和 `LIMIT` 时，排序决定选取哪些行；该语义在参与 JOIN 时保持不变。
- 与非嵌套的查询语句相比，外层查询所能支持的功能特性存在如下限制：
  - 计算函数部分：
    - 后续时间线函数和窗口查询对时间列及顺序的要求，见 [时间线](#时间线)。普通 JOIN 可以执行，不代表其输出已满足这些要求。
    - 计算过程需要两遍扫描的函数，在外层查询中无法正常工作。例如：此类函数包括：PERCENTILE。

:::

### 非相关标量子查询

非相关标量子查询仅返回单个值（一行一列），且执行过程不依赖外层查询的任何字段。任何符合该特征的查询语句都可以作为非相关标量子查询，也可出现在查询语句中语法定义为表达式的任意位置，并支持嵌套使用。

非相关标量子查询可以先独立计算，再将结果代入外层查询作为筛选条件或参考值，常用于基于聚合值（如平均值、最大值）的过滤，或多表查询结果结合的场景，执行效率通常高于相关子查询。

从 `v3.4.0.0` 版本开始，查询语句支持非相关标量子查询；从 `v3.4.1.0` 版本开始，流计算也支持。订阅、DDL，以及除 `INSERT INTO ... SELECT` 外的 DML 语句暂不支持。

示例如下：

```sql
SELECT
  col1,
(
  SELECT SUM(col1)
  FROM tb1
  )
FROM tb2;

SELECT col1
FROM tb2
WHERE col1 >= (
  SELECT AVG(col1)
  FROM tb1
);
```

### 相关标量子查询

相关标量子查询引用外层查询块的列。例如，以下查询为每一行读数查找同一设备的最近一条历史记录：

```sql
SELECT
  r.ts,
  r.c1,
(
  SELECT h.c1
  FROM history h
  WHERE h.device_id = r.device_id
  ORDER BY h.ts DESC
  LIMIT 1
  )
FROM readings r;
```

内层查询必须只返回一列。返回零行时，表达式结果为该列类型的 `NULL`；返回一行时，使用该行的值；返回多行时报错。`LIMIT 1` 可以明确限制结果基数。相关引用可以来自当前外层查询块或更外层的祖先查询块，内层每次执行都使用对应调用位置的值。

相关标量子查询可用于普通查询和 `INSERT INTO ... SELECT` 的查询部分。查询中的非相关子查询仍按原有方式独立计算和复用。当前不支持相关 `IN`、`EXISTS`、`ANY`、`ALL`、行子查询，以及在 `FROM` 派生表中引用外层列；这些限制不影响查询中已有的非相关子查询。流计算、订阅、DDL 及其他 DML 语句不支持相关标量子查询。`queryPolicy` 为 `4`（客户端聚合）时也不支持，查询报错 `Client query policy does not support correlated scalar subqueries`；`queryPolicy` 为 `1`、`2`、`3` 时支持。

#### NO_DECORRELATE

对于符合条件的等值相关标量子查询，TDengine 默认会执行去相关优化，将其改写为 `LEFT JOIN`：先将内表按关联键分组，再与外表做左连接。改写后仍保持标量子查询语义（无匹配时返回 `NULL`，直接查询数据列且匹配多行时仍会报错），同时避免针对每一行外层数据重复执行内层查询。

默认改写适用于满足以下主要条件的普通 `SELECT` 查询：外层和内层均读取单张普通表、子表或超级表，不含分组、窗口等子句，且外层不含聚合函数；子查询直接位于最外层的 `SELECT` 列表或 `WHERE` 条件中，通过同类型整数列或同精度 `TIMESTAMP` 列的等值条件与外层关联；内层不含 `ORDER BY` 或 `LIMIT`，仅返回单个非 `BLOB` 数据列或受支持的单值聚合（如 `AVG`、`SUM`、`MIN`、`MAX`）。不满足条件的相关标量子查询（例如范围关联，或内层包含 `ORDER BY ... LIMIT`）会自动保持逐行执行。

默认改写通常在外层结果行数较多、关联键值重复较多时更高效。但当外层过滤后仅返回少量行而内表数据量很大时，对整个内表扫描并分组的开销可能高于逐行求值。此时可使用 `/*+ NO_DECORRELATE() */` 禁用 JOIN 改写，恢复逐行执行。

该 Hint 需紧跟在 `SELECT` 之后，名称不区分大小写，不接收参数，必须使用空括号 `()`；省略括号（如 `/*+ NO_DECORRELATE */`）或传入参数（如 `/*+ NO_DECORRELATE(1) */`）时会被忽略并保持默认行为。其作用范围取决于书写位置：

- 置于最外层 `SELECT` 之后：禁用该层直接包含的所有相关标量子查询的 JOIN 改写。
- 置于某个相关标量子查询的 `SELECT` 之后：仅禁用该子查询的 JOIN 改写，同一查询中其他符合条件的相关标量子查询仍默认改写为 JOIN。

例如，假设 `alarms` 和 `readings` 的 `k` 列均为 `INT` 类型：

```sql
-- 禁用最外层 SELECT 直接包含的所有相关标量子查询的 JOIN 改写
SELECT /*+ NO_DECORRELATE() */ a.ts,
       (SELECT AVG(r.v) FROM readings r WHERE r.k = a.k),
       (SELECT MAX(r.v) FROM readings r WHERE r.k = a.k)
FROM alarms a
WHERE a.ts >= '2026-01-01 00:00:00' AND a.ts < '2026-01-01 00:05:00';

-- 仅禁用第一个相关标量子查询的 JOIN 改写，第二个仍默认改写为 JOIN
SELECT a.ts,
       (SELECT /*+ NO_DECORRELATE() */ AVG(r.v) FROM readings r WHERE r.k = a.k),
       (SELECT MAX(r.v) FROM readings r WHERE r.k = a.k)
FROM alarms a
WHERE a.ts >= '2026-01-01 00:00:00' AND a.ts < '2026-01-01 00:05:00';
```

建议使用 `EXPLAIN` 确认改写是否生效，并结合 `EXPLAIN ANALYZE` 对比启用 Hint 前后的实际耗时。执行计划的解读方法参见 [执行计划](./10-explain.md#相关标量子查询)。

### 子查询表达式

从 `v3.4.1.0` 版本开始，TDengine 支持下列子查询表达式。其中的子查询仅限非相关子查询，目前支持在查询和流计算语句中使用；订阅、DDL，以及除 `INSERT INTO ... SELECT` 外的 DML 语句暂不支持。

#### IN 子查询

`IN` 运算符与子查询组合使用时，子查询结果作为匹配列表。子查询只能输出单列，可支持任意满足输出要求的查询语句（含嵌套查询）。

```sql
-- WHERE 子句基础用法
SELECT col1
FROM tb2
WHERE col1 IN (
  SELECT col1
  FROM tb1
  WHERE f2 > 10
);

-- JOIN 关联条件中使用
SELECT a.ts
FROM tb1 a
JOIN tb2 b
  ON a.ts = b.ts
 AND a.f1 IN (
    SELECT col1
  FROM tb1
  UNION
  SELECT col1
  FROM tb2
);

-- CASE 表达式中使用
SELECT
  CASE
    WHEN f1 IN (
      SELECT f2
      FROM tb1
    ) THEN 0
    ELSE 1
  END
FROM tb1;
```

#### NOT IN 子查询

`NOT IN` 用于判断表达式的值是否与子查询返回的所有结果都不相等。子查询只能输出单列，可支持任意满足输出要求的查询语句（含嵌套查询）。

```sql
-- WHERE 子句基础用法
SELECT col1
FROM tb2
WHERE col1 NOT IN (
  SELECT col1
  FROM tb1
  WHERE f2 < 100
);

-- HAVING 子句中使用
SELECT AVG(f1)
FROM tb1
GROUP BY f1
HAVING f1 NOT IN (
  SELECT f1
  FROM tb2
  INTERVAL(10s)
);

-- JOIN 关联条件中使用
SELECT
  a.ts,
  b.val
FROM tb1 a
JOIN tb2 b
  ON a.ts = b.ts
 AND a.f2 NOT IN (
    SELECT col2
  FROM tb3
  WHERE ts > '2026-01-01'
);
```

#### ALL 子查询

`ALL` 需与比较运算符（`=`、`>`、`<`、`>=`、`<=`、`<>`）结合，判断表达式是否满足子查询返回的所有结果。子查询只能输出单列，可支持任意满足输出要求的查询语句（含嵌套查询）。

```sql
-- 大于子查询所有结果
SELECT
  col1,
  col2
FROM tb1
WHERE col1 > ALL (
  SELECT f1
  FROM tb2
  WHERE f2 > 10
);

-- 不等于子查询所有结果
SELECT col1
FROM tb1
WHERE col1 <> ALL (
  SELECT AVG(f1)
  FROM tb2
  GROUP BY f2
);

-- HAVING 子句中使用
SELECT SUM(f1)
FROM tb1
GROUP BY f1
HAVING MAX(f2) <= ALL (
  SELECT col3
  FROM tb3
  INTERVAL(1s)
);
```

#### ANY 子查询

`ANY` 需与比较运算符（`=`、`>`、`<`、`>=`、`<=`、`<>`）结合，判断表达式是否满足子查询返回的任意一个结果。子查询只能输出单列，可支持任意满足输出要求的查询语句（含嵌套查询）。

```sql
-- 小于子查询任意一个结果
SELECT
  a.ts,
  b.val
FROM tb1 a
JOIN tb2 b
  ON a.ts = b.ts
 AND a.f1 < ANY(
    SELECT col1
  FROM tb3
  UNION
  SELECT col1
  FROM tb4
);

-- INSERT INTO SELECT 中使用
INSERT INTO tb6(ts, val)
SELECT
  ts,
  f1
FROM tb1
WHERE f1 = ANY(
  SELECT col1
  FROM tb7
  WHERE ts > '2026-01-01 00:00:00'
);

-- CASE 表达式中使用
SELECT
  CASE
    WHEN f2 >= ANY(
      SELECT f3
      FROM tb8
    ) THEN 'high'
    ELSE 'low'
  END
FROM tb1;
```

#### SOME 子查询

`SOME` 与 `ANY` 功能完全等价，需与比较运算符（`=`、`>`、`<`、`>=`、`<=`、`<>`）结合。子查询只能输出单列，可支持任意满足输出要求的查询语句（含嵌套查询）。

```sql
-- HAVING 子句中使用
SELECT AVG(f1)
FROM tb1
GROUP BY f1
HAVING SUM(f2) >= SOME(
  SELECT f3
  FROM tb2
  INTERVAL(1s)
);

-- SELECT 列表中使用
SELECT
  col1,
f2 > SOME(
  SELECT f1
  FROM tb3
  ) AS flag
FROM tb1;

-- WHERE 子句基础用法
SELECT col1
FROM tb1
WHERE f3 = SOME(
  SELECT col2
  FROM tb4
  WHERE f4 < 50
);
```

#### EXISTS 子查询

`EXISTS` 仅判断子查询是否返回至少一行数据，不关注返回内容。子查询无列数限制，可支持任意满足逻辑要求的查询语句（含嵌套查询）。

```sql
-- CASE 表达式中使用
SELECT
  CASE
    WHEN EXISTS (
      SELECT 1
      FROM tb2
      WHERE tb2.col1 = 1
    ) THEN 'exist'
    ELSE 'not exist'
  END AS status
FROM tb1;

-- UNION 中组合使用
SELECT col1
FROM tb1
WHERE EXISTS (
  SELECT 1
  FROM tb4
)
UNION
SELECT col2
FROM tb2
WHERE EXISTS (
  SELECT 1
  FROM tb5
  WHERE f2 > 0
);

-- WHERE 子句基础用法
SELECT col1
FROM tb1
WHERE EXISTS (
  SELECT *
  FROM tb3
  WHERE f3 = 1
);
```

#### NOT EXISTS 子查询

`NOT EXISTS` 与 `EXISTS` 逻辑相反，判断子查询是否无数据返回。子查询无列数限制，可支持任意满足逻辑要求的查询语句（含嵌套查询）。

```sql
-- SELECT 列表中使用
SELECT
  col1,
NOT EXISTS (
  SELECT f1
  FROM tb3
  WHERE f1 = 1
  ) AS flag
FROM tb1;

-- WHERE 子句中使用
SELECT col1
FROM tb1
WHERE NOT EXISTS (
  SELECT 1
  FROM tb2
  WHERE f2 BETWEEN 10 AND 20
);

-- JOIN 关联条件中使用
SELECT a.ts
FROM tb1 a
LEFT JOIN tb2 b
       ON a.ts = b.ts
WHERE NOT EXISTS (
  SELECT 1
  FROM tb3
  WHERE tb3.col1 = 1
);
```

## UNION 子句

```sql title=语法
SELECT ...
UNION [ALL] SELECT ...
[UNION [ALL] SELECT ...]
```

TDengine 支持 `UNION [ALL]` 操作符，用于合并多个 `SELECT` 子句的查询结果。使用时需满足：

1. 各 `SELECT` 子句返回结果的列数必须一致；
2. 对应位置的列顺序相同，且数据类型相同或兼容。

合并后，结果集的列名由第一个 `SELECT` 子句定义。

以下第一条保留两块电表每行读数对应的地点，包括重复值；第二条合并后去重，每个地点只返回一行：

```sql
SELECT location
FROM d1001
UNION ALL
SELECT location
FROM d1002;

SELECT location
FROM d1001
UNION
SELECT location
FROM d1002;
```

## 示例

下面的示例基于如下建表语句：

```sql
CREATE TABLE tb1 (
  ts   TIMESTAMP,
  col1 INT,
  col2 FLOAT,
  col3 BINARY(50)
);
```

查询 tb1 刚过去的一个小时的所有记录：

```sql
SELECT *
FROM tb1
WHERE ts >= NOW - 1h;
```

查询表 tb1 从 2018-06-01 08:00:00.000 到 2018-06-02 08:00:00.000 时间范围，并且 col3 的字符串是'nny'结尾的记录，结果按照时间戳降序：

```sql
SELECT *
FROM tb1
WHERE ts > '2018-06-01 08:00:00.000'
  AND ts <= '2018-06-02 08:00:00.000'
  AND col3 LIKE '%nny'
ORDER BY ts DESC;
```

查询 col1 与 col2 的和，并取名 complex，时间大于 2018-06-01 08:00:00.000，col2 大于 1.2，结果输出仅仅 10 条记录，从第 5 条开始：

```sql
SELECT (col1 + col2) AS 'complex'
FROM tb1
WHERE ts > '2018-06-01 08:00:00.000'
  AND col2 > 1.2
LIMIT 10
OFFSET 5;
```

查询过去 10 分钟的记录，col2 的值大于 3.14，并且将结果输出到文件 `/home/testoutput.csv`：

```sql
SELECT COUNT(*) FROM tb1 WHERE ts >= NOW - 10m AND col2 > 3.14 >> /home/testoutput.csv;
```

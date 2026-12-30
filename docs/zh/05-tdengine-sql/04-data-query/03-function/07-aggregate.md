---
sidebar_label: 统计聚合函数
title: 统计聚合函数
description: 统计聚合函数的语法与使用说明
toc_max_heading_level: 4
---

## 统计聚合函数

统计聚合函数大部分为 **聚合函数**，唯一例外的是 HISTOGRAM 函数为 **集合函数**。

### DISTINCT 聚合

聚合函数支持 `DISTINCT` 关键字，对指定列去重后再进行聚合计算。语法如下：

```sql
AGG_FUNC(DISTINCT expr)
```

**支持的聚合函数**：`COUNT`、`SUM`、`AVG`、`MIN`、`MAX`。

**适用数据类型**：`expr` 可以是普通列或表达式，数据类型需满足对应聚合函数的要求。

**适用于**：表和超级表。

**使用说明**

- `COUNT(DISTINCT expr)` 返回去重后的非 NULL 值数量。
- `SUM(DISTINCT expr)` 对去重后的值求和。
- 支持与 `GROUP BY`、`PARTITION BY`、窗口子句组合使用。
- 支持 `INTERVAL`、`SESSION`、`STATE_WINDOW`、`EVENT_WINDOW`、`COUNT_WINDOW` 和 `EXTERNAL_WINDOW`，在每个窗口内独立去重。
- 同一查询中可混合使用带 DISTINCT 和不带 DISTINCT 的聚合函数，例如：

  ```sql
  SELECT
    COUNT(DISTINCT voltage),
    AVG(current)
  FROM meters;
  ```

- 当去重数据量超过内存阈值（`pqSortMemThreshold`，默认 16MB）时，自动切换为排序去重模式，利用磁盘缓冲完成计算，无需用户干预。

**限制**

- 仅 `COUNT`、`SUM`、`AVG`、`MIN`、`MAX` 支持 DISTINCT，对其他函数使用将返回错误码 `0x26B4`（"Function does not support DISTINCT"）。

**示例**

```sql
-- 统计不同电压值的数量
SELECT COUNT(DISTINCT voltage)
FROM meters;

-- 每 10 分钟窗口内的不同电压值数量
SELECT
  _wstart,
  COUNT(DISTINCT voltage)
FROM meters
INTERVAL(10m);

-- 按分组统计去重后的电压之和
SELECT
  location,
  SUM(DISTINCT voltage)
FROM meters
GROUP BY location;
```

### 基础数值聚合

#### AVG

```sql
AVG(expr)
AVG(expr) OVER(window_spec)
```

**函数分类**：聚合函数。

**窗口用法**：带 `OVER(window_spec)` 时，`AVG` 对当前窗口帧求值，并为每个输入行返回结果。`window_spec` 的语法、默认帧和使用限制见 [窗口函数](../07-window-function.md)。以下说明适用于不带 `OVER` 的调用。

**功能说明**：统计指定字段的平均值。

**返回结果类型**：`DOUBLE`。、DECIMAL。

**适用数据类型**：数值类型。

**适用于**：表和超级表。

**说明**: 当输入类型为 DECIMAL 类型时，输出类型也为 DECIMAL 类型，输出的 precision 和 scale 大小符合数据类型章节中的描述规则，通过计算 SUM 类型和 UINT64 的除法得到结果类型，若 SUM 的结果导致 DECIMAL 类型溢出，则报 DECIMAL OVERFLOW 错误。

**示例**

```sql
taos> SELECT AVG(current) FROM power.meters;
    avg(current)     |
======================
         11.400000  |
Query OK, 1 row(s) in set
```

#### COUNT

```sql
COUNT({* | expr})
COUNT({* | expr}) OVER(window_spec)
```

**函数分类**：聚合函数。

**窗口用法**：带 `OVER(window_spec)` 时，`COUNT` 对当前窗口帧求值，并为每个输入行返回结果。`window_spec` 的语法、默认帧和使用限制见 [窗口函数](../07-window-function.md)。以下说明适用于不带 `OVER` 的调用。

**功能说明**：统计指定字段的记录行数。

**返回结果类型**：`BIGINT`。

**适用数据类型**：全部类型字段。

**适用于**：表和超级表。

**使用说明**

- 可以使用星号 (\*) 来替代具体的字段，使用星号 (\*) 返回全部记录数量。
- 如果统计字段是具体的列，则返回该列中非 NULL 值的记录数量。

**示例**

```sql
taos> SELECT COUNT(*) FROM power.meters;
   count(*)   |
==============
           15 |
Query OK, 1 row(s) in set

taos> SELECT COUNT(current) FROM power.meters;
 count(current) |
================
             15 |
Query OK, 1 row(s) in set
```

#### BIT_AND

```sql
BIT_AND(expr)
```

**函数分类**：聚合函数。

**功能说明**：对一组值逐位求按位与。

**返回结果类型**：整型、`BOOL` 或 `NULL` 输入返回 `UBIGINT`（8 字节无符号整数）；`VARBINARY`、`BLOB`、`MEDIUMBLOB` 输入返回与输入相同的类型，长度等于输入长度。

**适用数据类型**：`TINYINT`、`SMALLINT`、`INT`、`BIGINT`、`UTINYINT`、`USMALLINT`、`UINT`、`UBIGINT`、`BOOL`、`NULL`，以及 `VARBINARY`、`BLOB`、`MEDIUMBLOB`。

**适用于**：表和超级表。

**使用说明**

- 整型与 `BOOL` 按 64 位无符号整数求值：有符号值先做符号扩展，`true` 转为 `1`，`false` 转为 `0`，结果取值范围为 `0` 到 `18446744073709551615`。
- `VARBINARY`、`BLOB`、`MEDIUMBLOB` 按字节求值，结果长度等于输入长度；同一分组内所有非 NULL 输入必须等长，长度不同会返回错误。
- NULL 行被跳过。组内没有非 NULL 值时，整型输入返回 64 位全 1，即 `18446744073709551615`，二进制输入返回 `NULL`。
- 空输入是否输出结果行由配置参数 `countAlwaysReturnValue` 控制：默认值 `1` 时输出一行，与 `COUNT` 一致；设置为 `0` 时不输出结果行。
- 不支持 `FLOAT`、`DOUBLE`、`DECIMAL` 和字符类型的隐式转换，需要先显式 `CAST`。

#### BIT_OR

```sql
BIT_OR(expr)
```

**函数分类**：聚合函数。

**功能说明**：对一组值逐位求按位或。

**返回结果类型**：整型、`BOOL` 或 `NULL` 输入返回 `UBIGINT`（8 字节无符号整数）；`VARBINARY`、`BLOB`、`MEDIUMBLOB` 输入返回与输入相同的类型，长度等于输入长度。

**适用数据类型**：`TINYINT`、`SMALLINT`、`INT`、`BIGINT`、`UTINYINT`、`USMALLINT`、`UINT`、`UBIGINT`、`BOOL`、`NULL`，以及 `VARBINARY`、`BLOB`、`MEDIUMBLOB`。

**适用于**：表和超级表。

**使用说明**

- 整型与 `BOOL` 按 64 位无符号整数求值：有符号值先做符号扩展，`true` 转为 `1`，`false` 转为 `0`，结果取值范围为 `0` 到 `18446744073709551615`。
- `VARBINARY`、`BLOB`、`MEDIUMBLOB` 按字节求值，结果长度等于输入长度；同一分组内所有非 NULL 输入必须等长，长度不同会返回错误。
- NULL 行被跳过。组内没有非 NULL 值时，整型输入返回 0，二进制输入返回 `NULL`。
- 空输入是否输出结果行由配置参数 `countAlwaysReturnValue` 控制：默认值 `1` 时输出一行，与 `COUNT` 一致；设置为 `0` 时不输出结果行。
- 不支持 `FLOAT`、`DOUBLE`、`DECIMAL` 和字符类型的隐式转换，需要先显式 `CAST`。

#### BIT_XOR

```sql
BIT_XOR(expr)
```

**函数分类**：聚合函数。

**功能说明**：对一组值逐位求按位异或。

**返回结果类型**：整型、`BOOL` 或 `NULL` 输入返回 `UBIGINT`（8 字节无符号整数）；`VARBINARY`、`BLOB`、`MEDIUMBLOB` 输入返回与输入相同的类型，长度等于输入长度。

**适用数据类型**：`TINYINT`、`SMALLINT`、`INT`、`BIGINT`、`UTINYINT`、`USMALLINT`、`UINT`、`UBIGINT`、`BOOL`、`NULL`，以及 `VARBINARY`、`BLOB`、`MEDIUMBLOB`。

**适用于**：表和超级表。

**使用说明**

- 整型与 `BOOL` 按 64 位无符号整数求值：有符号值先做符号扩展，`true` 转为 `1`，`false` 转为 `0`，结果取值范围为 `0` 到 `18446744073709551615`。
- `VARBINARY`、`BLOB`、`MEDIUMBLOB` 按字节求值，结果长度等于输入长度；同一分组内所有非 NULL 输入必须等长，长度不同会返回错误。
- NULL 行被跳过。组内没有非 NULL 值时，整型输入返回 0，二进制输入返回 `NULL`。
- 空输入是否输出结果行由配置参数 `countAlwaysReturnValue` 控制：默认值 `1` 时输出一行，与 `COUNT` 一致；设置为 `0` 时不输出结果行。
- 不支持 `FLOAT`、`DOUBLE`、`DECIMAL` 和字符类型的隐式转换，需要先显式 `CAST`。

#### LEASTSQUARES

```sql
LEASTSQUARES(expr, start_val, step_val)
```

**函数分类**：聚合函数。

**功能说明**：统计表中某列的值的拟合直线方程。start_val 是自变量初始值，step_val 是自变量的步长值。

**返回结果类型**：字符串表达式（斜率、截距）。

**适用数据类型**：expr 必须是数值类型。

**适用于**：表。

**示例**

```sql
taos> SELECT LEASTSQUARES(current, 1, 1) FROM power.d001;
           leastsquares(current, 1, 1)           |
==================================================
 {slop:0.100000, intercept:10.100000}            |
Query OK, 1 row(s) in set
```

#### SUM

```sql
SUM(expr)
SUM(expr) OVER(window_spec)
```

**函数分类**：聚合函数。

**窗口用法**：带 `OVER(window_spec)` 时，`SUM` 对当前窗口帧求值，并为每个输入行返回结果。`window_spec` 的语法、默认帧和使用限制见 [窗口函数](../07-window-function.md)。以下说明适用于不带 `OVER` 的调用。

**功能说明**：统计表/超级表中某列的和。

**返回结果类型**：`DOUBLE`。、BIGINT、DECIMAL。

**适用数据类型**：数值类型。

**适用于**：表和超级表。

**说明**: 输入类型为 DECIMAL 类型时，输出类型为 DECIMAL(38, scale) ，precision 为当前支持的最大值，scale 为输入类型的 scale，若 SUM 的结果溢出时，报 DECIMAL OVERFLOW 错误。

**示例**

```sql
taos> SELECT SUM(current) FROM power.meters;
   sum(current)   |
==================
         171.000 |
Query OK, 1 row(s) in set
```

### 离散度度量

#### STDDEV

```sql
STDDEV
```

**函数分类**：聚合函数。

**功能说明**：统计表中某列的总体标准差。

**返回结果类型**：`DOUBLE`。

**适用数据类型**：数值类型。

**适用于**：表和超级表。

**说明**

- `STDDEV_POP` 函数等价于 `STDDEV` 函数，从 `v3.3.3.0` 开始支持。

**示例**

```sql
-- 准备测试数据
taos> CREATE TABLE test_stddev (ts TIMESTAMP, id INT);
Query OK, 0 row(s) affected

taos> INSERT INTO test_stddev VALUES
      ('2024-01-01 00:00:00', 1) ('2024-01-01 00:00:01', 2)
      ('2024-01-01 00:00:02', 3) ('2024-01-01 00:00:03', 4)
      ('2024-01-01 00:00:04', 5);
Query OK, 5 row(s) affected

taos> SELECT id
      FROM test_stddev;
     id      |
==============
           1 |
           2 |
           3 |
           4 |
           5 |
Query OK, 5 row(s) in set

taos> SELECT STDDEV_POP(id)
      FROM test_stddev;
      stddev_pop(id)       |
============================
         1.414213562373095 |
Query OK, 1 row(s) in set
```

#### STD

**函数分类**：聚合函数。

与 [STDDEV](#stddev)  函数的行为相同，从 `v3.3.8.0` 版本开始支持。

#### STDDEV_POP

**函数分类**：聚合函数。

与 [STDDEV](#stddev)  函数的行为相同

#### STDDEV_SAMP

```sql
STDDEV_SAMP
```

**函数分类**：聚合函数。

**功能说明**：统计表中某列的样本标准差。

**版本**：`v3.3.8.0`

**返回结果类型**：`DOUBLE`。

**适用数据类型**：数值类型。

**适用于**：表和超级表。

**示例**

沿用上文 `test_stddev`（`id` 为 1～5）：

```sql
taos> SELECT STDDEV_SAMP(id)
      FROM test_stddev;
      stddev_samp(id)       |
============================
         1.58113883008419   |
Query OK, 1 row(s) in set
```

#### VARIANCE

```sql
VARIANCE(expr)
```

**函数分类**：聚合函数。

**功能说明**：统计表中某列的总体方差。

**版本**：`v3.3.3.0`

**返回结果类型**：`DOUBLE`。

**适用数据类型**：数值类型。

**适用于**：表和超级表。

**示例**

```sql
-- 准备测试数据
taos> CREATE TABLE test_var (ts TIMESTAMP, id INT);
Query OK, 0 row(s) affected

taos> INSERT INTO test_var VALUES
      ('2024-01-01 00:00:00', 3) ('2024-01-01 00:00:01', 1)
      ('2024-01-01 00:00:02', 2) ('2024-01-01 00:00:03', 4)
      ('2024-01-01 00:00:04', 5);
Query OK, 5 row(s) affected

taos> SELECT id
      FROM test_var;
     id      |
==============
           3 |
           1 |
           2 |
           4 |
           5 |
Query OK, 5 row(s) in set

taos> SELECT VARIANCE(id)
      FROM test_var;
       variance(id)        |
============================
         2.000000000000000 |
Query OK, 1 row(s) in set
```

#### VAR_POP

**函数分类**：聚合函数。

与 [VARIANCE](#variance)  函数的行为相同

#### VAR_SAMP

```sql
VAR_SAMP(expr)
```

**函数分类**：聚合函数。

**功能说明**：统计表中某列的样本方差。

**版本**：`v3.3.8.0`

**返回结果类型**：`DOUBLE`。

**适用数据类型**：数值类型。

**适用于**：表和超级表。

**示例**

沿用上文 `test_var`（`id` 为 3, 1, 2, 4, 5）：

```sql
taos> SELECT VAR_SAMP(id)
      FROM test_var;
        var_samp(id)        |
============================
         2.500000000000000 |
Query OK, 1 row(s) in set
```

#### SPREAD

```sql
SPREAD(expr)
```

**函数分类**：聚合函数。

**功能说明**：统计表中某列的最大值和最小值之差。

**返回结果类型**：`DOUBLE`。

**适用数据类型**：INTEGER、TIMESTAMP。

**适用于**：表和超级表。

**示例**

```sql
taos> SELECT SPREAD(voltage) FROM power.meters;
   spread(voltage)   |
=====================
            2.000000 |
Query OK, 1 row(s) in set
```

### 分位数与基数估算

#### APERCENTILE

```sql
APERCENTILE(expr, p [, algo_type])

algo_type: {
    "default"
  | "t-digest"
}
```

**函数分类**：聚合函数。

**功能说明**：统计表/超级表中指定列的值的近似百分比分位数，与 PERCENTILE 函数相似，但是返回近似结果。

**返回结果类型**：`DOUBLE`。

**适用数据类型**：数值类型。

**适用于**：表和超级表。

**说明**

- p 值范围是 [0,100]，当为 0 时等同 于 MIN，为 100 时等同于 MAX。
- algo_type 取值为 "default" 或 "t-digest"。输入为 "default" 时函数使用基于直方图算法进行计算。输入为 "t-digest" 时使用 t-digest 算法计算分位数的近似结果。如果不指定 algo_type 则使用 "default" 算法。
- t-digest 算法的近似结果对于输入数据顺序敏感，对超级表查询时不同的输入排序结果可能会有微小的误差。

**示例**

```sql
taos> SELECT APERCENTILE(current, 50) FROM power.meters;
 apercentile(current, 50) |
===========================
               10.800000 |
Query OK, 1 row(s) in set
```

#### HYPERLOGLOG

```sql
HYPERLOGLOG(expr)
```

**函数分类**：聚合函数。

**功能说明**

- 采用 hyperloglog 算法，返回某列的基数。该算法在数据量很大的情况下，可以明显降低内存的占用，求出来的基数是个估算值，标准误差（标准误差是多次实验，每次的平均数的标准差，不是与真实结果的误差）为 0.81%。
- 在数据量较少的时候该算法不是很准确，可以使用 `select count(data) from (select unique(col) as data from table)` 的方法。

**返回结果类型**：`INT`。EGER。

**适用数据类型**：任何类型。

**适用于**：表和超级表。

**示例**

```sql
taos> SELECT HYPERLOGLOG(voltage) FROM power.meters;
 hyperloglog(voltage) |
======================
                    3 |
Query OK, 1 row(s) in set
```

#### PERCENTILE

```sql
PERCENTILE(expr, p [, p1] ... )
PERCENTILE(expr, p) OVER(window_spec)
```

**函数分类**：聚合函数。

**窗口用法**：带 `OVER(window_spec)` 时，`PERCENTILE` 对当前窗口帧求值，并为每个输入行返回结果。`window_spec` 的语法、默认帧和使用限制见 [窗口函数](../07-window-function.md)。以下说明适用于不带 `OVER` 的调用。

**功能说明**：统计表中某列的值百分比分位数。

**返回结果类型**：该函数最小参数个数为 2 个，最大参数个数为 11 个。可以最多同时返回 10 个百分比分位数。当参数个数为 2 时，返回一个分位数，类型为 DOUBLE，当参数个数大于 2 时，返回类型为 VARCHAR，格式为包含多个返回值的 JSON 数组。

**应用字段**：数值类型。

**适用于**：表。

**使用说明**

- PERCENTILE 函数不支持虚拟表。
- *P* 值取值范围 0≤*P*≤100，为 0 的时候等同于 MIN，为 100 的时候等同于 MAX;
- 同时计算针对同一列的多个分位数时，建议使用一个 PERCENTILE 函数和多个参数的方式，能很大程度上降低查询的响应时间。
  比如，使用查询 `SELECT percentile(col, 90, 95, 99) FROM table`，性能会优于 `SELECT percentile(col, 90), percentile(col, 95), percentile(col, 99) from table`。

**示例**

```sql
taos> SELECT PERCENTILE(current, 50) FROM power.d001;
 percentile(current, 50) |
==========================
              10.350000 |
Query OK, 1 row(s) in set

taos> SELECT PERCENTILE(current, 25, 75) FROM power.d001;
  percentile(current, 25, 75)  |
================================
 [10.250000, 10.450000]        |
Query OK, 1 row(s) in set
```

### 字符串聚合

#### GROUP_CONCAT

```sql
GROUP_CONCAT(expr)
```

**函数分类**：聚合函数。

**功能说明**：将多个字段值连接为一个字符串。

**版本**：`v3.3.8.0`

**返回结果类型**：`VARCHAR`。

**适用数据类型**：字符串类型。

**适用于**：表和超级表。

**示例**

```sql
taos> SELECT
        str1,
        str2
      FROM test_var;
     id      |      id      |
=============================
          a1 |       b1     |
          a2 |       b2     |
          a3 |       b3     |
Query OK, 3 row(s) in set

taos> SELECT GROUP_CONCAT(str1, str2, ':')
      FROM test_var;
         group_concat(str1, str2, ':')   |
==========================================
         a1b1:a2b2:a3b3                  |
Query OK, 1 row(s) in set
```

### 区间统计

区间统计函数为 **集合函数**（N→K），将输入数据按区间归箱，输出每个区间的统计结果。K 由 bins 参数在解析期确定。

#### HISTOGRAM

```sql
HISTOGRAM(expr，bin_type, bin_description, normalized)
```

**函数分类**：集合函数。

**功能说明**：统计数据按照用户指定区间的分布。

**返回结果类型**：如归一化参数 normalized 设置为 1，返回结果为 DOUBLE 类型，否则为 BIGINT 类型。

**适用数据类型**：数值型字段。

**适用于**：表和超级表。

**详细说明**

- bin_type 用户指定的分桶类型，有效输入类型为 "user_input"、"linear_bin"、"log_bin"。
- bin_description 描述如何生成分桶区间，针对三种桶类型，分别为以下描述格式 (均为 JSON 格式字符串)：
  - "user_input": "[1, 3, 5, 7]"
       用户指定 bin 的具体数值。

  - "linear_bin": "\{"start": 0.0, "width": 5.0, "count": 5, "infinity": true}"
       "start" 表示数据起始点，"width" 表示每次 bin 偏移量，"count" 为 bin 的总数，"infinity" 表示是否添加（-inf, inf）作为区间起点和终点，
       生成区间为[-inf, 0.0, 5.0, 10.0, 15.0, 20.0, +inf]。

  - "log_bin": "\{"start":1.0, "factor": 2.0, "count": 5, "infinity": true}"
       "start" 表示数据起始点，"factor" 表示按指数递增的因子，"count" 为 bin 的总数，"infinity" 表示是否添加（-inf, inf）作为区间起点和终点，
       生成区间为[-inf, 1.0, 2.0, 4.0, 8.0, 16.0, +inf]。
- normalized 是否将返回结果归一化到 0~1 之间。有效输入为 0 和 1。

**示例**

```sql
taos> SELECT HISTOGRAM(voltage, "user_input", "[219, 221, 223]", 0) FROM power.meters;
     lower     |    upper     |    count    |
================================================
-2147483647    |        219   |           5 |
         219   |        221   |           7 |
         221   | 2147483647   |           3 |
Query OK, 3 row(s) in set
```

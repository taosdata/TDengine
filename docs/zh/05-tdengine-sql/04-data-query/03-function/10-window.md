---
sidebar_label: 窗口函数
title: 窗口函数
description: 专用窗口函数的语法与使用说明
---

## 窗口函数

以下八个函数均为专用窗口函数，必须带 `OVER` 子句，并在窗口中指定 `ORDER BY`。`window_spec` 表示包含可选 `PARTITION BY`、必选 `ORDER BY` 及可选窗口帧的窗口规范；引用命名窗口时写作 `OVER window_name`。完整语法和使用限制见 [窗口函数](../07-window-function.md)。

序号与分布函数忽略窗口帧，按整个分区计算；取值函数按当前窗口帧计算。取值函数未显式指定帧时，当前实现默认使用 `ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW`，不会自动包含当前行之后的并列行（peer rows），因此 `LAST_VALUE` 默认返回当前行的值。要取整个分区的首尾值，可显式使用 `ROWS BETWEEN UNBOUNDED PRECEDING AND UNBOUNDED FOLLOWING`。

### ROW_NUMBER

```sql
ROW_NUMBER() OVER(window_spec)
```

**函数分类**：窗口函数。

**功能说明**：返回当前行在分区内的行号，从 `1` 开始连续递增。排序值相同的行仍分配不同的行号；需要稳定的行号时，应在窗口 `ORDER BY` 中添加能唯一确定行序的排序列。

**返回结果类型**：`BIGINT`。

**示例**

```sql
SELECT
  ts,
  groupid,
  voltage,
  ROW_NUMBER() OVER(PARTITION BY groupid ORDER BY voltage, ts) AS row_number_result
FROM meters
ORDER BY groupid, voltage, ts;
```

### RANK

```sql
RANK() OVER(window_spec)
```

**函数分类**：窗口函数。

**功能说明**：返回当前行在分区内的名次，从 `1` 开始。窗口 `ORDER BY` 的全部排序值相同的行（peer rows）名次相同，后续名次跳过并列行占据的位置。例如，排序值为 `10、10、20` 时，名次为 `1、1、3`。

**返回结果类型**：`BIGINT`。

**示例**

```sql
SELECT
  ts,
  groupid,
  voltage,
  RANK() OVER(PARTITION BY groupid ORDER BY voltage) AS rank_result
FROM meters
ORDER BY groupid, voltage, ts;
```

### DENSE_RANK

```sql
DENSE_RANK() OVER(window_spec)
```

**函数分类**：窗口函数。

**功能说明**：返回当前行在分区内的连续名次，从 `1` 开始。窗口 `ORDER BY` 的全部排序值相同的行名次相同，后续名次连续、不跳号。例如，排序值为 `10、10、20` 时，名次为 `1、1、2`。

**返回结果类型**：`BIGINT`。

**示例**

```sql
SELECT
  ts,
  groupid,
  voltage,
  DENSE_RANK() OVER(PARTITION BY groupid ORDER BY voltage) AS dense_rank_result
FROM meters
ORDER BY groupid, voltage, ts;
```

### PERCENT_RANK

```sql
PERCENT_RANK() OVER(window_spec)
```

**函数分类**：窗口函数。

**功能说明**：返回当前行在分区内的相对名次，计算公式为 `(RANK() - 1) / (分区行数 - 1)`。分区只有一行时返回 `0`；并列行的结果相同。例如，排序值为 `10、10、20` 时，结果为 `0、0、1`。

**返回结果类型**：`DOUBLE`。

**示例**

```sql
SELECT
  ts,
  groupid,
  voltage,
  PERCENT_RANK() OVER(PARTITION BY groupid ORDER BY voltage) AS percent_rank_result
FROM meters
ORDER BY groupid, voltage, ts;
```

### CUME_DIST

```sql
CUME_DIST() OVER(window_spec)
```

**函数分类**：窗口函数。

**功能说明**：返回当前行在分区内的累计分布，等于按窗口排序位于当前行之前以及与当前行并列的行数之和，除以分区总行数。并列行的结果相同；分区只有一行时返回 `1`。例如，排序值为 `10、10、20` 时，结果为 `2/3、2/3、1`。

**返回结果类型**：`DOUBLE`。

**示例**

```sql
SELECT
  ts,
  groupid,
  voltage,
  CUME_DIST() OVER(PARTITION BY groupid ORDER BY voltage) AS cume_dist_result
FROM meters
ORDER BY groupid, voltage, ts;
```

### FIRST_VALUE

```sql
FIRST_VALUE(expr) OVER(window_spec)
```

**函数分类**：窗口函数。

**功能说明**：返回当前窗口帧内第一行的 `expr` 值。目标行的值为 `NULL` 时返回 `NULL`，不跳过空值；窗口帧为空时也返回 `NULL`。取值顺序由窗口 `ORDER BY` 决定。

**返回结果类型**：同 `expr`。

与 `FIRST` 不同，`FIRST_VALUE` 不会跳过帧首行的 `NULL` 值。

**示例**

```sql
SELECT
  ts,
  groupid,
  current,
  FIRST_VALUE(current) OVER(PARTITION BY groupid ORDER BY ts ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW) AS first_value_result
FROM meters
ORDER BY groupid, ts;
```

### LAST_VALUE

```sql
LAST_VALUE(expr) OVER(window_spec)
```

**函数分类**：窗口函数。

**功能说明**：返回当前窗口帧内最后一行的 `expr` 值。目标行的值为 `NULL` 时返回 `NULL`，不跳过空值；窗口帧为空时也返回 `NULL`。取值顺序由窗口 `ORDER BY` 决定。

**返回结果类型**：同 `expr`。

与 `LAST` 不同，`LAST_VALUE` 不会跳过帧末行的 `NULL` 值。

**示例**

```sql
SELECT
  ts,
  groupid,
  current,
  LAST_VALUE(current) OVER(PARTITION BY groupid ORDER BY ts ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW) AS last_value_result
FROM meters
ORDER BY groupid, ts;
```

### NTH_VALUE

```sql
NTH_VALUE(expr, n) OVER(window_spec)
```

**函数分类**：窗口函数。

**功能说明**：返回当前窗口帧内第 `n` 行的 `expr` 值，从帧首行开始按窗口排序计数。`n` 必须为大于等于 `1` 的整数常量。目标行的值为 `NULL`，或帧内不足 `n` 行时，返回 `NULL`。空值行也占据一个位置。

**返回结果类型**：同 `expr`。

**示例**

```sql
SELECT
  ts,
  groupid,
  current,
  NTH_VALUE(current, 2) OVER(PARTITION BY groupid ORDER BY ts ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW) AS nth_value_result
FROM meters
ORDER BY groupid, ts;
```

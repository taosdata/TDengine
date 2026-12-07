---
sidebar_label: 自定义函数
title: 自定义函数（UDF）
description: 创建、管理与调用用户自定义函数（UDF）
---

除内置函数外，还可以编写自定义函数逻辑并注册到 TDengine 中使用。UDF 分为**标量函数**和**聚合函数**两类，分别对应逐行变换和多行归约两种计算模式，支持 C 和 Python 两种实现语言。

## 创建 UDF

通过 SQL 在系统中加载客户端所在主机上的 UDF 函数库。创建成功后，当前集群的所有用户均可在 SQL 中使用这些函数。UDF 保存在 mnode 上，重启后仍然可用。

创建时须区分标量函数与聚合函数：若声明的函数类别有误，调用时会报错。同时需保证输入数据类型与 UDF 程序匹配，输出数据类型与 `OUTPUTTYPE` 匹配。

:::note
UDF 只能通过原生连接创建，不支持通过 REST 接口或 HTTP 管理界面操作。
:::

### 创建标量函数

```sql
CREATE [OR REPLACE] FUNCTION function_name
  AS library_path
  OUTPUTTYPE output_type
  [LANGUAGE 'C|Python'];
```

**参数说明**

- `OR REPLACE`：若同名函数已存在，则替换其属性；否则报错。
- `function_name`：SQL 中调用时使用的函数名，全局唯一。
- `library_path`：C 语言为动态链接库的绝对路径（通常为 `.so` 文件）；Python 为 UDF 实现文件的绝对路径。路径须用英文单引号或双引号括起。
- `output_type`：返回值的数据类型，如 `INT`、`DOUBLE`、`VARCHAR(n)` 等。
- `LANGUAGE 'C|Python'`：实现语言；省略时默认为 C。Python 要求 3.7 及以上版本。

**示例**

`bit_and` 对两列整数逐行做按位与，返回 `INT`：

```sql
CREATE FUNCTION bit_and
  AS '/home/taos/udf_example/libbitand.so'
  OUTPUTTYPE INT;
```

用 `OR REPLACE` 更新已有函数——将实现切换为 Python 版本并把返回类型扩展为 `BIGINT`：

```sql
CREATE OR REPLACE FUNCTION bit_and
  AS '/home/taos/udf_example/bit_and.py'
  OUTPUTTYPE BIGINT
  LANGUAGE 'Python';
```

### 创建聚合函数

```sql
CREATE [OR REPLACE] AGGREGATE FUNCTION function_name
  AS library_path
  OUTPUTTYPE output_type
  [BUFSIZE buffer_size]
  [LANGUAGE 'C|Python'];
```

**参数说明**

- `OR REPLACE`：若同名函数已存在，则替换其属性。
- `function_name`：SQL 调用名，须与函数实现中的实际函数名一致（C 语言尤其注意）。
- `library_path`：同标量函数。
- `output_type`：返回值数据类型。
- `BUFSIZE`：中间结果缓冲区大小，单位为字节；不需要中间状态时可省略。
- `LANGUAGE 'C|Python'`：省略时默认为 C。

**示例**

`l2norm` 对一列浮点数计算 L2 范数（欧几里得范数），需要 8 字节中间状态：

```sql
CREATE AGGREGATE FUNCTION l2norm
  AS '/home/taos/udf_example/libl2norm.so'
  OUTPUTTYPE DOUBLE
  BUFSIZE 8;
```

扩大中间缓冲区（例如函数升级后需要更多中间状态）：

```sql
CREATE OR REPLACE AGGREGATE FUNCTION l2norm
  AS '/home/taos/udf_example/libl2norm.so'
  OUTPUTTYPE DOUBLE
  BUFSIZE 64;
```

如何编写 UDF 实现代码，参见 [UDF 编程接口](../../10-developer-guide/06-udf.md)。

## 管理 UDF

### 查看已注册函数

列出当前集群中所有可用的 UDF：

```sql
SHOW FUNCTIONS;
```

输出示例：

```text
taos> SHOW FUNCTIONS;
        name         |
======================
 bit_and             |
 l2norm              |
Query OK, 2 row(s) in set
```

### 删除函数

```sql
DROP FUNCTION function_name;
```

- `function_name`：要删除的函数名，与 `CREATE` 时指定的名称一致。

```sql
DROP FUNCTION bit_and;
DROP FUNCTION l2norm;
```

## 调用 UDF

在 SQL 语句中直接用创建时指定的函数名调用 UDF，用法与内置函数相同。

### 调用标量函数

标量 UDF 对每行输入产生一行输出，可用于 `SELECT` 列表、`WHERE` 子句和表达式中：

```sql
-- 对子表 d001 的 voltage 和 current 列逐行计算按位与
SELECT ts, bit_and(voltage, CAST(current AS INT)) AS va_bits
FROM power.d001
ORDER BY ts
LIMIT 5;

-- 在 WHERE 中使用 UDF 过滤
SELECT ts, voltage, current
FROM power.d001
WHERE bit_and(voltage, 15) > 0
ORDER BY ts
LIMIT 5;
```

### 调用聚合函数

聚合 UDF 对整个输入集（或每个分组）归约为单个结果，用法与 `SUM`、`AVG` 等内置聚合函数相同：

```sql
-- 计算超级表所有子表 current 列的 L2 范数
SELECT l2norm(current) AS current_l2
FROM power.meters;

-- 按子表分组，分别计算每个采集点的 current L2 范数
SELECT tbname, l2norm(current) AS current_l2
FROM power.meters
PARTITION BY tbname;

-- 结合时间窗口，对每个 1 小时窗口计算 L2 范数
SELECT
  _wstart AS window_start,
  tbname,
  l2norm(current) AS current_l2
FROM power.meters
PARTITION BY tbname
INTERVAL(1h);
```

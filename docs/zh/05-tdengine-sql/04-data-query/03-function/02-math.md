---
sidebar_label: 数学函数
title: 数学函数
description: 数学函数的语法与使用说明
---

## 数学函数

数学函数均为 **标量函数**。

### ABS

```sql
ABS(expr)
```

**函数分类**：标量函数。

**功能说明**：获得指定字段的绝对值。

**返回结果类型**：与指定字段的原始数据类型一致。

**适用数据类型**：数值类型。

**嵌套子查询支持**：适用于内层查询和外层查询。

**适用于**：表和超级表。

**使用说明**：只能与普通列，选择（Selection）、投影（Projection）函数一起使用，不能与聚合（Aggregation）函数一起使用。

**示例**

```sql
taos> SELECT ABS(-3.14), ABS(3.14), ABS(0);
     abs(-3.14)      |      abs(3.14)      |       abs(0)        |
==================================================================
 3.140000000000000   |  3.140000000000000  |  0.000000000000000  |
Query OK, 1 row(s) in set
```

### ACOS

```sql
ACOS(expr)
```

**函数分类**：标量函数。

**功能说明**：获得指定字段的反余弦结果。

**返回结果类型**：`DOUBLE`。

**适用数据类型**：数值类型。

**嵌套子查询支持**：适用于内层查询和外层查询。

**适用于**：表和超级表。

**使用说明**：只能与普通列，选择（Selection）、投影（Projection）函数一起使用，不能与聚合（Aggregation）函数一起使用。

**示例**

```sql
taos> SELECT ACOS(1), ACOS(0), ACOS(-1);
       acos(1)        |       acos(0)        |       acos(-1)       |
======================================================================
 0.000000000000000    |  1.570796326794897   |  3.141592653589793   |
Query OK, 1 row(s) in set
```

### ASIN

```sql
ASIN(expr)
```

**函数分类**：标量函数。

**功能说明**：获得指定字段的反正弦结果。

**返回结果类型**：`DOUBLE`。

**适用数据类型**：数值类型。

**嵌套子查询支持**：适用于内层查询和外层查询。

**适用于**：表和超级表。

**使用说明**：只能与普通列，选择（Selection）、投影（Projection）函数一起使用，不能与聚合（Aggregation）函数一起使用。

**示例**

```sql
taos> SELECT ASIN(0), ASIN(1), ASIN(-1);
       asin(0)        |       asin(1)        |       asin(-1)       |
======================================================================
 0.000000000000000    |  1.570796326794897   | -1.570796326794897   |
Query OK, 1 row(s) in set
```

### ATAN

```sql
ATAN(expr)
ATAN(y, x)
ATAN2(y, x)
```

**函数分类**：标量函数。

**功能说明**：单参数形式返回 `expr` 的反正切值。双参数形式返回 `y/x` 的反正切值，根据 `y` 和 `x` 的符号确定象限。结果以弧度表示；任一参数为 NULL 时返回 NULL。`x` 为 0 且 `y` 不为 0 时返回正或负 π/2，两个参数均为 0 时返回 0。

**返回结果类型**：`DOUBLE`。

**适用数据类型**：数值类型。

**嵌套子查询支持**：适用于内层查询和外层查询。

**适用于**：表和超级表。

**使用说明**：只能与普通列，选择（Selection）、投影（Projection）函数一起使用，不能与聚合（Aggregation）函数一起使用。

**示例**

```sql
taos> SELECT ATAN(0), ATAN(1), ATAN(-1);
       atan(0)        |       atan(1)        |       atan(-1)       |
======================================================================
 0.000000000000000    |  0.785398163397448   | -0.785398163397448   |
Query OK, 1 row(s) in set
```

### BIT_COUNT

```sql
BIT_COUNT(expr)
```

**函数分类**：标量函数。

**功能说明**：返回 `expr` 二进制表示中值为 1 的位数（population count）。数值、时间与文本参数按 64 位整数计数，二进制参数按字节序列计数。

**版本**：`v3.4.5.0`

**返回结果类型**：`BIGINT`。数值、时间与文本参数的取值范围为 0～64；`VARBINARY`、`BLOB`、`MEDIUMBLOB` 参数的上限为 8 × 字节长度。

**适用数据类型**：TINYINT、SMALLINT、INT、BIGINT 及其无符号类型、BOOL、FLOAT、DOUBLE、DECIMAL、VARCHAR、NCHAR、VARBINARY、BLOB、MEDIUMBLOB、TIMESTAMP。

**嵌套子查询支持**：适用于内层查询和外层查询。

**适用于**：表和超级表。

**使用说明**

- 若 `expr` 为 NULL，返回 NULL。
- 有符号整数按 64 位补码计数。
- 无符号整数按 64 位零扩展计数。
- BOOL 的 TRUE 视为 1，FALSE 视为 0。
- FLOAT、DOUBLE、DECIMAL 先四舍五入到最近的整数（恰好为半值时远离 0），再按 64 位补码计数；NaN、正负无穷以及四舍五入后超出 BIGINT 范围的值返回 NULL。
- VARCHAR、NCHAR 按十进制整数前缀解析：跳过前导空白，识别可选正负号，遇到非数字字符即结束；无法解析时返回 0，整数部分溢出时饱和到 BIGINT 边界，不产生告警。
- VARBINARY、BLOB、MEDIUMBLOB 按原始字节逐位计数，不做数值解析和字符集转换；空串返回 0。
- TIMESTAMP 按连接时区格式化为 `YYYYMMDDHHMMSS` 十进制数值，小数秒四舍五入到秒；再对该数值按 64 位补码计数。

### BIN

```sql
BIN(expr)
```

**函数分类**：标量函数。

**功能说明**：返回 `expr` 按 64 位整数解释后的二进制字符串表示，等价于 MySQL 的 `CONV(expr,10,2)`。

**版本**：`v3.4.5.0`

**返回结果类型**：`VARCHAR`，最长 64 字符，无前导零。

**适用数据类型**：TINYINT、SMALLINT、INT、BIGINT 及其无符号类型、BOOL、FLOAT、DOUBLE、DECIMAL、VARCHAR、NCHAR、TIMESTAMP。

**嵌套子查询支持**：适用于内层查询和外层查询。

**适用于**：表和超级表。

**使用说明**

- 若 `expr` 为 NULL，返回 NULL。
- 有符号整数按 64 位补码输出，因此负数结果固定为 64 字符；无符号整数按 64 位零扩展，正数输出省略前导零。
- BOOL 的 TRUE 视为 1，FALSE 视为 0。
- FLOAT、DOUBLE、DECIMAL 先四舍五入到最近的整数（恰好为半值时远离 0）；NaN、正负无穷以及超出 BIGINT 范围的值返回 NULL。
- VARCHAR、NCHAR 按十进制整数前缀解析：跳过前导空白，识别可选正负号，遇到非数字字符即结束；无法解析时返回 0；整数部分溢出时饱和到 BIGINT 边界，不产生告警。
- TIMESTAMP 按连接时区格式化为 `YYYYMMDDHHMMSS` 后再输出。
- 不支持 `VARBINARY`、`BLOB`、`MEDIUMBLOB`、`JSON`、`GEOMETRY`。

**示例**

```sql
SELECT BIN(12);                                  -- '1100'
SELECT BIN(0);                                   -- '0'
SELECT BIN(-1);                                  -- 64 个 '1'
SELECT BIN('12abc');                             -- '1100'
SELECT BIN(CAST(18446744073709551615 AS BIGINT UNSIGNED)); -- 64 个 '1'
```

### CEIL

```sql
CEIL(expr)
CEILING(expr)
```

**函数分类**：标量函数。

**功能说明**：获得指定字段的向上取整数的结果。

**返回结果类型**：与指定字段的原始数据类型一致。

**适用数据类型**：数值类型。

**适用于**：表和超级表。

**嵌套子查询支持**：适用于内层查询和外层查询。

**使用说明**：只能与普通列，选择（Selection）、投影（Projection）函数一起使用，不能与聚合（Aggregation）函数一起使用。`CEILING` 是 `CEIL` 的同义词，对包括 `NULL`、负数、精确值数值类型在内的所有输入，返回值和类型与 `CEIL` 完全一致。

**示例**

```sql
taos> SELECT CEIL(3.1), CEIL(3.9), CEIL(-3.1);
      ceil(3.1)       |      ceil(3.9)       |     ceil(-3.1)      |
======================================================================
 4.000000000000000    |  4.000000000000000   | -3.000000000000000  |
Query OK, 1 row(s) in set
```

### CORR

```sql
CORR(expr1, expr2)
```

**函数分类**：聚合函数。

**功能说明**：计算两列数据之间的皮尔逊相关系数（Pearson correlation coefficient），该数值反映了两个序列之间的线性关系强度和方向，返回结果在 -1 和 1 之间。

**版本**：`v3.3.8.0`

**返回结果类型**：`DOUBLE`。

**适用数据类型**

- `expr1`：数值类型。
- `expr2`：数值类型。

**嵌套子查询支持**：适用于内层查询和外层查询。

**适用于**：表和超级表。

**使用说明**

- 若 `expr1` 或 `expr2` 为 NULL，返回 NULL。

**示例**

```sql
-- 准备测试数据
taos> CREATE TABLE test_corr (ts TIMESTAMP, k INT, j INT);
Query OK, 0 row(s) affected

taos> INSERT INTO test_corr VALUES
      ('2024-01-01 00:00:00', 1, 2) ('2024-01-01 00:00:01', 2, 3)
      ('2024-01-01 00:00:02', 3, 5) ('2024-01-01 00:00:03', 4, 7)
      ('2024-01-01 00:00:04', 5, 8);
Query OK, 5 row(s) affected

taos> SELECT
        k,
        j
      FROM test_corr;
      k      |      j      |
============================
           1 |           2 |
           2 |           3 |
           3 |           5 |
           4 |           7 |
           5 |           8 |
Query OK, 5 row(s) in set

taos> SELECT CORR(k, j)
      FROM test_corr;
         corr(k,j)         |
============================
         0.992277876713668 |
Query OK, 1 row(s) in set
```

### COS

```sql
COS(expr)
```

**函数分类**：标量函数。

**功能说明**：获得指定字段的余弦结果。

**返回结果类型**：`DOUBLE`。

**适用数据类型**：数值类型。

**嵌套子查询支持**：适用于内层查询和外层查询。

**适用于**：表和超级表。

**使用说明**：只能与普通列，选择（Selection）、投影（Projection）函数一起使用，不能与聚合（Aggregation）函数一起使用。

**示例**

```sql
taos> SELECT COS(0), COS(PI()/2), COS(PI());
        cos(0)         |      cos(pi()/2)     |       cos(pi)        |
======================================================================
 1.000000000000000    |  0.000000000000000   | -1.000000000000000   |
Query OK, 1 row(s) in set
```

### DEGREES

```sql
DEGREES(expr)
```

**函数分类**：标量函数。

**功能说明**：计算指定参数由弧度值转为角度后的值。

**版本**：`v3.3.3.0`

**返回结果类型**：`DOUBLE`。

**适用数据类型**：数值类型。

**嵌套子查询支持**：适用于内层查询和外层查询。

**适用于**：表和超级表。

**使用说明**

- 如果 `expr` 为 NULL，则返回 NULL。
- degree = radian * 180 / π。
- 只能与普通列，选择（Selection）、投影（Projection）函数一起使用，不能与聚合（Aggregation）函数一起使用。

**示例**

```sql
taos> SELECT DEGREES(PI());
       degrees(pi())       |
============================
       180.000000000000000 |
Query OK, 1 row(s) in set
```

### EXP

```sql
EXP(expr)
```

**函数分类**：标量函数。

**功能说明**：返回 e（自然对数的底）的指定乘方后的值。

**版本**：`v3.3.3.0`

**返回结果类型**：`DOUBLE`。

**适用数据类型**：数值类型。

**嵌套子查询支持**：适用于内层查询和外层查询。

**适用于**：表和超级表。

**使用说明**

- 如果 `expr` 为 NULL，返回 NULL。
- 只能与普通列，选择（Selection）、投影（Projection）函数一起使用，不能与聚合（Aggregation）函数一起使用。

**示例**

```sql
taos> SELECT EXP(2);
          exp(2)           |
============================
         7.389056098930650 |
Query OK, 1 row(s) in set
```

### FORMAT

```sql
FORMAT(X, D [, locale])
```

**函数分类**：标量函数。

**功能说明**：将数值 `X` 四舍五入到 `D` 位小数，并按千分位分组格式化为字符串，形如 `#,###,###.##`。语义参照 [MySQL FORMAT](https://mysql.net.cn/doc/refman/8.0/en/string-functions.html#function_format)。

**版本**：`v3.4.5.0`

**返回结果类型**：`VARCHAR`。

**适用数据类型**：`X` 为数值类型（整数、浮点）或 `DECIMAL`；`D` 为数值类型；`locale` 为字符串常量。

**嵌套子查询支持**：适用于内层查询和外层查询。

**适用于**：表和超级表。

**使用说明**

- `X` 或 `D` 为 NULL 时返回 NULL。
- `D` 为负数时按 0 处理，结果不含小数点及小数部分；`D` 为非整数时先四舍五入取整；`D` 大于 30 时按 30 处理。
- `locale` 省略或为 NULL 时使用默认 `en_US`。
- 目前支持的 `locale` 为 `en_US`（千分位符 `,`、小数点符 `.`）和 `de_DE`（千分位符 `.`、小数点符 `,`），两者均按每 3 位分组。
- 指定不支持的 `locale` 时报错。
- 负数的负号位于结果最前，千分位分组只作用于其绝对值部分。
- `DECIMAL` 类型按精确十进制舍入，不经过浮点转换。

**示例**

```sql
taos> SELECT FORMAT(12332.123456, 4);
 format(12332.123456,4) |
==========================
            12,332.1235 |
Query OK, 1 row(s) in set

taos> SELECT FORMAT(12332.2, 0);
 format(12332.2,0) |
====================
            12,332 |
Query OK, 1 row(s) in set

taos> SELECT FORMAT(12332.2, 2, 'de_DE');
 format(12332.2,2,'de_DE') |
============================
                   12.332,20 |
Query OK, 1 row(s) in set

taos> SELECT FORMAT(NULL, 2);
 format(null,2) |
=================
 NULL           |
Query OK, 1 row(s) in set
```

### FLOOR

```sql
FLOOR(expr)
```

**函数分类**：标量函数。

**功能说明**：获得指定字段的向下取整数的结果。其他使用说明参见 [CEIL](#ceil) 函数描述。

### GREATEST

```sql
GREATEST(expr1, expr2[, expr]...)
```

**函数分类**：标量函数。

**功能说明**：获得输入的所有参数中的最大值。该函数最小参数个数为 2 个。

**使用说明**：`v3.3.6.0`

**返回结果类型**：参考比较规则，比较类型即为最终返回类型。

**适用数据类型**

- 数值类型：包括 bool 型，整型和浮点型
- 字符串类型：包括 nchar 和 varchar 类型。

**比较规则**：以下规则描述了比较操作的转换方式：

- 如果有任何一个参数为 NULL，则比较结果为 NULL。（如需跳过 NULL 参数，参见下方 `ignoreNullInGreatest` 配置项。）
- 如果比较操作中的所有参数都是字符串类型，按照字符串类型比较
- 如果所有参数都是数值类型，则将它们作为数值类型进行比较。
- 如果参数中既有字符串类型，也有数值类型，根据 compareAsStrInGreatest 配置项，统一作为字符串或者数值进行比较。默认按照字符串比较。
- 在所有情况下，不同类型比较，比较类型会选择范围更大的类型进行比较，例如作为整数类型比较时，如果存在 BIGINT 类型，必定会选择 BIGINT 作为比较类型。

**相关配置项**

- `compareAsStrInGreatest`（客户端配置）：为 `1` 表示同时存在字符串类型和数值类型时统一转为字符串比较，为 `0` 表示统一转为数值类型比较。默认为 `1`。
- `ignoreNullInGreatest`（客户端配置，自 `v3.4.2.0` 起支持）：为 `0`（默认）时任一参数为 NULL 则结果为 NULL；为 `1` 时跳过 NULL 参数，仅在非 NULL 值之间进行比较，若所有参数均为 NULL 仍返回 NULL。该项与 `compareAsStrInGreatest` 正交，仅影响 NULL 参数的处理，非 NULL 值之间的比较规则不变。

**示例**

```sql
taos> SELECT GREATEST(1, 5, 3), GREATEST('banana', 'apple', 'cherry');
 greatest(1,5,3) | greatest('banana','apple','cherry') |
========================================================
               5 | cherry                              |
Query OK, 1 row(s) in set

taos> SELECT GREATEST(1, NULL, 3);
 greatest(1,null,3) |
=====================
 NULL               |
Query OK, 1 row(s) in set
```

### LEAST

```sql
LEAST(expr1, expr2[, expr]...)
```

**函数分类**：标量函数。

**功能说明**：获得输入的所有参数中的最小值。其余部分说明同 [GREATEST](#greatest) 函数。

**示例**

```sql
taos> SELECT LEAST(1, 5, 3), LEAST('banana', 'apple', 'cherry');
  least(1,5,3)  | least('banana','apple','cherry') |
================================================================
              1 | apple                            |
Query OK, 1 row(s) in set
```

### LN

```sql
LN(expr)
```

**函数分类**：标量函数。

**功能说明**：返回指定参数的自然对数。

**版本**：`v3.3.3.0`

**返回结果类型**：`DOUBLE`。

**适用数据类型**：数值类型。

**嵌套子查询支持**：适用于内层查询和外层查询。

**适用于**：表和超级表。

**使用说明**

- 如果 `expr` 为 NULL，返回 NULL。
- 如果 `epxr` 小于等于 0，返回 NULL。
- 只能与普通列，选择（Selection）、投影（Projection）函数一起使用，不能与聚合（Aggregation）函数一起使用。

**示例**

```sql
taos> SELECT LN(10);
          ln(10)           |
============================
         2.302585092994046 |
Query OK, 1 row(s) in set
```

### LOG

```sql
LOG(expr1[, expr2])
```

**函数分类**：标量函数。

**功能说明**：获得 expr1 对于底数 expr2 的对数。如果 expr2 参数省略，则返回指定字段的自然对数值。

**返回结果类型**：`DOUBLE`。

**适用数据类型**：数值类型。

**嵌套子查询支持**：适用于内层查询和外层查询。

**适用于**：表和超级表。

**使用说明**：只能与普通列，选择（Selection）、投影（Projection）函数一起使用，不能与聚合（Aggregation）函数一起使用。

### LOG2

```sql
LOG2(expr)
```

**函数分类**：标量函数。

**功能说明**：返回数值表达式以 2 为底的对数。输入为 2 的整数次幂时返回精确的整数指数，与 MySQL 一致；例如，`LOG2(1024)` 返回 10，`LOG2(536870912)` 返回 29。结果可能与 `LOG(expr, 2)` 存在末位精度差异。输入为 NULL、零或负数时返回 NULL。

**返回结果类型**：`DOUBLE`。

**适用数据类型**：数值类型和 NULL。

**适用于**：表和超级表。

### LOG10

```sql
LOG10(expr)
```

**函数分类**：标量函数。

**功能说明**：返回数值表达式以 10 为底的对数，等价于 `LOG(expr, 10)`。输入为 NULL 或不大于零时返回 NULL。

**返回结果类型**：`DOUBLE`。

### MOD

```sql
MOD(expr1, expr2)
```

**函数分类**：标量函数。

**功能说明**：计算 expr1 % expr2 的结果。

**版本**：`v3.3.3.0`

**返回结果类型**：参数包含 `DECIMAL` 且另一参数为整数或 `DECIMAL` 时返回 `DECIMAL`，精度和标度遵循取余运算符的规则；与浮点数混合时返回 `DOUBLE`。`DECIMAL` 与 `NULL` 混合时返回 `NULL` 类型；其他情况返回 `DOUBLE`。

**适用数据类型**：数值类型。

**嵌套子查询支持**：适用于内层查询和外层查询。

**适用于**：表和超级表。

**使用说明**

- 如果 `expr2` 为 0 则返回 NULL。
- 如果 `expr1` 或 `expr2` 为 NULL，返回 NULL。
- 只能与普通列，选择（Selection）、投影（Projection）函数一起使用，不能与聚合（Aggregation）函数一起使用。

**示例**

``` sql
taos> SELECT MOD(10, 3);
         mod(10,3)         |
============================
         1.000000000000000 |
Query OK, 1 row(s) in set

taos> SELECT MOD(1, 0);
         mod(1,0)          |
============================
 NULL                      |
Query OK, 1 row(s) in set
```

### OCT

```sql
OCT(N)
```

**函数分类**：标量函数。

**功能说明**：返回 `N` 的八进制字符串表示，等价于 MySQL 的 `CONV(N,10,8)`。`N` 按无符号 64 位整数处理。

**版本**：`v3.4.5.0`

**返回结果类型**：`VARCHAR`，最长 22 个字符。

**适用数据类型**

- `N`：TINYINT、SMALLINT、INT、BIGINT 及其无符号类型、BOOL、FLOAT、DOUBLE、DECIMAL、VARCHAR、NCHAR、TIMESTAMP。
- 不支持 VARBINARY、BLOB、MEDIUMBLOB、JSON、GEOMETRY。

**嵌套子查询支持**：适用于内层查询和外层查询。

**适用于**：表和超级表。

**使用说明**

- 若 `N` 为 NULL，返回 NULL。
- 结果不含前导零，`OCT(0)` 返回 `0`。
- 有符号负数按 64 位补码回绕，结果不含负号。`CONV(N,10,8)` 的 `from_base` 为正，因此 `N` 按无符号处理。例如 `OCT(-1)` 返回 `1777777777777777777777`，`OCT(-2)` 返回 `1777777777777777777776`。
- 无符号整数按 64 位零扩展。`OCT(18446744073709551615)` 返回 `1777777777777777777777`，即长度上界 22。
- BOOL 的 TRUE 返回 `1`，FALSE 返回 `0`。
- FLOAT、DOUBLE、DECIMAL 先四舍五入到最近的整数（恰好为半值时远离 0），再按 64 位补码取八进制；NaN、正负无穷以及四舍五入后超出 BIGINT 范围的值返回 NULL。例如 `OCT(16.5)` 返回 `21`（16.5 舍入为 17），`OCT(-2.5)` 返回 `1777777777777777777775`（舍入为 -3）。
- VARCHAR、NCHAR 按十进制整数前缀解析：跳过前导空白，识别可选正负号，遇到非数字字符即结束；无法解析时返回 0，整数部分溢出时饱和到 BIGINT 边界，不产生告警。例如 `OCT('20')` 返回 `24`。
- TIMESTAMP 按连接时区格式化为 `YYYYMMDDHHMMSS` 十进制数值，小数秒四舍五入到秒，再取八进制。同一时间文本在各自会话时区下解析时，`OCT` 结果一致（该数值只由本地日期时间分量构成）；反之，同一时刻（相同 tick 值）在不同时区会话下会渲染出不同的数字。无法换算为公元 0～9999 年内本地日期时间的值返回 NULL。
- 取整、补码与文本解析规则与 [BIT_COUNT](#bit_count) 完全一致。

**与 MySQL 8.0 的兼容性差异**

- 返回类型：MySQL 返回当前字符集下的字符串，TDengine 返回 `VARCHAR`。内容恒为 ASCII 八进制数字，无字符集歧义。
- 二进制参数：MySQL 会把 `VARBINARY`、`BLOB` 按字符串到数值的规则解析后取八进制，TDengine 在翻译期直接拒绝。需要该行为时，`BLOB`、`MEDIUMBLOB` 可先显式 `CAST(... AS VARCHAR)`；`VARBINARY` 列和绑定参数不能作为 `CAST` 的输入，二进制和十六进制字面量除外。
- 浮点特殊值与越界值：NaN、正负无穷以及四舍五入后超出 64 位整数范围的值在 TDengine 返回 NULL，MySQL 的结果随版本和转换规则变化。
- 文本参数：TDengine 不产生逐行告警，整数部分溢出时饱和到有符号 64 位边界；MySQL 按无符号 64 位及其告警规则处理。
- TIMESTAMP：两端都使用 `+0` 的 `YYYYMMDDHHMMSS` 数值上下文；MySQL `DATETIME` 支持公元 1000～9999 年，TDengine 的 `TIMESTAMP` 范围由引擎定义。无法解析的时间文本作字面量时在 `CAST` 阶段报错，作列值在运行期转换失败时按 0（epoch）处理而不报错，此时 `OCT` 返回该 0 值对应的八进制结果。
- 结果长度上限：MySQL 规定字符串函数结果超过 `max_allowed_packet` 时返回 NULL，TDengine 无该变量，且 `OCT` 的结果上界恒为 22 字节，不会触发该路径。
- 其他类型：TDengine 在翻译期拒绝 JSON、GEOMETRY 参数。

**示例**

```sql
taos> SELECT OCT(12);
 oct(12) |
==========
 14      |
Query OK, 1 row(s) in set

taos> SELECT OCT(0), OCT(8), OCT(20), OCT(1024);
 oct(0) | oct(8) | oct(20) | oct(1024) |
========================================
 0      | 10     | 24      | 2000      |
Query OK, 1 row(s) in set

taos> SELECT OCT(-1), OCT(-2);
 oct(-1)                | oct(-2)                |
==================================================
 1777777777777777777777 | 1777777777777777777776 |
Query OK, 1 row(s) in set

taos> SELECT OCT(16.5), OCT(16.4), OCT(2.5), OCT(-2.5);
 oct(16.5) | oct(16.4) | oct(2.5) | oct(-2.5)              |
============================================================
 21        | 20        | 3        | 1777777777777777777775 |
Query OK, 1 row(s) in set

taos> SELECT OCT('20'), OCT('12abc'), OCT('abc');
 oct('20') | oct('12abc') | oct('abc') |
========================================
 24        | 14           | 0          |
Query OK, 1 row(s) in set

taos> SELECT OCT(CAST('2026-11-23 15:45:22' AS TIMESTAMP));
 oct(cast('2026-11-23 15:45:22' as timestamp)) |
================================================
 446655103061132                               |
Query OK, 1 row(s) in set

taos> SELECT OCT(NULL), OCT(1e308);
 oct(null) | oct(1e308) |
=========================
 NULL      | NULL       |
Query OK, 1 row(s) in set
```

### CONV

```sql
CONV(N, from_base, to_base)
```

**函数分类**：标量函数。

**功能说明**：将 `N` 从 `from_base` 进制转换为 `to_base` 进制并返回字符串结果。`N` 按 64 位精度解释，兼容 MySQL 8.0 `CONV()`。

**版本**：`v3.4.5.0`

**返回结果类型**：`VARCHAR`，最长 65 个字符（含符号时最多 64 位二进制数字加一个负号；不计 NUL 终止符）。

**适用数据类型**

- `N`：TINYINT、SMALLINT、INT、BIGINT 及其无符号类型、BOOL、FLOAT、DOUBLE、DECIMAL、VARCHAR、NCHAR、TIMESTAMP。
- `from_base`、`to_base`：数值类型、BOOL、VARCHAR、NCHAR、DECIMAL。
- 不支持 VARBINARY、BLOB、MEDIUMBLOB、JSON、GEOMETRY。

**嵌套子查询支持**：适用于内层查询和外层查询。

**适用于**：表和超级表。

**使用说明**

- 任一参数（`N`、`from_base`、`to_base`）为 NULL 时返回 NULL。
- 合法进制范围为 `[-36, -2]` 与 `[2, 36]`；`from_base` 或 `to_base` 超出范围时返回 NULL。
- 非整数进制参数在合法性校验前向 0 截断。例如 `16.9` 截断为 `16`，`-2.9` 截断为 `-2`。
- `from_base < 0` 时 `N` 按有符号数解释；`from_base > 0` 时 `N` 按无符号数解释（有符号负数按 64 位补码回绕）。
- `to_base < 0` 时结果按有符号 64 位解释，负值输出 `-`（包括安全处理 `INT64_MIN`，例如 `CONV(-17,10,-18)` 返回 `-H`）；`to_base > 0` 时按无符号数格式化（例如 `CONV(-17,10,16)` 返回 `FFFFFFFFFFFFFFEF`）。
- VARCHAR、NCHAR 类型的 `N` 按如下规则解析：跳过前导空白，识别可选 `+`/`-`，仅接受 `[0-9a-zA-Z]` 中数值小于 `abs(from_base)` 的字符，遇到首个非法字符即截断；若没有有效数字，值为 0。例如 `CONV('11Z1',16,10)` 返回 `17`，`CONV('Z11',16,10)` 返回 `0`。
- FLOAT、DOUBLE、DECIMAL 先四舍五入到最近的整数（恰好为半值时远离 0），再按 64 位补码转换；NaN、正负无穷以及四舍五入后超出 BIGINT 范围的值返回 NULL。
- TIMESTAMP 按连接时区格式化为 `YYYYMMDDHHMMSS` 十进制数值，小数秒四舍五入到秒，再执行进制转换；无法换算为公元 0～9999 年内本地日期时间的值返回 NULL。
- 运算按模 2^64 回绕；输出字符集为大写 `0-9A-Z`，结果不含前导零（`0` 除外）。
- 取整、补码与 TIMESTAMP 转换规则与 [BIT_COUNT](#bit_count) 一致。

**与 MySQL 8.0 的兼容性差异**

- 返回类型：MySQL 返回当前字符集下的字符串，TDengine 返回 `VARCHAR`。内容恒为 ASCII 字符（`0-9A-Z` 及可选的 `-`），无字符集歧义。
- 64 位精度：两端均按 64 位处理并按模 2^64 回绕，与 MySQL 8.0 语义一致。
- 字符串参数：两端均在遇到首个对 `from_base` 无效的字符时截断解析，无有效数字时按 0 处理，与 MySQL 8.0 一致。TDengine 不产生逐行告警。
- NULL 行为：两端在任一参数为 NULL 或进制非法时均返回 NULL。
- 二进制参数：MySQL 会把 `VARBINARY`、`BLOB` 按字符串到数值的规则解析后转换，TDengine 在翻译期直接拒绝。需要该行为时，`BLOB`、`MEDIUMBLOB` 可先显式 `CAST(... AS VARCHAR)`；`VARBINARY` 列和绑定参数不能作为 `CAST` 的输入，二进制和十六进制字面量除外。
- 浮点特殊值与越界值：NaN、正负无穷以及四舍五入后超出 64 位整数范围的值在 TDengine 返回 NULL，MySQL 的结果随版本和转换规则变化。
- 数值型 `N`（含 FLOAT、DOUBLE、DECIMAL、TIMESTAMP）：MySQL 8.0 先将 `N` 转为字符串再按 `from_base` 解析文本（例如 `CONV(10.5,10,16)` 返回 `A`，TIMESTAMP 字符串在日期分隔符处截断）；TDengine 复用 `OCT/BIT_COUNT` 的数值归一化规则（半值远离 0 四舍五入、TIMESTAMP 转为 `YYYYMMDDHHMMSS` 数字上下文），因此 `CONV(10.5,10,16)` 返回 `B`。该差异为有意设计。MySQL `DATETIME` 支持公元 1000～9999 年，TDengine 的 `TIMESTAMP` 范围由引擎定义。
- 字符串进制参数：TDengine 使用 `taosStr2Double`（strtod 风格，支持小数与指数形式）解析后向 0 截断；MySQL 使用 `val_int()` 的整数前缀解析，极端格式（如 `'1e2'`）结果可能不同。
- 结果长度上限：MySQL 规定字符串函数结果超过 `max_allowed_packet` 时返回 NULL，TDengine 无该变量，且 `CONV` 的结果上界恒为 65 字节，不会触发该路径。
- 其他类型：TDengine 在翻译期拒绝 JSON、GEOMETRY 参数。

**示例**

```sql
taos> SELECT CONV('a',16,2);
 conv('a',16,2) |
================
 1010           |
Query OK, 1 row(s) in set

taos> SELECT CONV('6E',18,8);
 conv('6E',18,8) |
=================
 172            |
Query OK, 1 row(s) in set

taos> SELECT CONV(-17,10,-18);
 conv(-17,10,-18) |
==================
 -H               |
Query OK, 1 row(s) in set

taos> SELECT CONV('11Z1',16,10);
 conv('11Z1',16,10) |
====================
 17                 |
Query OK, 1 row(s) in set

taos> SELECT CONV('10',37,10);
 conv('10',37,10) |
==================
 NULL             |
Query OK, 1 row(s) in set
```

### PI

```sql
PI()
```

**函数分类**：标量函数。

**功能说明**：返回圆周率 π 的值。

**版本**：`v3.3.3.0`

**返回结果类型**：`DOUBLE`。

**适用数据类型**：无。

**嵌套子查询支持**：适用于内层查询和外层查询。

**适用于**：表和超级表。

**使用说明**

- π ≈ 3.141592653589793。
- 只能与普通列，选择（Selection）、投影（Projection）函数一起使用，不能与聚合（Aggregation）函数一起使用。

**示例**

```sql
taos> SELECT PI();
           pi()            |
============================
         3.141592653589793 |
Query OK, 1 row(s) in set
```

### POW

```sql
POW(expr1, expr2)
POWER(expr1, expr2)
```

**函数分类**：标量函数。

**功能说明**：获得 expr1 的指数为 expr2 的幂。

**同义词**：`POWER` 是 `POW` 的同义词，二者语义与返回结果完全一致。

**返回结果类型**：`DOUBLE`。

**适用数据类型**：数值类型。

**嵌套子查询支持**：适用于内层查询和外层查询。

**适用于**：表和超级表。

**使用说明**：只能与普通列，选择（Selection）、投影（Projection）函数一起使用，不能与聚合（Aggregation）函数一起使用。

### RADIANS

```sql
RADIANS(expr)
```

**函数分类**：标量函数。

**功能说明**：计算指定参数由角度值转为弧度后的值。

**版本**：`v3.3.3.0`

**返回结果类型**：`DOUBLE`。

**适用数据类型**：数值类型。

**嵌套子查询支持**：适用于内层查询和外层查询。

**适用于**：表和超级表。

**使用说明**

- 如果 `expr` 为 NULL，则返回 NULL。
- radian = degree * π / 180。
- 只能与普通列，选择（Selection）、投影（Projection）函数一起使用，不能与聚合（Aggregation）函数一起使用。

**示例**

```sql
taos> SELECT RADIANS(180);
       radians(180)        |
============================
         3.141592653589793 |
Query OK, 1 row(s) in set
```

### RAND

```sql
RAND([seed])
```

**函数分类**：标量函数。

**功能说明**：返回一个从 0 到 1 均匀分布的随机数。

**版本**：`v3.3.3.0`

**返回结果类型**：`DOUBLE`。

**适用数据类型**

- `seed`：INTEGER。

**嵌套子查询支持**：适用于内层查询和外层查询。

**适用于**：表和超级表。

**使用说明**

- 如果指定了 `seed` 值，那么将会用指定的 `seed` 作为随机种子，确保生成的随机数序列具有确定性。
- 只能与普通列，选择（Selection）、投影（Projection）函数一起使用，不能与聚合（Aggregation）函数一起使用。

**示例**

``` sql
taos> SELECT RAND();
          rand()           |
============================
         0.202092426923147 |
Query OK, 1 row(s) in set

taos> SELECT RAND();
          rand()           |
============================
         0.131537788143166 |
Query OK, 1 row(s) in set

taos> SELECT RAND(1);
          rand(1)          |
============================
         0.000007826369259 |
Query OK, 1 row(s) in set

taos> SELECT RAND(1);
          rand(1)          |
============================
         0.000007826369259 |
Query OK, 1 row(s) in set
```

### ROUND

```sql
ROUND(expr[, digits])
```

**函数分类**：标量函数。

**功能说明**：获得指定字段的四舍五入的结果。

**返回结果类型**：`DECIMAL64`/`DECIMAL` 输入返回 DECIMAL，整数类型返回 BIGINT，`FLOAT`/`DOUBLE` 输入返回 DOUBLE。DECIMAL 输入的精度与标度根据下述 `digits` 规则调整。

**适用数据类型**

- `expr`：数值类型。
- `digits`：数值类型。

**嵌套子查询支持**：适用于内层查询和外层查询。

**适用于**：表和超级表。

**使用说明**

- 若 `expr` 或 `digits` 为 NULL，返回 NULL。
- 若指定了`digits`，则会保留 `digits` 位小数，默认为 0。
- 若输入值是 INTEGER 类型，无论 `digits` 值为多少，都只会返回 INTEGER 类型，不会保留小数。
- `digits` 大于零表示对小数位进行操作，四舍五入到 `digits` 位小数。若小数位数小于 `digits` 位，不进行四舍五入操作，直接返回。
- `digits` 小于零表示丢掉小数位，并将数字四舍五入到小数点左侧 `digits` 位。若小数点左侧的位数小于 `digits`位，返回 0。
- 支持 `DECIMAL64` 和 `DECIMAL` 类型。精确值采用四舍五入远离零的方式（例如 2.5 变为 3，-2.5 变为 -3），`FLOAT` 和 `DOUBLE` 输入仍遵循 C 库 `round()` 的行为。
- 对于 DECIMAL 输入，设输入精度为 `p`、标度为 `s`，当 `digits` 为常量且需要保留的小数位更少时，结果标度调整为 `digits`（`digits` 为负时为 0），精度为：`digits` 非负时 `(p-s)+1+digits`，`digits` 为负时 `(p-s)+|digits|`。DECIMAL64 结果精度超过 18 时提升为 DECIMAL128。`digits` 非常量时复制输入的类型属性。舍入结果超出结果精度时返回 NULL。
- `|digits|` 大于 30 时截断为 30。
- 只能与普通列，选择（Selection）、投影（Projection）函数一起使用，不能与聚合（Aggregation）函数一起使用。
- `digits` 从 `v3.3.3.0` 开始支持。

**示例**

```sql
taos> SELECT ROUND(8888.88);
      round(8888.88)       |
============================
      8889.000000000000000 |
Query OK, 1 row(s) in set

taos> SELECT ROUND(8888.88, -1);
     round(8888.88,-1)     |
============================
      8890.000000000000000 |
Query OK, 1 row(s) in set
```

### SIGN

```sql
SIGN(expr)
```

**函数分类**：标量函数。

**功能说明**：返回指定参数的符号。

**版本**：`v3.3.3.0`

**返回结果类型**：与指定字段的原始数据类型一致。

**适用数据类型**：数值类型。

**嵌套子查询支持**：适用于内层查询和外层查询。

**适用于**：表和超级表。

**使用说明**

- 如果 `expr` 为负，返回 -1。
- 如果 `expr` 为正，返回 1。
- 如果 `expr` 为 0，返回 0。
- 如果 `expr` 为 NULL，返回 NULL。
- 只能与普通列，选择（Selection）、投影（Projection）函数一起使用，不能与聚合（Aggregation）函数一起使用。

**示例**

```sql
taos> SELECT SIGN(-1);
       sign(-1)        |
========================
                    -1 |
Query OK, 1 row(s) in set

taos> SELECT SIGN(1);
        sign(1)        |
========================
                     1 |
Query OK, 1 row(s) in set

taos> SELECT SIGN(0);
        sign(0)        |
========================
                     0 |
Query OK, 1 row(s) in set
```

### SIN

```sql
SIN(expr)
```

**函数分类**：标量函数。

**功能说明**：获得指定字段的正弦结果。

**返回结果类型**：`DOUBLE`。

**适用数据类型**：数值类型。

**嵌套子查询支持**：适用于内层查询和外层查询。

**适用于**：表和超级表。

**使用说明**：只能与普通列，选择（Selection）、投影（Projection）函数一起使用，不能与聚合（Aggregation）函数一起使用。

### SQRT

```sql
SQRT(expr)
```

**函数分类**：标量函数。

**功能说明**：获得指定字段的平方根。

**返回结果类型**：`DOUBLE`。

**适用数据类型**：数值类型。

**嵌套子查询支持**：适用于内层查询和外层查询。

**适用于**：表和超级表。

**使用说明**：只能与普通列，选择（Selection）、投影（Projection）函数一起使用，不能与聚合（Aggregation）函数一起使用。

### TAN

```sql
TAN(expr)
```

**函数分类**：标量函数。

**功能说明**：获得指定字段的正切结果。

**返回结果类型**：`DOUBLE`。

**适用数据类型**：数值类型。

**嵌套子查询支持**：适用于内层查询和外层查询。

**适用于**：表和超级表。

**使用说明**：只能与普通列，选择（Selection）、投影（Projection）函数一起使用，不能与聚合（Aggregation）函数一起使用。

### COT

```sql
COT(expr)
```

**函数分类**：标量函数。

**功能说明**：返回 `expr` 的余切值，输入以弧度表示。输入为 `NULL` 时返回 `NULL`；输入为零时，查询返回超出范围错误。

**返回结果类型**：`DOUBLE`。

**适用数据类型**：数值类型，包括 `DECIMAL`。

**嵌套子查询支持**：适用于内层查询和外层查询。

**适用于**：表和超级表。

### TRUNCATE

```sql
TRUNCATE(expr, digits)
```

**函数分类**：标量函数。

**功能说明**：获得指定字段按照指定位数截断的值。

**版本**：`v3.3.3.0`

**返回结果类型**：与 `expr` 字段的原始数据类型一致。

**适用数据类型**

- `expr`：数值类型。
- `digits`：数值类型。

**嵌套子查询支持**：适用于内层查询和外层查询。

**适用于**：表和超级表。

**使用说明**

- 若 `expr` 或 `digits` 为 NULL，返回 NULL。
- 截取指按保留位数直接进行截取，没有四舍五入。
- `digits` 大于零表示对小数位进行操作，截取到 `digits` 位小数，若小数位数小于 `digits` 位，不进行截取操作，直接返回。
- `digits` 等于零表示丢掉小数位。
- `digits` 小于零表示丢掉小数位，并将小数点左侧 `digits` 位置 `0`。若小数点左侧的位数小于 `digits`位，返回 0。
- 由于暂未支持 DECIMAL 类型，所以该函数会用 DOUBLE 和 FLOAT 来表示包含小数的结果，但是 DOUBLE 和 FLOAT 是有精度上限的，当位数太多时使用该函数可能没有意义。
- 只能与普通列，选择（Selection）、投影（Projection）函数一起使用，不能与聚合（Aggregation）函数一起使用。

**示例**

```sql
taos> SELECT TRUNCATE(8888.88, 0);
 truncate(8888.88, 0)    |
============================
    8888.000000000000000 |
Query OK, 1 row(s) in set

taos> SELECT TRUNCATE(8888.88, -1);
 truncate(8888.88, -1)   |
============================
    8880.000000000000000 |
Query OK, 1 row(s) in set
```

### FACTORIAL

```sql
FACTORIAL(expr)
```

**函数分类**：标量函数。

**功能说明**：返回 `expr` 的阶乘。当 `expr` 为非负数且向零截断取整后位于 `[0, 20]` 范围内时返回对应阶乘，其中 `0! = 1`，`20! = 2432902008176640000`；输入为 `NULL`、负数、截断后大于 `20` 或 `NaN`/`±Inf` 时返回 `NULL`。

**版本**：`v3.4.5.0`

**返回结果类型**：`BIGINT`。

**适用数据类型**：有符号和无符号整数类型、`FLOAT`、`DOUBLE`、`DECIMAL` 以及 `NULL`。无符号整数按无符号值本身判定；`FLOAT`、`DOUBLE` 和 `DECIMAL` 的正数带小数部分时向零截断取整后按整数规则判定，负数返回 `NULL`。

**嵌套子查询支持**：适用于内层查询和外层查询。

**适用于**：表、超级表、虚拟表，以及流计算中的标量表达式。

**使用说明**

- 正的带小数部分的输入（如 `1.5`、`5.5`、`20.9`、`20.0000000001`）向零截断取整后计算，例如 `5.5` 返回 `5! = 120`，`20.9` 返回 `20!`，截断后大于 `20`（如 `21.5`）返回 `NULL`；负数（如 `-0.5`、`-1.5`）返回 `NULL`。
- 无符号整数和 `DECIMAL` 按原始类型的精确值判定，不先转换为有符号整数或浮点数。
- 非数值类型（如字符串、时间戳、布尔值）视为参数类型错误。

**示例**

```sql
taos> SELECT FACTORIAL(5);
 factorial(5) |
===============
          120 |
Query OK, 1 row(s) in set

taos> SELECT FACTORIAL(20);
     factorial(20)     |
========================
 2432902008176640000 |
Query OK, 1 row(s) in set

taos> SELECT FACTORIAL(21);
 factorial(21) |
===============
          NULL |
Query OK, 1 row(s) in set
```

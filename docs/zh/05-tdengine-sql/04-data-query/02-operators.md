---
sidebar_label: 运算符
title: 运算符
description: 支持的算术、位运算、比较、逻辑等运算符
---

## 算术运算符

| # | 运算符 | 支持的类型 | 说明 |
| - | --------- | --- | --- |
| 1 | `+` / `-` | 数值类型 | 表示正数和负数，一元运算符 |
| 2 | `+` / `-` | 数值类型 | 表示加法和减法，二元运算符 |
| 3 | `*` / `/` | 数值类型 | 表示乘法和除法，二元运算符 |
| 4 | `%`       | 数值类型 | 表示取余运算，二元运算符 |

**示例**

以智能电表超级表 `meters` 为例，计算各采集点的视在功率（`voltage * current`）和功率因数偏差：

```sql
-- 加减乘除：计算视在功率并换算单位
SELECT
  ts,
  voltage * current          AS apparent_power,
  (voltage - 220) / 220.0   AS voltage_deviation_ratio
FROM power.d001
ORDER BY ts
LIMIT 5;
```

```sql
-- 取余：筛选采集序号为偶数行（row_num 为整型标识列示例）
SELECT ts, voltage, current
FROM power.d001
WHERE voltage % 2 = 0
LIMIT 5;
```

## 位运算符

| # | 运算符 | 支持的类型 | 说明 |
| - | ---- | --- | --- |
| 1 | `&`  | 数值类型 | 按位与，二元运算符 |
| 2 | `\|` | 数值类型 | 按位或，二元运算符 |

**示例**

```sql
-- 按位与：用掩码 15（0b00001111）提取 214（0b11010110）的低 4 位
taos> SELECT 214 & 15;
       214 & 15        |
========================
                     6 |
Query OK, 1 row(s) in set

-- 按位或：把两个标志位合并（0b11010110 | 0b00001111 = 0b11011111）
taos> SELECT 214 | 15;
       214 | 15        |
========================
                   223 |
Query OK, 1 row(s) in set
```

:::note
TDengine 不支持 `0b` 开头的二进制字面量，请使用十进制或十六进制整数。
:::

实际场景中，状态字通常存储在整型列，可直接对列使用位运算：

```sql
-- 假设子表标签 status 为整型，bit0 表示告警
-- 筛选处于告警状态（bit0 = 1）的子表
SELECT tbname, LAST(ts), LAST(current)
FROM power.meters
WHERE status & 1 = 1
PARTITION BY tbname;
```

若表结构中没有整型状态列，可先用 `CAST` 把数值列转为整型再运算，例如按电压最低位分组统计：

```sql
SELECT voltage & 1 AS parity, COUNT(*) AS cnt
FROM power.d001
GROUP BY parity;
```

## JSON 运算符

`->` 运算符可以对 `JSON` 类型的列按键取值。左侧是列标识符，右侧是键的字符串常量，例如 `col->'name'`，返回键 `'name'` 的值。

**示例**

假设超级表 `devices` 有一列 `info JSON` 存储设备扩展属性：

```sql
-- 建表（示意）
CREATE STABLE devices (ts TIMESTAMP, val FLOAT) TAGS (info JSON);
CREATE TABLE d_a USING devices TAGS ('{"model":"A100","fw":"2.1.0"}');

-- 按 JSON 键过滤
SELECT tbname, ts, val
FROM devices
WHERE info->'model' = 'A100'
LIMIT 5;

-- 在 SELECT 中读取 JSON 键值
SELECT tbname, info->'fw' AS firmware, LAST(ts)
FROM devices
PARTITION BY tbname;
```

`CONTAINS` 运算符用于检查 JSON 列中是否存在某个键，常用于兼容性过滤：

```sql
-- 仅返回 info 中包含 'fw' 键的设备
SELECT tbname, info->'fw' AS firmware
FROM devices
WHERE info CONTAINS 'fw';
```

## 集合运算符

集合运算符将两个查询的结果合并为一个结果。包含集合运算符的查询称为复合查询。复合查询中，各查询选择列表的表达式数量必须一致；结果类型以第一条查询为准，后续查询的结果类型必须可转换到第一条查询的结果类型，转换规则同 [CAST](03-function.md#cast) 函数。

TDengine 支持 `UNION ALL` 和 `UNION`。`UNION ALL` 合并结果集且不去重；`UNION` 合并结果集并去重。同一条 SQL 语句中，集合运算符最多支持 100 个。更多用法参见 [UNION 子句](01-query.md#union-子句)。

**示例**

```sql
-- UNION ALL：合并两个子表的记录，保留重复行
SELECT ts, current, voltage FROM power.d001
UNION ALL
SELECT ts, current, voltage FROM power.d002
ORDER BY ts
LIMIT 10;

-- UNION：合并两个查询并去重（适合取标签枚举值等场景）
SELECT location FROM power.meters WHERE groupId = 1
UNION
SELECT location FROM power.meters WHERE groupId = 2;
```

## 比较运算符

| #  | 运算符 | 支持的类型 | 说明 |
| -- | ----------------------- | --- | --- |
| 1  | `=`                     | 除 `BLOB`、`MEDIUMBLOB`、`JSON` 外的所有类型 | 相等 |
| 2  | `<>` / `!=`             | 除 `BLOB`、`MEDIUMBLOB`、`JSON` 外的所有类型，且不能用于表的时间戳主键列 | 不相等 |
| 3  | `>` / `<`               | 除 `BLOB`、`MEDIUMBLOB`、`JSON` 外的所有类型 | 大于、小于 |
| 4  | `>=` / `<=`             | 除 `BLOB`、`MEDIUMBLOB`、`JSON` 外的所有类型 | 大于等于、小于等于 |
| 5  | `IS [NOT] NULL`         | 所有类型 | 是否为空值 |
| 6  | `[NOT] BETWEEN AND`     | 除 `BOOL`、`BLOB`、`MEDIUMBLOB`、`JSON`、`GEOMETRY` 外的所有类型 | 闭区间比较 |
| 7  | `IN`                    | 除 `BLOB`、`MEDIUMBLOB`、`JSON` 外的所有类型，且不能用于表的时间戳主键列 | 与列表内任意值相等 |
| 8  | `NOT IN`                | 除 `BLOB`、`MEDIUMBLOB`、`JSON` 外的所有类型，且不能用于表的时间戳主键列 | 与列表内任意值都不相等 |
| 9  | `LIKE`                  | `BINARY`、`NCHAR`、`VARCHAR` | 通配符匹配指定模式串 |
| 10 | `NOT LIKE`              | `BINARY`、`NCHAR`、`VARCHAR` | 通配符不匹配指定模式串 |
| 11 | `MATCH` / `NMATCH`      | `BINARY`、`NCHAR`、`VARCHAR` | 正则表达式匹配 |
| 12 | `REGEXP` / `NOT REGEXP` | `BINARY`、`NCHAR`、`VARCHAR` | 正则表达式匹配 |
| 13 | `CONTAINS`              | `JSON` | JSON 中是否存在某键 |
| 14 | `ISNULL()`              | 所有类型 | 是否为空值 |
| 15 | `ISNOTNULL()`           | 所有类型 | 是否为非空值 |
| 16 | `COALESCE()`            | 所有类型 | 返回第一个非空值 |
| 17 | `EXISTS`                | 子查询 | 子查询是否返回结果，`v3.4.1.0` 起支持 |
| 18 | `NOT EXISTS`            | 子查询 | 子查询是否没有结果，`v3.4.1.0` 起支持 |

**示例**

```sql
-- = 和 <> / !=：精确匹配与排除
SELECT ts, current, voltage
FROM power.d001
WHERE voltage = 220;

SELECT ts, current, voltage
FROM power.d001
WHERE voltage != 220
LIMIT 5;

-- > < >= <=：范围过滤
SELECT ts, current
FROM power.d001
WHERE current > 1.2 AND current <= 2.0
ORDER BY ts;

-- IS NULL / IS NOT NULL：空值过滤
SELECT ts, phase
FROM power.d001
WHERE phase IS NOT NULL
ORDER BY ts
LIMIT 5;

-- BETWEEN AND：闭区间（等价于 >= AND <=）
SELECT ts, voltage
FROM power.d001
WHERE voltage BETWEEN 210 AND 230
ORDER BY ts;

-- IN / NOT IN：枚举值过滤
SELECT tbname, LAST(ts), LAST(current)
FROM power.meters
WHERE groupId IN (1, 2, 3)
PARTITION BY tbname;

-- COALESCE：返回第一个非空值（常用于处理可能为 NULL 的测量列）
SELECT ts, COALESCE(phase, 0.0) AS phase
FROM power.d001
ORDER BY ts
LIMIT 5;
```

### LIKE

`LIKE` 使用通配符字符串进行匹配，规则如下：

- `%`（百分号）匹配 0 到任意个字符。
- `_`（下划线）匹配单个任意 ASCII 字符。
- 若要匹配字符串中原本带有的 `_` 字符，可在通配符字符串中写作 `\_`，即加一个反斜线转义。
- 通配符字符串最长不能超过 100 字节。不建议使用过长的通配符字符串，否则可能显著影响 `LIKE` 的执行性能。

**示例**

```sql
-- % 匹配任意前缀：找出 location 以 "Beijing" 开头的子表
SELECT DISTINCT tbname, location
FROM power.meters
WHERE location LIKE 'Beijing%';

-- _ 匹配单个字符：找出形如 "d00x" 的子表名
SELECT DISTINCT tbname
FROM power.meters
WHERE tbname LIKE 'd00_';

-- NOT LIKE：排除特定模式
SELECT DISTINCT tbname, location
FROM power.meters
WHERE location NOT LIKE '%test%';

-- 匹配含下划线的字符串（转义 \_）
SELECT DISTINCT tbname
FROM power.meters
WHERE tbname LIKE 'd\_%';
```

### MATCH / REGEXP

`MATCH` / `REGEXP` 与 `NMATCH` / `NOT REGEXP` 使用正则表达式匹配，规则如下：

- 支持符合 POSIX 规范的正则表达式，具体参见 [Regular Expressions](https://pubs.opengroup.org/onlinepubs/9699919799/basedefs/V1_chap09.html)。
- `MATCH` / `REGEXP` 在匹配时返回 `TRUE`；`NMATCH` / `NOT REGEXP` 在不匹配时返回 `TRUE`。
- 只能针对表名（`tbname`）以及 `BINARY` / `NCHAR` 类型值进行正则表达式过滤。详见 [正则表达式过滤](01-query.md#正则表达式过滤)。
- 正则匹配字符串长度不能超过 128 字节。可通过客户端配置参数 `maxRegexStringLen` 调整上限，修改后需要重启客户端才能生效。

**示例**

```sql
-- MATCH：按正则匹配子表名（以 "d00" 开头后跟一个数字）
SELECT DISTINCT tbname
FROM power.meters
WHERE tbname MATCH '^d00[0-9]$';

-- NMATCH：排除特定命名模式
SELECT DISTINCT tbname, location
FROM power.meters
WHERE location NMATCH '^test';

-- REGEXP / NOT REGEXP（等价于 MATCH / NMATCH）
SELECT DISTINCT tbname, location
FROM power.meters
WHERE location REGEXP 'Shanghai|Beijing';
```

## 逻辑运算符

| # | 运算符 | 支持的类型 | 说明 |
| - | ----- | ------ | --- |
| 1 | `AND` | `BOOL` | 逻辑与：两个条件均为 `TRUE` 时返回 `TRUE`；任一为 `FALSE` 时返回 `FALSE` |
| 2 | `OR`  | `BOOL` | 逻辑或：任一条件为 `TRUE` 时返回 `TRUE`；两者都为 `FALSE` 时返回 `FALSE` |

计算逻辑条件时会进行短路优化：对 `AND`，第一个条件为 `FALSE` 时不再计算第二个条件，直接返回 `FALSE`；对 `OR`，第一个条件为 `TRUE` 时不再计算第二个条件，直接返回 `TRUE`。

**示例**

```sql
-- AND：同时满足电流和电压范围
SELECT ts, current, voltage
FROM power.d001
WHERE current > 1.2 AND voltage BETWEEN 210 AND 230
ORDER BY ts
LIMIT 5;

-- OR：满足任一异常条件（电流偏高或电压偏离额定值）
SELECT ts, current, voltage
FROM power.d001
WHERE current > 2.0 OR voltage < 218
ORDER BY ts
LIMIT 5;

-- 组合 AND / OR，注意运算符优先级（AND 高于 OR，建议用括号明确）
SELECT ts, current, voltage, phase
FROM power.d001
WHERE (current > 1.2 AND voltage > 218)
   OR (phase IS NULL)
ORDER BY ts
LIMIT 10;
```

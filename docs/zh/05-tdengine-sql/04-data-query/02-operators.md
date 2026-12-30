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
| 4 | `%` / `MOD` | 数值类型 | 表示取余运算，二元运算符 |
| 5 | `DIV`     | 数值类型 | 表示整数除法，二元运算符 |

`N % M` 和 `N MOD M` 计算商向零截断后的余数，非零结果的符号与 `N` 相同。任一操作数为 `NULL` 或除数为零时返回 `NULL`。这两个运算符与乘法、除法同优先级，按从左到右的顺序计算，优先级高于加减法；可以使用括号改变计算顺序。函数形式 `MOD(N, M)` 仍可使用。

`N DIV M` 先计算商，再向零截断为有符号 BIGINT。任一操作数为 NULL 或除数为零时返回 NULL；截断后的商超出 BIGINT 范围时报错。浮点数按其实际表示值计算，DECIMAL 保留十进制精度。`DIV` 与 `*`、`/`、`%` 同优先级且左结合：`7 DIV 2 * 2` 的结果为 6，而 `7 DIV (2 * 2)` 的结果为 1。例如，`-5 DIV 2` 的结果为 -2，`5.5 DIV 2` 的结果为 2。

算术运算的结果类型由操作数类型决定：

- 两个操作数都是整数族（`TINYINT`、`SMALLINT`、`INT`、`BIGINT` 及其无符号形式，以及 `BOOL`）时，`+`、`-`、`*` 的结果类型为 `BIGINT`，任一操作数为无符号类型时为 `BIGINT UNSIGNED`；`%` 只看被除数，左操作数无符号时为 `BIGINT UNSIGNED`，否则为 `BIGINT`。一元 `-` 作用于整数时结果类型为 `BIGINT`。
- 整数除法 `/` 的结果类型为 `DOUBLE`。
- 含 `FLOAT`、`DOUBLE` 或字符类型（`BINARY`、`VARCHAR`、`NCHAR`）的 `+`、`-`、`*`、`/`、`%` 结果类型为 `DOUBLE`。
- `DECIMAL` 参与的运算结果类型与精度按 `DECIMAL` 规则推导；`TIMESTAMP` 与整数运算仍返回 `TIMESTAMP`。
- 64 位整数运算溢出时报错 `Value out of range`（`0x80000224`）。
- 除数为 `0` 时取模返回 `NULL`，取模结果符号与被除数相同。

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
| 1 | `&`  | 数值类型、`VARBINARY`、`BLOB` | 按位与，二元运算符 |
| 2 | `\|` | 数值类型、`VARBINARY`、`BLOB` | 按位或，二元运算符 |
| 3 | `>>` | 数值类型、`VARBINARY`、`BLOB` | 逻辑右移，二元运算符，`v3.4.5.0` 起支持 |
| 4 | `<<` | 数值类型、`VARBINARY`、`BLOB` | 左移，二元运算符，`v3.4.5.0` 起支持 |
| 5 | `~`  | 数值类型、`VARBINARY`、`BLOB` | 按位取反，一元运算符，`v3.4.5.0` 起支持 |
| 6 | `^`  | 数值类型、`VARBINARY`、`BLOB` | 按位异或，二元运算符，`v3.4.5.0` 起支持 |

位运算符按以下语义求值：

- 操作数为数值类型时，按无符号 64 位整数运算，结果类型为 `BIGINT UNSIGNED`（`&`、`|` 的结果类型自 `v3.4.5.0` 起为 `BIGINT UNSIGNED`，此前为 `BIGINT`）。
- 浮点类型与 `DECIMAL` 先四舍五入取整（半数远离零，如 `1.9` 得 `2`、`2.5` 得 `3`、`-1.9` 得 `-2`），越界值视为 `BIGINT` 的最大值或最小值，`NaN` 取 `0`。
- `TIMESTAMP` 操作数按连接时区（`timezone` 配置）转换为 `YYYYMMDDHHMMSS` 整数，亚秒部分被忽略。
- 操作数为 `VARBINARY` 或 `BLOB` 时，按二进制串逐字节运算，结果长度与操作数相同，操作数含有 BLOB 时结果类型为 BLOB，否则为 `VARBINARY`。 `&`、`|`、`^` 要求两个二进制操作数长度相同，长度不同时报错；`>>`、`<<` 的位操作数可以是二进制串，移位量仍为数值；`~` 的结果长度与操作数相同。
- 二进制操作数不能与数值操作数混用。`BINARY`、`VARCHAR`、`NCHAR` 是字符类型，按数值方式求值：直接读取整数的前导部分，遇到非数字字符（包括小数点）即停止。
- `GEOMETRY` 不支持作为位运算符的操作数。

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

二进制字面量可使用 `0b` 前缀；在位运算中按数值解释。需要逐字节位运算时，可将字面量显式 `CAST` 为 `VARBINARY` 或 `BLOB`。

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

集合运算符将两个查询的结果合并为一个结果。包含集合运算符的查询称为复合查询。复合查询中，各查询选择列表的表达式数量必须一致；结果类型以第一条查询为准，后续查询的结果类型必须可转换到第一条查询的结果类型，转换规则同 [CAST](03-function/05-conversion-and-comparison.md#cast) 函数。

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
| 13 | `RLIKE` / `NOT RLIKE`   | `BINARY`、`NCHAR`、`VARCHAR` | 正则表达式匹配，`v3.4.5.0` 起支持 |
| 14 | `CONTAINS`              | `JSON` | JSON 中是否存在某键 |
| 15 | `ISNULL()`              | 所有类型 | 是否为空值 |
| 16 | `ISNOTNULL()`           | 所有类型 | 是否为非空值 |
| 17 | `COALESCE()`            | 所有类型 | 返回第一个非空值 |
| 18 | `EXISTS`                | 子查询 | 子查询是否返回结果，`v3.4.1.0` 起支持 |
| 19 | `NOT EXISTS`            | 子查询 | 子查询是否没有结果，`v3.4.1.0` 起支持 |
| 20 | `IS [NOT] TRUE`         | 除 `BLOB`、`MEDIUMBLOB`、`JSON` 外的所有类型 | 布尔测试：仅非 NULL 且非 0 为真，结果永不为 NULL |
| 21 | `IS [NOT] FALSE`        | 除 `BLOB`、`MEDIUMBLOB`、`JSON` 外的所有类型 | 布尔测试：仅非 NULL 且为 0 为真，结果永不为 NULL |
| 22 | `IS [NOT] UNKNOWN`      | 除 `BLOB`、`MEDIUMBLOB`、`JSON` 外的所有类型 | 布尔测试：仅 NULL 为真，结果永不为 NULL |
| 23 | `<=>`                   | 除 `BLOB`、`MEDIUMBLOB`、`JSON` 外的所有类型 | NULL 安全等于：两边都是 NULL 返回 1，只有一边是 NULL 返回 0，其余情况与 `=` 相同；结果永不为 NULL |

`<=>` 的结果永远不为 NULL：`NULL <=> NULL` 为 1，`NULL <=> 表达式` 与 `表达式 <=> NULL` 为 0；非 NULL 操作时与 `=` 使用相同的类型转换规则。该运算符从 `v3.4.5.0` 起支持。

```sql
SELECT NULL <=> NULL;  -- 1
SELECT NULL <=> 1;     -- 0
SELECT 1 <=> 1;        -- 1
SELECT ts FROM t WHERE c1 <=> NULL;
```

`IS TRUE`、`IS FALSE`、`IS UNKNOWN` 的结果始终为 0 或 1，不会为 NULL。`NULL IS TRUE` 为 0，`NULL IS NOT TRUE` 为 1。字符串先按数值转换后再判定，因此 `'1'` 为真，`'0'` 和 `'abc'` 为假。`IS NOT X` 等价于 `IS X` 结果取反。

| 输入 | IS TRUE | IS FALSE | IS UNKNOWN | IS NOT TRUE | IS NOT FALSE | IS NOT UNKNOWN |
| --- | --- | --- | --- | --- | --- | --- |
| NULL | 0 | 0 | 1 | 1 | 1 | 0 |
| 非 0 数值 / `'1'` | 1 | 0 | 0 | 0 | 1 | 1 |
| 0 数值 / `'0'` / `'abc'` | 0 | 1 | 0 | 1 | 0 | 1 |

```sql
SELECT v IS TRUE, v IS FALSE, v IS UNKNOWN,
       v IS NOT TRUE, v IS NOT FALSE, v IS NOT UNKNOWN
FROM t;
```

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

### MATCH / REGEXP / RLIKE

`MATCH` / `REGEXP` / `RLIKE` 与 `NMATCH` / `NOT REGEXP` / `NOT RLIKE` 使用正则表达式匹配，规则如下：

- 支持符合 POSIX 规范的正则表达式，具体参见 [Regular Expressions](https://pubs.opengroup.org/onlinepubs/9699919799/basedefs/V1_chap09.html)。
- `MATCH` / `REGEXP` / `RLIKE` 在匹配时返回 `TRUE`；`NMATCH` / `NOT REGEXP` / `NOT RLIKE` 在不匹配时返回 `TRUE`。
- `RLIKE` 是 `REGEXP` 的同义写法，`v3.4.5.0` 起支持，与 `MATCH` 使用同一实现；任一运算数为 `NULL` 时结果为 `NULL`，`NOT RLIKE` 同样为 `NULL`。运算符形式不支持 `match_type`，需要不区分大小写等选项时使用 [REGEXP_LIKE](03-function/03-string.md#regexp_like)。
- `RLIKE` 成为关键字，数据库、表、列、标签等名称仍可使用 `rlike` 而无需反引号。唯一的例外是紧跟表达式、不带 `AS` 的列别名，例如 `SELECT c rlike FROM t` 会被解析为运算符并报语法错误，需写成 `AS rlike` 或 `` `rlike` ``。
- 结果类型为 `BOOL`，显示为 `true` / `false`，与 MySQL 返回 `1` / `0` 不同，需要整数时使用 `CAST(... AS INT)`。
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

-- RLIKE / NOT RLIKE（等价于 REGEXP / NOT REGEXP）
SELECT DISTINCT tbname, location
FROM power.meters
WHERE location RLIKE '^California[.]';

SELECT 'abc123' RLIKE '[0-9]+';        -- true
SELECT 'abc' NOT RLIKE '[0-9]+';       -- true
```

## 逻辑运算符

| # | 运算符 | 支持的类型 | 说明 |
| - | ----- | ------ | --- |
| 1 | `AND` | `BOOL` | 逻辑与：两个条件均为 `TRUE` 时返回 `TRUE`；任一为 `FALSE` 时返回 `FALSE` |
| 2 | `OR`  | `BOOL` | 逻辑或：任一条件为 `TRUE` 时返回 `TRUE`；两者都为 `FALSE` 时返回 `FALSE` |
| 3 | `NOT` | 除 `BLOB`、`MEDIUMBLOB`、`JSON` 外的所有类型 | 逻辑非：`NOT 0` 返回 1，`NOT 非 0` 返回 0，`NOT NULL` 返回 NULL，`v3.4.5` 起支持任意表达式位置 |
| 4 | `!` | `BOOL` | `NOT` 的符号形式：`!expr` 等价于 `NOT expr` |
| 5 | `XOR` | `BOOL` / 数值 | 逻辑异或：任一操作数为 `NULL` 时返回 `NULL`；否则非零操作数个数为奇数时返回 `1`，为偶数时返回 `0` |

`!` 与一元 `-` 同级，优先级高于关键字 `NOT`，因此 `!2 = 1` 按 `(!2) = 1` 计算，而 `NOT 2 = 1` 按 `NOT (2 = 1)` 计算。`!!expr` 表示连续两次逻辑非，`!NULL` 返回 `NULL`。`!=` 是单独的“不等于”比较运算符，不受 `!` 影响。

计算逻辑条件时会进行短路优化：对 `AND`，第一个条件为 `FALSE` 时不再计算第二个条件，直接返回 `FALSE`；对 `OR`，第一个条件为 `TRUE` 时不再计算第二个条件，直接返回 `TRUE`。`XOR` 不进行短路，因为每个操作数都会影响结果。非 `NULL` 的非零值按 `TRUE` 处理，例如 `SELECT 1 XOR 1 XOR 1` 返回 `1`，`SELECT 2 XOR 3` 返回 `0`。

`NOT expr` 对任意表达式取逻辑非，结果类型为 BOOL，遵循三值逻辑。字符串操作数按数值解析后再判定真假（与 `IS TRUE` 一致）：非零数字串（如 `'1'`、`'2'`、`'-1'`）为真，`'0'`、`'abc'`、空字符串为假。NCHAR 值先转换为当前字符集的字符串再解析。

`NOT` 的优先级低于比较运算和算术运算，高于 `AND` 和 `OR`，与 MySQL 一致。例如 `NOT 1+1` 等价于 `NOT (1+1)`，返回 0。

```sql
SELECT NOT 0;                 -- 1
SELECT NOT 10;                -- 0
SELECT NOT 'abc';             -- 1
SELECT NOT NOT c1 FROM t;     -- 双重否定
SELECT NOT c1 > 1 FROM t;     -- 等价于 NOT (c1 > 1)
SELECT * FROM t WHERE NOT c1; -- 任意表达式位置
```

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

## 运算符优先级

下表按优先级从高到低列出各类运算符，同一优先级的二元运算符按左结合计算。

| 优先级 | 运算符 | 结合性 |
| --- | --- | --- |
| 1（最高） | `!`、`~`、一元 `-`、一元 `+` | 右结合 |
| 2 | `^` | 左结合 |
| 3 | `*`、`/`、`%` | 左结合 |
| 4 | `+`、`-` | 左结合 |
| 5 | `<<`、`>>` | 左结合 |
| 6 | `&` | 左结合 |
| 7 | `\|` | 左结合 |
| 8 | 比较运算符（`=`、`<>`、`<`、`<=`、`>`、`>=`、`LIKE`、`IN` 等） | — |
| 9 | `NOT` | — |
| 10 | `AND` | 左结合 |
| 11 | `XOR` | 左结合 |
| 12（最低） | `OR` | 左结合 |

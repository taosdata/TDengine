---
sidebar_label: 字符串函数
title: 字符串函数
description: 字符串函数的语法与使用说明
---

## 字符串函数

处理 VARCHAR 字符串时，`CHAR_LENGTH`、`SUBSTRING/SUBSTR`、`SUBSTRING_INDEX`、`POSITION`、`REPLACE` 和指定移除字符串的 `TRIM` 使用当前连接的字符集进行字符计数、截取或匹配。

字符串函数均为 **标量函数**。
字符串函数的输入参数为字符串类型，返回结果为数值类型或字符串类型。

### ASCII

```sql
ASCII(expr)
```

**函数分类**：标量函数。

**功能说明**：返回字符串第一个字符的 ASCII 码。

**版本**：`v3.3.3.0`

**返回结果类型**：`BIGINT`。

**适用数据类型**：VARCHAR、NCHAR。

**嵌套子查询支持**：适用于内层查询和外层查询。

**适用于**：表和超级表。

**使用说明**

- 如果 `expr` 为 NULL，返回 NULL。
- 如果 `expr` 的第一个字符为多字节字符，只会返回该字符第一个字节的值对应的 ASCII 码。

**示例**

```sql
taos> SELECT ASCII('testascii');
 ascii('testascii') |
=====================
                116 |
Query OK, 1 row(s) in set
```

### CHAR

```sql
CHAR(expr1 [, expr2] [, epxr3] ...)
```

**函数分类**：标量函数。

**功能说明**：将输入参数当作整数，并返回这些整数在 ASCII 编码中对应的字符。

**版本**：`v3.3.3.0`

**返回结果类型**：`VARCHAR`。

**适用数据类型**：整数类型，VARCHAR、NCHAR。

**嵌套子查询支持**：适用于内层查询和外层查询。

**适用于**：表和超级表。

**使用说明**

- 输入的值超过 255 会被转化成多字节的结果，如 `CHAR(256)` 等同于 `CHAR(1,0)`、`CHAR(256 * 256)` 等同于 `CHAR(1,0,0)`。
- 输入参数的 NULL 值会被跳过。
- 输入参数若为字符串类型，会将其转换为数值类型处理。
- 若输入的参数对应的字符为不可打印字符，返回值中仍有该参数对应的字符，但是可能无法显示出来。
- 输入参数的个数上限为 2^31 - 1 个。

**示例**

```sql
taos> SELECT CHAR(77);
 char(77) |
===========
 M        |
Query OK, 1 row(s) in set

taos> SELECT CHAR(77, 77);
 char(77,77) |
==============
 MM          |
Query OK, 1 row(s) in set

taos> SELECT CHAR(77 * 256 + 77);
 char(77 * 256 + 77) |
======================
 MM                  |
Query OK, 1 row(s) in set

taos> SELECT CHAR(77, NULL, 77);
 char(77,null,77) |
===================
 MM               |
Query OK, 1 row(s) in set
```

### STRCMP

```sql
STRCMP(expr1, expr2)
```

**函数分类**：标量函数。

**功能说明**：比较两个字符串，相等返回 0，`expr1` 小于 `expr2` 返回 -1，否则返回 1。

**返回结果类型**：`INT`。

**适用数据类型**：`expr1`、`expr2` 为 VARCHAR 或 NCHAR 类型。

**嵌套子查询支持**：适用于内层查询和外层查询。

**适用于**：表和超级表。

**使用说明**

- 任一参数为 NULL 时返回 NULL；空串不是 NULL，空串小于任何非空串。
- 按二进制比较，区分大小写，不忽略尾部空格，`STRCMP('A', 'a')` 返回 -1。与 MySQL 默认排序规则下不区分大小写的行为不同，如需不区分大小写可先使用 `LOWER()` 处理。
- VARCHAR 与 NCHAR 混合比较时，VARCHAR 按 UTF-8 转换为 NCHAR 后按码点比较。若 VARCHAR 含非法 UTF-8 序列，转换失败并报错。
- 如果已存在名为 `STRCMP` 的 UDF，升级后将被内置函数遮蔽，请提前重命名。

**示例**

```sql
taos> select strcmp('abc', 'abe');
 strcmp('abc', 'abe') |
=======================
                   -1 |
```

### BIT_LENGTH

```sql
BIT_LENGTH(expr)
```

**函数分类**：标量函数。

**功能说明**：以位计数的字符串长度，取值为字节长度的 8 倍。

**返回结果类型**：`BIGINT`。

**适用数据类型**：VARCHAR、NCHAR、VARBINARY、BLOB、MEDIUMBLOB。

**嵌套子查询支持**：适用于内层查询和外层查询。

**适用于**：表和超级表。

**使用说明**

- `BIT_LENGTH()` 返回字节长度的 8 倍，即 `BIT_LENGTH(expr) = LENGTH(expr) * 8`。
- 对 VARCHAR 按存储字节数计算，字节数取决于连接字符集；对 NCHAR 按内部 UCS-4 编码计算，每个字符固定 4 字节（32 位）；对 VARBINARY、BLOB、MEDIUMBLOB 按原始字节数计算，不做字符集解码。
- `expr` 为 NULL 时返回 NULL，空串返回 0。
- 如果已存在名为 `BIT_LENGTH` 的 UDF，升级后将被内置函数遮蔽，请提前重命名。

**示例**

```sql
taos> SELECT BIT_LENGTH('Hello world');
 bit_length('Hello world') |
============================
                        88 |
Query OK, 1 row(s) in set
```

### CHAR_LENGTH

```sql
CHAR_LENGTH(expr)
```

**函数分类**：标量函数。

**功能说明**：以字符计数的字符串长度；对二进制类型返回字节数。

**返回结果类型**：`BIGINT`。

**适用数据类型**：VARCHAR、NCHAR、VARBINARY、BLOB、MEDIUMBLOB。

**嵌套子查询支持**：适用于内层查询和外层查询。

**适用于**：表和超级表。

**嵌套子查询支持**：适用于内层查询和外层查询。

**适用于**：表和超级表。

**使用说明**

- `CHAR_LENGTH()` 对 VARCHAR、NCHAR 返回字符数，`LENGTH()` 返回字节数。例如，对于 VARCHAR 字符串 `'你好'`，`CHAR_LENGTH()` 返回 2；`LENGTH()` 在 UTF-8 编码下返回 6，在 GBK 编码下返回 4。
- 对 VARBINARY、BLOB、MEDIUMBLOB，`CHAR_LENGTH()` 按一个字节计一个字符的二进制字符串语义返回字节数，与 `OCTET_LENGTH()` 结果相同，不做字符集解码。
- `CHARACTER_LENGTH()` 是 `CHAR_LENGTH()` 的完全同义词，二者的参数约束和结果完全一致。
- 如果 `expr` 为 NULL，返回 NULL。

**示例**

```sql
taos> SELECT CHAR_LENGTH('Hello world');
 char_length('Hello world') |
=============================
                         11 |
Query OK, 1 row(s) in set

taos> SELECT CHAR_LENGTH('你好 世界');
      char_length('你好 世界') |
===============================
                            5 |
Query OK, 1 row(s) in set

taos> SELECT CHAR_LENGTH(CAST('ABCD' AS VARBINARY));
 char_length(cast('ABCD' as varbinary)) |
==========================================
                                       4 |
Query OK, 1 row(s) in set
```

### CHARACTER_LENGTH

```sql
CHARACTER_LENGTH(expr)
```

**函数分类**：标量函数。

**功能说明**：以字符计数的字符串长度，是 `CHAR_LENGTH()` 的完全同义词。

**返回结果类型**：`BIGINT`。

**适用数据类型**：VARCHAR、NCHAR、VARBINARY、BLOB、MEDIUMBLOB。

**嵌套子查询支持**：适用于内层查询和外层查询。

**适用于**：表和超级表。

**使用说明**

- `CHARACTER_LENGTH()` 与 `CHAR_LENGTH()` 的参数约束和结果完全一致。对 VARCHAR、NCHAR 返回字符数。例如，VARCHAR 字符串 `'你好 世界'` 在 UTF-8 编码下返回 5；NCHAR 按内部 UCS-4 编码，每个字符固定 4 字节。
- 对 VARBINARY、BLOB、MEDIUMBLOB，二者都按一个字节计一个字符的二进制字符串语义返回字节数，与 `OCTET_LENGTH()` 结果相同，不做字符集解码。
- `expr` 为 NULL 时返回 NULL，空串返回 0。
- 如果已存在名为 `CHARACTER_LENGTH` 的 UDF，升级后将被内置函数遮蔽，请提前重命名。

**示例**

```sql
taos> SELECT CHARACTER_LENGTH('你好 世界');
 character_length('你好 世界') |
================================
                              5 |
Query OK, 1 row(s) in set

taos> SELECT CHARACTER_LENGTH(CAST('ABCD' AS VARBINARY));
 character_length(cast('ABCD' as varbinary)) |
==============================================
                                           4 |
Query OK, 1 row(s) in set
```

### CONCAT

```sql
CONCAT(expr1, expr2 [, expr] ... )
```

**函数分类**：标量函数。

**功能说明**：字符串连接函数。

**返回结果类型**：如果所有参数均为 VARCHAR 类型，则结果类型为 VARCHAR。如果参数包含 NCHAR 类型，则结果类型为 NCHAR。如果参数包含 NULL 值，则输出值为 NULL。

**适用数据类型**：VARCHAR、NCHAR。该函数最小参数个数为 2 个，最大参数个数为 8 个。

**嵌套子查询支持**：适用于内层查询和外层查询。

**适用于**：表和超级表。

**示例**

```sql
taos> SELECT CONCAT('TDengine', ' ', '3.0');
 concat('TDengine',' ','3.0') |
===============================
 TDengine 3.0                 |
Query OK, 1 row(s) in set
```

### CONCAT_WS

```sql
CONCAT_WS(separator_expr, expr1, expr2 [, expr] ...)
```

**函数分类**：标量函数。

**功能说明**：带分隔符的字符串连接函数。

**返回结果类型**：如果所有参数均为 VARCHAR 类型，则结果类型为 VARCHAR。如果参数包含 NCHAR 类型，则结果类型为 NCHAR。如果参数包含 NULL 值，则输出值为 NULL。

**适用数据类型**：VARCHAR、NCHAR。该函数最小参数个数为 3 个，最大参数个数为 9 个。

**嵌套子查询支持**：适用于内层查询和外层查询。

**适用于**：表和超级表。

**示例**

```sql
taos> SELECT CONCAT_WS('-', '2026', '04', '22');
 concat_ws('-','2026','04','22') |
==================================
 2026-04-22                      |
Query OK, 1 row(s) in set
```

### EXPORT_SET

```sql
EXPORT_SET(bits, on, off[, separator[, number_of_bits]])
```

**函数分类**：标量函数。

**功能说明**：把 `bits` 的每一位展开为可读字符串。第 i 位（从 0 开始，0 为最低位）为 1 时输出 `on`，为 0 时输出 `off`，相邻输出项之间用 `separator` 连接。结果字符串从左到右依次对应从低位到高位，仅检查低 `number_of_bits` 位，最多 64 位。

**版本**：`v3.4.5.0`

**返回结果类型**：`on`、`off`、`separator` 中存在 NCHAR 类型时为 `NCHAR`，否则为 `VARCHAR`。

**适用数据类型**：

- `bits`：整数类型（含有无符号类型）、BOOL、FLOAT、DOUBLE、DECIMAL、VARCHAR、NCHAR、NULL。
- `on`、`off`：VARCHAR、NCHAR、NULL，可为空串。
- `separator`：VARCHAR、NCHAR、NULL，可为空串或多字符，默认值为逗号 `,`。
- `number_of_bits`：整数类型（含有无符号类型）、BOOL、FLOAT、DOUBLE、DECIMAL、VARCHAR、NCHAR、NULL，默认值为 64。

**嵌套子查询支持**：适用于内层查询和外层查询。

**适用于**：表和超级表。

**使用说明**：

- `bits` 先转换为 64 位整数再按无符号位型解释，负数按 64 位补码处理，例如 `-1` 的低 64 位全为 1。字符串按十进制整数前缀解析，`'5'`、`'5.9'`、`'5abc'` 均得 5，无法解析时得 0；FLOAT、DOUBLE、DECIMAL 先四舍五入到最近的整数（恰好为半值时远离 0）。
- `number_of_bits` 先转换为 64 位整数，再按无符号 64 位整数解释并裁剪到 64，0 返回空串，1 到 64 按该位数展开，大于 64、负整数（如 `-1`、`-4.9`）均按 64 处理。`number_of_bits` 可以是列或表达式，逐行生效。
- `on`、`off`、`separator` 可以是空字符串；`on`、`off` 为空串时只输出分隔符，`separator` 为空串时各项直接拼接。
- 任一参数为 NULL 时结果为 NULL。

### FIND_IN_SET

```sql
FIND_IN_SET(expr1, expr2[, expr3])
```

**函数分类**：标量函数。

**功能说明**：将 expr2 以 expr3 为分隔符切分为一个字符串列表，返回 expr1 在该列表中的序号，如存在多个，则返回第一个的序号，不存在则返回 0。expr3 不可以是 NULL 或空串，如未提供该数，其默认值为 `,`。

**返回结果类型**：`BIGINT`。如果参数 expr1 或 expr2 包含 NULL 值，则输出值为 NULL。

**适用数据类型**：VARCHAR、NCHAR。该函数最小参数个数为 2 个，最大参数个数为 3 个。

**嵌套子查询支持**：适用于内层查询和外层查询。

**适用于**：表和超级表。

**示例**

```sql
taos> SELECT FIND_IN_SET('b', 'a,b,c,d');
 find_in_set('b','a,b,c,d') |
=============================
                           2 |
Query OK, 1 row(s) in set

taos> SELECT FIND_IN_SET('e', 'a,b,c,d');
 find_in_set('e','a,b,c,d') |
=============================
                           0 |
Query OK, 1 row(s) in set
```

### LENGTH

```sql
LENGTH(expr)
```

**函数分类**：标量函数。

**功能说明**：以字节计数的长度。

**返回结果类型**：`BIGINT`。

**适用数据类型**：VARCHAR、NCHAR、VARBINARY、BLOB、MEDIUMBLOB。

**嵌套子查询支持**：适用于内层查询和外层查询。

**适用于**：表和超级表。

**使用说明**

- `OCTET_LENGTH()` 是 `LENGTH()` 的同义词，参数约束与返回值完全一致，见 [OCTET_LENGTH](#octet_length)。
- 对 VARCHAR 返回存储字节数，字节数取决于连接字符集；对 NCHAR 返回内部 UCS-4 编码的字节数，等于字符数乘以 4；对 VARBINARY、BLOB、MEDIUMBLOB 返回原始字节数。
- `expr` 为 NULL 时返回 NULL，空串返回 0。

**示例**

```sql
taos> SELECT LENGTH('Hello');
 length('Hello') |
==================
               5 |
Query OK, 1 row(s) in set

taos> SELECT LENGTH('你好');
 length('你好') |
=================
              6 |
Query OK, 1 row(s) in set
```

### OCTET_LENGTH

```sql
OCTET_LENGTH(expr)
```

**函数分类**：标量函数。

**功能说明**：以字节计数的字符串长度，是 `LENGTH()` 的同义词。

**返回结果类型**：`BIGINT`。

**适用数据类型**：VARCHAR、NCHAR、VARBINARY、BLOB、MEDIUMBLOB。

**嵌套子查询支持**：适用于内层查询和外层查询。

**适用于**：表和超级表。

**使用说明**

- `OCTET_LENGTH()` 与 `LENGTH()` 的参数约束和返回值完全一致，对所有支持的类型均返回字节数。
- 对 VARCHAR 返回存储字节数，字符集不同则同一文本的字节数不同；对 NCHAR 返回内部 UCS-4 编码的字节数，每个字符固定 4 字节，与连接字符集无关；对 VARBINARY、BLOB、MEDIUMBLOB 返回原始字节数，不做字符集解码。
- `expr` 为 NULL 时返回 NULL，空串返回 0。
- 如果已存在名为 `OCTET_LENGTH` 的 UDF，升级后将被内置函数遮蔽，请提前重命名。

**示例**

```sql
taos> SELECT OCTET_LENGTH('Hello world');
 octet_length('Hello world') |
==============================
                           11 |
Query OK, 1 row(s) in set

taos> SELECT OCTET_LENGTH('你好 世界');
 octet_length('你好 世界') |
============================
                         13 |
Query OK, 1 row(s) in set
```

### LIKE_IN_SET

```sql
LIKE_IN_SET(expr1, expr2[, expr3])
```

**函数分类**：标量函数。

**功能说明**：将 expr2 以 expr3 为分隔符切分为一个字符串列表，将 expr1 使用 `LIKE` 运算符的语义与列表中的字符串进行匹配，返回第一个匹配项的序号，无匹配项则返回 0。expr3 不可以是 NULL 或空串，如未提供该数，其默认值为 `,`。

**返回结果类型**：`BIGINT`。如果参数 expr1 或 expr2 包含 NULL 值，则输出值为 NULL。

**适用数据类型**：VARCHAR、NCHAR。该函数最小参数个数为 2 个，最大参数个数为 3 个。

**嵌套子查询支持**：适用于内层查询和外层查询。

**适用于**：表和超级表。

**示例**

```sql
taos> SELECT LIKE_IN_SET('abc', 'ab%,xyz,hello');
 like_in_set('abc','ab%,xyz,hello') |
=====================================
                                  1 |
Query OK, 1 row(s) in set

taos> SELECT LIKE_IN_SET('world', 'ab%,xyz,hello');
 like_in_set('world','ab%,xyz,hello') |
=======================================
                                    0 |
Query OK, 1 row(s) in set
```

### LOWER

```sql
LOWER(expr)
```

**函数分类**：标量函数。

**功能说明**：将字符串参数值转换为全小写字母。

**返回结果类型**：与输入字段的原始类型相同。

**适用数据类型**：VARCHAR、NCHAR。

**嵌套子查询支持**：适用于内层查询和外层查询。

**适用于**：表和超级表。

**示例**

```sql
taos> SELECT LOWER('TDengine');
 lower('TDengine') |
====================
 tdengine          |
Query OK, 1 row(s) in set
```

### LTRIM

```sql
LTRIM(expr)
```

**函数分类**：标量函数。

**功能说明**：返回清除左边空格后的字符串。

**返回结果类型**：与输入字段的原始类型相同。

**适用数据类型**：VARCHAR、NCHAR。

**嵌套子查询支持**：适用于内层查询和外层查询。

**适用于**：表和超级表。

**示例**

```sql
taos> SELECT LTRIM('   TDengine');
 ltrim('   TDengine') |
=======================
 TDengine             |
Query OK, 1 row(s) in set
```

### POSITION

```sql
POSITION(expr1 IN expr2)
```

**函数分类**：标量函数。

**功能说明**：计算字符串 `expr1` 在字符串 `expr2` 中的位置。

**版本**：`v3.3.3.0`

**返回结果类型**：`BIGINT`。

**适用数据类型**

- `expr1`：VARCHAR、NCHAR。
- `expr2`：VARCHAR、NCHAR。

**嵌套子查询支持**：适用于内层查询和外层查询。

**适用于**：表和超级表。

**使用说明**

- 若 `expr1` 或 `expr2` 为 NULL，返回 NULL。
- 若 `expr1` 在 `expr2` 中不存在，返回 0。
- 若 `expr1` 为空串，认为 `expr1` 在 `expr2` 中总能匹配成功，返回 1。
- 返回的位置是 1-base 的。
- 该函数是多字节安全的。

**示例**

```sql
taos> SELECT POSITION('a' IN 'cba');
 position('a' in 'cba') |
=========================
                      3 |
Query OK, 1 row(s) in set

taos> SELECT POSITION('' IN 'cba');
 position('' in 'cba') |
========================
                     1 |
Query OK, 1 row(s) in set

taos> SELECT POSITION('d' IN 'cba');
 position('d' in 'cba') |
=========================
                      0 |
Query OK, 1 row(s) in set
```

### REGEXP_EXTRACT

```sql
REGEXP_EXTRACT(expr, pattern [, group_idx])
```

**函数分类**：标量函数。

**功能说明**：对 `expr` 应用 POSIX 扩展正则表达式 `pattern`，返回第 `group_idx` 个捕获组匹配的子串。无匹配、`expr` 或 `pattern` 为 NULL 时返回 NULL。

**返回结果类型**：与 `expr` 相同（VARCHAR 或 NCHAR）。

**适用数据类型**：`expr`：VARCHAR、NCHAR；`pattern`：VARCHAR、NCHAR。

**嵌套子查询支持**：适用于内层查询和外层查询。

**适用于**：表和超级表。

**使用说明**

- `group_idx` 通常为非负整数常量，默认为 `1`。`0` 返回整个匹配串，`1` 返回第一个捕获组，`2` 返回第二个，以此类推，最大值为 512。若 `group_idx` 为 SQL `NULL`，则返回 `NULL`。
- 若 `group_idx` 超过 `pattern` 中的捕获组数量，或对应捕获组未参与匹配，返回 NULL。
- `pattern` 必须为常量（字面量或预处理占位符），不可引用列；不支持 `concat('a','b')` 这类常量表达式。

**示例**

```sql
taos> SELECT REGEXP_EXTRACT('2026-04-22', '([0-9]{4})-([0-9]{2})-([0-9]{2})', 1);
 regexp_extract('2026-04-22', '([0-9]{4})-([0-9]{2})-([0-9]{2})', 1) |
=======================================================================
 2026                                                                  |
Query OK, 1 row(s) in set

taos> SELECT REGEXP_EXTRACT('2026-04-22', '([0-9]{4})-([0-9]{2})-([0-9]{2})', 0);
 regexp_extract('2026-04-22', '([0-9]{4})-([0-9]{2})-([0-9]{2})', 0) |
=======================================================================
 2026-04-22                                                            |
Query OK, 1 row(s) in set

taos> SELECT REGEXP_EXTRACT('no-digits-here', '[0-9]+', 1);
 regexp_extract('no-digits-here', '[0-9]+', 1) |
===============================================
 NULL                                          |
Query OK, 1 row(s) in set
```

### REGEXP_IN_SET

```sql
REGEXP_IN_SET(expr1, expr2[, expr3])
```

**函数分类**：标量函数。

**功能说明**：将 expr2 以 expr3 为分隔符切分为一个字符串列表，将 expr1 作为正则表达式匹配列表中的字符串，返回第一个匹配项的序号，无匹配项则返回 0。expr3 不可以是 NULL 或空串，如未提供该数，其默认值为 `,`。

**返回结果类型**：`BIGINT`。如果参数 expr1 或 expr2 包含 NULL 值，则输出值为 NULL。

**适用数据类型**：VARCHAR、NCHAR。该函数最小参数个数为 2 个，最大参数个数为 3 个。

**嵌套子查询支持**：适用于内层查询和外层查询。

**适用于**：表和超级表。

**示例**

```sql
taos> SELECT REGEXP_IN_SET('abc123', '[0-9]+,[a-z]+,[A-Z]+');
 regexp_in_set('abc123','[0-9]+,[a-z]+,[A-Z]+') |
==================================================
                                               2 |
Query OK, 1 row(s) in set

taos> SELECT REGEXP_IN_SET('XYZ', '[0-9]+,[a-z]+,[A-Z]+');
 regexp_in_set('XYZ','[0-9]+,[a-z]+,[A-Z]+') |
===============================================
                                            3 |
Query OK, 1 row(s) in set
```

### REGEXP_LIKE

```sql
REGEXP_LIKE(expr, pattern [, match_type])
```

**函数分类**：标量函数。

**功能说明**：判断 `expr` 中是否存在匹配 `pattern` 的子串，存在返回 `TRUE`，否则返回 `FALSE`。等价于运算符 `expr RLIKE pattern`。

**版本**：`v3.4.5.0`

**返回结果类型**：`BOOL`。

**适用数据类型**：`expr`、`pattern`、`match_type`：VARCHAR、NCHAR。最小参数个数为 2，最大为 3。

**嵌套子查询支持**：适用于内层查询和外层查询。

**适用于**：表和超级表。

**使用说明**

- `pattern` 不要求匹配整个字符串，需要整串匹配时自行加 `^` 与 `$`。
- `pattern` 可以是常量，也可以是列或表达式；为列时逐行编译，某行取值不是合法正则时报 `TSDB_CODE_PAR_REGULAR_EXPRESSION_ERROR`。
- `match_type` 必须是常量，取值见 [match_type](#match_type)。`match_type` 为空串等价于不传。
- 任一参数为 `NULL`（包括 `match_type` 为 `NULL`）时返回 `NULL`。
- 空模式 `''` 沿用 `MATCH` 的行为，即不匹配，返回 `FALSE`。
- 默认区分大小写，与 `MATCH` 一致。需要不区分大小写时传 `'i'`。

**示例**

```sql
taos> SELECT 'abc123' RLIKE '[0-9]+';
 'abc123' rlike '[0-9]+' |
==========================
 true                     |
Query OK, 1 row(s) in set

taos> SELECT REGEXP_LIKE('Hello', 'hello');
 regexp_like('Hello', 'hello') |
================================
 false                         |
Query OK, 1 row(s) in set

taos> SELECT REGEXP_LIKE('Hello', 'hello', 'i');
 regexp_like('Hello', 'hello', 'i') |
=====================================
 true                                |
Query OK, 1 row(s) in set
```

### REGEXP_SUBSTR

```sql
REGEXP_SUBSTR(expr, pattern [, pos [, occurrence [, match_type]]])
```

**函数分类**：标量函数。

**功能说明**：从 `expr` 的第 `pos` 个字符开始搜索，返回第 `occurrence` 次匹配 `pattern` 的子串。没有对应匹配时返回 `NULL`。

**版本**：`v3.4.5.0`

**返回结果类型**：与 `expr` 相同（VARCHAR 或 NCHAR）。

**适用数据类型**：`expr`、`pattern`、`match_type`：VARCHAR、NCHAR；`pos`、`occurrence`：整数类型。最小参数个数为 2，最大为 5。

**嵌套子查询支持**：适用于内层查询和外层查询。

**适用于**：表和超级表。

**使用说明**

- `pos` 从 `1` 开始，默认 `1`，按字符计数而不是字节。可搜索范围是 `1` 到“字符数 + 1”：`pos` 等于字符数 + 1 时只能产生末尾的零宽匹配，大于字符数 + 1 时返回 `NULL`。
- `occurrence` 默认 `1`，必须大于等于 `1`。
- `pattern` 与 `match_type` 必须是常量（字面量或预处理占位符），`pos` 与 `occurrence` 可以是列或表达式。
- 零宽匹配返回空串而不是 `NULL`。
- 任一参数为 `NULL` 时返回 `NULL`，包括可选参数被显式传入 `NULL`；省略可选参数则使用默认值。
- `pos`、`occurrence` 只接受整数类型，传浮点、`DECIMAL` 或字符串报 `Invalid function para type`。越界报参数值错误。
- 空模式 `''` 按零宽匹配处理，返回空串。
- 位置按字符计数，`.`、`[^...]` 匹配完整的字符，不会截断多字节字符。

**示例**

```sql
taos> SELECT REGEXP_SUBSTR('abc123def456', '[0-9]+');
 regexp_substr('abc123def456', '[0-9]+') |
==========================================
 123                                     |
Query OK, 1 row(s) in set

taos> SELECT REGEXP_SUBSTR('abc123def456', '[0-9]+', 1, 2);
 regexp_substr('abc123def456', '[0-9]+', 1, 2) |
===============================================
 456                                           |
Query OK, 1 row(s) in set

taos> SELECT REGEXP_SUBSTR('abc', '[0-9]+');
 regexp_substr('abc', '[0-9]+') |
=================================
 NULL                           |
Query OK, 1 row(s) in set
```

### REGEXP_INSTR

```sql
REGEXP_INSTR(expr, pattern [, pos [, occurrence [, return_option [, match_type]]]])
```

**函数分类**：标量函数。

**功能说明**：返回 `expr` 中第 `occurrence` 次匹配 `pattern` 的字符位置，没有匹配时返回 `0`。

**版本**：`v3.4.5.0`

**返回结果类型**：`BIGINT`。

**适用数据类型**：`expr`、`pattern`、`match_type`：VARCHAR、NCHAR；`pos`、`occurrence`、`return_option`：整数类型。最小参数个数为 2，最大为 6。

**嵌套子查询支持**：适用于内层查询和外层查询。

**适用于**：表和超级表。

**使用说明**

- 返回的位置相对于整个 `expr`，从 `1` 开始，按字符计数而不是字节，与 `pos` 无关。
- `return_option` 为 `0`（默认）返回匹配的起始位置，为 `1` 返回匹配结束后的下一个位置；其他值报参数值错误。
- `pos`、`occurrence`、`return_option`、`NULL` 与常量性的规则同 [REGEXP_SUBSTR](#regexp_substr)。
- `pos` 等于字符数 + 1 时允许（与 PostgreSQL 一致），只能产生末尾的零宽匹配；大于字符数 + 1 时返回 `0`。MySQL 在此处报错，迁移时需注意。
- 零宽匹配时 `return_option` 为 `0` 与 `1` 返回相同的位置。

**示例**

```sql
taos> SELECT REGEXP_INSTR('abc123def456', '[0-9]+');
 regexp_instr('abc123def456', '[0-9]+') |
=========================================
 4                                      |
Query OK, 1 row(s) in set

taos> SELECT REGEXP_INSTR('abc123def456', '[0-9]+', 1, 2, 1);
 regexp_instr('abc123def456', '[0-9]+', 1, 2, 1) |
==================================================
 13                                              |
Query OK, 1 row(s) in set

taos> SELECT REGEXP_INSTR('你好 abc', 'abc');
 regexp_instr('你好 abc', 'abc') |
==================================
 4                               |
Query OK, 1 row(s) in set
```

### REGEXP_REPLACE

```sql
REGEXP_REPLACE(expr, pattern, repl [, pos [, occurrence [, match_type]]])
```

**函数分类**：标量函数。

**功能说明**：把 `expr` 中匹配 `pattern` 的子串替换为 `repl`，返回替换后的字符串。没有匹配时原样返回 `expr`。

**版本**：`v3.4.5.0`（同时支持 Hive 的三参数写法）

**返回结果类型**：`expr`、`repl` 都是 VARCHAR 时为 VARCHAR，其中任一为 NCHAR 时为 NCHAR。

**适用数据类型**：`expr`、`pattern`、`repl`、`match_type`：VARCHAR、NCHAR；`pos`、`occurrence`：整数类型。最小参数个数为 3，最大为 6。

**嵌套子查询支持**：适用于内层查询和外层查询。

**适用于**：表和超级表。

**使用说明**

- 三参数形式 `REGEXP_REPLACE(str, pattern, repl)` 替换全部匹配，与 Hive 的 `regexp_replace` 写法与语义一致。
- `occurrence` 默认 `0`，表示替换从 `pos` 起的全部匹配；大于 `0` 时只替换第几次匹配。`pos` 之前的内容原样保留。
- `repl` 可以是列或表达式，可以是空串。`$0` 表示整个匹配，`$1`–`$9` 表示对应的捕获组；`\` 把紧随其后的一个字符按字面量处理，要输出字面量 `$` 写成 `\$`，要输出字面量 `\` 写成 `\\`（SQL 字符串里还要再按转义规则书写）。
- `$` 后紧跟的不是数字（包括 `$` 位于末尾）时按字面量输出；`$` 后只取一位数字，`$10` 表示 `$1` 后面跟字面量 `0`；`repl` 末尾孤立的 `\` 按字面量输出；捕获组存在但本次未参与匹配时按空串替换。引用不存在的捕获组报参数值错误。
- 替换后长度可能超过 `expr` 的声明长度，结果列宽度按结果类型的最大列长度预留；实际结果超过最大列长度时报 `Query buffer limit has reached`（`0x8000070B`），不截断。
- 模式可以零宽匹配，`REGEXP_REPLACE('abc', 'x*', '-')` 返回 `-a-b-c-`。
- 空模式 `''` 按零宽匹配处理。`REGEXP_REPLACE('abc', '', '-')` 返回 `-a-b-c-`，与 PostgreSQL 只替换首处不同。

**示例**

```sql
taos> SELECT REGEXP_REPLACE('abc123def456', '[0-9]+', '#');
 regexp_replace('abc123def456', '[0-9]+', '#') |
================================================
 abc#def#                                       |
Query OK, 1 row(s) in set

taos> SELECT REGEXP_REPLACE('2026-12-18', '([0-9]+)-([0-9]+)-([0-9]+)', '$3/$2/$1');
 regexp_replace('2026-12-18', '([0-9]+)-([0-9]+)-([0-9]+)', '$3/$2/$1') |
=========================================================================
 18/12/2026                                                              |
Query OK, 1 row(s) in set

taos> SELECT REGEXP_REPLACE('abc', 'x*', '-');
 regexp_replace('abc', 'x*', '-') |
===================================
 -a-b-c-                          |
Query OK, 1 row(s) in set
```

### match_type

`REGEXP_LIKE`、`REGEXP_SUBSTR`、`REGEXP_INSTR`、`REGEXP_REPLACE` 的 `match_type` 参数是由下列字符组成的常量字符串，可以任意组合、重复。`c` 与 `i` 冲突时以最右侧的为准。只接受小写的 `c`、`i`、`m`、`n`、`u`，大写字母（如 `I`、`C`）与其他任何字符都报参数值错误。

| 字符 | 含义 | 说明 |
| --- | --- | --- |
| `c` | 区分大小写 | 默认行为。 |
| `i` | 不区分大小写 | 对 ASCII 字母以及所在字符集下的大小写字母生效。 |
| `m` | 多行模式 | `^` 与 `$` 同时匹配每一行的行首与行尾，而不只是整个字符串的首尾。 |
| `n` | `.` 可以匹配换行符 | 仅 Windows 生效，见下方平台说明。 |
| `u` | 仅把 `\n` 视为行结束符 | 现有引擎本来就只识别 `\n`，此选项被接受但不改变结果。 |

**平台说明**：Linux、macOS 使用 POSIX 扩展正则，默认 `.` 可以匹配换行符；指定 `m` 时 `.` 与取反字符集 `[^...]` 同时不再匹配换行符，且不能被 `n` 抵消，因此 `m` 与 `n` 同时指定时 `n` 不生效。Windows 使用 PCRE2，默认 `.` 不匹配换行符，`n` 使其匹配，`m` 只影响 `^`、`$`。需要跨平台一致的行为时，不要让 `.` 或 `[^...]` 跨越换行符，或保证 `expr` 不含换行符；不要使用 `[\s\S]`、`(.|\n)` 这类写法，POSIX 括号表达式中的 `\` 是普通字符。

### REPEAT

```sql
REPEAT(expr, count)
```

**函数分类**：标量函数。

**功能说明**：返回将字符串重复指定次数得到的字符串。

**版本**：`v3.3.3.0`

**返回结果类型**：与输入字段 `expr` 的原始类型相同。

**适用数据类型**

- `expr`：VARCHAR、NCHAR。
- `count`：INTEGER。

**嵌套子查询支持**：适用于内层查询和外层查询。

**适用于**：表和超级表。

**使用说明**

- 若 `count < 1`，返回空串。
- 若 `expr` 或 `count` 为 NULL，返回 NULL。

**示例**

```sql
taos> SELECT REPEAT('abc', 5);
      repeat('abc',5)      |
============================
 abcabcabcabcabc           |
Query OK, 1 row(s) in set

taos> SELECT REPEAT('abc', -1);
 repeat('abc',-1) |
===================
                  |
Query OK, 1 row(s) in set
```

### REPLACE

```sql
REPLACE(expr, from_str, to_str)
```

**函数分类**：标量函数。

**功能说明**：将字符串中的 `from_str` 全部替换为 `to_str`。

**版本**：`v3.3.3.0`

**返回结果类型**：与输入字段 `expr` 的原始类型相同。

**适用数据类型**

- `expr`：VARCHAR、NCHAR。
- `from_str`：VARCHAR、NCHAR。
- `to_str`：VARCHAR、NCHAR。

**嵌套子查询支持**：适用于内层查询和外层查询。

**适用于**：表和超级表。

**使用说明**

- 该函数是大小写敏感的。
- 任意参数为 NULL，返回 NULL。
- 该函数是多字节安全的。

**示例**

```sql
taos> SELECT REPLACE('aabbccAABBCC', 'AA', 'DD');
 replace('aabbccAABBCC', 'AA', 'DD') |
======================================
 aabbccDDBBCC                        |
Query OK, 1 row(s) in set
```

### RTRIM

```sql
RTRIM(expr)
```

**函数分类**：标量函数。

**功能说明**：返回清除右边空格后的字符串。

**返回结果类型**：与输入字段的原始类型相同。

**适用数据类型**：VARCHAR、NCHAR。

**嵌套子查询支持**：适用于内层查询和外层查询。

**适用于**：表和超级表。

**示例**

```sql
taos> SELECT RTRIM('TDengine   ');
 rtrim('TDengine   ') |
======================
 TDengine            |
Query OK, 1 row(s) in set
```

### SUBSTRING/SUBSTR

```sql
SUBSTRING/SUBSTR(expr, pos [, len])
SUBSTRING/SUBSTR(expr FROM pos [FOR len])
```

**函数分类**：标量函数。

**功能说明**：返回字符串 `expr` 在 `pos` 位置开始的子串，若指定了 `len`，则返回在 `pos` 位置开始，长度为 `len` 的子串。

**返回结果类型**：与输入字段 `expr` 的原始类型相同。

**适用数据类型**

- `expr`：VARCHAR、NCHAR。
- `pos`：整数类型，非整数时截断取整。
- `len`：整数类型，非整数时截断取整。

**嵌套子查询支持**：适用于内层查询和外层查询。

**适用于**：表和超级表。

**使用说明**

- 若 `pos` 为正数，则返回的结果为 `expr` 从左到右开始数 `pos` 位置开始的右侧的子串。
- 若 `pos` 为负数，则返回的结果为 `expr` 从右到左开始数 `pos` 位置开始的右侧的子串。
- 任意参数为 NULL，返回 NULL。
- 该函数是多字节安全的。
- 若 `len` 小于 1，返回空串。
- `pos` 是 1-base 的，若 `pos` 为 0，返回空串。
- 若 `pos` + `len` 大于 `len(expr)`，返回从 `pos` 开始到字符串结尾的子串，等同于执行 `substring(expr, pos)`。
- `SUBSTRING` 函数等价于 `SUBSTR`，从 `v3.3.3.0` 开始支持。
- `SUBSTRING/SUBSTR(expr FROM pos [FOR len])` 语法从 `v3.3.3.0` 开始支持。

**示例**

```sql
taos> SELECT SUBSTRING('tdengine', 0);
 substring('tdengine', 0) |
===========================
                          |
Query OK, 1 row(s) in set

taos> SELECT SUBSTRING('tdengine', 3);
 substring('tdengine', 3) |
===========================
 engine                   |
Query OK, 1 row(s) in set

taos> SELECT SUBSTRING('tdengine', 3, 3);
 substring('tdengine', 3,3) |
=============================
 eng                        |
Query OK, 1 row(s) in set

taos> SELECT SUBSTRING('tdengine', -3, 3);
 substring('tdengine', -3,3) |
==============================
 ine                         |
Query OK, 1 row(s) in set

taos> SELECT SUBSTRING('tdengine', -3, -3);
 substring('tdengine', -3,-3) |
===============================
                              |
Query OK, 1 row(s) in set
```

### SUBSTRING_INDEX

```sql
SUBSTRING_INDEX(expr, delim, count)
```

**函数分类**：标量函数。

**功能说明**：返回字符串 `expr` 在出现指定次数分隔符的位置截取的子串。

**版本**：`v3.3.3.0`

**返回结果类型**：与输入字段 `expr` 的原始类型相同。

**适用数据类型**

- `expr`：VARCHAR、NCHAR。
- `delim`：VARCHAR、NCHAR。
- `count`：INTEGER。

**嵌套子查询支持**：适用于内层查询和外层查询。

**适用于**：表和超级表。

**使用说明**

- 若 `count` 为正数，则返回的结果为 `expr` 从左到右开始数第 `count` 次 出现 `delim` 的位置左侧的字符串。
- 若 `count` 为负数，则返回的结果为 `expr` 从右到左开始数第 `count` 的绝对值次 出现 `delim` 的位置右侧的字符串。
- 任意参数为 NULL，返回 NULL。
- 该函数是多字节安全的。

**示例**

```sql
taos> SELECT SUBSTRING_INDEX('www.taosdata.com', '.', 2);
 substring_index('www.taosdata.com','.',2) |
============================================
 www.taosdata                              |
Query OK, 1 row(s) in set

taos> SELECT SUBSTRING_INDEX('www.taosdata.com', '.', -2);
 substring_index('www.taosdata.com','.',-2) |
=============================================
 taosdata.com                               |
Query OK, 1 row(s) in set
```

### TRIM

```sql
TRIM([{LEADING | TRAILING | BOTH} [remstr] FROM] expr)
TRIM([remstr FROM] expr)
```

**函数分类**：标量函数。

**功能说明**：返回去掉了所有 remstr 前缀或后缀的字符串 epxr。

**版本**：`v3.3.3.0`

**返回结果类型**：与输入字段 epxr 的原始类型相同。

**适用数据类型**

- remstr：VARCHAR、NCHAR。
- epxr：VARCHAR、NCHAR。

**嵌套子查询支持**：适用于内层查询和外层查询。

**适用于**：表和超级表。

**使用说明**

- 第一个可选变量[LEADING | BOTH | TRAILING]指定要剪裁字符串的哪一侧：
  - LEADING 将移除字符串开头的指定字符。
  - TRAILING 将移除字符串末尾的指定字符。
  - BOTH（默认值）将移除字符串开头和末尾的指定字符。
- 第二个可选变量[remstr]指定要裁剪掉的字符串：
  - 如果不指定 remstr，默认裁剪空格。
  - remstr 可以指定多个字符，如 trim('ab' from 'abacd')，此时会将 'ab' 看做一个整体来裁剪，得到裁剪结果 'acd'。
- 若 expr 为 NULL，返回 NULL。
- 该函数是多字节安全的。

**示例**

```sql
taos> SELECT TRIM('        a         ');
 trim('        a         ') |
=============================
 a                          |
Query OK, 1 row(s) in set

taos> SELECT TRIM(leading FROM '        a         ');
 trim(leading from '        a         ') |
==========================================
 a                                       |
Query OK, 1 row(s) in set

taos> SELECT TRIM(leading 'b' FROM 'bbbbbbbba         ');
 trim(leading 'b' from 'bbbbbbbba         ') |
==============================================
 a                                           |
Query OK, 1 row(s) in set

taos> SELECT TRIM(both 'b' FROM 'bbbbbabbbbbb');
 trim(both 'b' from 'bbbbbabbbbbb') |
=====================================
 a                                  |
Query OK, 1 row(s) in set
```

### UPPER

```sql
UPPER(expr)
```

**函数分类**：标量函数。

**功能说明**：将字符串参数值转换为全大写字母。

**返回结果类型**：与输入字段的原始类型相同。

**适用数据类型**：VARCHAR、NCHAR。

**嵌套子查询支持**：适用于内层查询和外层查询。

**适用于**：表和超级表。

**示例**

```sql
taos> SELECT UPPER('tdengine');
 upper('tdengine') |
====================
 TDENGINE          |
Query OK, 1 row(s) in set
```

### SPACE

```sql
SPACE(N)
```

**函数分类**：标量函数。

**功能说明**：返回由 `N` 个空格组成的字符串。

**返回结果类型**：`VARCHAR`。

**适用数据类型**：`N` 为整数类型，支持 TINYINT、SMALLINT、INT、BIGINT 及其无符号类型。

**嵌套子查询支持**：适用于内层查询和外层查询。

**适用于**：表和超级表。

**使用说明**

- `N` 为 0 或负数时返回空串。
- `N` 为 NULL 时返回 NULL。
- 结果超过单列最大长度（65517 字节）时报错，不静默截断。
- 如果已存在名为 `SPACE` 的 UDF，升级后将被内置函数遮蔽，请提前重命名。

**示例**

```sql
taos> SELECT LENGTH(SPACE(3));
 length(space(3)) |
===================
                3 |
Query OK, 1 row(s) in set
```

### REVERSE

```sql
REVERSE(str)
```

**函数分类**：标量函数。

**功能说明**：按字符反转字符串，返回反转后的字符串。

**返回结果类型**：与 `str` 的类型相同（VARCHAR 或 NCHAR）。

**适用数据类型**：`str` 为 VARCHAR 或 NCHAR 类型。

**嵌套子查询支持**：适用于内层查询和外层查询。

**适用于**：表和超级表。

**使用说明**

- `str` 为 NULL 时返回 NULL，空串返回空串。
- 按字符（非字节）反转，多字节字符整体反转，不会产生乱码。
- VARCHAR 的字符边界按连接字符集切分，与 `LEFT`、`RIGHT`、`LOCATE` 一致；输入含非法编码序列时报编码转换错误。
- 如果已存在名为 `REVERSE` 的 UDF，升级后将被内置函数遮蔽，请提前重命名。

**示例**

```sql
taos> SELECT REVERSE('abc');
 reverse('abc') |
=================
 cba            |
Query OK, 1 row(s) in set

taos> SELECT REVERSE('太平洋');
 reverse('太平洋') |
====================
 洋平太             |
Query OK, 1 row(s) in set
```

### QUOTE

```sql
QUOTE(str)
```

**函数分类**：标量函数。

**功能说明**：用单引号包裹字符串，并转义特殊字符，使结果可直接用作 SQL 字符串字面量。

**返回结果类型**：与 `str` 的类型相同（VARCHAR 或 NCHAR）。

**适用数据类型**：`str` 为 VARCHAR 或 NCHAR 类型。

**嵌套子查询支持**：适用于内层查询和外层查询。

**适用于**：表和超级表。

**使用说明**

- `str` 为 NULL 时返回不带引号的四个字符 `NULL`，这是 `QUOTE` 唯一不返回 NULL 值的 NULL 输入，与 MySQL 一致。
- 空串返回两个单引号 `''`。
- 转义规则：反斜杠 `\` 转为 `\\`，单引号 `'` 转为 `\'`，ASCII NUL（0x00）转为 `\0`，Control+Z（0x1A）转为 `\Z`；其他字符（含多字节字符）原样输出。
- 转义按字符进行：VARCHAR 按连接字符集切分字符，多字节字符的 trail byte 即使与 `\`、`'` 的字节相同也不会被误转义。
- VARCHAR 结果最坏为 `2 × 字节数 + 2` 字节，NCHAR 结果最坏为 `2 × 字符数 + 2` 个字符（NCHAR 每字符 4 字节、最多 16379 字符），超过单列最大长度时报错。
- 如果已存在名为 `QUOTE` 的 UDF，升级后将被内置函数遮蔽，请提前重命名。

**示例**

```sql
taos> SELECT QUOTE('it''s');
 quote('it''s') |
=================
 'it\'s'        |
Query OK, 1 row(s) in set
```

### MID

```sql
MID(str, pos)
MID(str, pos, len)
```

**函数分类**：标量函数。

**功能说明**：`SUBSTRING(str, pos, len)` 的同义词，返回从位置 `pos` 开始、长度为 `len` 的子串。行为与 `SUBSTRING` 一致，`str` 同样可以是 BLOB 类型。

**返回结果类型**：与 `str` 的类型相同（VARCHAR、NCHAR 或 BLOB）。

**适用数据类型**：`str` 为 VARCHAR、NCHAR 或 BLOB；`pos`、`len` 为整数类型。

**嵌套子查询支持**：适用于内层查询和外层查询。

**适用于**：表和超级表。

**使用说明**

- 行为与 `SUBSTRING` 一致：`pos` 从 1 开始，为负数时从末尾倒数；省略 `len` 时取到末尾。
- 任一参数为 NULL 时返回 NULL。
- 对 VARCHAR 与 NCHAR 输入，位置和长度按字符计，多字节字符不会被截断到半个字符。
- 对 BLOB 输入，位置和长度按字节计，返回 BLOB 类型；BLOB 为 NULL 时返回 NULL，为空时返回空值。
- BLOB 列上的 `MID` 表达式不能用于 `GROUP BY`，与 `SUBSTRING`、`SUBSTR` 相同。
- 如果已存在名为 `MID` 的 UDF，升级后将被内置函数遮蔽，请提前重命名。

**示例**

```sql
taos> SELECT MID('Quadratically', 5, 6);
 mid('Quadratically',5,6) |
===========================
 ratica                   |
Query OK, 1 row(s) in set
```

### RPAD

```sql
RPAD(str, len, padstr)
```

**函数分类**：标量函数。

**功能说明**：用 `padstr` 在右侧填充 `str`，使结果长度为 `len` 个字符。

**返回结果类型**：`str` 与 `padstr` 均为 VARCHAR 时返回 VARCHAR，否则返回 NCHAR（VARCHAR 一侧会转换为 NCHAR）。

**适用数据类型**：`str`、`padstr` 为 VARCHAR 或 NCHAR；`len` 为整数类型。

**嵌套子查询支持**：适用于内层查询和外层查询。

**适用于**：表和超级表。

**使用说明**

- `str` 超过 `len` 个字符时截断为 `len` 个字符，多字节字符不会截断到半个字符。
- `len` 为 0 时返回空串；`len` 为负数时返回 NULL。
- `padstr` 为空且需要填充时原样返回 `str`（与 MySQL 9.7 一致；MySQL 8.0.46 返回空串）；不需要填充（`str` 长度不小于 `len`）时只按 `len` 截断。
- 任一参数为 NULL 时返回 NULL。
- 结果超过单列最大长度时报错，不静默截断。
- 如果已存在名为 `RPAD` 的 UDF，升级后将被内置函数遮蔽，请提前重命名。

**示例**

```sql
taos> SELECT RPAD('hi', 5, '?');
 rpad('hi',5,'?') |
===================
 hi???            |
Query OK, 1 row(s) in set
```

### LPAD

```sql
LPAD(str, len, padstr)
```

**函数分类**：标量函数。

**功能说明**：用 `padstr` 在左侧填充 `str`，使结果长度为 `len` 个字符。

**返回结果类型**：`str` 与 `padstr` 均为 VARCHAR 时返回 VARCHAR，否则返回 NCHAR（VARCHAR 一侧会转换为 NCHAR）。

**适用数据类型**：`str`、`padstr` 为 VARCHAR 或 NCHAR；`len` 为整数类型。

**嵌套子查询支持**：适用于内层查询和外层查询。

**适用于**：表和超级表。

**使用说明**

- `str` 超过 `len` 个字符时截断为 `len` 个字符，多字节字符不会截断到半个字符。
- `len` 为 0 时返回空串；`len` 为负数时返回 NULL。
- `padstr` 为空且需要填充时原样返回 `str`（与 MySQL 9.7 一致；MySQL 8.0.46 返回空串）；不需要填充（`str` 长度不小于 `len`）时只按 `len` 截断。
- 任一参数为 NULL 时返回 NULL。
- 结果超过单列最大长度时报错，不静默截断。
- 如果已存在名为 `LPAD` 的 UDF，升级后将被内置函数遮蔽，请提前重命名。

**示例**

```sql
taos> SELECT LPAD('hi', 5, '?');
 lpad('hi',5,'?') |
===================
 ???hi            |
Query OK, 1 row(s) in set
```

### LOCATE

```sql
LOCATE(substr, str)
LOCATE(substr, str, pos)
```

**函数分类**：标量函数。

**功能说明**：返回 `substr` 在 `str` 中从 `pos` 开始首次出现的位置，位置从 1 开始；未找到返回 0。

**返回结果类型**：`BIGINT`。

**适用数据类型**：`substr`、`str` 为 VARCHAR 或 NCHAR；`pos` 为整数类型。

**嵌套子查询支持**：适用于内层查询和外层查询。

**适用于**：表和超级表。

**使用说明**

- 任一参数为 NULL 时返回 NULL。
- `pos` 小于 1 时返回 0；`pos` 省略时等同于 1。
- `substr` 为空串时：`1 ≤ pos ≤ 字符数 + 1` 返回 `pos`，`pos` 更大返回 0。
- 位置按字符计，多字节字符按一个字符计算；比较区分大小写。
- `substr` 与 `str` 类型不同时，`substr` 先转换为 `str` 的类型再比较，与 `POSITION` 一致；NCHAR 转 VARCHAR 时，若 `substr` 含连接字符集无法表示的字符，返回编码转换错误。
- 不带 `pos` 的结果与 `POSITION(substr IN str)` 一致。
- 如果已存在名为 `LOCATE` 的 UDF，升级后将被内置函数遮蔽，请提前重命名。

**示例**

```sql
taos> SELECT LOCATE('bar', 'foobarbar');
 locate('bar','foobarbar') |
============================
                         4 |
Query OK, 1 row(s) in set
```

### RIGHT

```sql
RIGHT(str, len)
```

**函数分类**：标量函数。

**功能说明**：返回 `str` 最右侧 `len` 个字符。

**返回结果类型**：与 `str` 的类型相同（VARCHAR 或 NCHAR）。

**适用数据类型**：`str` 为 VARCHAR 或 NCHAR；`len` 为整数类型。

**嵌套子查询支持**：适用于内层查询和外层查询。

**适用于**：表和超级表。

**使用说明**

- `len` 为 0 或负数时返回空串。
- `len` 大于字符数时返回整个字符串。
- `str` 为 NULL 时返回 NULL。
- 按字符计，多字节字符不会被截断到半个字符。
- `RIGHT` 是 JOIN 关键字，作为函数名时必须写成 `RIGHT(str, len)` 形式，不能用作未转义的列名或表名。
- 如果已存在名为 `RIGHT` 的 UDF，升级后将被内置函数遮蔽，请提前重命名。

**示例**

```sql
taos> SELECT RIGHT('foobarbar', 4);
 right('foobarbar',4) |
=======================
 rbar                 |
Query OK, 1 row(s) in set
```

### LEFT

```sql
LEFT(str, len)
```

**函数分类**：标量函数。

**功能说明**：返回 `str` 最左侧 `len` 个字符。

**返回结果类型**：与 `str` 的类型相同（VARCHAR 或 NCHAR）。

**适用数据类型**：`str` 为 VARCHAR 或 NCHAR；`len` 为整数类型。

**嵌套子查询支持**：适用于内层查询和外层查询。

**适用于**：表和超级表。

**使用说明**

- `len` 为 0 或负数时返回空串。
- `len` 大于字符数时返回整个字符串。
- `str` 为 NULL 时返回 NULL。
- 按字符计，多字节字符不会被截断到半个字符。
- `LEFT` 是 JOIN 关键字，作为函数名时必须写成 `LEFT(str, len)` 形式，不能用作未转义的列名或表名。
- 如果已存在名为 `LEFT` 的 UDF，升级后将被内置函数遮蔽，请提前重命名。

**示例**

```sql
taos> SELECT LEFT('foobarbar', 5);
 left('foobarbar',5) |
======================
 fooba               |
Query OK, 1 row(s) in set
```

### UCASE

```sql
UCASE(str)
```

**函数分类**：标量函数。

**功能说明**：`UPPER(str)` 的同义词，将字符串转换为全大写字母。

**返回结果类型**：与 `str` 的类型相同（VARCHAR 或 NCHAR）。

**适用数据类型**：`str` 为 VARCHAR 或 NCHAR。

**嵌套子查询支持**：适用于内层查询和外层查询。

**适用于**：表和超级表。

**使用说明**

- `str` 为 NULL 时返回 NULL。
- 结果与 `UPPER(str)` 完全一致。
- 如果已存在名为 `UCASE` 的 UDF，升级后将被内置函数遮蔽，请提前重命名。

**示例**

```sql
taos> SELECT UCASE('Hello');
 ucase('Hello') |
=================
 HELLO          |
Query OK, 1 row(s) in set
```

### LCASE

```sql
LCASE(str)
```

**函数分类**：标量函数。

**功能说明**：`LOWER(str)` 的同义词，将字符串转换为全小写字母。

**返回结果类型**：与 `str` 的类型相同（VARCHAR 或 NCHAR）。

**适用数据类型**：`str` 为 VARCHAR 或 NCHAR。

**嵌套子查询支持**：适用于内层查询和外层查询。

**适用于**：表和超级表。

**使用说明**

- `str` 为 NULL 时返回 NULL。
- 结果与 `LOWER(str)` 完全一致。
- 如果已存在名为 `LCASE` 的 UDF，升级后将被内置函数遮蔽，请提前重命名。

**示例**

```sql
taos> SELECT LCASE('Hello');
 lcase('Hello') |
=================
 hello          |
Query OK, 1 row(s) in set
```

### INSTR

```sql
INSTR(str, substr)
```

**函数分类**：标量函数。

**功能说明**：返回 `substr` 在 `str` 中首次出现的位置，位置从 1 开始；未找到返回 0。

**返回结果类型**：`BIGINT`。

**适用数据类型**：`str`、`substr` 为 VARCHAR 或 NCHAR。

**嵌套子查询支持**：适用于内层查询和外层查询。

**适用于**：表和超级表。

**使用说明**

- 任一参数为 NULL 时返回 NULL。
- `substr` 为空串时返回 1。
- 位置按字符计，多字节字符按一个字符计算；比较区分大小写。
- `substr` 与 `str` 类型不同时，`substr` 先转换为 `str` 的类型再比较；NCHAR 转 VARCHAR 时，若 `substr` 含连接字符集无法表示的字符，返回编码转换错误。
- 结果与 `POSITION(substr IN str)` 一致。
- 如果已存在名为 `INSTR` 的 UDF，升级后将被内置函数遮蔽，请提前重命名。

**示例**

```sql
taos> SELECT INSTR('foobarbar', 'bar');
 instr('foobarbar','bar') |
===========================
                        4 |
Query OK, 1 row(s) in set
```

### INSERT

```sql
INSERT(str, pos, len, newstr)
```

**函数分类**：标量函数。

**功能说明**：将 `str` 从位置 `pos` 开始、长度为 `len` 的子串替换为 `newstr`。

**返回结果类型**：`str` 与 `newstr` 均为 VARCHAR 时返回 VARCHAR，否则返回 NCHAR（VARCHAR 一侧转换为 NCHAR）。

**适用数据类型**：`str`、`newstr` 为 VARCHAR 或 NCHAR；`pos`、`len` 为整数类型。

**嵌套子查询支持**：适用于内层查询和外层查询。

**适用于**：表和超级表。

**使用说明**

- `pos` 从 1 开始；`pos` 小于 1 或大于字符串长度时原样返回 `str`。
- `len` 超出剩余字符数时替换到字符串末尾；`len` 为 0 时直接在 `pos` 处插入 `newstr`。
- 任一参数为 NULL 时返回 NULL。
- 位置和长度按字符计，多字节字符不会被拆开。
- 结果超过单列最大长度时报错。
- `INSERT` 是关键字，作为函数名时必须写成 `INSERT(...)` 形式；`INSERT INTO` 语句不受影响。
- 如果已存在名为 `INSERT` 的 UDF，升级后将被内置函数遮蔽，请提前重命名。

**示例**

```sql
taos> SELECT INSERT('Quadratic', 3, 4, 'What');
 insert('Quadratic',3,4,'What') |
=================================
 QuWhattic                      |
Query OK, 1 row(s) in set
```

### FIELD

```sql
FIELD(str, str1, str2, ...)
```

**函数分类**：标量函数。

**功能说明**：返回 `str` 在后续参数列表中首次出现的位置，位置从 1 开始；未找到或 `str` 为 NULL 时返回 0。

**返回结果类型**：`BIGINT`。

**适用数据类型**：所有参数支持数值、DECIMAL、VARCHAR、NCHAR 和 NULL 类型；参数个数为 2 至 64 个。

**嵌套子查询支持**：适用于内层查询和外层查询。

**适用于**：表和超级表。

**使用说明**

- `str` 为 NULL 时返回 0；后续参数中的 NULL 不参与匹配。
- 数值与数值（含无符号整数、DECIMAL）按精确值比较，不会丢失精度；字符串与数值混合时统一按 DOUBLE 比较（与 MySQL 一致），超过 2^53 的整数可能因舍入而被判为相等。
- 字符串之间按字节精确比较，区分大小写和重音，相当于 MySQL 的 `_bin` 排序规则；VARCHAR 与 NCHAR 混合时先转换为 NCHAR 再比较。
- 参数个数超过 64 时报参数个数错误。
- 如果已存在名为 `FIELD` 的 UDF，升级后将被内置函数遮蔽，请提前重命名。

**示例**

```sql
taos> SELECT FIELD('Bb', 'Aa', 'Bb', 'Cc');
 field('Bb','Aa','Bb','Cc') |
=============================
                          2 |
Query OK, 1 row(s) in set
```

### ELT

```sql
ELT(N, str1, str2, ...)
```

**函数分类**：标量函数。

**功能说明**：返回第 `N` 个字符串；`N` 小于 1 或大于字符串个数时返回 NULL。

**返回结果类型**：VARCHAR 或 NCHAR；参数中同时含有 VARCHAR 与 NCHAR 时结果为 NCHAR。

**适用数据类型**：`N` 为整数类型；`str1`、`str2` 等为 VARCHAR 或 NCHAR；参数个数为 2 至 64 个。

**嵌套子查询支持**：适用于内层查询和外层查询。

**适用于**：表和超级表。

**使用说明**

- `N` 为 NULL、小于 1 或大于字符串个数时返回 NULL。
- `N` 按行计算，可来自列或表达式。
- 参数个数超过 64 时报参数个数错误。
- 如果已存在名为 `ELT` 的 UDF，升级后将被内置函数遮蔽，请提前重命名。

**示例**

```sql
taos> SELECT ELT(2, 'Aa', 'Bb', 'Cc');
 elt(2,'Aa','Bb','Cc') |
========================
 Bb                    |
Query OK, 1 row(s) in set
```

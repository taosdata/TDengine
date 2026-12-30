---
sidebar_label: 数据安全与编解码
title: 数据安全与编解码
description: 编码、哈希、脱敏与加密函数的语法与使用说明
toc_max_heading_level: 4
---

## 数据安全与编解码

数据安全与编解码函数均为 **标量函数**。

### 编码函数

#### TO_BASE64

```sql
TO_BASE64(expr)
```

**函数分类**：标量函数。

**功能说明**: 返回 `expr` 的 Base64 编码。对于非字符串类型，先将值转换为字符串表示再进行编码。

**返回结果类型**: VARCHAR

**适用数据类型**

- `expr`: BOOL、数值类型、TIMESTAMP、VARCHAR、NCHAR。

**嵌套子查询支持**：适用于内层查询和外层查询。

**适用于**：表和超级表。

**使用说明**

- 若 expr 为 NULL，返回 NULL。
- 若 Base64 编码结果超过 VARCHAR 最大长度，返回错误。
- BOOL 类型：TRUE 视为字符串 `'1'`、FALSE 视为字符串 `'0'`。
- TIMESTAMP 类型：始终以 UTC 时区格式化为 `yyyy-mm-dd hh24:mi:ss.{精度}+00`（精度根据列定义为 ms/us/ns），编码结果与会话时区无关且保留完整精度。

**示例**

```sql
taos> SELECT TO_BASE64(NULL);
 to_base64(null) |
==================
 NULL            |
Query OK, 1 row(s) in set

taos> SELECT TO_BASE64("");
 to_base64("") |
================
               |
Query OK, 1 row(s) in set

taos> SELECT TO_BASE64(14324);
 to_base64(14324) |
=====================
 MTQzMjQ=         |
Query OK, 1 row(s) in set

taos> SELECT TO_BASE64("14324");
 to_base64("14324") |
=====================
 MTQzMjQ=          |
Query OK, 1 row(s) in set

taos> SELECT TO_BASE64("Hello, world!");
 to_base64("Hello, world!") |
=============================
 SGVsbG8sIHdvcmxkIQ==       |
Query OK, 1 row(s) in set

taos> SELECT TO_BASE64("你好 世界");
 to_base64("你好 世界")      |
==============================
 5L2g5aW9IOS4lueVjA==        |
Query OK, 1 row(s) in set
```

#### FROM_BASE64

```sql
FROM_BASE64(expr)
```

**函数分类**：标量函数。

**功能说明**: 解码 base64 编码的字符串。

**返回结果类型**: VARCHAR

**适用数据类型**

- `expr`: VARCHAR

**嵌套子查询支持**：适用于内层查询和外层查询。

**适用于**：表和超级表。

**使用说明**

- 若 expr 为 NULL，返回 NULL。

**示例**

```sql
taos> SELECT FROM_BASE64("SGVsbG8sIHdvcmxkIQ==");
 from_base64("SGVsbG8sIHdvcmxkIQ==") |
======================================
 Hello, world!                       |
Query OK, 1 row(s) in set
```

#### HEX

```sql
HEX(N_or_S)
```

**函数分类**：标量函数。

**功能说明**: 返回数值或字符串参数的十六进制表示。数值参数按 `BIGINT` 解释，结果与 MySQL 的 `CONV(N,10,16)` 一致，负数输出 64 位补码；字符串参数按字节输出两位大写十六进制字符，NCHAR 先转换为 UTF-8 再编码。

**返回结果类型**: VARCHAR

**适用数据类型**

- `N`: 数值类型和 DECIMAL。
- `S`: VARCHAR、VARBINARY、NCHAR。

**嵌套子查询支持**：适用于内层查询和外层查询。

**适用于**：表和超级表。

**使用说明**

- 若参数为 NULL，返回 NULL。
- 空字符串返回空字符串。
- FLOAT、DOUBLE、DECIMAL 参数先四舍五入（半数远离零）为 `BIGINT`；超出 `BIGINT` 范围的值（包括正负无穷）取 `BIGINT` 的最大值或最小值，NaN 返回 NULL。
- 字符串参数编码后的结果超过 VARCHAR 最大长度时，该行返回 NULL。

**示例**

```sql
taos> SELECT HEX(255), HEX(-1), HEX('abc'), HEX('汉'), HEX('');
 hex(255) | hex(-1)           | hex('abc') | hex('汉') | hex('') |
==========+====================+============+===========+=========
 FF       | FFFFFFFFFFFFFFFF | 616263     | E6B189    |         |
Query OK, 1 row(s) in set
```

#### UNHEX

```sql
UNHEX(str)
```

**函数分类**：标量函数。

**功能说明**: `HEX(str)` 的逆操作。每两位十六进制数字解释为一个字节，返回 VARBINARY，大小写十六进制数字均可。

**返回结果类型**: VARBINARY

**适用数据类型**

- `str`: VARCHAR、VARBINARY、NCHAR。

**嵌套子查询支持**：适用于内层查询和外层查询。

**适用于**：表和超级表。

**使用说明**

- 若 `str` 为 NULL，返回 NULL。
- 当 `str` 位数为奇数或包含非十六进制字符时，返回 NULL。
- 空字符串返回空 VARBINARY 值。
- `UNHEX()` 不是 `HEX(N)` 的数值逆运算：它把十六进制数字解码为字节序列，不会还原出原来的数值。

**示例**

```sql
taos> SELECT UNHEX('4D7953514C'), UNHEX('GG'), UNHEX('4D7953514'), UNHEX(HEX('abc'));
 unhex('4D7953514C') | unhex('GG') | unhex('4D7953514') | unhex(hex('abc')) |
=====================+=============+====================+====================
 MySQL               | NULL        | NULL               | abc                |
Query OK, 1 row(s) in set
```

### 哈希函数

#### CRC32

```sql
CRC32(expr)
```

**函数分类**：标量函数。

**功能说明**: 传回代表循环冗余检查 (CRC) 的无符号 32 位整数。

**返回结果类型**: 无符号 32 位整数。

**适用数据类型**: 适用于任何类型。

**嵌套子查询支持**: 适用于内层查询和外层查询。

**适用于**: 表和超级表。

**使用说明**

- 如果 expr 为 NULL，则返回 NULL。
- 如果 expr 是空字符串，返回 0。
- 如果 `expr` 是非字符串，则将其解释为字符串后进行计算。
- 函数按字符串的原始字节计算返回结果，对 `NCHAR` 类型，这意味着使用内部的 UCS-4LE 字节。

**示例**

```sql
taos> SELECT CRC32(NULL);
 crc32(null) |
==============
 NULL        |
Query OK, 1 row(s) in set

taos> SELECT CRC32("");
  crc32("")  |
==============
           0 |
Query OK, 1 row(s) in set

taos> SELECT CRC32(123);
 crc32(123)  |
==============
  2286445522 |
Query OK, 1 row(s) in set

taos> SELECT CRC32(123.456);
 crc32(123.456) |
=================
      844093190 |
Query OK, 1 row(s) in set

taos> SELECT CRC32(TO_TIMESTAMP("2000-01-01", "yyyy-mm-dd hh24:mi:ss"));
 crc32(to_timestamp("2000-01-01", "yyyy-mm-dd hh24:mi:ss")) |
=============================================================
                                                 2274736693 |
Query OK, 1 row(s) in set

taos> SELECT CRC32("This is a string");
 crc32("This is a string") |
============================
                 141976383 |
Query OK, 1 row(s) in set

taos> SELECT CRC32("这是一个字符串");
 crc32("这是一个字符串") |
========================
            1902862441 |
Query OK, 1 row(s) in set

taos> SELECT CRC32(col_name)
      FROM ins_columns
      LIMIT 10;
 crc32(col_name) |
==================
      3208210256 |
      3292663675 |
      3081158046 |
      1063017838 |
      2063623452 |
      3996452140 |
      2559042119 |
      3485334036 |
      3208210256 |
      3292663675 |
Query OK, 10 row(s) in set
```

#### MD5

```sql
MD5(expr)
```

**函数分类**：标量函数。

**功能说明**: 计算字符串的 MD5 128 位校验和。

**返回结果类型**: VARCHAR

**适用数据类型**

- `expr`: VARCHAR.

**嵌套子查询支持**：适用于内层查询和外层查询。

**适用于**：表和超级表。

**使用说明**

- 若 expr 为 NULL，返回 NULL。

**示例**

```sql
taos> SELECT MD5('mytext') \G;
*************************** 1.row ***************************
md5('mytext'): 947ef8c8db156a568d5974d71f7638f4
Query OK, 1 row(s) in set

taos> INSERT INTO db.tb
      VALUES (now, MD5('mytext'));
Insert OK, 1 row(s) affected
```

#### SHA1 / SHA

```sql
SHA1(expr)
```

**函数分类**：标量函数。

**功能说明**: 计算 SHA1 160 位校验和，具体可参考 RFC 3174。

**返回结果类型**: VARCHAR

**适用数据类型**

- `expr`: VARCHAR

**嵌套子查询支持**：适用于内层查询和外层查询。

**适用于**：表和超级表。

**使用说明**

- 若 expr 为 NULL，返回 NULL。
- SHA 与 SHA1 是同义词。

**示例**

```sql
taos> SELECT SHA('mytext') \G;
*************************** 1.row ***************************
sha('mytext'): 65d922aad93c7e165ed888a2ab85befe9841fd39
Query OK, 1 row(s) in set
```

#### SHA2

```sql
SHA2(expr, hash_length)
```

**函数分类**：标量函数。

**功能说明**: 计算 SHA2 系列的哈希函数（SHA-224, SHA-256, SHA-384, and SHA-512）。

**返回结果类型**: VARCHAR

**适用数据类型**

- `expr`: VARCHAR
- `hash_length`: 224, 256, 384, 512

**嵌套子查询支持**：适用于内层查询和外层查询。

**适用于**：表和超级表。

**使用说明**

- 若 expr 为 NULL，返回 NULL。

**示例**

```sql
taos> SELECT SHA2('mytext', 224) \G;
*************************** 1.row ***************************
sha2('mytext', 224): 576e8f2cf59ebc59dd7659c48916f162ae0cf35937563999d5a7800e
Query OK, 1 row(s) in set
```

### 脱敏函数

TDengine 提供两种数据脱敏方式，适用于不同场景：

| 方式 | 说明 | 典型用法 |
|------|------|----------|
| **脱敏函数**（本节） | 在 SQL 查询中由用户 **显式调用**，对指定表达式做脱敏转换后返回结果。任何有查询权限的用户均可使用，脱敏逻辑由查询语句本身决定。 | `SELECT MASK_FULL(phone, '*') FROM t;` |
| **授权列脱敏**（`GRANT MASK(col)`） | 由管理员通过 `GRANT` 语句将列绑定脱敏策略，对 **特定用户** 透明生效。该用户查询该列时，系统自动将原始值替换为 `'*'`，无需用户在 SQL 中显式调用函数。**仅企业版支持。** | `GRANT SELECT (MASK(phone)) ON db.t TO user1;` |

授权列脱敏的详细语法及行为说明，请参阅 [GRANT — 列权限（脱敏）](../../07-user-and-privilege/02-grant.md#列权限)。

#### MASK_FULL

```sql
MASK_FULL(str, replace_value)
```

**函数分类**：标量函数。

**功能说明**: 将目标数据进行全脱敏处理。

**返回结果类型**: VARCHAR

**适用数据类型**

- `str`: VARCHAR.

**嵌套子查询支持**：适用于内层查询和外层查询。

**适用于**：表和超级表。

**示例**

```sql
taos> SELECT MASK_FULL('mytext', 'CONFIDENTIAL');
 mask_full('mytext', 'CONFIDENTIAL') |
======================================
 CONFIDENTIAL                        |
Query OK, 1 row(s) in set
```

#### MASK_PARTIAL

```sql
MASK_PARTIAL(str, prefix_length, suffix_length, mask_char)
```

**函数分类**：标量函数。

**功能说明**: 将目标数据进行部分脱敏处理。

**返回结果类型**: VARCHAR

**适用数据类型**

- `str`: VARCHAR.
- `prefix_length`: 从字符串开头要屏蔽的字符数。
- `suffix_length`: 从字符串末尾要屏蔽的字符数。

**嵌套子查询支持**：适用于内层查询和外层查询。

**适用于**：表和超级表。

**示例**

```sql
taos> SELECT MASK_PARTIAL('mytext', 1, 2, '*');
 mask_partial('mytext', 1, 2, '*') |
====================================
 *yte**                            |
Query OK, 1 row(s) in set
```

#### MASK_NONE

```sql
MASK_NONE(str)
```

**函数分类**：标量函数。

**功能说明**: 将目标数据进行空脱敏处理。

**返回结果类型**: VARCHAR

**适用数据类型**

- `str`: VARCHAR.

**嵌套子查询支持**：适用于内层查询和外层查询。

**适用于**：表和超级表。

**使用说明**

- 若 expr 为 NULL，返回 NULL。

**示例**

```sql
taos> SELECT MASK_NONE('mytext');
 mask_none('mytext') |
======================
 mytext              |
Query OK, 1 row(s) in set
```

### 加密函数

#### SM4_ENCRYPT

```sql
SM4_ENCRYPT(str, key_str)
```

**函数分类**：标量函数。

**功能说明**: 使用 SM4 算法对数据进行加密

**返回结果类型**: VARCHAR

**适用数据类型**

- `str`: VARCHAR.
- `key_str`: 字符串密钥

**嵌套子查询支持**：适用于内层查询和外层查询。

**适用于**：表和超级表。

**使用说明**

- 支持在 INSERT 和 SELECT 语句中使用
- 仅企业版支持

**示例**

```sql
taos> SELECT SM4_DECRYPT(SM4_ENCRYPT('mytext', 'mykeystring'), 'mykeystring');
 sm4_decrypt(sm4_encrypt('mytext', 'mykeystring'), 'mykeystring') |
===================================================================
 mytext                                                           |
Query OK, 1 row(s) in set
```

#### SM4_DECRYPT

```sql
SM4_DECRYPT(str, key_str)
```

**函数分类**：标量函数。

**功能说明**: 使用 SM4 算法对数据进行解密

**返回结果类型**: VARCHAR

**适用数据类型**

- `str`: VARCHAR.
- `key_str`: 字符串密钥

**嵌套子查询支持**：适用于内层查询和外层查询。

**适用于**：表和超级表。

**使用说明**

- 支持在 INSERT 和 SELECT 语句中使用
- 仅企业版支持

**示例**
见 `sm4_encrypt`。

#### AES_ENCRYPT

```sql
AES_ENCRYPT(str, key_str[, init_vector])
```

**函数分类**：标量函数。

**功能说明**: 使用 AES-128-CBC 或 AES-128-ECB 模式对数据进行加密

**返回结果类型**: VARCHAR

**适用数据类型**

- `str`: VARCHAR.
- `key_str`: 字符串密钥
- `init_vector`: 初始化向量

**嵌套子查询支持**：适用于内层查询和外层查询。

**适用于**：表和超级表。

**使用说明**

- 支持在 INSERT 和 SELECT 语句中使用

**示例**

```sql
taos> SELECT AES_DECRYPT(AES_ENCRYPT('mytext', 'mykeystring'), 'mykeystring');
 aes_decrypt(aes_encrypt('mytext', 'mykeystring'), 'mykeystring') |
===================================================================
 mytext                                                           |
Query OK, 1 row(s) in set
```

#### AES_DECRYPT

```sql
AES_DECRYPT(str, key_str[, init_vector[, iv_mode]])
```

**函数分类**：标量函数。

**功能说明**: 使用 AES-128-CBC 或 AES-128-ECB 模式对数据进行解密

**返回结果类型**: VARCHAR

**适用数据类型**

- `str`: VARCHAR.
- `key_str`: 字符串密钥
- `init_vector`：16 字节的初始化向量，省略时使用 ECB 模式。
- `iv_mode`：可选的 VARCHAR 常量，取值为 `'raw'`（默认）或 `'legacy'`，不区分大小写。指定该参数时必须提供 `init_vector`。

**嵌套子查询支持**：适用于内层查询和外层查询。

**适用于**：表和超级表。

**使用说明**

- 支持在 INSERT 和 SELECT 语句中使用

**旧版 CBC 密文的读取与迁移**

标量 IV 修正前，SELECT 表达式中的 `AES_ENCRYPT` 使用两字节字符串长度头和 `init_vector` 的前 14 字节作为 IV，`INSERT INTO ... SELECT ...` 也受此影响。读取通过该路径保存的密文时，应向 `AES_DECRYPT` 传入原密钥、原 16 字节 IV 和 `'legacy'`：

```sql
SELECT AES_DECRYPT(FROM_BASE64('0vM8V2C54mB2YM8inkTVhaTDob2wkxRfXkptoX7n6FwOM6NY0jQclzGL1FLq4FYm'), '0123456789abcdef', '0123456789abcdef', 'legacy');
```

该示例返回 `0123456789abcdef0123456789abcdef`。兼容模式使用解密主机的字符串长度头表示方式重现旧 IV；示例密文生成于小端主机。

`'legacy'` 仅用于受影响的旧标量路径密文。ECB 密文、通过 `INSERT ... VALUES` 生成的密文和修正后生成的密文，使用正常的两参数或三参数调用；CBC 也可显式指定 `'raw'`。密文不包含格式标记，应根据数据来源选择模式。不能依靠填充校验区分格式，选错模式可能静默改变明文的第一个分组。

升级读取已保存标量 CBC 密文的应用前，应识别这些数据，并将其读取调用改为 `'legacy'`。若要转换为当前格式，先创建包含时间戳列和足够宽 VARCHAR 密文列的目标表，再解密并重新加密：

```sql
INSERT INTO migrated_data
SELECT
  ts,
  AES_ENCRYPT(AES_DECRYPT(cipher, '0123456789abcdef', '0123456789abcdef', 'legacy'), '0123456789abcdef', '0123456789abcdef')
FROM legacy_data;
```

迁移后使用默认模式读取。若同一数据集混存两种格式，应保存格式标记。解密使用原密钥和 IV，重新加密使用目标密钥和 IV。

**示例**
见 `aes_encrypt`。

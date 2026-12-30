---
sidebar_label: Data Security and Codec
title: Data Security and Codec Functions
description: Syntax and usage of encoding, hashing, masking, and encryption functions
toc_max_heading_level: 4
---

## Data Security and Codec Functions

### Encoding Functions

#### TO_BASE64

```sql
TO_BASE64(expr)
```

**Function Classification**: Scalar function.

**Function Description**: Returns the base64 encoding of `expr`. For non-string types, the value is first converted to its string representation before encoding.

**Return Type**: VARCHAR.

**Applicable Data Types**:

- `expr`: BOOL, numeric types, TIMESTAMP, VARCHAR, NCHAR.

**Nested Subquery Support**: Applicable to both inner and outer queries.

**Applicable to**: Tables and supertables.

**Usage Notes**:

- If `expr` is NULL, returns NULL.
- If the base64-encoded result exceeds the maximum VARCHAR length, an error is returned.
- BOOL type: TRUE is encoded as the string `'1'`, FALSE as `'0'`.
- TIMESTAMP type: always formatted in UTC as `yyyy-mm-dd hh24:mi:ss.{precision}+00` (where precision is ms/us/ns depending on the column) before encoding. This ensures results are timezone-independent and preserve full precision.

**Example**:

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
====================
 MTQzMjQ=         |
Query OK, 1 row(s) in set

taos> SELECT TO_BASE64("14324");
 to_base64("14324") |
====================
 MTQzMjQ=         |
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

**Function Classification**: Scalar function.

**Function Description**: Decode the base64 encoded string `expr`.

**Return Type**: VARCHAR.

**Applicable Data Types**:

- `expr`: VARCHAR.

**Nested Subquery Support**: Applicable to both inner and outer queries.

**Applicable to**: Tables and supertables.

**Usage Notes**:

- If `expr` is NULL, returns NULL.

**Example**:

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

**Function Classification**: Scalar function.

**Function Description**: Returns the hexadecimal representation of a numeric or string argument. Numeric arguments are interpreted as `BIGINT` values, producing the same result as MySQL's `CONV(N,10,16)`; negative values are rendered as 64-bit two's-complement digits. For string arguments, each byte is converted to two uppercase hexadecimal digits. NCHAR values are converted to UTF-8 before encoding.

**Return Type**: VARCHAR.

**Applicable Data Types**:

- `N`: numeric types and DECIMAL.
- `S`: VARCHAR, VARBINARY, NCHAR.

**Nested Subquery Support**: Applicable to both inner and outer queries.

**Applicable to**: Tables and supertables.

**Usage Notes**:

- If the argument is NULL, returns NULL.
- An empty string returns an empty string.
- FLOAT, DOUBLE, and DECIMAL arguments are rounded to `BIGINT`, with halves rounded away from zero. Values outside the `BIGINT` range, including positive and negative infinity, are clamped to the `BIGINT` maximum or minimum. NaN returns NULL.
- If the encoded result of a string argument exceeds the maximum VARCHAR length, that row returns NULL.

**Example**:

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

**Function Classification**: Scalar function.

**Function Description**: The inverse of `HEX(str)`. Each pair of hexadecimal digits is interpreted as one byte and the result is a VARBINARY string. Both uppercase and lowercase hexadecimal digits are accepted.

**Return Type**: VARBINARY.

**Applicable Data Types**:

- `str`: VARCHAR, VARBINARY, NCHAR.

**Nested Subquery Support**: Applicable to both inner and outer queries.

**Applicable to**: Tables and supertables.

**Usage Notes**:

- If `str` is NULL, returns NULL.
- Returns NULL when `str` has an odd number of digits or contains any non-hexadecimal character.
- An empty string returns an empty VARBINARY value.
- `UNHEX()` is not the numeric inverse of `HEX(N)`. It decodes hexadecimal digits into bytes and does not restore the original number.

**Example**:

```sql
taos> SELECT UNHEX('4D7953514C'), UNHEX('GG'), UNHEX('4D7953514'), UNHEX(HEX('abc'));
 unhex('4D7953514C') | unhex('GG') | unhex('4D7953514') | unhex(hex('abc')) |
=====================+=============+====================+====================
 MySQL               | NULL        | NULL               | abc                |
Query OK, 1 row(s) in set
```

### Hashing Functions

#### MD5

```sql
MD5(expr)
```

**Function Classification**: Scalar function.

**Function Description**: Calculates an MD5 128-bit checksum for the string `expr`.

**Return Type**: VARCHAR.

**Applicable Data Types**:

- `expr`: VARCHAR.

**Nested Subquery Support**: Applicable to both inner and outer queries.

**Applicable to**: Tables and supertables.

**Usage Notes**:

- If `expr` is NULL, returns NULL.

**Example**:

```sql
taos> select md5('mytext')\G;
*************************** 1.row ***************************
md5('mytext'): 947ef8c8db156a568d5974d71f7638f4
Query OK, 1 row(s) in set

taos> insert into db.tb values(now, md5('mytext'));
Insert OK, 1 row(s) affected
```

#### SHA1 / SHA

```sql
SHA1(expr)
```

**Function Classification**: Scalar function.

**Function Description**: Calculates an SHA-1 160-bit checksum for the string `expr`, as described in RFC 3174 (Secure Hash Algorithm).

**Return Type**: VARCHAR.

**Applicable Data Types**:

- `expr`: VARCHAR.

**Nested Subquery Support**: Applicable to both inner and outer queries.

**Applicable to**: Tables and supertables.

**Usage Notes**:

- If `expr` is NULL, returns NULL.
- SHA() is synonymous with SHA1()

**Example**:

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

**Function Classification**: Scalar function.

**Function Description**: Calculates the SHA-2 family of hash functions (SHA-224, SHA-256, SHA-384, and SHA-512).

**Return Type**: VARCHAR.

**Applicable Data Types**:

- `expr`: VARCHAR.
- `hash_length`: 224, 256, 384, 512

**Nested Subquery Support**: Applicable to both inner and outer queries.

**Applicable to**: Tables and supertables.

**Usage Notes**:

- If `expr` is NULL, returns NULL.

**Example**:

```sql
taos> SELECT SHA2('mytext', 224) \G;
*************************** 1.row ***************************
sha2('mytext', 224): 576e8f2cf59ebc59dd7659c48916f162ae0cf35937563999d5a7800e
Query OK, 1 row(s) in set
```

#### CRC32

```sql
CRC32(expr)
```

**Function Classification**: Scalar function.

**Function Description**: Returns the unsigned 32-bit integer that represents the Cyclic Redundancy Check (CRC).

**Return Type**: INT UNSIGNED.

**Applicable Data Types**: Suitable for any type.

**Nested Subquery Support**: Applicable to both inner and outer queries.

**Applicable to**: Tables and supertables.

**Usage Instructions**:

- If `expr` is NULL, it returns NULL.
- If `expr` is the empty string, it returns 0.
- If `expr` is a non string, it is interpreted as a string.
- The function hashes the original bytes of strings. For `NCHAR`, these are the internal UCS-4LE bytes.

**Example**:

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

### Data Masking Functions

TDengine supports two approaches to data masking, each suited to different use cases:

| Approach | Description | Typical Usage |
|----------|-------------|---------------|
| **Masking functions** (this section) | Explicitly called by the user in a SQL query to transform a given expression before returning results. Available to any user with query privileges; masking logic is determined by the query itself. | `SELECT MASK_FULL(phone, '*') FROM t;` |
| **Grant-based column masking** (`GRANT MASK(col)`) | An administrator binds a masking policy to a column via `GRANT`. The masking is applied transparently for the specified user — the system automatically replaces the real value with `'*'` without requiring the user to modify their queries. **Enterprise Edition only.** | `GRANT SELECT (MASK(phone)) ON db.t TO user1;` |

For detailed syntax and behavior of grant-based column masking, see [GRANT — Column Permissions](../../07-user-and-privilege/02-grant.md#column-permissions).

#### MASK_FULL

```sql
MASK_FULL(str, replace_value)
```

**Function Classification**: Scalar function.

**Function Description**: Mask the string `str` fully with the string `replace_value`.

**Return Type**: VARCHAR.

**Applicable Data Types**:

- `str`: VARCHAR.
- `replace_value`: string.

**Nested Subquery Support**: Applicable to both inner and outer queries.

**Applicable to**: Tables and supertables.

**Example**:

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

**Function Classification**: Scalar function.

**Function Description**: Mask the string `str` partially with the character `mask_char`.

**Return Type**: VARCHAR.

**Applicable Data Types**:

- `str`: VARCHAR.
- `prefix_length`: The number of characters to mask from the beginning of the string.
- `suffix_length`: The number of characters to mask from the end of the string.
- `mask_char`: The masking character.

**Nested Subquery Support**: Applicable to both inner and outer queries.

**Applicable to**: Tables and supertables.

**Example**:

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

**Function Classification**: Scalar function.

**Function Description**: Null masking for testing only.

**Return Type**: VARCHAR.

**Applicable Data Types**:

- `str`: VARCHAR.

**Nested Subquery Support**: Applicable to both inner and outer queries.

**Applicable to**: Tables and supertables.

**Example**:

```sql
taos> SELECT MASK_NONE('mytext');
 mask_none('mytext') |
======================
 mytext              |
Query OK, 1 row(s) in set
```

### Encryption Functions

#### SM4_ENCRYPT

```sql
SM4_ENCRYPT(str, key_str)
```

**Function Classification**: Scalar function.

**Function Description**: Encrypts the string `str` using the key string `key_str`, and returns the encrypted output with SM4.

**Return Type**: VARCHAR.

**Applicable Data Types**:

- `str`: VARCHAR.
- `key_str`: The key string.

**Nested Subquery Support**: Applicable to both inner and outer queries.

**Applicable to**: Tables and supertables.

**Usage Notes**:

- Can be used in both select and inserting clauses.
- Only supported by the Enterprise edition.

**Example**:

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

**Function Classification**: Scalar function.

**Function Description**: Decrypts the string `str` using the key string `key_str`, and returns the decrypted output with SM4.

**Return Type**: VARCHAR.

**Applicable Data Types**:

- `expr`: VARCHAR.
- `key_str`: The key string.

**Nested Subquery Support**: Applicable to both inner and outer queries.

**Applicable to**: Tables and supertables.

**Usage Notes**:

- Can be used in both select and inserting clauses.
- Only supported by the Enterprise edition.

**Example**:

See `sm4_encrypt`.

#### AES_ENCRYPT

```sql
AES_ENCRYPT(str, key_str[, init_vector])
```

**Function Classification**: Scalar function.

**Function Description**: Encrypts the string `str` using the key string `key_str`, and returns the encrypted output with AES-128-CBC or AES-128-ECB.

**Return Type**: VARCHAR.

**Applicable Data Types**:

- `str`: VARCHAR.
- `key_str`: The key string.
- `init_vector`: The initialization vector.

**Nested Subquery Support**: Applicable to both inner and outer queries.

**Applicable to**: Tables and supertables.

**Usage Notes**:

- Can be used in both select and inserting clauses.

**Example**:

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

**Function Classification**: Scalar function.

**Function Description**: Decrypts the string `str` using the key string `key_str`, and returns the decrypted output with AES-128-CBC or AES-128-ECB.

**Return Type**: VARCHAR.

**Applicable Data Types**:

- `str`: VARCHAR.
- `key_str`: The key string.
- `init_vector`: A 16-byte initialization vector. Omitting it selects ECB mode.
- `iv_mode`: An optional constant VARCHAR, either `'raw'` (default) or `'legacy'`, case-insensitive. It requires `init_vector`.

**Nested Subquery Support**: Applicable to both inner and outer queries.

**Applicable to**: Tables and supertables.

**Usage Notes**:

- Can be used in both select and inserting clauses.

**Reading and migrating legacy CBC ciphertext**:

Before the scalar IV correction, `AES_ENCRYPT` in a SELECT expression used the two-byte string length header followed by the first 14 bytes of `init_vector`. This also affected `INSERT INTO ... SELECT ...`. To read ciphertext saved through that path, pass the original key and 16-byte IV to `AES_DECRYPT` with `'legacy'`:

```sql
SELECT AES_DECRYPT(FROM_BASE64('0vM8V2C54mB2YM8inkTVhaTDob2wkxRfXkptoX7n6FwOM6NY0jQclzGL1FLq4FYm'), '0123456789abcdef', '0123456789abcdef', 'legacy');
```

This example returns `0123456789abcdef0123456789abcdef`. Legacy mode reproduces the string header representation of the host that performs decryption; the example was generated on a little-endian host.

Use `'legacy'` only for ciphertext from the affected scalar path. ECB ciphertext, ciphertext generated by `INSERT ... VALUES`, and ciphertext produced after the correction use the normal two- or three-argument call (or explicit `'raw'` for CBC). The ciphertext contains no format marker. Choose the mode from the data's origin; padding cannot distinguish the formats, and the wrong mode can silently change the first plaintext block.

Before upgrading applications that read saved scalar CBC results, identify those values and change their reads to use `'legacy'`. To convert them to the current format, create a destination table with a timestamp column and a VARCHAR column large enough for the ciphertext, then re-encrypt the legacy plaintext:

```sql
INSERT INTO migrated_data
SELECT
  ts,
  AES_ENCRYPT(AES_DECRYPT(cipher, '0123456789abcdef', '0123456789abcdef', 'legacy'), '0123456789abcdef', '0123456789abcdef')
FROM legacy_data;
```

Read the migrated values with the default mode. Keep a format indicator if a dataset contains both formats. Use the original key and IV for decryption and the intended key and IV for re-encryption.

**Example**:

See `aes_encrypt`.

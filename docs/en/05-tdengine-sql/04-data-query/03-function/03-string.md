---
sidebar_label: String Functions
title: String Functions
description: Syntax and usage of string functions
---

## String Functions

For VARCHAR strings, `CHAR_LENGTH`, `SUBSTRING/SUBSTR`, `SUBSTRING_INDEX`, `POSITION`, `REPLACE`, and `TRIM` with an explicit removal string use the current connection charset when counting, extracting, or matching characters.

The input parameters for string functions are of string type, and the return results are of numeric type or string type.

### STRCMP

```sql
STRCMP(expr1, expr2)
```

**Function Classification**: Scalar function.

**Function Description**: Compares two strings. Returns 0 if they are equal, -1 if `expr1` is less than `expr2`, and 1 otherwise.

**Return Type**: INT.

**Applicable Data Types**: `expr1` and `expr2` must be VARCHAR or NCHAR.

**Nested Subquery Support**: Applicable to both inner and outer queries.

**Applicable to**: Tables and supertables.

**Usage**:

- Returns NULL if either argument is NULL. An empty string is not NULL and is less than any non-empty string.
- The comparison is binary: case-sensitive, trailing spaces are significant, and `STRCMP('A', 'a')` returns -1. This differs from MySQL's case-insensitive default collation; use `LOWER()` on both arguments for case-insensitive comparison.
- When VARCHAR and NCHAR are mixed, the VARCHAR value is converted from UTF-8 to NCHAR and compared by code point. If the VARCHAR value contains invalid UTF-8, the conversion fails and an error is returned.
- A UDF named `STRCMP` is shadowed by the built-in function after upgrade; rename it beforehand.

**Example**:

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

**Function Classification**: Scalar function.

**Function Description**: String length counted in bits, which is the byte length multiplied by 8.

**Return Type**: BIGINT.

**Applicable Data Types**: VARCHAR, NCHAR, VARBINARY, BLOB, MEDIUMBLOB.

**Nested Subquery Support**: Applicable to both inner and outer queries.

**Applicable to**: Tables and supertables.

**Usage**:

- `BIT_LENGTH()` returns the byte length multiplied by 8, that is, `BIT_LENGTH(expr) = LENGTH(expr) * 8`.
- For VARCHAR it counts the stored bytes, which depend on the connection character set. For NCHAR it uses the internal UCS-4 encoding, so every character occupies 4 bytes (32 bits). For VARBINARY, BLOB, and MEDIUMBLOB it counts the raw bytes without any character set decoding.
- If `expr` is NULL, it returns NULL; an empty string returns 0.
- A UDF named `BIT_LENGTH` is shadowed by the built-in function after upgrade; rename it beforehand.

**Example**:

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

**Function Classification**: Scalar function.

**Function Description**: String length counted in characters; returns the byte count for binary types.

**Return Type**: BIGINT.

**Applicable Data Types**: VARCHAR, NCHAR, VARBINARY, BLOB, MEDIUMBLOB.

**Nested Subquery Support**: Applicable to both inner and outer queries.

**Applicable to**: Tables and supertables.

**Nested Subquery Support**: Applicable to both inner and outer queries.

**Applicable to**: Tables and supertables.

**Usage**:

- For VARCHAR and NCHAR, `CHAR_LENGTH()` returns the character count, while `LENGTH()` returns the byte count. For the VARCHAR string `'你好'`, `CHAR_LENGTH()` returns 2; `LENGTH()` returns 6 in UTF-8 and 4 in GBK.
- For VARBINARY, BLOB, and MEDIUMBLOB, `CHAR_LENGTH()` applies binary-string semantics where one byte counts as one character, so it returns the byte count, the same as `OCTET_LENGTH()`, without character-set decoding.
- `CHARACTER_LENGTH()` is an exact synonym of `CHAR_LENGTH()`; their accepted parameter types and results are identical.
- If `expr` is NULL, it returns NULL.

**Example**:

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

**Function Classification**: Scalar function.

**Function Description**: String length counted in characters; an exact synonym of `CHAR_LENGTH()`.

**Return Type**: BIGINT.

**Applicable Data Types**: VARCHAR, NCHAR, VARBINARY, BLOB, MEDIUMBLOB.

**Nested Subquery Support**: Applicable to both inner and outer queries.

**Applicable to**: Tables and supertables.

**Usage**:

- `CHARACTER_LENGTH()` and `CHAR_LENGTH()` have identical accepted parameter types and results. For VARCHAR and NCHAR, they return the character count. For example, the VARCHAR string `'你好 世界'` returns 5 in UTF-8, and NCHAR uses the internal UCS-4 encoding with 4 bytes per character.
- For VARBINARY, BLOB, and MEDIUMBLOB, both functions apply binary-string semantics where one byte counts as one character, so they return the byte count, the same as `OCTET_LENGTH()`, without character-set decoding.
- If `expr` is NULL, it returns NULL; an empty string returns 0.
- A UDF named `CHARACTER_LENGTH` is shadowed by the built-in function after upgrade; rename it beforehand.

**Example**:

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

**Function Classification**: Scalar function.

**Function Description**: String concatenation function.

**Return Type**: If all parameters are of VARCHAR type, the result type is VARCHAR. If parameters include NCHAR type, the result type is NCHAR. If parameters include NULL values, the output is NULL.

**Applicable Data Types**: VARCHAR, NCHAR. The function requires a minimum of 2 parameters and a maximum of 8 parameters.

**Nested Subquery Support**: Applicable to both inner and outer queries.

**Applicable to**: Tables and supertables.

### CONCAT_WS

```sql
CONCAT_WS(separator_expr, expr1, expr2 [, expr] ... )
```

**Function Classification**: Scalar function.

**Function Description**: String concatenation function with a separator.

**Return Type**: If all parameters are of VARCHAR type, the result type is VARCHAR. If parameters include NCHAR type, the result type is NCHAR. If parameters include NULL values, the output is NULL.

**Applicable Data Types**: VARCHAR, NCHAR. The function requires a minimum of 3 parameters and a maximum of 9 parameters.

**Nested Subquery Support**: Applicable to both inner and outer queries.

**Applicable to**: Tables and supertables.

### FORMAT

```sql
FORMAT(X, D [, locale])
```

**Function Classification**: Scalar function.

**Function Description**: Rounds the number `X` to `D` decimal places and formats it as a string with thousands grouping, in the form `#,###,###.##`. The semantics follow [MySQL FORMAT](https://mysql.net.cn/doc/refman/8.0/en/string-functions.html#function_format).

**Version**: `v3.4.5.0`

**Return Type**: `VARCHAR`.

**Applicable Data Types**: `X` is a numeric type (integer or floating point) or `DECIMAL`; `D` is a numeric type; `locale` is a string constant.

**Nested Subquery Support**: Applicable to both inner and outer queries.

**Applicable to**: Tables and supertables.

**Usage Notes**

- Returns NULL when `X` or `D` is NULL.
- A negative `D` is treated as 0, so the result has no decimal point or fractional part; a non-integer `D` is rounded to an integer first; a `D` greater than 30 is treated as 30.
- When `locale` is omitted or NULL, the default `en_US` is used.
- The supported locales are `en_US` (thousands separator `,`, decimal point `.`) and `de_DE` (thousands separator `.`, decimal point `,`). Both group digits in threes.
- Specifying an unsupported `locale` raises an error.
- For a negative number the minus sign comes first, and thousands grouping applies only to its absolute value.
- `DECIMAL` values are rounded in exact decimal arithmetic without a floating-point conversion.

**Examples**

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

### EXPORT_SET

```sql
EXPORT_SET(bits, on, off[, separator[, number_of_bits]])
```

**Function Classification**: Scalar function.

**Function Description**: Expands each bit of `bits` into a readable string. Bit i (starting from 0, where 0 is the least significant bit) emits `on` when it is 1 and `off` when it is 0, with adjacent items joined by `separator`. The result is ordered from the least significant to the most significant bit and only the low `number_of_bits` bits are checked, up to 64.

**Version**: `v3.4.5.0`

**Return Type**: `NCHAR` if any of `on`, `off`, or `separator` is NCHAR; otherwise, `VARCHAR`.

**Applicable Data Types**:

- `bits`: integer types (including unsigned), BOOL, FLOAT, DOUBLE, DECIMAL, VARCHAR, NCHAR, NULL.
- `on`, `off`: VARCHAR, NCHAR, NULL. Empty strings are allowed.
- `separator`: VARCHAR, NCHAR, NULL. May be empty or multi-character; defaults to `,`.
- `number_of_bits`: integer types (including unsigned), BOOL, FLOAT, DOUBLE, DECIMAL, VARCHAR, NCHAR, NULL; defaults to 64.

**Nested Subquery Support**: Applicable to both inner and outer queries.

**Applicable to**: Tables and supertables.

**Usage**:

- `bits` is converted to a 64-bit integer and reinterpreted as an unsigned bit pattern; negative values use the 64-bit two's complement form, for example all low 64 bits of `-1` are 1. Strings use the decimal integer prefix, so `'5'`, `'5.9'`, and `'5abc'` all yield 5 and unparsable strings yield 0; FLOAT, DOUBLE, and DECIMAL are first rounded half away from zero.
- `number_of_bits` is converted to a 64-bit integer, interpreted as an unsigned 64-bit value, and clipped to 64: 0 returns an empty string, 1 to 64 expand that many bits, and values above 64 together with negative integers (such as `-1` or `-4.9`) are treated as 64; `number_of_bits` may be a column or expression and applies per row.
- `on`, `off`, and `separator` may be empty strings. Empty `on`/`off` still emit the separators, and an empty `separator` concatenates the items directly.
- If any parameter is NULL, the result is NULL.

### FIND_IN_SET

```sql
FIND_IN_SET(expr1, expr2[, expr3])
```

**Function Classification**: Scalar function.

**Function Description**: Split `expr2` into a list of strings using `expr3` as the separator, then return the index of `expr1` in the list, return 0 if not exist.  `expr3` cannot be NULL or empty string, if not provided, the default is `,`.

**Return Type**: BIGINT. If `expr1` or `expr2` is NULL, then return NULL.

**Applicable Data Types**: VARCHAR, NCHAR. The function requires a minimum of 2 parameters and a maximum of 3 parameters.

**Nested Subquery Support**: Applicable to both inner and outer queries.

**Applicable to**: Tables and supertables.

### LENGTH

```sql
LENGTH(expr)
```

**Function Classification**: Scalar function.

**Function Description**: Length in bytes.

**Return Result Type**: BIGINT.

**Applicable Data Types**: VARCHAR, NCHAR, VARBINARY, BLOB, MEDIUMBLOB.

**Nested Subquery Support**: Applicable to both inner and outer queries.

**Applicable to**: Tables and supertables.

**Usage**:

- `OCTET_LENGTH()` is a synonym of `LENGTH()` with identical parameter constraints and return value, see [OCTET_LENGTH](#octet_length).
- For VARCHAR it returns the stored byte count, which depends on the connection character set. For NCHAR it returns the byte count of the internal UCS-4 encoding, equal to the character count multiplied by 4. For VARBINARY, BLOB, and MEDIUMBLOB it returns the raw byte count.
- If `expr` is NULL, it returns NULL; an empty string returns 0.

### OCTET_LENGTH

```sql
OCTET_LENGTH(expr)
```

**Function Classification**: Scalar function.

**Function Description**: String length counted in bytes, a synonym of `LENGTH()`.

**Return Result Type**: BIGINT.

**Applicable Data Types**: VARCHAR, NCHAR, VARBINARY, BLOB, MEDIUMBLOB.

**Nested Subquery Support**: Applicable to both inner and outer queries.

**Applicable to**: Tables and supertables.

**Usage**:

- `OCTET_LENGTH()` has exactly the same parameter constraints and return value as `LENGTH()`, and returns the byte count for every supported type.
- For VARCHAR it returns the stored byte count, so the same text has different byte counts under different character sets. For NCHAR it returns the byte count of the internal UCS-4 encoding, 4 bytes per character, independent of the connection character set. For VARBINARY, BLOB, and MEDIUMBLOB it returns the raw byte count without any character set decoding.
- If `expr` is NULL, it returns NULL; an empty string returns 0.
- A UDF named `OCTET_LENGTH` is shadowed by the built-in function after upgrade; rename it beforehand.

**Example**:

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

**Function Classification**: Scalar function.

**Function Description**: Split `expr2` into a list of strings using `expr3` as the separator, then match `expr1` with the items using the semantics of the `LIKE` operator, return the index of the first matched item, return 0 if there's no match.  `expr3` cannot be NULL or empty string, if not provided, the default is `,`.

**Return Type**: BIGINT. If `expr1` or `expr2` is NULL, then return NULL.

**Applicable Data Types**: VARCHAR, NCHAR. The function requires a minimum of 2 parameters and a maximum of 3 parameters.

**Nested Subquery Support**: Applicable to both inner and outer queries.

**Applicable to**: Tables and supertables.

### LOWER

```sql
LOWER(expr)
```

**Function Classification**: Scalar function.

**Function Description**: Converts the string argument value to all lowercase letters.

**Return Result Type**: Same as the original type of the input field.

**Applicable Data Types**: VARCHAR, NCHAR.

**Nested Subquery Support**: Applicable to both inner and outer queries.

**Applicable to**: Tables and supertables.

### LTRIM

```sql
LTRIM(expr)
```

**Function Classification**: Scalar function.

**Function Description**: Returns the string after removing left-side spaces.

**Return Result Type**: Same as the original type of the input field.

**Applicable Data Types**: VARCHAR, NCHAR.

**Nested Subquery Support**: Applicable to both inner and outer queries.

**Applicable to**: Tables and supertables.

### REGEXP_EXTRACT

```sql
REGEXP_EXTRACT(expr, pattern [, group_idx])
```

**Function Classification**: Scalar function.

**Function Description**: Applies the POSIX extended regular expression `pattern` to `expr` and returns the substring matched by capture group `group_idx`. Returns NULL when there is no match or when `expr` or `pattern` is NULL.

**Return Type**: Same as `expr` (VARCHAR or NCHAR).

**Applicable Data Types**: `expr`: VARCHAR, NCHAR. `pattern`: VARCHAR, NCHAR.

**Nested Subquery Support**: Applicable to both inner and outer queries.

**Applicable to**: Tables and supertables.

**Usage**:

- If omitted, `group_idx` defaults to `1`.
- If provided as a non-`NULL` value, `group_idx` must be a non-negative integer constant. `0` returns the entire match; `1` returns the first capture group, `2` the second, and so on. The maximum value is 512.
- If `group_idx` is SQL `NULL`, the function returns `NULL`.
- Returns NULL if `group_idx` exceeds the number of capture groups in `pattern`, or if the addressed group did not participate in the match.
- `pattern` must be provided as a constant literal or parameter placeholder; it cannot reference a column or be computed from other expressions.

**Example**:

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

**Function Classification**: Scalar function.

**Function Description**: Split `expr2` into a list of strings using `expr3` as the separator, then using `expr1` as a regular expression to match the items, return the index of the first matched item, return 0 if there's no match.  `expr3` cannot be NULL or empty string, if not provided, the default is `,`.

**Return Type**: BIGINT. If `expr1` or `expr2` is NULL, then return NULL.

**Applicable Data Types**: VARCHAR, NCHAR. The function requires a minimum of 2 parameters and a maximum of 3 parameters.

**Nested Subquery Support**: Applicable to both inner and outer queries.

**Applicable to**: Tables and supertables.

### REGEXP_LIKE

```sql
REGEXP_LIKE(expr, pattern [, match_type])
```

**Function Classification**: Scalar function.

**Function Description**: Returns `TRUE` if `expr` contains a substring matching `pattern`, otherwise `FALSE`. Equivalent to the operator `expr RLIKE pattern`.

**Version**: `v3.4.5.0`

**Return Type**: BOOL.

**Applicable Data Types**: `expr`, `pattern`, `match_type`: VARCHAR, NCHAR. Minimum 2 parameters, maximum 3.

**Nested Subquery Support**: Applicable to both inner and outer queries.

**Applicable to**: Tables and supertables.

**Usage**:

- `pattern` is not required to match the whole string; add `^` and `$` yourself when a full match is needed.
- `pattern` may be a constant, a column or an expression. A column is compiled row by row, and a value that is not a valid regular expression fails the statement with `TSDB_CODE_PAR_REGULAR_EXPRESSION_ERROR`.
- `match_type` must be a constant; see [match_type](#match_type). An empty string is the same as omitting it.
- Returns `NULL` if any argument is `NULL`, including a `NULL` `match_type`.
- An empty pattern `''` keeps the `MATCH` behavior and does not match, so the result is `FALSE`.
- Matching is case-sensitive by default, as with `MATCH`. Pass `'i'` for case-insensitive matching.

**Example**:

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

**Function Classification**: Scalar function.

**Function Description**: Searches `expr` from character position `pos` and returns the substring matched by the `occurrence`-th match of `pattern`. Returns `NULL` when there is no such match.

**Version**: `v3.4.5.0`

**Return Type**: Same as `expr` (VARCHAR or NCHAR).

**Applicable Data Types**: `expr`, `pattern`, `match_type`: VARCHAR, NCHAR. `pos`, `occurrence`: integer types. Minimum 2 parameters, maximum 5.

**Nested Subquery Support**: Applicable to both inner and outer queries.

**Applicable to**: Tables and supertables.

**Usage**:

- `pos` starts at `1`, defaults to `1`, and counts characters rather than bytes. The searchable range is `1` to "number of characters + 1": at characters + 1 only a trailing zero-width match is possible, and beyond that the result is `NULL`.
- `occurrence` defaults to `1` and must be at least `1`.
- `pattern` and `match_type` must be constants (a literal or a prepared-statement placeholder). `pos` and `occurrence` may be columns or expressions.
- A zero-width match returns an empty string, not `NULL`.
- Returns `NULL` if any argument is `NULL`, including an optional argument passed explicitly as `NULL`. Omitting an optional argument uses its default.
- `pos` and `occurrence` accept integer types only. A floating-point value, `DECIMAL` or string fails with `Invalid function para type`; an out-of-range value fails with an invalid parameter value error.
- An empty pattern `''` is treated as a zero-width match and returns an empty string.
- Positions count characters, and `.` and `[^...]` always match a complete character, never part of a multi-byte character.

**Example**:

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

**Function Classification**: Scalar function.

**Function Description**: Returns the character position of the `occurrence`-th match of `pattern` in `expr`, or `0` when there is no match.

**Version**: `v3.4.5.0`

**Return Type**: BIGINT.

**Applicable Data Types**: `expr`, `pattern`, `match_type`: VARCHAR, NCHAR. `pos`, `occurrence`, `return_option`: integer types. Minimum 2 parameters, maximum 6.

**Nested Subquery Support**: Applicable to both inner and outer queries.

**Applicable to**: Tables and supertables.

**Usage**:

- The returned position is relative to the whole `expr`, starts at `1`, and counts characters rather than bytes, independent of `pos`.
- `return_option` `0` (the default) returns the start of the match, `1` returns the position right after the match; any other value fails with an invalid parameter value error.
- `pos`, `occurrence`, `return_option`, `NULL` handling and the constant requirements follow [REGEXP_SUBSTR](#regexp_substr).
- `pos` equal to the number of characters + 1 is accepted (as in PostgreSQL) and can only produce a trailing zero-width match; a larger `pos` returns `0`. MySQL raises an error here, which matters when migrating.
- For a zero-width match, `return_option` `0` and `1` return the same position.

**Example**:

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

**Function Classification**: Scalar function.

**Function Description**: Replaces the substrings of `expr` that match `pattern` with `repl` and returns the result. When nothing matches, `expr` is returned unchanged.

**Version**: `v3.4.5.0` (the three-argument Hive form is supported as well)

**Return Type**: VARCHAR when both `expr` and `repl` are VARCHAR, NCHAR when either of them is NCHAR.

**Applicable Data Types**: `expr`, `pattern`, `repl`, `match_type`: VARCHAR, NCHAR. `pos`, `occurrence`: integer types. Minimum 3 parameters, maximum 6.

**Nested Subquery Support**: Applicable to both inner and outer queries.

**Applicable to**: Tables and supertables.

**Usage**:

- The three-argument form `REGEXP_REPLACE(str, pattern, repl)` replaces every match and has the same meaning as Hive's `regexp_replace`.
- `occurrence` defaults to `0`, which replaces all matches from `pos`; a value greater than `0` replaces only that occurrence. Content before `pos` is kept as is.
- `repl` may be a column or an expression and may be empty. `$0` is the whole match and `$1`-`$9` are the capture groups. `\` takes the following character literally, so a literal `$` is written `\$` and a literal `\` is written `\\` (with the SQL string escaping applied on top).
- A `$` not followed by a digit, including a trailing `$`, is output literally. Only one digit is consumed, so `$10` is `$1` followed by a literal `0`. A lone trailing `\` is output literally. A capture group that did not take part in the match is replaced with an empty string. A reference to a capture group that does not exist fails with an invalid parameter value error.
- The replacement can be longer than the declared length of `expr`; the result column reserves the maximum length of the result type. A result longer than that maximum fails with `Query buffer limit has reached` (`0x8000070B`) instead of being truncated.
- The pattern may match zero width: `REGEXP_REPLACE('abc', 'x*', '-')` returns `-a-b-c-`.
- An empty pattern `''` is a zero-width match. `REGEXP_REPLACE('abc', '', '-')` returns `-a-b-c-`, unlike PostgreSQL which replaces only the first position.

**Example**:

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

The `match_type` argument of `REGEXP_LIKE`, `REGEXP_SUBSTR`, `REGEXP_INSTR` and `REGEXP_REPLACE` is a constant string made of the characters below, which may be combined and repeated in any order. When `c` and `i` conflict, the rightmost one wins. Only the lower case `c`, `i`, `m`, `n` and `u` are accepted; upper case letters such as `I` and `C`, and any other character, fail with an invalid parameter value error.

| Character | Meaning | Notes |
| --- | --- | --- |
| `c` | Case sensitive | The default. |
| `i` | Case insensitive | Applies to ASCII letters and to the case pairs of the current character set. |
| `m` | Multi-line mode | `^` and `$` match the start and end of every line, not only of the whole string. |
| `n` | `.` matches a newline | Windows only, see the platform note below. |
| `u` | Only `\n` ends a line | The engine already treats only `\n` as a line terminator; the option is accepted and changes nothing. |

**Platform note**: Linux and macOS use POSIX extended regular expressions, where `.` matches a newline by default. With `m`, both `.` and negated bracket expressions `[^...]` stop matching a newline, and `n` cannot undo this, so `n` has no effect when combined with `m`. Windows uses PCRE2, where `.` does not match a newline by default, `n` makes it match, and `m` only affects `^` and `$`. For behavior that is consistent across platforms, do not let `.` or `[^...]` cross a newline, or keep `expr` free of newlines. Do not use constructs such as `[\s\S]` or `(.|\n)`: inside a POSIX bracket expression `\` is an ordinary character.

### RTRIM

```sql
RTRIM(expr)
```

**Function Classification**: Scalar function.

**Function Description**: Returns the string after removing right-side spaces.

**Return Result Type**: Same as the original type of the input field.

**Applicable Data Types**: VARCHAR, NCHAR.

**Nested Subquery Support**: Applicable to both inner and outer queries.

**Applicable to**: Tables and supertables.

### TRIM

```sql
TRIM([{LEADING | TRAILING | BOTH} [remstr] FROM] expr)
TRIM([remstr FROM] expr)
```

**Function Classification**: Scalar function.

**Function Description**: Returns the string expr with all prefixes or suffixes of remstr removed.

**Version**: ver-3.3.3.0

**Return Result Type**: Same as the original type of the input field expr.

**Applicable Data Types**:

- remstr: VARCHAR, NCHAR.
- expr: VARCHAR, NCHAR.

**Nested Subquery Support**: Applicable to both inner and outer queries.

**Applicable to**: Tables and supertables.

**Usage Instructions**:

- The first optional variable [LEADING | BOTH | TRAILING] specifies which side of the string to trim:
  - LEADING removes specified characters from the beginning of the string.
  - TRAILING removes specified characters from the end of the string.
  - BOTH (default) removes specified characters from both the beginning and the end of the string.
- The second optional variable [remstr] specifies the string to be trimmed:
  - If remstr is not specified, spaces are trimmed by default.
  - remstr can specify multiple characters, such as trim('ab' from 'abacd'), where 'ab' is treated as a whole to be trimmed, resulting in the trimmed result 'acd'.
- If expr is NULL, returns NULL.
- This function is multibyte safe.

**Examples**:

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

### SUBSTRING/SUBSTR

```sql
SUBSTRING/SUBSTR(expr, pos [, len])
SUBSTRING/SUBSTR(expr FROM pos [FOR len])
```

**Function Classification**: Scalar function.

**Function Description**: Returns a substring of string `expr` starting at position `pos`. If `len` is specified, it returns the substring starting at position `pos` with length `len`.

**Return Result Type**: Same as the original type of the input field `expr`.

**Applicable Data Types**:

- `expr`: VARCHAR, NCHAR.
- `pos`: Integer type; non-integer values are truncated.
- `len`: Integer type; non-integer values are truncated.

**Nested Subquery Support**: Applicable to both inner and outer queries.

**Applicable to**: Tables and supertables.

**Usage Instructions**:

- If `pos` is positive, the result is the substring of `expr` starting from the left to the right from position `pos`.
- If `pos` is negative, the result is the substring of `expr` starting from the right to the left from position `pos`.
- If any argument is NULL, returns NULL.
- This function is multi-byte safe.
- If `len` is less than 1, returns an empty string.
- `pos` is 1-based; if `pos` is 0, returns an empty string.
- If `pos` + `len` exceeds `len(expr)`, returns the substring from `pos` to the end of the string, equivalent to executing `substring(expr, pos)`.
- Function `SUBSTRING` is equal to `SUBSTR`, supported from ver-3.3.3.0.
- Syntax `SUBSTRING/SUBSTR(expr FROM pos [FOR len])` is supported from ver-3.3.3.0.

**Examples**:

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

**Function Classification**: Scalar function.

**Function Description**: Returns a substring of `expr` cut at the position where the delimiter appears the specified number of times.

**Version**: ver-3.3.3.0

**Return Result Type**: Same as the original type of the input field `expr`.

**Applicable Data Types**:

- `expr`: VARCHAR, NCHAR.
- `delim`: VARCHAR, NCHAR.
- `count`: INTEGER.

**Nested Subquery Support**: Applicable to both inner and outer queries.

**Applicable to**: Tables and supertables.

**Usage Instructions**:

- If `count` is positive, the result is the substring of `expr` from the left to the right up to the position where `delim` appears for the `count` time.
- If `count` is negative, the result is the substring of `expr` from the right to the left up to the position where `delim` appears for the absolute value of `count`.
- If any argument is NULL, returns NULL.
- This function is multi-byte safe.

**Examples**:

```sql
taos> SELECT SUBSTRING_INDEX('www.tdengine.com', '.', 2);
 substring_index('www.tdengine.com','.',2) |
============================================
 www.tdengine                              |
Query OK, 1 row(s) in set

taos> SELECT SUBSTRING_INDEX('www.tdengine.com', '.', -2);
 substring_index('www.tdengine.com','.',-2) |
=============================================
 tdengine.com                               |
Query OK, 1 row(s) in set
```

### UPPER

```sql
UPPER(expr)
```

**Function Classification**: Scalar function.

**Function Description**: Converts the string argument value to all uppercase letters.

**Return Result Type**: Same as the original type of the input field.

**Applicable Data Types**: VARCHAR, NCHAR.

**Nested Subquery Support**: Applicable to both inner and outer queries.

**Applicable to**: Tables and supertables.

### CHAR

```sql
CHAR(expr1 [, expr2] [, expr3] ...)
```

**Function Classification**: Scalar function.

**Function Description**: Treats the input parameters as integers and returns the characters corresponding to these integers in ASCII encoding.

**Version**: ver-3.3.3.0

**Return Result Type**: VARCHAR.

**Applicable Data Types**: Integer types, VARCHAR, NCHAR.

**Nested Subquery Support**: Applicable to both inner and outer queries.

**Applicable to**: Tables and supertables.

**Usage Instructions**:

- Values exceeding 255 will be converted into multi-byte results, such as `CHAR(256)` equivalent to `CHAR(1,0)`, `CHAR(256 * 256)` equivalent to `CHAR(1,0,0)`.
- NULL values in input parameters will be skipped.
- If the input parameters are of string type, they will be converted to numeric type for processing.
- If the character corresponding to the input parameter is a non-printable character, the return value will still contain the character corresponding to that parameter, but it may not be displayed.
- This function can have at most 2^31 - 1 input parameters.

**Examples**:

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

### ASCII

```sql
ASCII(expr)
```

**Function Classification**: Scalar function.

**Function Description**: Returns the ASCII code of the first character of the string.

**Version**: ver-3.3.3.0

**Return Result Data Type**: BIGINT.

**Applicable Data Types**: VARCHAR, NCHAR.

**Nested Subquery Support**: Applicable to both inner and outer queries.

**Applicable to**: Tables and supertables.

**Usage Instructions**:

- If `expr` is NULL, return NULL.
- If the first character of `expr` is a multi-byte character, only the ASCII code of the first byte of that character will be returned.

**Examples**:

```sql
taos> SELECT ASCII('testascii');
 ascii('testascii') |
=====================
                116 |
Query OK, 1 row(s) in set
```

### POSITION

```sql
POSITION(expr1 IN expr2)
```

**Function Classification**: Scalar function.

**Function Description**: Calculates the position of string `expr1` in string `expr2`.

**Version**: ver-3.3.3.0

**Return Result Type**: BIGINT.

**Applicable Data Types**:

- `expr1`: VARCHAR, NCHAR.
- `expr2`: VARCHAR, NCHAR.

**Nested Subquery Support**: Applicable to both inner and outer queries.

**Applicable to**: Tables and supertables.

**Usage Instructions**:

- If `expr1` or `expr2` is NULL, return NULL.
- If `expr1` does not exist in `expr2`, return 0.
- If `expr1` is an empty string, it is considered to always successfully match in `expr2`, returning 1.
- The returned position is 1-based.
- This function is multi-byte safe.

**Examples**:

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

### REPLACE

```sql
REPLACE(expr, from_str, to_str)
```

**Function Classification**: Scalar function.

**Function Description**: Replaces all occurrences of `from_str` in the string with `to_str`.

**Version**: ver-3.3.3.0

**Return Type**: Same as the original type of the input field `expr`.

**Applicable Data Types**:

- `expr`: VARCHAR, NCHAR.
- `from_str`: VARCHAR, NCHAR.
- `to_str`: VARCHAR, NCHAR.

**Nested Subquery Support**: Applicable to both inner and outer queries.

**Applicable to**: Tables and supertables.

**Usage Notes**:

- This function is case-sensitive.
- If any argument is NULL, returns NULL.
- This function is multibyte safe.

**Example**:

```sql
taos> SELECT REPLACE('aabbccAABBCC', 'AA', 'DD');
 replace('aabbccAABBCC', 'AA', 'DD') |
======================================
 aabbccDDBBCC                        |
Query OK, 1 row(s) in set
```

### REPEAT

```sql
REPEAT(expr, count)
```

**Function Classification**: Scalar function.

**Function Description**: Returns a string that repeats the string `expr` a specified number of times.

**Version**: ver-3.3.3.0

**Return Type**: Same as the original type of the input field `expr`.

**Applicable Data Types**:

- `expr`: VARCHAR, NCHAR.
- `count`: INTEGER.

**Nested Subquery Support**: Applicable to both inner and outer queries.

**Applicable to**: Tables and supertables.

**Usage Notes**:

- If `count < 1`, returns an empty string.
- If `expr` or `count` is NULL, returns NULL.

**Example**:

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

### SPACE

```sql
SPACE(N)
```

**Function Classification**: Scalar function.

**Function Description**: Returns a string consisting of `N` spaces.

**Return Type**: VARCHAR.

**Applicable Data Types**: `N` must be an integer type: TINYINT, SMALLINT, INT, BIGINT, or their unsigned variants.

**Nested Subquery Support**: Applicable to both inner and outer queries.

**Applicable to**: Tables and supertables.

**Usage Notes**:

- Returns an empty string when `N` is 0 or negative.
- Returns NULL when `N` is NULL.
- Returns an error when the result exceeds the maximum column length (65517 bytes); it is not silently truncated.
- A UDF named `SPACE` is shadowed by the built-in function after upgrade; rename it beforehand.

**Example**:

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

**Function Classification**: Scalar function.

**Function Description**: Reverses a string by character and returns the reversed string.

**Return Type**: Same as the type of `str` (VARCHAR or NCHAR).

**Applicable Data Types**: `str` must be VARCHAR or NCHAR.

**Nested Subquery Support**: Applicable to both inner and outer queries.

**Applicable to**: Tables and supertables.

**Usage Notes**:

- Returns NULL when `str` is NULL; returns an empty string for an empty input.
- Reversal is by character, not by byte, so multibyte characters stay intact.
- VARCHAR character boundaries follow the connection character set, consistent with `LEFT`, `RIGHT`, and `LOCATE`. An invalid encoded sequence returns an encoding conversion error.
- A UDF named `REVERSE` is shadowed by the built-in function after upgrade; rename it beforehand.

**Example**:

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

**Function Classification**: Scalar function.

**Function Description**: Wraps a string in single quotes and escapes special characters so the result can be used directly as an SQL string literal.

**Return Type**: Same as the type of `str` (VARCHAR or NCHAR).

**Applicable Data Types**: `str` must be VARCHAR or NCHAR.

**Nested Subquery Support**: Applicable to both inner and outer queries.

**Applicable to**: Tables and supertables.

**Usage Notes**:

- Returns the four unquoted characters `NULL` when `str` is NULL. This is the only NULL input for which `QUOTE` does not return NULL, matching MySQL.
- Returns two single quotes `''` for an empty string.
- Escaping rules: backslash `\` becomes `\\`, single quote `'` becomes `\'`, ASCII NUL (0x00) becomes `\0`, and Control+Z (0x1A) becomes `\Z`. Other characters, including multibyte characters, are copied unchanged.
- Escaping is per character: VARCHAR is split by the connection character set, so a multibyte character's trail byte is not mistaken for `\` or `'` even when the byte value matches.
- The worst-case result is `2 × byte count + 2` bytes for VARCHAR and `2 × character count + 2` characters for NCHAR; an error is returned when it exceeds the maximum column length.
- A UDF named `QUOTE` is shadowed by the built-in function after upgrade; rename it beforehand.

**Example**:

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

**Function Classification**: Scalar function.

**Function Description**: A synonym of `SUBSTRING(str, pos, len)` that returns the substring starting at `pos` with length `len`. Behaves the same as `SUBSTRING`, and `str` can also be a BLOB.

**Return Type**: Same as the type of `str` (VARCHAR, NCHAR, or BLOB).

**Applicable Data Types**: `str` must be VARCHAR, NCHAR, or BLOB; `pos` and `len` must be integer types.

**Nested Subquery Support**: Applicable to both inner and outer queries.

**Applicable to**: Tables and supertables.

**Usage Notes**:

- Behaves like `SUBSTRING`: `pos` starts at 1 and counts from the end when negative; omitting `len` returns the rest of the value.
- Returns NULL when any argument is NULL.
- For VARCHAR and NCHAR input, positions and lengths are counted in characters; multibyte characters are never split.
- For BLOB input, positions and lengths are counted in bytes and the result is a BLOB. A NULL BLOB returns NULL and an empty BLOB returns an empty value.
- A `MID` expression on a BLOB column cannot be used in `GROUP BY`, the same as `SUBSTRING` and `SUBSTR`.
- A UDF named `MID` is shadowed by the built-in function after upgrade; rename it beforehand.

**Example**:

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

**Function Classification**: Scalar function.

**Function Description**: Pads `str` on the right with `padstr` until the result is `len` characters long.

**Return Type**: VARCHAR if both `str` and `padstr` are VARCHAR; otherwise NCHAR (the VARCHAR side is converted to NCHAR).

**Applicable Data Types**: `str` and `padstr` must be VARCHAR or NCHAR; `len` must be an integer type.

**Nested Subquery Support**: Applicable to both inner and outer queries.

**Applicable to**: Tables and supertables.

**Usage Notes**:

- Truncates `str` to `len` characters when it is longer; multibyte characters are never split.
- Returns an empty string when `len` is 0, and NULL when `len` is negative.
- Returns `str` unchanged when `padstr` is empty and padding is required (same as MySQL 9.7; MySQL 8.0.46 returns an empty string); when no padding is required (`str` is at least `len` characters), `str` is only truncated to `len`.
- Returns NULL when any argument is NULL.
- Returns an error when the result exceeds the maximum column length; it is not silently truncated.
- A UDF named `RPAD` is shadowed by the built-in function after upgrade; rename it beforehand.

**Example**:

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

**Function Classification**: Scalar function.

**Function Description**: Pads `str` on the left with `padstr` until the result is `len` characters long.

**Return Type**: VARCHAR if both `str` and `padstr` are VARCHAR; otherwise NCHAR (the VARCHAR side is converted to NCHAR).

**Applicable Data Types**: `str` and `padstr` must be VARCHAR or NCHAR; `len` must be an integer type.

**Nested Subquery Support**: Applicable to both inner and outer queries.

**Applicable to**: Tables and supertables.

**Usage Notes**:

- Truncates `str` to `len` characters when it is longer; multibyte characters are never split.
- Returns an empty string when `len` is 0, and NULL when `len` is negative.
- Returns `str` unchanged when `padstr` is empty and padding is required (same as MySQL 9.7; MySQL 8.0.46 returns an empty string); when no padding is required (`str` is at least `len` characters), `str` is only truncated to `len`.
- Returns NULL when any argument is NULL.
- Returns an error when the result exceeds the maximum column length; it is not silently truncated.
- A UDF named `LPAD` is shadowed by the built-in function after upgrade; rename it beforehand.

**Example**:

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

**Function Classification**: Scalar function.

**Function Description**: Returns the 1-based position of the first occurrence of `substr` in `str`, starting the search at `pos`; returns 0 when not found.

**Return Type**: BIGINT.

**Applicable Data Types**: `substr` and `str` must be VARCHAR or NCHAR; `pos` must be an integer type.

**Nested Subquery Support**: Applicable to both inner and outer queries.

**Applicable to**: Tables and supertables.

**Usage Notes**:

- Returns NULL when any argument is NULL.
- Returns 0 when `pos` is less than 1; omitting `pos` is equivalent to 1.
- For an empty `substr`, returns `pos` when `1 ≤ pos ≤ character count + 1`, and 0 otherwise.
- Positions are counted in characters and the comparison is case-sensitive.
- When `substr` and `str` have different types, `substr` is converted to the type of `str` before comparison, as `POSITION` does. Converting NCHAR to VARCHAR returns a conversion error if `substr` contains characters the connection character set cannot represent.
- Without `pos`, the result matches `POSITION(substr IN str)`.
- A UDF named `LOCATE` is shadowed by the built-in function after upgrade; rename it beforehand.

**Example**:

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

**Function Classification**: Scalar function.

**Function Description**: Returns the rightmost `len` characters of `str`.

**Return Type**: Same as the type of `str` (VARCHAR or NCHAR).

**Applicable Data Types**: `str` must be VARCHAR or NCHAR; `len` must be an integer type.

**Nested Subquery Support**: Applicable to both inner and outer queries.

**Applicable to**: Tables and supertables.

**Usage Notes**:

- Returns an empty string when `len` is 0 or negative.
- Returns the whole string when `len` exceeds the character count.
- Returns NULL when `str` is NULL.
- Counts by character; multibyte characters are never split.
- `RIGHT` is a JOIN keyword. As a function it must be written as `RIGHT(str, len)` and cannot be used as an unescaped column or table name.
- A UDF named `RIGHT` is shadowed by the built-in function after upgrade; rename it beforehand.

**Example**:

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

**Function Classification**: Scalar function.

**Function Description**: Returns the leftmost `len` characters of `str`.

**Return Type**: Same as the type of `str` (VARCHAR or NCHAR).

**Applicable Data Types**: `str` must be VARCHAR or NCHAR; `len` must be an integer type.

**Nested Subquery Support**: Applicable to both inner and outer queries.

**Applicable to**: Tables and supertables.

**Usage Notes**:

- Returns an empty string when `len` is 0 or negative.
- Returns the whole string when `len` exceeds the character count.
- Returns NULL when `str` is NULL.
- Counts by character; multibyte characters are never split.
- `LEFT` is a JOIN keyword. As a function it must be written as `LEFT(str, len)` and cannot be used as an unescaped column or table name.
- A UDF named `LEFT` is shadowed by the built-in function after upgrade; rename it beforehand.

**Example**:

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

**Function Classification**: Scalar function.

**Function Description**: A synonym of `UPPER(str)` that converts the string to uppercase.

**Return Type**: Same as the type of `str` (VARCHAR or NCHAR).

**Applicable Data Types**: `str` must be VARCHAR or NCHAR.

**Nested Subquery Support**: Applicable to both inner and outer queries.

**Applicable to**: Tables and supertables.

**Usage Notes**:

- Returns NULL when `str` is NULL.
- The result is identical to `UPPER(str)`.
- A UDF named `UCASE` is shadowed by the built-in function after upgrade; rename it beforehand.

**Example**:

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

**Function Classification**: Scalar function.

**Function Description**: A synonym of `LOWER(str)` that converts the string to lowercase.

**Return Type**: Same as the type of `str` (VARCHAR or NCHAR).

**Applicable Data Types**: `str` must be VARCHAR or NCHAR.

**Nested Subquery Support**: Applicable to both inner and outer queries.

**Applicable to**: Tables and supertables.

**Usage Notes**:

- Returns NULL when `str` is NULL.
- The result is identical to `LOWER(str)`.
- A UDF named `LCASE` is shadowed by the built-in function after upgrade; rename it beforehand.

**Example**:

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

**Function Classification**: Scalar function.

**Function Description**: Returns the 1-based position of the first occurrence of `substr` in `str`; returns 0 when not found.

**Return Type**: BIGINT.

**Applicable Data Types**: `str` and `substr` must be VARCHAR or NCHAR.

**Nested Subquery Support**: Applicable to both inner and outer queries.

**Applicable to**: Tables and supertables.

**Usage Notes**:

- Returns NULL when any argument is NULL.
- Returns 1 when `substr` is empty.
- Positions are counted in characters and the comparison is case-sensitive.
- When `substr` and `str` have different types, `substr` is converted to the type of `str` before comparison, as `POSITION` does. Converting NCHAR to VARCHAR returns a conversion error if `substr` contains characters the connection character set cannot represent.
- The result matches `POSITION(substr IN str)`.
- A UDF named `INSTR` is shadowed by the built-in function after upgrade; rename it beforehand.

**Example**:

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

**Function Classification**: Scalar function.

**Function Description**: Replaces the substring of `str` that starts at `pos` and is `len` characters long with `newstr`.

**Return Type**: VARCHAR if both `str` and `newstr` are VARCHAR; otherwise NCHAR (the VARCHAR side is converted to NCHAR).

**Applicable Data Types**: `str` and `newstr` must be VARCHAR or NCHAR; `pos` and `len` must be integer types.

**Nested Subquery Support**: Applicable to both inner and outer queries.

**Applicable to**: Tables and supertables.

**Usage Notes**:

- `pos` starts at 1. Returns `str` unchanged when `pos` is less than 1 or greater than the string length.
- Replaces through the end of the string when `len` exceeds the remaining characters. When `len` is 0, inserts `newstr` at `pos`.
- Returns NULL when any argument is NULL.
- Positions and lengths are counted in characters; multibyte characters are never split.
- Returns an error when the result exceeds the maximum column length.
- `INSERT` is a keyword. As a function it must be written as `INSERT(...)`; `INSERT INTO` statements are unaffected.
- A UDF named `INSERT` is shadowed by the built-in function after upgrade; rename it beforehand.

**Example**:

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

**Function Classification**: Scalar function.

**Function Description**: Returns the 1-based position of the first argument in the following argument list; returns 0 when not found or when `str` is NULL.

**Return Type**: BIGINT.

**Applicable Data Types**: All arguments accept numeric, DECIMAL, VARCHAR, NCHAR, and NULL types; the number of arguments must be between 2 and 64.

**Nested Subquery Support**: Applicable to both inner and outer queries.

**Applicable to**: Tables and supertables.

**Usage Notes**:

- Returns 0 when `str` is NULL; NULL values in the following arguments never match.
- Numeric arguments (including unsigned integers and DECIMAL) are compared exactly without losing precision; when strings and numbers are mixed, the comparison is done as DOUBLE (consistent with MySQL), so integers above 2^53 may compare equal after rounding.
- Strings are compared byte by byte, so the comparison is case- and accent-sensitive, like a MySQL `_bin` collation; a mix of VARCHAR and NCHAR is compared after converting to NCHAR.
- Returns a parameter-count error when more than 64 arguments are given.
- A UDF named `FIELD` is shadowed by the built-in function after upgrade; rename it beforehand.

**Example**:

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

**Function Classification**: Scalar function.

**Function Description**: Returns the `N`th string; returns NULL when `N` is less than 1 or greater than the number of strings.

**Return Type**: VARCHAR or NCHAR. When VARCHAR and NCHAR are mixed, the result is NCHAR.

**Applicable Data Types**: `N` must be an integer type; `str1`, `str2`, and so on must be VARCHAR or NCHAR; the number of arguments must be between 2 and 64.

**Nested Subquery Support**: Applicable to both inner and outer queries.

**Applicable to**: Tables and supertables.

**Usage Notes**:

- Returns NULL when `N` is NULL, less than 1, or greater than the number of strings.
- `N` is evaluated per row and may come from a column or an expression.
- Returns a parameter-count error when more than 64 arguments are given.
- A UDF named `ELT` is shadowed by the built-in function after upgrade; rename it beforehand.

**Example**:

```sql
taos> SELECT ELT(2, 'Aa', 'Bb', 'Cc');
 elt(2,'Aa','Bb','Cc') |
========================
 Bb                    |
Query OK, 1 row(s) in set
```

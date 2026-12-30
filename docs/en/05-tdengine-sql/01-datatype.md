---
sidebar_label: Data Types and Precision
title: Data Types and Precision
description: Supported data types, time units, timestamps, literals, and constants in TDengine
---

This page describes the data types, time units, timestamp rules, and constant forms available in TDengine SQL.

## Data Type Overview

In TDengine, the following data types can be used for normal tables, child tables, and supertables. Some types are restricted to specific positions; see the sections below.

| Type | Storage | Description |
| --- | --- | --- |
| `TIMESTAMP` | 8 bytes | Timestamp. Default precision is milliseconds; can be set to microseconds or nanoseconds when creating a database. |
| `BOOL` | 1 byte | Boolean. |
| `TINYINT` | 1 byte | Signed single-byte integer, range `[-128, 127]`. |
| `TINYINT UNSIGNED` | 1 byte | Unsigned single-byte integer, range `[0, 255]`. |
| `SMALLINT` | 2 bytes | Signed short integer, range `[-32768, 32767]`. |
| `SMALLINT UNSIGNED` | 2 bytes | Unsigned short integer, range `[0, 65535]`. |
| `INT` | 4 bytes | Signed integer, range `[-2^31, 2^31-1]`. |
| `INT UNSIGNED` | 4 bytes | Unsigned integer, range `[0, 2^32-1]`. |
| `BIGINT` | 8 bytes | Signed long integer, range `[-2^63, 2^63-1]`. |
| `BIGINT UNSIGNED` | 8 bytes | Unsigned long integer, range `[0, 2^64-1]`. |
| `FLOAT` | 4 bytes | Single-precision float, about 6–7 significant digits, range about `[-3.4E38, 3.4E38]`. |
| `DOUBLE` | 8 bytes | Double-precision float, about 15–16 significant digits, range about `[-1.7E308, 1.7E308]`. |
| `BINARY` | Custom | Single-byte string; recommended for ASCII printable characters only. |
| `VARCHAR` | Custom | Alias for `BINARY`. |
| `NCHAR` | Custom | Multi-byte string; suitable for Chinese and other multi-byte characters. |
| `VARBINARY` | Custom | Variable-length binary data. |
| `GEOMETRY` | Custom | Geometry type; supports 2D `POINT`, `LINESTRING`, and `POLYGON`. |
| `DECIMAL` | 8 or 16 bytes | High-precision numeric type; range depends on `precision` and `scale`. |
| `BLOB` | Up to 16 MB | Large-object binary data. |
| `JSON` | Custom | JSON tag type; can only be used for tag columns. |

## General Limits

- Maximum row length is 48 KB (64 KB starting from version 3.0.5.0). Each `BINARY`, `NCHAR`, `GEOMETRY`, or `VARBINARY` column also occupies an extra 2 bytes of storage.
- Maximum length of `BINARY`, `VARBINARY`, and `GEOMETRY` data columns is 65,517 bytes; for tag columns it is 16,382 bytes.
- Maximum length of a single `BLOB` column value is 16,777,212 bytes (16 MB minus the 4-byte length prefix).
- `JSON` can only be used for tag columns. If a JSON tag is used, there can be only one tag column.
- `DECIMAL` is supported only for ordinary columns; tag columns are not supported yet.

For naming limits on databases, tables, columns, and tags, see [Names & Limits](./11-appendix/02-limit.md).

## Time Units

Wherever a time duration is required in TDengine SQL (time arithmetic, INTERVAL, EVERY, SLIDING, etc.), a single-character suffix denotes the unit. Supported time units, from smallest to largest:

| Unit | Meaning | Notes |
| :---: | --- | --- |
| `b` | Nanoseconds | Smallest precision unit; meaningful only when database precision is nanoseconds. |
| `u` | Microseconds | Meaningful only when database precision is microseconds or nanoseconds. |
| `a` | Milliseconds | Default database precision. |
| `s` | Seconds | |
| `m` | Minutes | |
| `h` | Hours | |
| `d` | Days | |
| `w` | Weeks | Fixed at 7 days. |
| `n` | Natural month | Calendar unit; only allowed in `INTERVAL` windows, not in time arithmetic, `EVERY`, `SURROUND`, etc. |
| `q` | Natural quarter | Calendar unit; equivalent to 3 natural months; only allowed in `INTERVAL` windows, not in time arithmetic, `EVERY`, `SURROUND`, etc. |
| `y` | Natural year | Calendar unit; only allowed in `INTERVAL` windows, not in time arithmetic, `EVERY`, `SURROUND`, etc. |

Unit letters are case-insensitive (e.g., `1S` equals `1s`).
For full timezone and natural-unit semantics, see [Timezone and Natural Time Units](./10-time/01-timezone.md).

## Timestamp

The timestamp is the primary key of time-series data in TDengine. Creating tables, writing data, and querying history usually require specifying a timestamp.

The formats below use TDengine datetime format patterns. `HH24` represents the hour on a 24-hour clock, `MI` represents minutes, and `MM` represents months.

- Time string format is `YYYY-MM-DD HH24:MI:SS.MS`; default resolution is milliseconds, e.g. `2017-08-12 18:25:58.128`.
- `NOW` is the client current time. When writing, if the timestamp is `NOW`, the submitting client’s current time is used.
- A timestamp may also be a long integer representing elapsed time since UTC `1970-01-01 00:00:00`. The unit of the integer follows database precision: milliseconds, microseconds, or nanoseconds.
- Time expressions support addition and subtraction, e.g. `NOW - 2h` means 2 hours before now. See [Time Units](#time-units).

Default timestamp precision is milliseconds. When creating a database, set microseconds or nanoseconds with `PRECISION`. Different databases can use different timestamp precisions; virtual tables and federated queries can reference time columns from databases with different precisions.

```sql
CREATE DATABASE db_name
  PRECISION 'ns';
```

For full `PRECISION` details, see [Create Database](./02-ddl/01-database.md).

## String, Binary, and Spatial Types

### BINARY and VARCHAR

`BINARY` stores single-byte strings; `VARCHAR` is an alias for `BINARY`. Store only ASCII printable characters in `BINARY`/`VARCHAR`; use `NCHAR` for Chinese and other multi-byte characters. Forcing Chinese into `BINARY` may sometimes read/write, but without charset information it easily causes garbled or corrupted data.

Specify a length when using `BINARY` or `VARCHAR`, e.g. `BINARY(20)` stores up to 20 single-byte characters. Strings are enclosed in single quotes; a single quote inside a string can be escaped as `\'`.

### NCHAR

`NCHAR` stores strings that include multi-byte characters (e.g. Chinese). Each `NCHAR` character occupies 4 bytes. Specify character length when using it, e.g. `NCHAR(10)` stores up to 10 `NCHAR` characters. Writing a string longer than declared returns an error.

### Charset Priority

The charset determines the encoding used for string literals, comparisons between `NCHAR` and `VARCHAR`, function processing, and `CAST` conversion. Charset settings take effect in the following priority order:

1. Connection-level (session-level) charset: set through `TSDB_OPTION_CONNECTION_CHARSET` in the C API `taos_options_connection` or the corresponding connection parameter of a connector. It affects only the current connection.
2. Client-global charset: the `charset` setting in `taos.cfg`, or the `TSDB_OPTION_CHARSET` setting of the C API `taos_options`. It is the default when the connection does not set a charset.
3. System default charset: detected from the operating system when the client is not configured.

The connection-level setting takes precedence over the client-global setting. When the connection-level setting is absent, the client-global setting is used; if that is also unset, the system default charset is used.

### VARBINARY

`VARBINARY` stores variable-length binary data. SQL writes accept binary or hexadecimal literals and strings starting with `\x`. Schemaless writes use strings starting with `\x`, and `STMT` can bind binary data directly. In `taos`, query results are displayed as hexadecimal prefixed with `\x`.

### GEOMETRY

`GEOMETRY` stores 2D geometry objects and supports `POINT`, `LINESTRING`, and `POLYGON`. Length calculation:

| Syntax | Min length | Max length | Growth per coordinate set |
| --- | --- | --- | --- |
| `POINT(1.0 1.0)` | 21 | 21 | None |
| `LINESTRING(1.0 1.0, 2.0 2.0)` | `9+2*16` | `9+4094*16` | `+16` |
| `POLYGON((1.0 1.0, 2.0 2.0, 1.0 1.0))` | `13+3*16` | `13+4094*16` | `+16` |

## High-Precision Numeric Type DECIMAL

The `DECIMAL` data type stores high-precision numbers. Definition syntax: `DECIMAL(18, 2)`, `DECIMAL(38, 10)`, where `precision` is the maximum number of significant digits and `scale` is the maximum number of fractional digits. For example, `DECIMAL(8, 4)` represents `[-9999.9999, 9999.9999]`.

When defining `DECIMAL`, `precision` is in `[1, 38]` and `scale` is in `[0, precision]`. `scale` 0 means integers only. You may omit `scale` (defaults to 0); `DECIMAL(18)` equals `DECIMAL(18, 0)`.

When `precision` ≤ 18, storage is 8 bytes (`DECIMAL64`); when `precision` is in `(18, 38]`, storage is 16 bytes (`DECIMAL`). In SQL, write numeric values directly. Values exceeding the type’s maximum raise `DECIMAL_OVERFLOW`; values within range but with more fractional digits than `scale` are rounded. For example, type `DECIMAL(10, 2)` with value `10.987` stores `10.99`.

`DECIMAL` supports SQL and `STMT2` writes; schemaless writes are not supported yet.

Operations between integer types and `DECIMAL` convert the integer to `DECIMAL` first. Operations between `DECIMAL` and `DOUBLE`, `FLOAT`, `VARCHAR`, or `NCHAR` convert to `DOUBLE` first.

When querying `DECIMAL` expressions, if an intermediate result exceeds the current type’s maximum, a `DECIMAL OVERFLOW` error is returned.

## Large Object Type BLOB

`BLOB` stores larger binary data. The maximum field size is 16 MiB, including a 4-byte length header, leaving a maximum payload of 16,777,212 bytes. SQL writes accept binary or hexadecimal literals and strings starting with `\x`; `STMT2` can bind binary data.

When queried via the shell, `BLOB` is shown as a hexadecimal string starting with `\x`.

Limits:

- `BLOB` is allowed only in ordinary data columns, and at most one `BLOB` column.
- Filtering on `BLOB` columns is not supported.

Other limits:

- Not supported in virtual tables, stream computing, and related features.

## JSON Tags

`JSON` can only be used for tag columns. If a JSON tag is used, there can be only one tag column.

### Syntax

1. Create a JSON tag.

   ```sql
   CREATE STABLE s1 (ts TIMESTAMP, v1 INT) TAGS (info JSON);

   CREATE TABLE s1_1 USING s1 TAGS ('{"k1": "v1"}');
   ```

2. Use the JSON value operator `->`.

   ```sql
   SELECT *
   FROM s1
   WHERE info->'k1' = 'v1';

   SELECT info->'k1'
   FROM s1;
   ```

3. Use `CONTAINS` to test whether a JSON key exists.

   ```sql
   SELECT *
   FROM s1
   WHERE info CONTAINS 'k2';

   SELECT *
   FROM s1
   WHERE info CONTAINS 'k1';
   ```

### Supported Operations

- In `WHERE`, `MATCH`, `NMATCH`, `BETWEEN ... AND`, `LIKE`, `IN`, `AND`, `OR`, `IS NULL`, and `IS NOT NULL` are supported.

  ```sql
  SELECT *
  FROM s1
  WHERE info->'k1' MATCH 'v*';

  SELECT *
  FROM s1
  WHERE info->'k1' LIKE 'v%'
    AND info CONTAINS 'k2';

  SELECT *
  FROM s1
  WHERE info IS NULL;

  SELECT *
  FROM s1
  WHERE info->'k1' IN ('v1', 'v2');

  SELECT *
  FROM s1
  WHERE info->'k1' IS NOT NULL;
  ```

- JSON tags can appear in `GROUP BY`, `ORDER BY`, `JOIN`, `UNION ALL`, and subqueries, e.g. `GROUP BY info->'key'`. When a subquery returns a JSON tag, the outer query can use `->` to extract key values and filter them in `WHERE`.

  ```sql
  SELECT info->'k1'
  FROM (
    SELECT ts, info
    FROM s1
  ) t;

  SELECT info->'k1'
  FROM (
    SELECT ts, info
    FROM s1
  ) t
  WHERE info->'k1' = 'v1';
  ```

- `DISTINCT` is supported.
- Full overwrite of JSON tag values is supported.
- Renaming JSON tags is supported.
- Adding/dropping JSON tags or changing JSON tag column width is not supported.

### Other Constraints

1. JSON key length cannot exceed 256 bytes and must be printable ASCII; total JSON string length cannot exceed 4096 bytes.
2. Input may be empty (`""`, `"\t"`, `" "`, or `NULL`) or an object; non-empty strings, booleans, and arrays are not allowed.
3. An object may be `{}`. If the object is `{}`, the whole JSON string is treated as empty. A key may be `""`; if so, that key-value pair is ignored.
4. Values may be numbers (int/double), strings, bool, or null; arrays and nesting are not supported yet.
5. If two identical keys appear, the first takes effect.
6. Escape sequences in JSON strings are not supported yet.
7. Querying a missing key returns NULL.

## Constants

TDengine supports the following constant forms.

- Integer literals: e.g. `123`, `+123`, `-123`, type `BIGINT`. Values outside the `BIGINT` range are truncated to `BIGINT`.
- Floating-point literals: e.g. `123.45`, type `DOUBLE`.
- Scientific-notation literals: e.g. `1.2E3`, type `DOUBLE`.
- String literals: e.g. `'abc'` or `"abc"`, type `BINARY`, length is the actual character count. Use `\'` for single quotes and `\"` for double quotes inside the string.
- Timestamp literals: e.g. `TIMESTAMP '2017-08-12 18:25:58.128'`, type `TIMESTAMP`. The string must match `YYYY-MM-DD HH24:MI:SS.MS`; resolution follows the current database.
- Boolean literals: `TRUE` or `FALSE`, type `BOOL`.
- Null literals: empty string, tab, space, or `NULL`; usable for any type.
- Binary and hexadecimal literals: `b'101'`, `0b101`, `X'01AF'`, and `0x1AF`. Their default type is `VARBINARY`, containing the raw bytes. Uppercase introducers and prefixes are also accepted. `b'...'` contains only `0` and `1` and is left-padded to a whole byte. `X'...'` requires an even number of hexadecimal digits; an odd number after `0x` is left-padded with zero. `b''` and `X''` are zero-length values, but `0b` and `0x` require digits.

Numeric types in SQL are judged as integer or floating-point by decimal point or scientific notation. Watch for overflow: `9999999999999999999` overflows the long-integer upper bound, while `9999999999999999999.0` is a valid floating-point number.

In numeric contexts such as arithmetic, bitwise operations, and numeric comparisons, binary and hexadecimal literals are interpreted as big-endian unsigned integers. For example, `0x1AF + 0` is 431. Comparisons with character or binary values use bytes: `VARCHAR` uses its original bytes and `NCHAR` uses UCS-4LE bytes. An explicit `CAST` to `VARCHAR` or `NCHAR` uses the target character type's comparison semantics.

Writing these literals to character columns or tags writes their raw bytes rather than their textual spelling; the byte sequence must be valid in the connection charset.

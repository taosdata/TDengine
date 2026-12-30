---
sidebar_label: Conversion and Comparison
title: Conversion and Comparison Functions
description: Syntax and usage of conversion and comparison functions
---

## Conversion Functions

Conversion functions convert values from one data type to another.

### CAST

```sql
CAST(expr AS type_name)
```

**Function Classification**: Scalar function.

**Function Description**: Data type conversion function, returns the result of converting `expr` to the type specified by `type_name`.

**Return Type**: The type specified in CAST (`type_name`).

**Applicable Data Types**: The input `expr` can be any type except JSON and VARBINARY, with an exception for binary and hexadecimal literals. When `type_name` is VARBINARY, `expr` can be VARCHAR or one of these literals. VARBINARY columns and bound parameters remain unsupported as inputs.

**Nested Subquery Support**: Applicable to both inner and outer queries.

**Applicable to**: Tables and supertables.

**Usage Notes**:

- Unsupported type conversions will result in an error.
- Binary or hexadecimal literals cast to numeric types are interpreted as big-endian unsigned integers; more than 64 significant bits returns `0x0224`. Casting to `VARCHAR(n)` validates the connection charset and returns `0x014B` for invalid bytes; casting to `NCHAR(n)` decodes using that charset and returns `0x3251` for invalid bytes. Casting to `VARBINARY(n)` or `BLOB` copies raw bytes and reports an error if they exceed the target length.
- For supported types, if some values cannot be correctly converted, the output of the conversion function will prevail. Current possible scenarios include:
        1) Invalid character situations when converting string types to numeric types, e.g., "a" might convert to 0, but will not throw an error.
        2) When converting to numeric types, if the value exceeds the range that `type_name` can represent, it will overflow, but will not throw an error.
        3) When converting to string types, if the converted length exceeds the length specified in `type_name`, it will be truncated, but will not throw an error.
- Casting `VARCHAR` to `NCHAR(n)` keeps up to `n` decoded characters. Invalid bytes encountered before decoding `n` characters cause a conversion error. The remaining bytes are discarded once the result reaches `n` characters.
- The DECIMAL type does not support conversion to or from JSON, VARBINARY, or GEOMETRY types.

### TO_ISO8601

```sql
TO_ISO8601(expr [, timezone])
```

**Function Classification**: Scalar function.

**Function Description**: Converts a timestamp into the ISO8601 standard date and time format, with timezone information. The optional `timezone` parameter allows users to specify the output timezone. If omitted, it uses the current connection timezone first; if not set, it uses the client timezone; if still unavailable, it falls back to the system default timezone.

**Return Data Type**: VARCHAR type.

**Applicable Data Types**: INTEGER, TIMESTAMP.

**Nested Subquery Support**: Applicable to both inner and outer queries.

**Applicable to**: Tables and supertables.

**Usage Notes**:

- The `timezone` parameter accepts the formats described in [Supported Timezone Formats](../../10-time/01-timezone.md#supported-timezone-formats). **Only `TO_ISO8601` interprets offsets in ISO 8601 convention** (`local = UTC + offset`, i.e. `'+08:00'` = east-8 = Beijing time); `'+0800'`, `'UTC+8'`, `'UTC+0800'`, and `'UTC+08:00'` all behave identically. See [ISO 8601 sign convention](../../10-time/01-timezone.md#to_iso8601).
- If `timezone` is omitted, it uses the current connection timezone.
- For IANA timezone input, the output offset is DST-aware for the target timestamp.
- The precision of the input timestamp is determined by the precision of the table queried, if no table is specified, the precision is milliseconds.

### TO_JSON

```sql
TO_JSON(str_literal)
```

**Function Classification**: Scalar function.

**Function Description**: Converts a string literal to JSON type.

**Return Data Type**: JSON.

**Applicable Data Types**: JSON strings, in the form '\{ "literal" : literal }'. '\{}' represents a null value. Keys must be string literals, and values can be numeric literals, string literals, boolean literals, or null literals. Escape characters are not supported in str_literal.

**Nested Subquery Support**: Applicable to both inner and outer queries.

**Applicable to**: Tables and supertables.

### TO_UNIXTIMESTAMP

```sql
TO_UNIXTIMESTAMP(expr [, return_timestamp])

return_timestamp: {
    0
  | 1
}
```

**Function Classification**: Scalar function.

**Function Description**: Converts a datetime format string into a timestamp.

**Return Data Type**: BIGINT, TIMESTAMP.

**Applicable Fields**: VARCHAR, NCHAR.

**Nested Subquery Support**: Applicable to both inner and outer queries.

**Applicable to**: Tables and supertables.

**Usage Notes**:

- The input datetime string must conform to the ISO8601/RFC3339 standards, and formats that cannot be converted will return NULL.
- The precision of the returned timestamp is consistent with the time precision setting of the current DATABASE.
- return_timestamp specifies whether the function's return value is of TIMESTAMP type; setting it to 1 returns TIMESTAMP type, setting it to 0 returns BIGINT type. If not specified, it defaults to BIGINT type.
- An input string without a timezone is parsed in the current connection timezone. If a non-connection timezone is needed, timezone information can be carried in the input datetime string, in which case the timezone it carries takes precedence.

### TO_CHAR

```sql
TO_CHAR(ts, format_str_literal [, timezone])
```

**Function Classification**: Scalar function.

**Function Description**: Converts a timestamp type to a string according to the specified format.

**Version**: ver-3.2.2.0

**Return Data Type**: VARCHAR

**Applicable Fields**: TIMESTAMP

**Nested Subquery Support**: Applicable to both inner and outer queries

**Applicable to**: Tables and supertables

Supported Formats:

| **Format**            | **Description**                           | **Example**               |
| ------------------- | ----------------------------------------- | ------------------------- |
| AM,am,PM,pm         | AM/PM without dots                        | 07:00:00am                |
| A.M.,a.m.,P.M.,p.m. | AM/PM with dots                           | 07:00:00a.m.              |
| YYYY,yyyy           | Year, 4 or more digits                    | 2023                      |
| YYY,yyy             | Year, last 3 digits                       | 023                       |
| YY,yy               | Year, last 2 digits                       | 23                        |
| Y,y                 | Year, last digit                          | 3                         |
| MONTH               | Month, uppercase                          | 2023-JANUARY-01           |
| Month               | Month, first letter uppercase             | 2023-January-01           |
| month               | Month, lowercase                          | 2023-january-01           |
| MON                 | Month, abbreviation, uppercase (three characters) | JAN, SEP              |
| Mon                 | Month, abbreviation, first letter uppercase | Jan, Sep                |
| mon                 | Month, abbreviation, lowercase            | jan, sep                  |
| MM,mm               | Month, numeric 01-12                      | 2023-01-01                |
| DD,dd               | Day of the month, 01-31                   |                           |
| DAY                 | Day of the week, uppercase                | MONDAY                    |
| Day                 | Day of the week, first letter uppercase   | Monday                    |
| day                 | Day of the week, lowercase                | monday                    |
| DY                  | Day of the week, abbreviation, uppercase  | MON                       |
| Dy                  | Day of the week, abbreviation, first letter uppercase | Mon             |
| dy                  | Day of the week, abbreviation, lowercase  | mon                       |
| DDD                 | Day of the year, 001-366                  |                           |
| D,d                 | Day of the week, numeric, 1-7, Sunday(1) to Saturday(7) |               |
| HH24,hh24           | Hour, 00-23                               | 2023-01-30 23:59:59       |
| hh12,HH12, hh, HH   | Hour, 01-12                               | 2023-01-30 12:59:59PM     |
| MI,mi               | Minute, 00-59                             |                           |
| SS,ss               | Second, 00-59                             |                           |
| MS,ms               | Millisecond, 000-999                      |                           |
| US,us               | Microsecond, 000000-999999                |                           |
| NS,ns               | Nanosecond, 000000000-999999999           |                           |
| TZH,tzh             | Time zone hours                           | 2023-01-30 11:59:59PM +08 |
| TZ,tz               | Time zone hours and minutes               | 2023-01-30 11:59:59PM +08:00 |

**Usage Instructions**:

- In format strings, `MM` and `mm` represent months, and `MI` and `mi` represent minutes.
- The output format for `Month`, `Day`, etc., is left-aligned with spaces added to the right, such as `2023-OCTOBER  -01`, `2023-SEPTEMBER-01`. September has the longest number of letters among the months, so there is no space for September. Weeks are similar.
- When using `ms`, `us`, `ns`, the output of the above three formats only differs in precision, for example, if ts is `1697182085123`, the output for `ms` is `123`, for `us` is `123000`, and for `ns` is `123000000`.
- Content in the time format that does not match the rules will be output directly. If you want to specify parts of the format string that can match rules not to be converted, you can use double quotes, like `to_char(ts, 'yyyy-mm-dd "is formatted by yyyy-mm-dd"')`. If you want to output double quotes, then add a backslash before the double quotes, like `to_char(ts, '\"yyyy-mm-dd\"')` will output `"2023-10-10"`.
- Formats that output numbers, such as `YYYY`, `DD`, uppercase and lowercase have the same meaning, i.e., `yyyy` and `YYYY` are interchangeable.
- If `timezone` is provided, the accepted formats are described in [Supported Timezone Formats](../../10-time/01-timezone.md#supported-timezone-formats).
- If `timezone` is omitted, it uses the current connection timezone.
- For IANA timezone input, the output offset is DST-aware for the target timestamp.
- The precision of the input timestamp is determined by the precision of the table queried; if no table is specified, then the precision is milliseconds.

### TO_TIMESTAMP

```sql
TO_TIMESTAMP(ts_str_literal, format_str_literal)
```

**Function Classification**: Scalar function.

**Function Description**: Converts a string to a timestamp according to the specified format.

**Version**: ver-3.2.2.0

**Return Result Data Type**: TIMESTAMP

**Applicable Fields**: VARCHAR

**Nested Subquery Support**: Applicable to inner and outer queries

**Applicable to**: Tables and supertables

**Supported Formats**: Same as `to_char`

**Usage Instructions**:

- If `ms`, `us`, `ns` are specified at the same time, then the resulting timestamp includes the sum of these three fields. For example, `to_timestamp('2023-10-10 10:10:10.123.000456.000000789', 'yyyy-mm-dd hh:mi:ss.ms.us.ns')` outputs the timestamp corresponding to `2023-10-10 10:10:10.123456789`.
- `MONTH`, `MON`, `DAY`, `DY` and other formats that output numbers have the same meaning in uppercase and lowercase, such as `to_timestamp('2023-JANUARY-01', 'YYYY-month-dd')`, `month` can be replaced with `MONTH` or `Month`.
- If the same field is specified multiple times, the earlier specification will be overridden. For example, `to_timestamp('2023-22-10-10', 'yyyy-yy-MM-dd')`, the output year is `2022`.
- If no timezone is specified, the connection-level timezone is used. If a non-connection timezone is needed, timezone information can be carried in the input datetime string, for example, '2023-10-10 10:10:10+08'.
- If a complete time is not specified, then the default time value is `1970-01-01 00:00:00` in the specified or default timezone, and the unspecified parts use the corresponding parts of this default value. Formats that only specify the year and day without specifying the month and day, like 'yyyy-mm-DDD', are not supported, but 'yyyy-mm-DD' is supported.
- If the format string contains `AM`, `PM`, etc., then the hour must be in 12-hour format, ranging from 01-12.
- `to_timestamp` conversion has a certain tolerance mechanism; even when the format string and timestamp string do not completely correspond, conversion is sometimes possible, like: `to_timestamp('200101/2', 'yyyyMM1/dd')`, the extra 1 in the format string will be discarded. Extra whitespace characters (spaces, tabs, etc.) in the format string and timestamp string will also be automatically ignored. Although fields like `MM` require two digits (with a leading zero if only one digit), in `to_timestamp`, a single digit can also be successfully converted.
- The precision of the output timestamp is the same as the precision of the queried table; if no table is specified, then the output precision is milliseconds. For example, `select to_timestamp('2023-08-1 10:10:10.123456789', 'yyyy-mm-dd hh:mi:ss.ns')` will truncate microseconds and nanoseconds. If a nanosecond table is specified, truncation will not occur, like `select to_timestamp('2023-08-1 10:10:10.123456789', 'yyyy-mm-dd hh:mi:ss.ns') from db_ns.table_ns limit 1`.

## Comparison Functions

### IF

```sql
IF(expr1, expr2, expr3)
```

**Function Classification**: Scalar function.

**Function Description**: If expr1 is true, return expr2, otherwise return expr3.

**Return Data Type**: Depends on the contexts.

**Applicable Fields**: expressions.

**Usage Instructions**:

- Similar to the CASE expressions.

**Example**:

```sql
taos> SELECT IF(1 > 2, 2, 3);
      if(1>2,2,3)      |
========================
                     3 |
Query OK, 1 row(s) in set
```

### IFNULL

```sql
IFNULL(expr1, expr2)
```

**Function Classification**: Scalar function.

**Function Description**: If expr1 is not null, return expr1, otherwise return expr2.

**Return Data Type**: Depends on the contexts.

**Applicable Fields**: expressions.

**Example**:

```sql
taos> SELECT IFNULL(1, 0);
      ifnull(1,0)      |
========================
                    1 |
Query OK, 1 row(s) in set
```

### NVL

**Function Classification**: Scalar function.

`NVL` is a synonym for [IFNULL](#ifnull).

### NULLIF

```sql
NULLIF(expr1, expr2)
```

**Function Classification**: Scalar function.

**Function Description**: If expr1  = expr2, return NULL, otherwise return expr1.

**Return Data Type**: Depends on the contexts.

**Applicable Fields**: expressions.

**Example**:

```sql
taos> SELECT NULLIF(1, 1);
      nullif(1,1)      |
========================
 NULL                  |
Query OK, 1 row(s) in set
```

### NVL2

```sql
NVL2(expr1, expr2, expr3)
```

**Function Classification**: Scalar function.

**Function Description**: If expr1 is not null, return expr2, otherwise return expr1.

**Return Data Type**: Depends on the contexts.

**Applicable Fields**: expressions.

**Example**:

```sql
taos> SELECT NVL2(NULL, 1, 2);
========================
                     2 |
Query OK, 1 row(s) in set
```

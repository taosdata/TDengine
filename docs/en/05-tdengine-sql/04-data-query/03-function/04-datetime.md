---
sidebar_label: Time and Date Functions
title: Time and Date Functions
description: Syntax and usage of time and date functions
---

## Time and Date Functions

Time and date functions operate on timestamp types and are all **scalar functions**.

All functions that return the current time, such as NOW, LOCALTIME, LOCALTIMESTAMP, TODAY, TIMEZONE, CURDATE, CURTIME, CURRENT_TIMESTAMP, and UNIX_TIMESTAMP without arguments, share one statement time (the translation time) in a SQL statement, no matter how many times they appear. SYSDATE is the exception: it reads the clock on every evaluation during execution, so multiple calls in one statement may return different values.

### ADDTIME

```sql
ADDTIME(expr1, expr2)
```

**Function Classification**: Scalar function.

**Function Description**: Adds the time interval `expr2` to the date-time or time value `expr1`.

**Version**: `v3.4.5.0`

**Return Type**: `VARCHAR`. A date-time result is `YYYY-MM-DD HH:MM:SS[.ffffff]`, and a time-only result is `[-]HH:MM:SS[.ffffff]`.

**Applicable Data Types**

- `expr1`: TIMESTAMP, VARCHAR and NCHAR in a date-time, date, or time format, or a numeric type (see Usage).
- `expr2`: VARCHAR and NCHAR in a time format, or a numeric type (see Usage).

**Nested Subquery Support**: Applicable to both inner and outer queries.

**Applicable to**: Tables and supertables.

**Usage**:

- If `expr1` is a date or a date-time, the result is a date-time. If `expr1` is a time, the result is a time that is clipped to `-838:59:59` through `838:59:59`.
- If either argument is NULL, cannot be parsed, or is an invalid date, the function returns NULL. A result whose year is outside `0` through `9999` also returns NULL.
- A numeric `expr2` is read as `[-]HHMMSS[.ffffff]`, not as a number of seconds. `10000` is `01:00:00`, `3600` is `00:36:00`, and `130` is `00:01:30`. To add 3600 seconds, write `'01:00:00'`. A number whose minutes or seconds part is `60` or greater, such as `90`, returns NULL.
- A numeric `expr1` up to `8385959` is read as a time in `HHMMSS`. `YYYYMMDD`, such as `20240101`, is read as a date, and `YYYYMMDDhhmmss`, such as `20240101120000`, is read as a date-time.
- A text `expr2` accepts abbreviated forms: `'1234'` is `00:12:34`, and `'12:34'` is `12:34:00`.
- Text must follow the formats above. Text in any other format, such as one with extra characters or the space-separated `'12 34 56'`, returns NULL.
- A DOUBLE value has about 15 to 16 significant digits. A numeric literal with more than 16 significant digits loses precision before the function receives it. When you need the exact value, write it as a string, such as `'20240101125959.9999995'`.
- The calculation uses the date and time fields in the current connection timezone. A `TIMESTAMP` input is converted to local fields first, and the result is local text that is not converted back to an instant. Therefore a result inside a daylight saving gap, such as `2024-03-10 02:30:00` in `America/New_York`, is returned as is, and two instants in a fall-back overlap can give the same text.
- Text with `Z` is read as UTC, and text with an offset is resolved to an instant before the local fields are taken.

**Example**:

```sql
taos> SELECT ADDTIME('2024-01-01 23:00:00', '02:30:00');
 addtime('2024-01-01 23:00:00', '02:30:00') |
=============================================
 2024-01-02 01:30:00                        |

taos> SELECT ADDTIME('10:00:00', 3600);
   addtime('10:00:00', 3600)    |
=================================
 10:36:00                       |
```

### CURDATE

```sql
CURDATE()
```

**Function Classification**: Scalar function.

**Function Description**: Returns the current date in the current connection timezone, in the `YYYY-MM-DD` format.

**Version**: `v3.4.3.12`

**Return Type**: `VARCHAR`.

**Applicable Data Types**: No arguments.

**Nested Subquery Support**: Applicable to both inner and outer queries.

**Applicable to**: Tables and supertables.

**Usage**:

- No matter how many times it appears in one SQL statement, it uses the same statement time (the translation time).
- The current date is determined in the current connection timezone. See [TIMEZONE](#timezone) for the timezone setting.
- TDengine has no separate date or time data type, so the result is returned as `VARCHAR` text. It cannot be used directly as a `TIMESTAMP`, but it can be passed to other functions as date and time text.

**Example**:

(note: the output depends on the execution time and the connection timezone)

```sql
taos> SELECT curdate();
  curdate()   |
===============
 2026-11-16   |
```

### CURRENT_DATE

```sql
CURRENT_DATE()
CURRENT_DATE
```

**Function Classification**: Scalar function.

Behaves the same as [CURDATE](#curdate), and the parentheses may be omitted. Supported since `v3.4.3.12`.

### CURRENT_TIME

```sql
CURRENT_TIME([fsp])
CURRENT_TIME
```

**Function Classification**: Scalar function.

Behaves the same as [CURTIME](#curtime), and the parentheses may be omitted. Supported since `v3.4.3.12`.

### CURRENT_TIMESTAMP

```sql
CURRENT_TIMESTAMP([fsp])
CURRENT_TIMESTAMP
```

**Function Classification**: Scalar function.

**Function Description**: Returns the statement time (the translation time) as a timestamp, keeping `fsp` fractional-second digits.

**Version**: `v3.4.3.12`

**Return Type**: `TIMESTAMP`.

**Applicable Data Types**

- `fsp`: number of fractional-second digits. It must be an integer constant from `0` through `6`, and the default is `0`.

**Nested Subquery Support**: Applicable to both inner and outer queries.

**Applicable to**: Tables and supertables.

**Usage**:

- The parentheses may be omitted. `CURRENT_TIMESTAMP` is equivalent to `CURRENT_TIMESTAMP(0)`.
- Digits beyond `fsp` are truncated. For example, when `fsp` is `0`, the result is precise to the second. This differs from [NOW](#now), which keeps the full precision.
- The available fractional digits are limited by the database time precision. A millisecond-precision database keeps at most 3 digits. When no table is specified, the precision is milliseconds.
- No matter how many times it appears in one SQL statement, it uses the same statement time (the translation time).
- An `fsp` outside the range, or an `fsp` that is not a constant, raises an error.

**Example**:

(note: the output depends on the execution time and the connection timezone, and the precision is milliseconds)

```sql
taos> SELECT
        current_timestamp,
        current_timestamp(3);
    current_timestamp    |  current_timestamp(3)   |
====================================================
 2026-11-16 18:30:15.000 | 2026-11-16 18:30:15.123 |
```

### CURTIME

```sql
CURTIME([fsp])
```

**Function Classification**: Scalar function.

**Function Description**: Returns the current time in the current connection timezone, in the `HH:MM:SS[.fraction]` format, keeping `fsp` fractional-second digits.

**Version**: `v3.4.3.12`

**Return Type**: `VARCHAR`.

**Applicable Data Types**

- `fsp`: number of fractional-second digits. It must be an integer constant from `0` through `6`, and the default is `0`.

**Nested Subquery Support**: Applicable to both inner and outer queries.

**Applicable to**: Tables and supertables.

**Usage**:

- When `fsp` is `0`, the decimal point and the fractional part are omitted.
- No matter how many times it appears in one SQL statement, it uses the same statement time (the translation time).
- The current time is determined in the current connection timezone.
- An `fsp` outside the range, or an `fsp` that is not a constant, raises an error.
- TDengine has no separate date or time data type, so the result is returned as `VARCHAR` text. It cannot be used directly as a `TIMESTAMP`, but it can be passed to other functions as date and time text.

**Example**:

(note: the output depends on the execution time and the connection timezone)

```sql
taos> SELECT
        curtime(),
        curtime(3);
     curtime()     |    curtime(3)     |
========================================
 18:30:15          | 18:30:15.123      |
```

### DATE

```sql
DATE(expr)
```

**Function Classification**: Scalar function.

**Function Description**: Returns date of the input time expression.

**Version**: ver-3.3.8.0

**Return Type**: VARCHAR.

**Applicable Data Types**: BIGINT, TIMESTAMP types representing timestamps, or VARCHAR, NCHAR types in ISO8601/RFC3339 date-time format.

**Nested Subquery Support**: Applicable to both inner and outer queries.

**Applicable to**: Tables and supertables.

**Usage**:

- The return value is of `yyyy-mm-dd` format.
- If `expr` is NULL, returns NULL.
- If `expr` is of type VARCHAR or NCHAR but does not conform to the ISO8601/RFC3339 standard, returns NULL.
- The precision of the input timestamp is determined by the precision of the table queried; if no table is specified, the precision is milliseconds.
- If the input string carries a timezone, that timezone determines the corresponding absolute instant; otherwise it is parsed in the connection-level timezone. Regardless of whether the input carries a timezone, the returned date is always computed using the connection-level timezone.

**Example**:

(note: the following statements are executed in the UTC+0800 timezone, and the precision is milliseconds)

```sql
taos> SELECT DATE(946656000000);
       date(946656000000)       |
=================================
 2000-01-01                     |
Query OK, 1 row(s) in set

taos> SELECT DATE('2000-01-01 12:00:00.000');
 date('2000-01-01 12:00:00.000') |
==================================
 2000-01-01                      |
Query OK, 1 row(s) in set
```

### TIME

```sql
TIME(expr)
```

**Function Classification**: Scalar function.

**Function Description**: Extracts the time part from a time or datetime expression.

**Version**: ver-3.4.5.0

**Return Type**: VARCHAR.

**Applicable Data Types**: TINYINT, SMALLINT, INT, BIGINT and their unsigned variants, TIMESTAMP types representing timestamps, or VARCHAR, NCHAR types in datetime/time string format.

**Nested Subquery Support**: Applicable to both inner and outer queries.

**Applicable to**: Tables and supertables.

**Usage**:

- The return format is `HH:MM:SS`. When the fractional-second part is non-zero, the return format is `HH:MM:SS.fraction`.
- At most 6 fractional digits (microseconds) are kept, and trailing zeros are omitted. Nanosecond-precision timestamps are truncated to 6 digits for display.
- If `expr` is NULL, returns NULL.
- If `expr` is a VARCHAR or NCHAR value that cannot be parsed as a valid datetime/time string, returns NULL.
- When the input string carries a timezone, that timezone is used to determine the absolute instant. When it does not, the connection timezone is used. The time part is calculated and returned in the connection timezone.
- Unsupported argument types raise an error at planning/compilation time.

**Example**:

(note: the following statements are executed in the UTC+0800 timezone, and the precision is milliseconds)

```sql
taos> SELECT TIME('2020-01-01 12:34:56');
 time('2020-01-01 12:34:56') |
==============================
 12:34:56                    |
Query OK, 1 row(s) in set

taos> SELECT TIME('2020-01-01 12:34:56.123456');
 time('2020-01-01 12:34:56.123456') |
=====================================
 12:34:56.123456                     |
Query OK, 1 row(s) in set

taos> SELECT TIME(NULL);
 time(null) |
=============
 NULL       |
Query OK, 1 row(s) in set
```

### DATE_FORMAT

```sql
DATE_FORMAT(date, format)
```

**Function Classification**: Scalar function.

**Function Description**: Formats the date and time `date` as text using `%` specifiers.

**Version**: `v3.4.3.12`

**Return Type**: `VARCHAR`.

**Applicable Data Types**

- `date`: TIMESTAMP, or VARCHAR and NCHAR in a date and time format.
- `format`: a VARCHAR or NCHAR format string.

**Nested Subquery Support**: Applicable to both inner and outer queries.

**Applicable to**: Tables and supertables.

**Usage**:

- `format` uses `%` specifiers, which are different from the `yyyy-mm-dd` format rules of [TO_CHAR](./05-conversion-and-comparison.md#to_char). The supported specifiers are:

| Specifier | Meaning |
| --- | --- |
| `%a` | Abbreviated English weekday name (`Sun` through `Sat`) |
| `%b` | Abbreviated English month name (`Jan` through `Dec`) |
| `%c` | Month number, not zero-padded (`0` through `12`) |
| `%D` | Day of the month with an English ordinal suffix (`0th`, `1st`, `2nd`, `3rd`, ...) |
| `%d` | Day of the month, two digits (`00` through `31`) |
| `%e` | Day of the month, not zero-padded (`0` through `31`) |
| `%f` | Microseconds, six digits (`000000` through `999999`) |
| `%H` | Hour in 24-hour form, two digits (`00` through `23`) |
| `%h` | Hour in 12-hour form, two digits (`01` through `12`) |
| `%I` | Hour in 12-hour form, two digits (`01` through `12`) |
| `%i` | Minute, two digits (`00` through `59`) |
| `%j` | Day of the year, three digits (`001` through `366`) |
| `%k` | Hour in 24-hour form, not zero-padded (`0` through `23`) |
| `%l` | Hour in 12-hour form, not zero-padded (`1` through `12`) |
| `%M` | Full English month name (`January` through `December`) |
| `%m` | Month, two digits (`00` through `12`) |
| `%p` | `AM` or `PM` |
| `%r` | Time in 12-hour form, `hh:mm:ss` followed by `AM` or `PM` |
| `%S` | Second, two digits (`00` through `59`) |
| `%s` | Second, two digits (`00` through `59`) |
| `%T` | Time in 24-hour form, `hh:mm:ss` |
| `%U` | Week number (`00` through `53`), Sunday as the first day, same as `WEEK` `mode` 0 |
| `%u` | Week number (`00` through `53`), Monday as the first day, same as `WEEK` `mode` 1 |
| `%V` | Week number (`01` through `53`), Sunday as the first day, same as `WEEK` `mode` 2; use with `%X` |
| `%v` | Week number (`01` through `53`), Monday as the first day, same as `WEEK` `mode` 3; use with `%x` |
| `%W` | Full English weekday name (`Sunday` through `Saturday`) |
| `%w` | Weekday number (`0` is Sunday, `6` is Saturday) |
| `%X` | Four-digit year of the week, Sunday as the first day; use with `%V` |
| `%x` | Four-digit year of the week, Monday as the first day; use with `%v` |
| `%Y` | Year, four digits |
| `%y` | Year, two digits |
| `%%` | A literal `%` |

- When `%` is followed by a character that is not in the table above, that character is output as itself. For example, `%q` outputs `q`.
- Weekday and month names are always English.
- An empty `format` string returns NULL.
- When the month is `0`, `%M` and `%b` return NULL. For a zero date such as `0000-00-00`, weekday specifiers such as `%W`, `%a`, and `%w` return NULL.
- If `date` or `format` is NULL, the function returns NULL.
- Text arguments accept the `YYYY-MM-DD[ HH:MM:SS[.ffffff]]` format. Two-digit years are also accepted (`00` through `69` map to 2000 through 2069, and `70` through `99` map to 1970 through 1999), as are separators such as `/`, `^`, and `@`. Fractional seconds with more than six digits are rounded to microseconds.
- Text without a timezone is parsed in the current connection timezone. Text with `Z` or an offset is resolved to an absolute instant first, and then calculated in the current connection timezone. A `TIMESTAMP` input uses the current connection timezone to determine the local date and time.

**Example**:

```sql
taos> SELECT date_format('2009-10-04 22:23:00', '%W %M %Y');
 date_format('2009-10-04 22:23:00', '%W %M %Y') |
=================================================
 Sunday October 2009                            |

taos> SELECT date_format('2024-02-29 23:04:05', '%r');
 date_format('2024-02-29 23:04:05', '%r') |
===========================================
 11:04:05 PM                              |

taos> SELECT date_format('2024-02-29', '%D %j %%');
 date_format('2024-02-29', '%D %j %%') |
========================================
 29th 060 %                            |
```

### DATEDIFF

```sql
DATEDIFF(expr1, expr2)
```

**Function Classification**: Scalar function.

**Function Description**: Returns the number of days between the dates `expr1` and `expr2` (`expr1` - `expr2`). The result may be negative.

**Version**: `v3.4.3.12`

**Return Type**: `BIGINT`.

**Applicable Data Types**

- `expr1`: TIMESTAMP, or VARCHAR and NCHAR in a date and time format.
- `expr2`: TIMESTAMP, or VARCHAR and NCHAR in a date and time format.

**Nested Subquery Support**: Applicable to both inner and outer queries.

**Applicable to**: Tables and supertables.

**Usage**:

- Only the date part is compared. Hours, minutes, and seconds are ignored, so two instants that cross midnight but are less than 24 hours apart still differ by 1 day.
- Unlike [TIMEDIFF](#timediff), `DATEDIFF` does not accept a time unit. The result is always in days.
- If either argument is NULL, cannot be parsed, or is an invalid date (for example, `2023-02-29`), the function returns NULL.
- Text arguments accept the `YYYY-MM-DD[ HH:MM:SS[.ffffff]]` format. Two-digit years are also accepted (`00` through `69` map to 2000 through 2069, and `70` through `99` map to 1970 through 1999), as are separators such as `/`, `^`, and `@`. Fractional seconds with more than six digits are rounded to microseconds.
- Text without a timezone is parsed in the current connection timezone. Text with `Z` or an offset is resolved to an absolute instant first, and then calculated in the current connection timezone. A `TIMESTAMP` input uses the current connection timezone to determine the local date and time.

**Example**:

```sql
taos> SELECT datediff('2007-12-31 23:59:59', '2007-12-30');
 datediff('2007-12-31 23:59:59', '2007-12-30') |
================================================
                                             1 |

taos> SELECT datediff('2010-11-30 23:59:59', '2010-12-31');
 datediff('2010-11-30 23:59:59', '2010-12-31') |
================================================
                                           -31 |
```

### DATE_ADD

```sql
DATE_ADD(date, INTERVAL expr unit)
```

**Function Classification**: Scalar function.

**Function Description**: Adds a time interval to a date or date-time value. Supported single units are `MICROSECOND`, `SECOND`, `MINUTE`, `HOUR`, `DAY`, `WEEK`, `MONTH`, `QUARTER`, and `YEAR`; supported compound units are `SECOND_MICROSECOND`, `MINUTE_MICROSECOND`, `MINUTE_SECOND`, `HOUR_MICROSECOND`, `HOUR_SECOND`, `HOUR_MINUTE`, `DAY_MICROSECOND`, `DAY_SECOND`, `DAY_MINUTE`, `DAY_HOUR`, and `YEAR_MONTH`.

**Version**: `v3.4.5.0`

**Return Type**: TIMESTAMP with the same precision when `date` is TIMESTAMP; `VARCHAR(26)` for date text or NULL.

**Applicable Data Types**

- `date`: TIMESTAMP, VARCHAR or NCHAR in date/date-time format, or NULL.
- `expr`: integer, unsigned integer, FLOAT, DOUBLE, DECIMAL, VARCHAR, NCHAR, or NULL.

**Usage**:

- Only `INTERVAL expr unit` is accepted; `unit` must be a bare keyword (unquoted and case-insensitive).
- Month overflow clamps to the last day of the target month; negative intervals reverse the direction; `TIMESTAMP` uses wall-clock time in the connection timezone.
- Date-only text plus `YEAR`, `QUARTER`, `MONTH`, `WEEK`, `DAY`, or `YEAR_MONTH` returns `YYYY-MM-DD`; otherwise returns `YYYY-MM-DD HH:MM:SS[.ffffff]`.
- Returns NULL when an argument is NULL, a date or interval is invalid, or the result is out of range.

**Example**:

```sql
SELECT DATE_ADD('2024-01-31', INTERVAL 1 MONTH);  -- 2024-02-29
SELECT DATE_ADD('2024-01-01', INTERVAL '1 2' DAY_HOUR);  -- 2024-01-02 02:00:00
```

### DATE_SUB

```sql
DATE_SUB(date, INTERVAL expr unit)
```

**Function Classification**: Scalar function.

**Function Description**: Subtracts a time interval from a date or date-time value. It shares the `INTERVAL` syntax and return type rules with [DATE_ADD](#date_add).

**Version**: `v3.4.5.0`

**Applicable Data Types**: Same as [DATE_ADD](#date_add).

**Usage**:

- Month-end overflow, leap years, negative intervals, and range boundaries follow [DATE_ADD](#date_add).
- Returns NULL when an argument is NULL, a date or interval is invalid, or the result is out of range.

**Example**:

```sql
SELECT DATE_SUB('2024-03-31', INTERVAL 1 MONTH);  -- 2024-02-29
SELECT DATE_SUB('2024-01-01', INTERVAL -1 DAY);   -- 2024-01-02
```

### GET_FORMAT

```sql
GET_FORMAT(DATE|TIME|DATETIME|TIMESTAMP, format_name)
```

**Function Classification**: Scalar function.

**Function Description**: Returns the format string for a date type and region combination. It can be combined with [DATE_FORMAT](#date_format), [STR_TO_DATE](#str_to_date), and [TIME_FORMAT](#time_format).

**Version**: `v3.4.5.0`

**Return Type**: `VARCHAR(17)`.

**Applicable Data Types**

- The first argument must be the bare keyword `DATE`, `TIME`, `DATETIME`, or `TIMESTAMP` (`TIMESTAMP` is equivalent to `DATETIME`).
- The second argument is VARCHAR, NCHAR, or NULL, with the case-insensitive value `USA`, `JIS`, `ISO`, `EUR`, or `INTERNAL`.

**Usage**:

- Returns NULL when the region is NULL or unsupported. Writing the first argument as a string, column, or expression raises a syntax error.
- `DATE` with `ISO` and `JIS` both returns `%Y-%m-%d`; `DATETIME` with `USA` and `EUR` both returns `%Y-%m-%d %H.%i.%s`.

**Example**:

```sql
SELECT GET_FORMAT(DATE, 'USA');  -- %m.%d.%Y
SELECT DATE_FORMAT('2003-10-03', GET_FORMAT(DATE, 'EUR'));  -- 03.10.2003
```

### MAKEDATE

```sql
MAKEDATE(year, dayofyear)
```

**Function Classification**: Scalar function.

**Function Description**: Constructs a date from a year and the day of that year and returns the timestamp for midnight of that date in the connection timezone.

**Version**: `v3.4.5.0`

**Return Type**: `TIMESTAMP`.

**Applicable Data Types**

- `year`, `dayofyear`: integer, unsigned integer, FLOAT, DOUBLE, DECIMAL, or NULL.

**Usage**:

- Valid `year` input is `0` through `9999`; years below 100 are mapped as two-digit years (`00` through `69` map to 2000 through 2069, `70` through `99` map to 1970 through 1999).
- Returns NULL when `dayofyear` is not greater than 0. Values beyond the current year carry into the next year; results after year 9999 return NULL.
- The result is the timestamp for `00:00:00` of that date in the connection timezone; its precision matches the current statement (the database precision when `FROM` is present, or millisecond precision by default without `FROM`).
- When midnight of that date falls into a nonexistent interval created by a DST transition, the first valid instant after the transition is used; for example, in the `America/Sao_Paulo` timezone, `MAKEDATE(2018, 308)` corresponds to `2018-11-04 01:00:00`.
- Returns NULL when the result is outside the representable `TIMESTAMP` range, for example `MAKEDATE(9999, 365)` in a nanosecond-precision database.

**Differences from MySQL 8.0**

- Return type: MySQL returns `DATE`; TDengine has no separate `DATE` type and returns `TIMESTAMP` (midnight in the connection timezone). The client type identifier and numeric context (such as `+0`) do not match MySQL. To get date-only text, use `DATE_FORMAT(MAKEDATE(...), '%Y-%m-%d')`.
- Timezone and precision: MySQL `DATE` carries no timezone and is not limited by timestamp precision; the TDengine `TIMESTAMP` is interpreted and displayed in the connection timezone, and its precision and representable range depend on the database precision.
- Argument types: TDengine accepts numeric types only; text arguments fail with an argument type error at translation time, whereas MySQL performs implicit string/numeric conversion.
- Invalid input and out-of-range results: TDengine returns NULL without per-row warnings; MySQL warning behavior is not emulated.

**Example**:

```sql
SELECT MAKEDATE(2011, 31);   -- 2011-01-31 00:00:00
SELECT MAKEDATE(2011, 366);  -- 2012-01-01 00:00:00
SELECT MAKEDATE(2024, 0);    -- NULL
```

### MAKETIME

```sql
MAKETIME(hour, minute, second)
```

**Function Classification**: Scalar function.

**Function Description**: Constructs a time from hours, minutes, and seconds and returns the timestamp for that time on the base date `1970-01-01` in the connection timezone. `second` may have a fractional part.

**Version**: `v3.4.5.0`

**Return Type**: `TIMESTAMP`.

**Applicable Data Types**

- `hour`, `minute`, `second`: integer, unsigned integer, FLOAT, DOUBLE, DECIMAL, or NULL.

**Usage**:

- Valid `hour` input is `0` through `23`; negative values or values greater than 23 are not accepted. Valid `minute` input is `0` through `59`, and the integer part of `second` must be in `0` through `59` (`60` or greater is out of range); out-of-range input returns NULL.
- The result is the timestamp for `1970-01-01 hour:minute:second` in the connection timezone; its precision matches the current statement (the database precision when `FROM` is present, or millisecond precision by default without `FROM`).
- Fractional seconds are rounded to microseconds: the first six decimal digits are kept, and a seventh digit of 5 or greater rounds up. When the rounded second reaches `60`, it carries into minutes; when minutes reach `60`, they carry into hours. `23:59:59.9999995` carries into the next day and returns `1970-01-02 00:00:00`. For example, `MAKETIME(12, 15, 59.9999995)` returns `1970-01-01 12:16:00`.
- When the midnight of the base date or the resulting time falls into a nonexistent interval created by a DST transition, the first valid instant after the transition is used. Displayed results depend on the connection timezone.

**Differences from MySQL 8.0**

- Return type and value range: MySQL returns `TIME`, which supports negative values and durations up to `838:59:59`; TDengine has no separate `TIME` type and returns `TIMESTAMP` based on `1970-01-01` in the connection timezone, so only `00:00:00` through `23:59:59.999999` are accepted and negative hours or hours greater than 23 return NULL. To obtain `HH:MM:SS` text, use `TIME_FORMAT(MAKETIME(...), '%H:%i:%s.%f')` or `DATE_FORMAT(MAKETIME(...), '%H:%i:%s')`.
- Fractional second display: `TIMESTAMP` is displayed according to the database precision and client display rules; MySQL may display a different number of digits depending on the input scale or the `TIME` precision.
- Argument types: TDengine accepts numeric types only; text arguments fail with an argument type error at translation time, whereas MySQL performs implicit string/numeric conversion.
- Out-of-range and rounding: TDengine returns NULL without per-row warnings; MySQL produces a warning.

**Example**:

```sql
SELECT MAKETIME(12, 15, 30.5);  -- 1970-01-01 12:15:30.500000
SELECT MAKETIME(1, 2, 3);       -- 1970-01-01 01:02:03
SELECT MAKETIME(24, 0, 0);      -- NULL
```

### ADDDATE

```sql
ADDDATE(date, INTERVAL expr unit)
ADDDATE(date, days)
```

**Function Classification**: Scalar function.

**Function Description**: The `INTERVAL` form is equivalent to [DATE_ADD](#date_add). The `days` form adds the given number of days and accepts negative values.

**Version**: `v3.4.5.1`

**Return Type**: Same as [DATE_ADD](#date_add).

**Applicable Data Types**: The rules for `date` and `days`/`expr` are the same as for [DATE_ADD](#date_add).

**Usage**:

- `ADDDATE(date, days)` is equivalent to `ADDDATE(date, INTERVAL days DAY)`; a negative `days` subtracts days.
- NULL handling, date validity, interval units, and output format follow [DATE_ADD](#date_add).

**Example**:

```sql
SELECT ADDDATE('2008-01-02', INTERVAL 31 DAY);    -- 2008-02-02
SELECT ADDDATE('2008-01-02', 31);                 -- 2008-02-02
SELECT ADDDATE('2009-01-30', INTERVAL 1 MONTH);   -- 2009-02-28
SELECT ADDDATE('2024-03-01', -1);                 -- 2024-02-29
```

### SUBDATE

```sql
SUBDATE(date, INTERVAL expr unit)
SUBDATE(date, days)
```

**Function Classification**: Scalar function.

**Function Description**: The `INTERVAL` form is equivalent to [DATE_SUB](#date_sub); the `days` form subtracts a number of days and supports negative values.

**Version**: `v3.4.5.0`

**Return Type**: Same as [DATE_ADD](#date_add).

**Applicable Data Types**: `date`, `days`, and `expr` follow [DATE_ADD](#date_add).

**Usage**:

- `SUBDATE(date, days)` is equivalent to `SUBDATE(date, INTERVAL days DAY)`; negative `days` adds days.
- NULL handling, date validity, interval units, and output format follow [DATE_ADD](#date_add).

**Example**:

```sql
SELECT SUBDATE('2024-03-01', 1);                  -- 2024-02-29
SELECT SUBDATE('2024-03-01', -1);                 -- 2024-03-02
SELECT SUBDATE('2024-03-31', INTERVAL 1 MONTH);   -- 2024-02-29
```

### TIME_FORMAT

```sql
TIME_FORMAT(time, format)
```

**Function Classification**: Scalar function.

**Function Description**: Formats a time value using `%` specifiers, similar to [DATE_FORMAT](#date_format), but supporting only hour, minute, second, and microsecond specifiers.

**Version**: `v3.4.5.0`

**Return Type**: `VARCHAR`, with width estimated from the format string.

**Applicable Data Types**

- `time`: TIMESTAMP, VARCHAR or NCHAR in time, date, or date-time format, or NULL.
- `format`: VARCHAR, NCHAR, or NULL.

**Usage**:

- Supported specifiers: `%f`, `%H`, `%k`, `%h`, `%I`, `%l`, `%i`, `%p`, `%r`, `%S`, `%s`, `%T`, and `%%`.
- Hours may exceed 23; `%h`, `%I`, `%l`, `%p`, and `%r` use `hour % 24`; negative times are prefixed with `-`.
- Date specifiers follow MySQL's zero date-field behavior for time values: `%Y` outputs `0000`, `%y`, `%m`, and `%d` output `00`, `%c` and `%e` output `0`; `%M`, `%b`, `%W`, `%a`, `%D`, `%j`, `%U`, `%u`, `%V`, `%v`, `%X`, `%x`, and `%w` make the result NULL.
- Unknown specifiers output the character itself; an empty format string or any NULL argument returns NULL.

**Example**:

```sql
SELECT TIME_FORMAT('12:34:56', '%H:%i:%s');  -- 12:34:56
SELECT TIME_FORMAT('100:00:00', '%H %h %p'); -- 100 04 AM
```

### SEC_TO_TIME

```sql
SEC_TO_TIME(seconds)
```

**Function Classification**: Scalar function.

**Function Description**: Converts `seconds` to a `[-]HH:MM:SS[.ffffff]` time value, following [MySQL 8.0 SEC_TO_TIME](https://dev.mysql.com/doc/refman/8.0/en/date-and-time-functions.html#function_sec-to-time).

**Version**: `v3.4.5.0`

**Return Type**: `VARCHAR`, with a maximum content width of 17 bytes (`-838:59:59.ffffff`).

**Applicable Data Types**

- `seconds`: numeric types (integer, FLOAT, DOUBLE, DECIMAL), VARCHAR, NCHAR, or NULL.

**Usage**:

- Numeric values are read in decimal; text values follow MySQL's string-to-number prefix rules (leading whitespace and an optional sign are accepted, trailing characters are ignored). Text without any digit returns NULL.
- Fractional seconds are rounded half away from zero to 6-digit microseconds; a carry may advance seconds or minutes. A zero result is always `00:00:00`, never `-00:00:00`.
- Hours may exceed 23; the result range is `-838:59:59` to `838:59:59`. Values outside the range after rounding clip to the same-sign boundary with microseconds cleared, without per-row warnings.
- TDengine has no separate `TIME` type and returns a string; numeric context (such as `SEC_TO_TIME(2378) + 0`) and client type metadata are not guaranteed to match MySQL.
- The result is independent of the connection time zone and database precision. NULL or unparsable input returns NULL.

**Example**:

```sql
SELECT SEC_TO_TIME(2378);                    -- 00:39:38
SELECT SEC_TO_TIME(-2378);                   -- -00:39:38
SELECT SEC_TO_TIME(86400);                   -- 24:00:00
SELECT SEC_TO_TIME(2378.5);                  -- 00:39:38.500000
SELECT SEC_TO_TIME(3020400);                 -- 838:59:59
SELECT SEC_TO_TIME(NULL);                    -- NULL
SELECT SEC_TO_TIME(' 2378abc');              -- 00:39:38
SELECT TIME_FORMAT(SEC_TO_TIME(2378.5), '%H:%i:%s.%f');  -- 00:39:38.500000
```

### DAY

```sql
DAY(date)
```

**Function Classification**: Scalar function.

**Function Description**: Returns the day of the month.

**Version**: `v3.4.3.12`

**Return Type**: `BIGINT`.

**Applicable Data Types**: TIMESTAMP, or VARCHAR and NCHAR in a date and time format.

**Nested Subquery Support**: Applicable to both inner and outer queries.

**Applicable to**: Tables and supertables.

**Usage**:

- For a valid date, the result is from `1` through `31`. A date whose day is `0`, such as `0000-00-00`, returns `0`.
- If `date` is NULL, cannot be parsed, or is an invalid date (for example, `2023-02-29`), the function returns NULL.
- Text arguments accept the `YYYY-MM-DD[ HH:MM:SS[.ffffff]]` format. Two-digit years are also accepted (`00` through `69` map to 2000 through 2069, and `70` through `99` map to 1970 through 1999), as are separators such as `/`, `^`, and `@`. Fractional seconds with more than six digits are rounded to microseconds.
- Text without a timezone is parsed in the current connection timezone. Text with `Z` or an offset is resolved to an absolute instant first, and then calculated in the current connection timezone. A `TIMESTAMP` input uses the current connection timezone to determine the local date and time.

**Example**:

```sql
taos> SELECT day('2024-02-29');
   day('2024-02-29')   |
========================
                    29 |
```

### DAYNAME

```sql
DAYNAME(date)
```

**Function Classification**: Scalar function.

**Function Description**: Returns the full English weekday name of the date.

**Version**: `v3.4.3.12`

**Return Type**: `VARCHAR`.

**Applicable Data Types**: TIMESTAMP, or VARCHAR and NCHAR in a date and time format.

**Nested Subquery Support**: Applicable to both inner and outer queries.

**Applicable to**: Tables and supertables.

**Usage**:

- The result is one of `Sunday` through `Saturday`, always in English.
- If `date` is NULL, cannot be parsed, or is an invalid date (for example, `2023-02-29`), the function returns NULL.
- Text arguments accept the `YYYY-MM-DD[ HH:MM:SS[.ffffff]]` format. Two-digit years are also accepted (`00` through `69` map to 2000 through 2069, and `70` through `99` map to 1970 through 1999), as are separators such as `/`, `^`, and `@`. Fractional seconds with more than six digits are rounded to microseconds.
- Text without a timezone is parsed in the current connection timezone. Text with `Z` or an offset is resolved to an absolute instant first, and then calculated in the current connection timezone. A `TIMESTAMP` input uses the current connection timezone to determine the local date and time.

**Example**:

```sql
taos> SELECT dayname('2024-02-29');
 dayname('2024-02-29') |
========================
 Thursday              |
```

### DAYOFMONTH

```sql
DAYOFMONTH(date)
```

**Function Classification**: Scalar function.

Behaves the same as [DAY](#day). Supported since `v3.4.3.12`.

### DAYOFWEEK

```sql
DAYOFWEEK(expr)
```

**Function Classification**: Scalar function.

**Function Description**: Returns the weekday of the input date.

**Version**: ver-3.3.3.0

**Return Type**: BIGINT.

**Applicable Data Types**: BIGINT, TIMESTAMP types representing timestamps, or VARCHAR, NCHAR types in ISO8601/RFC3339 date-time format.

**Nested Subquery Support**: Applicable to both inner and outer queries.

**Applicable to**: Tables and supertables.

**Usage**:

- Return value 1 represents Sunday, 2 represents Monday ... 7 represents Saturday.
- If `expr` is NULL, returns NULL.
- The precision of the input timestamp is determined by the precision of the table queried; if no table is specified, the precision is milliseconds.
- For a BIGINT or TIMESTAMP input representing a fixed instant, the local calendar date is determined in the current connection timezone before computing; for a string input, a carried timezone only determines the corresponding absolute instant, while a timezone-less string is parsed in the connection timezone and the result is timezone-independent. Regardless of whether the input carries a timezone, the local calendar date is always determined in the connection-level timezone before computing.

**Example**:

```sql
taos> SELECT DAYOFWEEK('2000-01-01');
 dayofweek('2000-01-01') |
==========================
                       7 |
Query OK, 1 row(s) in set
```

### DAYOFYEAR

```sql
DAYOFYEAR(date)
```

**Function Classification**: Scalar function.

**Function Description**: Returns the day of the year.

**Version**: `v3.4.3.12`

**Return Type**: `BIGINT`.

**Applicable Data Types**: TIMESTAMP, or VARCHAR and NCHAR in a date and time format.

**Nested Subquery Support**: Applicable to both inner and outer queries.

**Applicable to**: Tables and supertables.

**Usage**:

- The result is from `1` through `366`.
- If `date` is NULL, cannot be parsed, or is an invalid date (for example, `2023-02-29`), the function returns NULL.
- Text arguments accept the `YYYY-MM-DD[ HH:MM:SS[.ffffff]]` format. Two-digit years are also accepted (`00` through `69` map to 2000 through 2069, and `70` through `99` map to 1970 through 1999), as are separators such as `/`, `^`, and `@`. Fractional seconds with more than six digits are rounded to microseconds.
- Text without a timezone is parsed in the current connection timezone. Text with `Z` or an offset is resolved to an absolute instant first, and then calculated in the current connection timezone. A `TIMESTAMP` input uses the current connection timezone to determine the local date and time.

**Example**:

```sql
taos> SELECT dayofyear('2024-02-29');
 dayofyear('2024-02-29') |
==========================
                      60 |
```

### EXTRACT

```sql
EXTRACT(unit FROM date)
```

**Function Classification**: Scalar function.

**Function Description**: Extracts one field, or a combination of fields, from a date and time according to `unit`.

**Version**: `v3.4.3.12`

**Return Type**: `BIGINT`.

**Applicable Data Types**

- `unit`: a time-unit keyword. See Usage for the values.
- `date`: TIMESTAMP, or VARCHAR and NCHAR in a date and time format. Time text in the `[-]HH:MM:SS[.ffffff]` format is also accepted.

**Nested Subquery Support**: Applicable to both inner and outer queries.

**Applicable to**: Tables and supertables.

**Usage**:

- `unit` is a keyword. Do not quote it, and it is not case-sensitive. The supported units are:

| `unit` | Field extracted | Result for `'2019-07-02 01:02:03.123456'` |
| --- | --- | --- |
| `MICROSECOND` | Microseconds | `123456` |
| `SECOND` | Seconds | `3` |
| `MINUTE` | Minutes | `2` |
| `HOUR` | Hours | `1` |
| `DAY` | Day of the month | `2` |
| `WEEK` | Week number, using the same rules as `WEEK(date, 0)` | `26` |
| `MONTH` | Month | `7` |
| `QUARTER` | Quarter | `3` |
| `YEAR` | Year | `2019` |
| `SECOND_MICROSECOND` | Seconds and microseconds | `3123456` |
| `MINUTE_MICROSECOND` | Minutes, seconds, and microseconds | `203123456` |
| `MINUTE_SECOND` | Minutes and seconds | `203` |
| `HOUR_MICROSECOND` | Hours, minutes, seconds, and microseconds | `10203123456` |
| `HOUR_SECOND` | Hours, minutes, and seconds | `10203` |
| `HOUR_MINUTE` | Hours and minutes | `102` |
| `DAY_MICROSECOND` | Day, hours, minutes, seconds, and microseconds | `2010203123456` |
| `DAY_SECOND` | Day, hours, minutes, and seconds | `2010203` |
| `DAY_MINUTE` | Day, hours, and minutes | `20102` |
| `DAY_HOUR` | Day and hours | `201` |
| `YEAR_MONTH` | Year and month | `201907` |

- A composite unit concatenates the fields by their decimal widths. For example, the minutes in `HOUR_MINUTE` take two digits.
- When `date` is date-only text, the hour, minute, second, and microsecond are treated as `0`. When it is time-only text, date units such as `DAY`, `WEEK`, `MONTH`, `QUARTER`, `YEAR`, and `YEAR_MONTH` return NULL.
- Negative time text is concatenated as a negative value. For example, `EXTRACT(HOUR_MINUTE FROM '-25:34:56')` returns `-2534`. See [HOUR](#hour) for the range of time text.
- A `unit` that is not in the table raises an error. If `date` is NULL or invalid, the function returns NULL.
- Text arguments accept the `YYYY-MM-DD[ HH:MM:SS[.ffffff]]` format. Two-digit years are also accepted (`00` through `69` map to 2000 through 2069, and `70` through `99` map to 1970 through 1999), as are separators such as `/`, `^`, and `@`. Fractional seconds with more than six digits are rounded to microseconds.
- Text without a timezone is parsed in the current connection timezone. Text with `Z` or an offset is resolved to an absolute instant first, and then calculated in the current connection timezone. A `TIMESTAMP` input uses the current connection timezone to determine the local date and time.

**Example**:

```sql
taos> SELECT extract(year_month FROM '2019-07-02 01:02:03');
 extract(year_month from '2019-07-02 01:02:03') |
=================================================
                                         201907 |

taos> SELECT extract(day_minute FROM '2019-07-02 01:02:03');
 extract(day_minute from '2019-07-02 01:02:03') |
=================================================
                                          20102 |
```

### FROM_DAYS

```sql
FROM_DAYS(N)
```

**Function Classification**: Scalar function.

**Function Description**: Converts the day number `N` to a date in the `YYYY-MM-DD` format. This is the inverse of [TO_DAYS](#to_days).

**Version**: `v3.4.3.12`

**Return Type**: `VARCHAR`.

**Applicable Data Types**: Numeric types: integers, floating-point numbers, and DECIMAL.

**Nested Subquery Support**: Applicable to both inner and outer queries.

**Applicable to**: Tables and supertables.

**Usage**:

- The day number is counted from year 0.
- A fractional `N` is rounded to an integer.
- TDengine has no separate date or time data type, so the result is returned as `VARCHAR` text. It cannot be used directly as a `TIMESTAMP`, but it can be passed to other functions as date and time text.
- For `N` from `1` to `365`, the function returns `0000-01-01` to `0000-12-31` (year 0 is not a leap year, consistent with MySQL 9.7.4). `366` corresponds to `0001-01-01`. When the rounded `N` is less than `1`, it returns NULL (for example, `FROM_DAYS(0)`, `FROM_DAYS(-1)` and `FROM_DAYS(0.4)` return NULL, while `FROM_DAYS(0.5)` rounds away from zero and returns `0000-01-01`). The largest supported value is `3652424` (`9999-12-31`); a larger value returns NULL.
- If `N` is NULL, the function returns NULL.

**Example**:

```sql
taos> SELECT from_days(730669);
 from_days(730669) |
====================
 2000-07-03        |

taos> SELECT from_days(365);
 from_days(365) |
=================
 0000-12-31     |
```

### FROM_UNIXTIME

```sql
FROM_UNIXTIME(unix_timestamp [, format])
```

**Function Classification**: Scalar function.

**Function Description**: Converts a Unix timestamp in seconds to date and time text in the current connection timezone.

**Version**: `v3.4.3.12`

**Return Type**: `VARCHAR`.

**Applicable Data Types**

- `unix_timestamp`: a numeric value (integer, floating-point number, or DECIMAL), in seconds. It may include a fraction.
- `format`: a VARCHAR or NCHAR format string. The specifiers are the same as [DATE_FORMAT](#date_format).

**Nested Subquery Support**: Applicable to both inner and outer queries.

**Applicable to**: Tables and supertables.

**Usage**:

- When `format` is omitted, the result is `YYYY-MM-DD HH:MM:SS`. When `unix_timestamp` has a fraction, six fractional-second digits are appended.
- The unit of `unix_timestamp` is always seconds. A 13-digit millisecond timestamp is not interpreted as milliseconds. Divide it by 1000 first.
- A negative `unix_timestamp`, or one outside the supported range, returns NULL.
- An empty `format` string returns NULL.
- If either argument is NULL, the function returns NULL.
- TDengine has no separate date or time data type, so the result is returned as `VARCHAR` text. It cannot be used directly as a `TIMESTAMP`, but it can be passed to other functions as date and time text.

**Example**:

(note: the statements in this example are executed in the UTC timezone)

```sql
taos> SELECT from_unixtime(0);
       from_unixtime(0)       |
===============================
 1970-01-01 00:00:00          |

taos> SELECT from_unixtime(1.123456);
   from_unixtime(1.123456)    |
===============================
 1970-01-01 00:00:01.123456   |

taos> SELECT from_unixtime(1, '%Y-%m-%d %H:%i:%s');
 from_unixtime(1, '%Y-%m-%d %H:%i:%s') |
========================================
 1970-01-01 00:00:01                   |
```

### HOUR

```sql
HOUR(time)
```

**Function Classification**: Scalar function.

**Function Description**: Returns the hour part of the time.

**Version**: `v3.4.3.12`

**Return Type**: `BIGINT`.

**Applicable Data Types**: TIMESTAMP, or VARCHAR and NCHAR in a date and time format. Time text in the `[-]HH:MM:SS[.ffffff]` and `[-]D HH:MM:SS[.ffffff]` formats is also accepted.

**Nested Subquery Support**: Applicable to both inner and outer queries.

**Applicable to**: Tables and supertables.

**Usage**:

- For a date and time input, the result is from `0` through `23`. The hour in time text may be greater than 23. For example, `HOUR('272:59:59')` returns `272`.
- Negative time text returns the absolute value of the hour.
- Legal time text outside `-838:59:59` through `838:59:59` is clipped to the boundary with the same sign, and the microseconds are set to `0`. For example, `839:00:00` is treated as `838:59:59`.
- A minute or second greater than `59` is invalid and returns NULL. It is not clipped.
- When the input is date-only text, the hour, minute, second, and microsecond are treated as `0`. For example, `MINUTE('2024-02-29')` returns `0`.
- If `time` is NULL or invalid, the function returns NULL.
- Text arguments accept the `YYYY-MM-DD[ HH:MM:SS[.ffffff]]` format. Two-digit years are also accepted (`00` through `69` map to 2000 through 2069, and `70` through `99` map to 1970 through 1999), as are separators such as `/`, `^`, and `@`. Fractional seconds with more than six digits are rounded to microseconds.
- Text without a timezone is parsed in the current connection timezone. Text with `Z` or an offset is resolved to an absolute instant first, and then calculated in the current connection timezone. A `TIMESTAMP` input uses the current connection timezone to determine the local date and time.

**Example**:

```sql
taos> SELECT hour('10:05:03');
   hour('10:05:03')    |
========================
                    10 |

taos> SELECT hour('272:59:59');
   hour('272:59:59')   |
========================
                   272 |

taos> SELECT hour('839:00:00');
   hour('839:00:00')   |
========================
                   838 |
```

### LOCALTIME

```sql
LOCALTIME([fsp])
LOCALTIME
```

**Function Classification**: Scalar function.

**Function Description**: Synonym of [NOW](#now). Returns the current timestamp in the current connection timezone, truncated to `fsp` fractional-second digits when given.

**Version**: `v3.4.5.0`

**Return Type**: `TIMESTAMP`.

**Applicable Data Types**

- `fsp`: optional number of fractional-second digits. It must be an integer constant from `0` through `6`. When omitted, the value is not truncated and every digit allowed by the statement precision is kept.

**Nested Subquery Support**: Applicable to both inner and outer queries.

**Applicable to**: Tables and supertables.

**Usage**:

- Behave the same as `NOW([fsp])` and share the same statement time: no matter how many times it appears in one statement, or how it is mixed with `NOW`, the no-argument forms return exactly the same value.
- The parentheses may be omitted, as in `LOCALTIME`.
- When `fsp` is given the value is truncated, never rounded. The displayed precision of the result column always equals the statement precision (the database precision when `FROM` is present, the default millisecond precision when no `FROM` is used). `fsp` never raises the column precision, so in a millisecond-precision database `LOCALTIME(4)` through `LOCALTIME(6)` return the same value as `LOCALTIME(3)`.
- An `fsp` outside `0` through `6`, an `fsp` that is not an integer constant, or more than one argument raises an error.
- The displayed value follows the current connection timezone.

**Example**:

(note: the output depends on the execution time and the connection timezone, and the precision is microseconds)

```sql
taos> SELECT LOCALTIME(), LOCALTIME(3), NOW();
      localtime()       |   localtime(3)    |       now()       |
==================================================================
 2026-11-26 18:12:53.123456 | 2026-11-26 18:12:53.123000 | 2026-11-26 18:12:53.123456 |
```

### LOCALTIMESTAMP

```sql
LOCALTIMESTAMP([fsp])
LOCALTIMESTAMP
```

**Function Classification**: Scalar function.

Behaves exactly the same as [LOCALTIME](#localtime) and is another synonym of [NOW](#now); the parentheses may be omitted.

### MICROSECOND

```sql
MICROSECOND(expr)
```

**Function Classification**: Scalar function.

**Function Description**: Returns the microsecond part of the time.

**Version**: `v3.4.3.12`

**Return Type**: `BIGINT`.

**Applicable Data Types**: TIMESTAMP, or VARCHAR and NCHAR in a date and time format. Time text in the `[-]HH:MM:SS[.ffffff]` and `[-]D HH:MM:SS[.ffffff]` formats is also accepted.

**Nested Subquery Support**: Applicable to both inner and outer queries.

**Applicable to**: Tables and supertables.

**Usage**:

- The result is from `0` through `999999`.
- The fractional seconds of a TIMESTAMP input are limited by the database precision. A millisecond-precision database returns a multiple of 1000. A nanosecond-precision database is truncated to microseconds.
- Legal time text outside `-838:59:59` through `838:59:59` is clipped to the boundary with the same sign, and the microseconds are set to `0`. For example, `839:00:00` is treated as `838:59:59`.
- A minute or second greater than `59` is invalid and returns NULL. It is not clipped.
- When the input is date-only text, the hour, minute, second, and microsecond are treated as `0`. For example, `MINUTE('2024-02-29')` returns `0`.
- If `expr` is NULL or invalid, the function returns NULL.
- Text arguments accept the `YYYY-MM-DD[ HH:MM:SS[.ffffff]]` format. Two-digit years are also accepted (`00` through `69` map to 2000 through 2069, and `70` through `99` map to 1970 through 1999), as are separators such as `/`, `^`, and `@`. Fractional seconds with more than six digits are rounded to microseconds.
- Text without a timezone is parsed in the current connection timezone. Text with `Z` or an offset is resolved to an absolute instant first, and then calculated in the current connection timezone. A `TIMESTAMP` input uses the current connection timezone to determine the local date and time.

**Example**:

```sql
taos> SELECT microsecond('12:00:00.123456');
 microsecond('12:00:00.123456') |
=================================
                         123456 |

taos> SELECT microsecond('2019-12-31 23:59:59.000010');
 microsecond('2019-12-31 23:59:59.000010') |
============================================
                                        10 |
```

### LAST_DAY

```sql
LAST_DAY(date)
```

**Function Classification**: Scalar function.

**Function Description**: Returns the last day of the month for the input date.

**Version**: `v3.4.5.0`

**Return Type**: `VARCHAR`, always in the `YYYY-MM-DD` format.

**Applicable Data Types**: TIMESTAMP, or VARCHAR and NCHAR in a date and time format.

**Nested Subquery Support**: Applicable to both inner and outer queries.

**Applicable to**: Tables and supertables.

**Usage**:

- Only the year and month of the input date are used; the day and the hour, minute, and second are ignored.
- Leap-year February follows the Gregorian calendar rule: a leap year returns day `29`, otherwise day `28`. For example, `LAST_DAY('2024-02-10')` returns `2024-02-29`, and `LAST_DAY('2023-02-10')` returns `2023-02-28`.
- If `date` is NULL or an invalid calendar date, the function returns NULL.
- Text arguments accept the `YYYY-MM-DD[ HH:MM:SS[.ffffff]]` format. Text without a timezone is parsed in the current connection timezone. A `TIMESTAMP` input uses the current connection timezone to determine the local date first.

**Example**:

```sql
taos> SELECT LAST_DAY('2003-02-03');
 last_day('2003-02-03') |
=========================
 2003-02-28             |
Query OK, 1 row(s) in set

taos> SELECT LAST_DAY('2004-02-11');
 last_day('2004-02-11') |
=========================
 2004-02-29             |
Query OK, 1 row(s) in set
```

### MINUTE

```sql
MINUTE(time)
```

**Function Classification**: Scalar function.

**Function Description**: Returns the minute part of the time.

**Version**: `v3.4.3.12`

**Return Type**: `BIGINT`.

**Applicable Data Types**: TIMESTAMP, or VARCHAR and NCHAR in a date and time format. Time text in the `[-]HH:MM:SS[.ffffff]` and `[-]D HH:MM:SS[.ffffff]` formats is also accepted.

**Nested Subquery Support**: Applicable to both inner and outer queries.

**Applicable to**: Tables and supertables.

**Usage**:

- The result is from `0` through `59`.
- Legal time text outside `-838:59:59` through `838:59:59` is clipped to the boundary with the same sign, and the microseconds are set to `0`. For example, `839:00:00` is treated as `838:59:59`.
- A minute or second greater than `59` is invalid and returns NULL. It is not clipped.
- When the input is date-only text, the hour, minute, second, and microsecond are treated as `0`. For example, `MINUTE('2024-02-29')` returns `0`.
- If `time` is NULL or invalid, the function returns NULL.
- Text arguments accept the `YYYY-MM-DD[ HH:MM:SS[.ffffff]]` format. Two-digit years are also accepted (`00` through `69` map to 2000 through 2069, and `70` through `99` map to 1970 through 1999), as are separators such as `/`, `^`, and `@`. Fractional seconds with more than six digits are rounded to microseconds.
- Text without a timezone is parsed in the current connection timezone. Text with `Z` or an offset is resolved to an absolute instant first, and then calculated in the current connection timezone. A `TIMESTAMP` input uses the current connection timezone to determine the local date and time.

**Example**:

```sql
taos> SELECT minute('10:05:03');
  minute('10:05:03')   |
========================
                     5 |

taos> SELECT minute('839:00:00');
  minute('839:00:00')  |
========================
                    59 |
```

### MONTH

```sql
MONTH(date)
```

**Function Classification**: Scalar function.

**Function Description**: Returns the month of the date.

**Version**: `v3.4.3.12`

**Return Type**: `BIGINT`.

**Applicable Data Types**: TIMESTAMP, or VARCHAR and NCHAR in a date and time format.

**Nested Subquery Support**: Applicable to both inner and outer queries.

**Applicable to**: Tables and supertables.

**Usage**:

- For a valid date, the result is from `1` through `12`. A date whose month is `0`, such as `0000-00-00`, returns `0`.
- If `date` is NULL, cannot be parsed, or is an invalid date (for example, `2023-02-29`), the function returns NULL.
- Text arguments accept the `YYYY-MM-DD[ HH:MM:SS[.ffffff]]` format. Two-digit years are also accepted (`00` through `69` map to 2000 through 2069, and `70` through `99` map to 1970 through 1999), as are separators such as `/`, `^`, and `@`. Fractional seconds with more than six digits are rounded to microseconds.
- Text without a timezone is parsed in the current connection timezone. Text with `Z` or an offset is resolved to an absolute instant first, and then calculated in the current connection timezone. A `TIMESTAMP` input uses the current connection timezone to determine the local date and time.

**Example**:

```sql
taos> SELECT month('2008-02-03');
  month('2008-02-03')  |
========================
                     2 |
```

### MONTHNAME

```sql
MONTHNAME(date)
```

**Function Classification**: Scalar function.

**Function Description**: Returns the full English month name of the date.

**Version**: `v3.4.3.12`

**Return Type**: `VARCHAR`.

**Applicable Data Types**: TIMESTAMP, or VARCHAR and NCHAR in a date and time format.

**Nested Subquery Support**: Applicable to both inner and outer queries.

**Applicable to**: Tables and supertables.

**Usage**:

- The result is one of `January` through `December`, always in English.
- If `date` is NULL, cannot be parsed, or is an invalid date (for example, `2023-02-29`), the function returns NULL.
- Text arguments accept the `YYYY-MM-DD[ HH:MM:SS[.ffffff]]` format. Two-digit years are also accepted (`00` through `69` map to 2000 through 2069, and `70` through `99` map to 1970 through 1999), as are separators such as `/`, `^`, and `@`. Fractional seconds with more than six digits are rounded to microseconds.
- Text without a timezone is parsed in the current connection timezone. Text with `Z` or an offset is resolved to an absolute instant first, and then calculated in the current connection timezone. A `TIMESTAMP` input uses the current connection timezone to determine the local date and time.

**Example**:

```sql
taos> SELECT monthname('2008-02-03');
 monthname('2008-02-03') |
==========================
 February                |
```

### NOW

```sql
NOW([fsp])
NOW()
NOW
```

**Function Classification**: Scalar function.

**Function Description**: Returns the statement time (the translation time) as a timestamp, truncated to `fsp` fractional-second digits when given.

**Version**: The no-argument forms have been supported since early versions; the `fsp` argument is supported since `v3.4.5.0`.

**Return Result Data Type**: TIMESTAMP.

**Applicable Data Types**

- `fsp`: optional number of fractional-second digits. It must be an integer constant from `0` through `6`. When omitted, the value is not truncated and every digit allowed by the statement precision is kept.

**Applicable Fields**: When used in WHERE or INSERT statements, it can only be applied to fields of TIMESTAMP type.

**Applicable to**: Tables and supertables.

**Nested Subquery Support**: Applicable to both inner and outer queries.

**Usage Instructions**:

- Supports time addition and subtraction operations, such as NOW() + 1s. Supported time units are listed in [Time Units](../../01-datatype.md#time-units) (milliseconds through weeks only).
- The precision of the returned timestamp is consistent with the time precision set in the current DATABASE.
- The no-argument forms (`NOW()`, `NOW`) are equivalent to `LOCALTIME` and `LOCALTIMESTAMP` and keep every fractional digit allowed by the statement precision. When `fsp` is given, the value is truncated to `fsp` fractional digits and the following digits become `0`.
- The displayed precision of the result column always equals the statement precision (the database precision when `FROM` is present, the default millisecond precision when no `FROM` is used). `fsp` only truncates and never raises the column precision, so in a millisecond-precision database (or a query without `FROM`) `NOW(4)` through `NOW(6)` return the same value as `NOW(3)`.
- `NOW()` and `NOW(0)` differ whenever fractional seconds exist: `NOW(0)` is `NOW()` truncated to whole seconds. Truncation never rounds up.
- An `fsp` outside `0` through `6`, an `fsp` that is not an integer constant, or more than one argument raises an error.
- `NOW()` and `NOW` both follow the current connection timezone set by `SET TIMEZONE`.
- When using fixed-offset values with `SET TIMEZONE`, the sign is counterintuitive: `SET TIMEZONE '+08:00'` displays time 8 hours **behind** UTC, not ahead. Use `SET TIMEZONE 'Asia/Shanghai'` to get Beijing time reliably.
- To verify which timezone a connection is using, run `SELECT TIMEZONE()`. To see the current time with timezone offset, run `SELECT TO_ISO8601(NOW())`.

**Example**:

(note: the output depends on the execution time and the connection timezone, and the precision is microseconds)

```sql
taos> SELECT NOW(), NOW(3), NOW(0);
             now()              |          now(3)          |          now(0)          |
=========================================================================================
 2026-11-26 18:12:53.123456 | 2026-11-26 18:12:53.123000 | 2026-11-26 18:12:53.000000 |
```

### PERIOD_ADD

```sql
PERIOD_ADD(P, N)
```

**Function Classification**: Scalar function.

**Function Description**: Adds `N` months to the period `P` and returns the new period in `YYYYMM` format.

**Version**: `v3.4.5.0`

**Return Type**: `BIGINT`.

**Applicable Data Types**

- `P`: A numeric type in `YYMM` or `YYYYMM` format.
- `N`: A numeric type. `N` may be negative.

**Nested Subquery Support**: Applicable to both inner and outer queries.

**Applicable to**: Tables and supertables.

**Usage**:

- A two-digit year `00` through `69` maps to 2000 through 2069, and `70` through `99` maps to 1970 through 1999.
- A non-integer `N` is rounded half away from zero.
- If either argument is NULL, the function returns NULL.
- If the month part of `P` is not `01` through `12`, the statement fails with the error `Invalid function para value`.
- If `P` is valid but the result cannot be represented, the row returns NULL and the statement does not fail. This happens when the result year is greater than 9999 (for example `PERIOD_ADD(999912, 1)`), when the result month ordinal is negative, or when `N` is outside the INT32 range after rounding. MySQL returns a value such as `1000001` for a year above 9999.
- `P` is a period, not a date. It is not affected by the timezone.

**Example**:

```sql
taos> SELECT PERIOD_ADD(202401, 3);
 period_add(202401, 3) |
========================
                202404 |

taos> SELECT PERIOD_ADD(2412, 2);
  period_add(2412, 2)  |
========================
                202502 |
```

### PERIOD_DIFF

```sql
PERIOD_DIFF(P1, P2)
```

**Function Classification**: Scalar function.

**Function Description**: Returns the number of months between the periods `P1` and `P2` (`P1` - `P2`). The result may be negative.

**Version**: `v3.4.5.0`

**Return Type**: `BIGINT`.

**Applicable Data Types**

- `P1`: A numeric type in `YYMM` or `YYYYMM` format.
- `P2`: A numeric type in `YYMM` or `YYYYMM` format.

**Nested Subquery Support**: Applicable to both inner and outer queries.

**Applicable to**: Tables and supertables.

**Usage**:

- A two-digit year `00` through `69` maps to 2000 through 2069, and `70` through `99` maps to 1970 through 1999.
- If either argument is NULL, the function returns NULL.
- If the month part of either period is not `01` through `12`, the statement fails with the error `Invalid function para value`.
- The periods are not dates and are not affected by the timezone.

**Example**:

```sql
taos> SELECT PERIOD_DIFF(202403, 202401);
 period_diff(202403, 202401) |
==============================
                           2 |

taos> SELECT PERIOD_DIFF(7001, 6912);
 period_diff(7001, 6912) |
==========================
                   -1199 |
```

### QUARTER

```sql
QUARTER(date)
```

**Function Classification**: Scalar function.

**Function Description**: Returns the quarter of the date.

**Version**: `v3.4.3.12`

**Return Type**: `BIGINT`.

**Applicable Data Types**: TIMESTAMP, or VARCHAR and NCHAR in a date and time format.

**Nested Subquery Support**: Applicable to both inner and outer queries.

**Applicable to**: Tables and supertables.

**Usage**:

- The result is from `1` through `4`.
- If `date` is NULL, cannot be parsed, or is an invalid date (for example, `2023-02-29`), the function returns NULL.
- Text arguments accept the `YYYY-MM-DD[ HH:MM:SS[.ffffff]]` format. Two-digit years are also accepted (`00` through `69` map to 2000 through 2069, and `70` through `99` map to 1970 through 1999), as are separators such as `/`, `^`, and `@`. Fractional seconds with more than six digits are rounded to microseconds.
- Text without a timezone is parsed in the current connection timezone. Text with `Z` or an offset is resolved to an absolute instant first, and then calculated in the current connection timezone. A `TIMESTAMP` input uses the current connection timezone to determine the local date and time.

**Example**:

```sql
taos> SELECT quarter('2008-04-01');
 quarter('2008-04-01') |
========================
                     2 |
```

### SECOND

```sql
SECOND(time)
```

**Function Classification**: Scalar function.

**Function Description**: Returns the second part of the time.

**Version**: `v3.4.3.12`

**Return Type**: `BIGINT`.

**Applicable Data Types**: TIMESTAMP, or VARCHAR and NCHAR in a date and time format. Time text in the `[-]HH:MM:SS[.ffffff]` and `[-]D HH:MM:SS[.ffffff]` formats is also accepted.

**Nested Subquery Support**: Applicable to both inner and outer queries.

**Applicable to**: Tables and supertables.

**Usage**:

- The result is from `0` through `59`.
- Legal time text outside `-838:59:59` through `838:59:59` is clipped to the boundary with the same sign, and the microseconds are set to `0`. For example, `839:00:00` is treated as `838:59:59`.
- A minute or second greater than `59` is invalid and returns NULL. It is not clipped.
- When the input is date-only text, the hour, minute, second, and microsecond are treated as `0`. For example, `MINUTE('2024-02-29')` returns `0`.
- If `time` is NULL or invalid, the function returns NULL.
- Text arguments accept the `YYYY-MM-DD[ HH:MM:SS[.ffffff]]` format. Two-digit years are also accepted (`00` through `69` map to 2000 through 2069, and `70` through `99` map to 1970 through 1999), as are separators such as `/`, `^`, and `@`. Fractional seconds with more than six digits are rounded to microseconds.
- Text without a timezone is parsed in the current connection timezone. Text with `Z` or an offset is resolved to an absolute instant first, and then calculated in the current connection timezone. A `TIMESTAMP` input uses the current connection timezone to determine the local date and time.

**Example**:

```sql
taos> SELECT second('10:05:03');
  second('10:05:03')   |
========================
                     3 |
```

### STR_TO_DATE

```sql
STR_TO_DATE(str, format)
```

**Function Classification**: Scalar function.

**Function Description**: Parses the text `str` into a date, a time, or a date and time using `%` specifiers. This is the inverse of [DATE_FORMAT](#date_format).

**Version**: `v3.4.3.12`

**Return Type**: `VARCHAR`.

**Applicable Data Types**

- `str`: VARCHAR or NCHAR.
- `format`: a VARCHAR or NCHAR format string. The specifiers are the same as [DATE_FORMAT](#date_format).

**Nested Subquery Support**: Applicable to both inner and outer queries.

**Applicable to**: Tables and supertables.

**Usage**:

- The form of the result depends on `format`. Date specifiers alone return `YYYY-MM-DD`. Time specifiers alone return `HH:MM:SS`. Both together return `YYYY-MM-DD HH:MM:SS`. When `format` contains `%f`, six fractional-second digits are appended.
- `str` is parsed from left to right against `format`. The start of `str` must match `format`, or the function returns NULL. Characters left in `str` after `format` is consumed are ignored.
- When `str` is consumed and `format` still has a remainder, the remaining format is ignored and unspecified fields are treated as `0`. For example, `STR_TO_DATE('2024-02-29', '%Y-%m-%d %H:%i:%s')` returns `2024-02-29 00:00:00`. A leftover `%p` does not add a time part. For example, `STR_TO_DATE('2024-02-29', '%Y-%m-%d %p')` returns `2024-02-29`.
- Date fields that `format` does not include are treated as `0`. For example, `STR_TO_DATE('abc', 'abc')` returns `0000-00-00`.
- `%%` is only for output in DATE_FORMAT. STR_TO_DATE returns NULL when parsing reaches `%%`.
- An invalid fully parsed date returns NULL. For example, `STR_TO_DATE('2021-11-31', '%Y-%m-%d')` returns NULL.
- TDengine has no separate date or time data type, so the result is returned as `VARCHAR` text. It cannot be used directly as a `TIMESTAMP`, but it can be passed to other functions as date and time text.
- If either argument is NULL, the function returns NULL.

**Example**:

```sql
taos> SELECT str_to_date('May 1, 2013', '%M %d, %Y');
 str_to_date('May 1, 2013', '%M %d, %Y') |
==========================================
 2013-05-01                              |

taos> SELECT str_to_date('2024 060', '%Y %j');
 str_to_date('2024 060', '%Y %j') |
===================================
 2024-02-29                       |

taos> SELECT str_to_date('12:34:56.123456', '%T.%f');
 str_to_date('12:34:56.123456', '%T.%f') |
==========================================
 12:34:56.123456                         |

taos> SELECT str_to_date('2021-11-31', '%Y-%m-%d');
 str_to_date('2021-11-31', '%Y-%m-%d') |
========================================
 NULL                                  |
```

### SUBTIME

```sql
SUBTIME(expr1, expr2)
```

**Function Classification**: Scalar function.

**Function Description**: Subtracts the time interval `expr2` from the date-time or time value `expr1`.

**Version**: `v3.4.5.0`

**Return Type**: `VARCHAR`.

**Applicable Data Types**: The same as [ADDTIME](#addtime).

**Nested Subquery Support**: Applicable to both inner and outer queries.

**Applicable to**: Tables and supertables.

**Usage**:

- `SUBTIME(expr1, expr2)` is the same as `ADDTIME(expr1, -expr2)`. All rules for NULL, numeric `expr2` (`HHMMSS`, not seconds), abbreviated text, clipping, timezone, and daylight saving time are the same as [ADDTIME](#addtime).

**Example**:

```sql
taos> SELECT SUBTIME('2024-01-01 01:00:00', '02:30:00');
 subtime('2024-01-01 01:00:00', '02:30:00') |
=============================================
 2023-12-31 22:30:00                        |
```

### TIMESTAMP

```sql
TIMESTAMP(expr)
TIMESTAMP(expr1, expr2)
```

**Function Classification**: Scalar function.

**Function Description**: With a single argument, returns the date or datetime expression `expr` as a datetime value. With two arguments, adds the time expression `expr2` to the date or datetime expression `expr1` and returns the result as a datetime value. Compatible with MySQL 8.0 `TIMESTAMP(expr)` / `TIMESTAMP(expr1,expr2)`.

**Version**: `v3.4.5.0`

**Return Type**: `VARCHAR` text in `YYYY-MM-DD HH:MM:SS[.ffffff]` format, with trailing fractional zeros trimmed. TDengine has no separate `DATETIME` type, so the result cannot be used directly as a `TIMESTAMP`.

**Usage**:

- `expr` / `expr1` accepts VARCHAR, NCHAR, or TIMESTAMP values representing a date or datetime. Numeric dates such as `20231231` are rejected with a parameter type error.
- `expr2` accepts VARCHAR or NCHAR values representing a MySQL `TIME` expression, including `[-]HH:MM:SS[.ffffff]`, `[-]HH:MM`, and `[-]D HH:MM:SS[.ffffff]`. Hours may exceed 24; durations beyond `838:59:59` are clipped to `838:59:59` following MySQL `TIME` rules.
- Microsecond precision is preserved through addition and subtraction, including day carry and borrow. The result must fall within the MySQL `DATETIME` range `1000-01-01 00:00:00` to `9999-12-31 23:59:59.999999`.
- If `expr`, `expr1`, or `expr2` is NULL, the function returns NULL. Invalid date or time text, invalid dates (for example, `2024-02-30`), and out-of-range results return NULL for that row. Invalid argument count (0 or more than 2) or invalid argument type raises an error.

**Example**:

```sql
taos> SELECT timestamp('2003-12-31');
 timestamp('2003-12-31') |
==========================
 2003-12-31 00:00:00     |

taos> SELECT timestamp('2003-12-31 12:00:00', '12:00:00');
 timestamp('2003-12-31 12:00:00', '12:00:00') |
==============================================
 2004-01-01 00:00:00                         |

taos> SELECT timestamp('2003-12-31 12:00:00.123456', '12:00:00.000001');
 timestamp('2003-12-31 12:00:00.123456', '12:00:00.000001') |
=============================================================
 2004-01-01 00:00:00.123457                                 |
```

### SYSDATE

```sql
SYSDATE([fsp])
```

**Function Classification**: Scalar function.

**Function Description**: Returns the timestamp of the moment the function actually executes, truncated to `fsp` fractional-second digits when given. Unlike [NOW](#now), it reads the clock on every evaluation, so multiple calls in one statement may return different values.

**Version**: `v3.4.5.0`

**Return Type**: `TIMESTAMP`.

**Applicable Data Types**

- `fsp`: optional number of fractional-second digits. It must be an integer constant from `0` through `6`, and the default is `0` (whole seconds).

**Nested Subquery Support**: Applicable to both inner and outer queries.

**Applicable to**: Tables and supertables.

**Usage**:

- It does not use the statement time. It reads the current time on every evaluation during execution, so several `SYSDATE` calls in one statement may differ, and may also differ from `NOW()` in the same statement.
- Several `SYSDATE` calls in the same row are evaluated independently. Neither the evaluation order nor equality or monotonicity is guaranteed.
- It is marked as a volatile function: it is not constant-folded, not pushed down, and not cached as a deterministic expression.
- The displayed precision of the result column always equals the statement precision (the database precision when `FROM` is present, the default millisecond precision when no `FROM` is used). `fsp` only truncates and never raises the column precision.
- `SYSDATE` is not a keyword and must be called with parentheses. A bare `SYSDATE` is resolved as an identifier (column reference) and fails with an unknown column error.
- An `fsp` outside `0` through `6`, an `fsp` that is not an integer constant, or more than one argument raises an error.
- Reading the clock per row costs in proportion to the number of rows. Prefer `NOW([fsp])` for large result sets.
- The statement time is read on the translation side (the client library machine for regular client queries), while `SYSDATE` is evaluated on the execution side (the server). When the client and the server run on different machines, the two clocks may differ, so the "`SYSDATE` is not earlier than `NOW()`" relation only holds when both clocks share the same source (same host or NTP-synchronized).

**Example**:

(note: the output depends on the execution time and the connection timezone)

```sql
taos> SELECT ts, NOW(6), SYSDATE(6) FROM meters LIMIT 2;
           ts            |           now(6)           |         sysdate(6)         |
=====================================================================================
 2018-10-03 14:38:05.000 | 2026-11-26 18:12:53.123456 | 2026-11-26 18:12:53.124013 |
 2018-10-03 14:38:15.000 | 2026-11-26 18:12:53.123456 | 2026-11-26 18:12:53.124021 |
```

### TIMEDIFF

```sql
TIMEDIFF(expr1, expr2 [, time_unit])
```

**Function Classification**: Scalar function.

**Function Description**: Returns the result of the timestamp `expr1` - `expr2`, which may be negative, and approximated to the time unit specified by the `time_unit`.

**Return Result Type**: BIGINT.

**Applicable Data Types**:

- `expr1`: BIGINT, TIMESTAMP types representing timestamps, or VARCHAR, NCHAR types in ISO8601/RFC3339 standard date-time format.
- `expr2`: BIGINT, TIMESTAMP types representing timestamps, or VARCHAR, NCHAR types in ISO8601/RFC3339 standard date-time format.
- `time_unit`: See usage instructions.
- `timediff` returns the absolute value of the difference between timestamp `expr1` and `expr2` before ver-3.3.3.0.

**Nested Subquery Support**: Applicable to both inner and outer queries.

**Applicable to**: Tables and supertables.

**Usage Instructions**:

- Returns NULL if `expr1` or `expr2` is NULL.
- Returns NULL if the input contains strings that do not conform to any date-time format.
- The precision of the input timestamp is determined by the precision of the table being queried; if no table is specified, the precision is milliseconds.
- The time unit of the returned value is specified by the `time_unit` parameter, with the minimum being the time resolution of the database. If the `time_unit` parameter is not specified, the time resolution of the database is used as the time unit. Supported time units are listed in [Time Units](../../01-datatype.md#time-units).
- If `time_unit` is NULL, it is equivalent to the time unit not being specified.

**Example**:

```sql
taos> SELECT TIMEDIFF('2022-01-01 08:00:00', '2022-01-01 08:00:01', 1s);
 timediff('2022-01-01 08:00:00', '2022-01-01 08:00:01',1s) |
============================================================
                                                        -1 |
Query OK, 1 row(s) in set

taos> SELECT TIMEDIFF('2022-01-01 08:00:01', '2022-01-01 08:00:00', 1s);
 timediff('2022-01-01 08:00:01', '2022-01-01 08:00:00',1s) |
============================================================
                                                         1 |
Query OK, 1 row(s) in set
```

### TIMESTAMPADD

```sql
TIMESTAMPADD(unit, interval, expr)
```

**Function Classification**: Scalar function.

**Function Description**: Adds `interval` units of `unit` to the date or date-time `expr`.

**Version**: `v3.4.5.0`

**Return Type**: `VARCHAR`. The result is `YYYY-MM-DD` when `expr` is a date and `unit` is `DAY`, `WEEK`, `MONTH`, `QUARTER`, or `YEAR`. Otherwise it is `YYYY-MM-DD HH:MM:SS[.ffffff]`.

**Applicable Data Types**

- `unit`: A keyword written without quotes: `MICROSECOND`, `SECOND`, `MINUTE`, `HOUR`, `DAY`, `WEEK`, `MONTH`, `QUARTER`, or `YEAR`. The `SQL_TSI_` prefix is also accepted, for example `SQL_TSI_DAY`, except for `SQL_TSI_MICROSECOND`, which is not supported. A quoted unit such as `'day'` is rejected.
- `interval`: A numeric type. A text type is rejected.
- `expr`: TIMESTAMP, or VARCHAR and NCHAR in a date-time or date format.

**Nested Subquery Support**: Applicable to both inner and outer queries.

**Applicable to**: Tables and supertables.

**Usage**:

- A non-integer `interval` is rounded half away from zero, so `1.5` becomes `2` and `-1.5` becomes `-2`.
- If the day of the result does not exist in the target month, it is moved to the last day of that month. For example, adding 1 month to `2024-01-31` gives `2024-02-29`.
- If any argument is NULL, `expr` cannot be parsed or is an invalid date, or the result year is outside `0` through `9999`, the function returns NULL.
- The calculation uses the date and time fields in the current connection timezone. A `TIMESTAMP` input is converted to local fields first, and the result is local text that is not converted back to an instant. A result inside a daylight saving gap, such as `2024-03-10 02:30:00` in `America/New_York`, is returned as is.
- Text with `Z` is read as UTC, and text with an offset is resolved to an instant before the local fields are taken.

**Example**:

```sql
taos> SELECT TIMESTAMPADD(month, 1, '2024-01-31');
 timestampadd(month, 1, '2024-01-31') |
=======================================
 2024-02-29                           |

taos> SELECT TIMESTAMPADD(hour, 36, '2024-01-01');
 timestampadd(hour, 36, '2024-01-01') |
=======================================
 2024-01-02 12:00:00                  |
```

### TIMESTAMPDIFF

```sql
TIMESTAMPDIFF(unit, expr1, expr2)
```

**Function Classification**: Scalar function.

**Function Description**: Returns `expr2` - `expr1` as a whole number of `unit`. The result may be negative.

**Version**: `v3.4.5.0`

**Return Type**: `BIGINT`.

**Applicable Data Types**

- `unit`: A keyword written without quotes: `MICROSECOND`, `SECOND`, `MINUTE`, `HOUR`, `DAY`, `WEEK`, `MONTH`, `QUARTER`, or `YEAR`. The `SQL_TSI_` prefix is also accepted, for example `SQL_TSI_HOUR`, except for `SQL_TSI_MICROSECOND`, which is not supported. A quoted unit such as `'day'` is rejected.
- `expr1`: TIMESTAMP, or VARCHAR and NCHAR in a date-time or date format.
- `expr2`: TIMESTAMP, or VARCHAR and NCHAR in a date-time or date format.

**Nested Subquery Support**: Applicable to both inner and outer queries.

**Applicable to**: Tables and supertables.

**Usage**:

- Only complete units are counted, and the remainder is truncated toward zero. For example, `2024-01-01 12:00:00` to `2024-01-02 11:59:59` is 0 days.
- For `MONTH`, `QUARTER`, and `YEAR`, the count is based on calendar fields. `2024-01-31` to `2024-03-30` is 1 month, because the second month is not complete.
- A date without a time is treated as `00:00:00`.
- If either argument is NULL, cannot be parsed, or is an invalid date (for example, `2024-02-30`), the function returns NULL.
- The difference is measured on the date and time fields in the current connection timezone, not on elapsed time. Across a daylight saving change, the wall-clock difference is returned. For example, in `America/New_York` the instants `2024-03-10T06:59:59Z` and `2024-03-10T07:00:00Z` are 1 second apart, but their local times are `01:59:59` and `03:00:00`, so the difference in `SECOND` is `3601`.
- Text with `Z` is read as UTC, and text with an offset is resolved to an instant before the local fields are taken.

**Example**:

```sql
taos> SELECT TIMESTAMPDIFF(month, '2024-01-31', '2024-03-30');
 timestampdiff(month, '2024-01-31', '2024-03-30') |
===================================================
                                                1 |

taos> SELECT TIMESTAMPDIFF(day, '2024-01-01 12:00:00', '2024-01-02 11:59:59');
 timestampdiff(day, '2024-01-01 12:00:00', '2024-01-02 11:59:59') |
===================================================================
                                                                0 |
```

### TIMETRUNCATE

```sql
TIMETRUNCATE(expr, time_unit [, timezone_or_flag])
```

**Function Classification**: Scalar function.

**Function Description**: Truncates the timestamp according to the specified time unit `time_unit`.

**Return Result Data Type**: TIMESTAMP.

**Applicable Fields**: BIGINT, TIMESTAMP types representing timestamps, or VARCHAR, NCHAR types in ISO8601/RFC3339 standard date-time format.

**Applicable to**: Tables and supertables.

**Usage Instructions**:

- Supported time units are listed in [Time Units](../../01-datatype.md#time-units). For natural calendar truncation, `1n`, `1q`, and `1y` are supported.
- With a time-unit literal, TIMETRUNCATE uses the precision of its TIMESTAMP input for the calculation and preserves that precision in the returned timestamp.
- String and integer inputs use the query precision. With no table specified, they use millisecond precision.
- Returns NULL if the input contains strings that do not conform to the date-time format.
- The third parameter supports both integer flags and timezone strings.
  - Integer `0`: truncates on fixed boundaries on the UTC timeline. For example, `1d` aligns to UTC `00:00`, and `1w` aligns to UTC week boundaries. The returned timestamp is still displayed in the current connection timezone.
  - Integer `1`: truncates on local calendar boundaries in the current connection timezone.
    - String timezone: accepts the formats described in [Supported Timezone Formats](../../10-time/01-timezone.md#supported-timezone-formats).
- When the third parameter is omitted, it uses the current connection timezone.
- For `1w`, week alignment uses `firstDayOfWeek`. For `firstDayOfWeek` initialization and platform differences, see [firstDayOfWeek](../../../12-operations-and-tooling/03-components/02-taosc.md#region-related).
- `GMT` / `GMT±...` and ambiguous abbreviations (for example `CST`) are rejected.

### TIMEZONE

```sql
TIMEZONE()
```

**Function Classification**: Scalar function.

**Function Description**: Returns the single effective timezone string for the current connection. It prefers the connection-level setting; if none is set, it falls back to the client-global timezone snapshotted when the connection was created, and then to the system default timezone.

**Return Data Type**: VARCHAR.

**Applicable Fields**: None

**Applicable to**: Tables and supertables.

### TO_DAYS

```sql
TO_DAYS(date)
```

**Function Classification**: Scalar function.

**Function Description**: Returns the day number of the date, counted from year 0.

**Version**: `v3.4.3.12`

**Return Type**: `BIGINT`.

**Applicable Data Types**: TIMESTAMP, or VARCHAR and NCHAR in a date and time format.

**Nested Subquery Support**: Applicable to both inner and outer queries.

**Applicable to**: Tables and supertables.

**Usage**:

- The day number of `0000-01-01` is `1`, and the day number of `9999-12-31` is `3652424`.
- Only the date part is used. Hours, minutes, and seconds are ignored.
- Year 0 is not a leap year, so `0000-02-29` returns NULL. The zero date `0000-00-00` also returns NULL.
- If `date` is NULL, cannot be parsed, or is an invalid date (for example, `2023-02-29`), the function returns NULL.
- Text arguments accept the `YYYY-MM-DD[ HH:MM:SS[.ffffff]]` format. Two-digit years are also accepted (`00` through `69` map to 2000 through 2069, and `70` through `99` map to 1970 through 1999), as are separators such as `/`, `^`, and `@`. Fractional seconds with more than six digits are rounded to microseconds.
- Text without a timezone is parsed in the current connection timezone. Text with `Z` or an offset is resolved to an absolute instant first, and then calculated in the current connection timezone. A `TIMESTAMP` input uses the current connection timezone to determine the local date and time.

**Example**:

```sql
taos> SELECT to_days('1970-01-01');
 to_days('1970-01-01') |
========================
                719528 |

taos> SELECT to_days('0000-01-01');
 to_days('0000-01-01') |
========================
                     1 |
```

### TO_SECONDS

```sql
TO_SECONDS(expr)
```

**Function Classification**: Scalar function.

**Function Description**: Returns the second number of the date and time, counted from year 0.

**Version**: `v3.4.3.12`

**Return Type**: `BIGINT`.

**Applicable Data Types**: TIMESTAMP, or VARCHAR and NCHAR in a date and time format.

**Nested Subquery Support**: Applicable to both inner and outer queries.

**Applicable to**: Tables and supertables.

**Usage**:

- The second number of `0000-01-01 00:00:00` is `86400`, which is `TO_DAYS(expr) * 86400` plus the seconds elapsed on that day.
- Fractional seconds are discarded.
- If `expr` is NULL, cannot be parsed, or is an invalid date (for example, `2023-02-29`), the function returns NULL.
- Text arguments accept the `YYYY-MM-DD[ HH:MM:SS[.ffffff]]` format. Two-digit years are also accepted (`00` through `69` map to 2000 through 2069, and `70` through `99` map to 1970 through 1999), as are separators such as `/`, `^`, and `@`. Fractional seconds with more than six digits are rounded to microseconds.
- Text without a timezone is parsed in the current connection timezone. Text with `Z` or an offset is resolved to an absolute instant first, and then calculated in the current connection timezone. A `TIMESTAMP` input uses the current connection timezone to determine the local date and time.

**Example**:

```sql
taos> SELECT to_seconds('1970-01-01 00:00:01');
 to_seconds('1970-01-01 00:00:01') |
====================================
                       62167219201 |

taos> SELECT to_seconds('0000-01-01');
 to_seconds('0000-01-01') |
===========================
                    86400 |
```

### TIME_TO_SEC

```sql
TIME_TO_SEC(time)
```

**Function Classification**: Scalar function.

**Function Description**: Returns the time argument converted to seconds.

**Version**: `v3.4.5.0`

**Return Type**: `BIGINT`.

**Applicable Data Types**: TIMESTAMP, or VARCHAR and NCHAR in a date and time format. Time text in the `[-]HH:MM:SS[.ffffff]` and `[-]D HH:MM:SS[.ffffff]` formats is also accepted.

**Nested Subquery Support**: Applicable to both inner and outer queries.

**Applicable to**: Tables and supertables.

**Usage**:

- For a date and time input, the date portion is ignored. For example, `TIME_TO_SEC('2024-01-02 03:04:05')` returns `11045`.
- The hour part of time text may be greater than 23. For example, `TIME_TO_SEC('272:59:59')` returns `982799`.
- Negative time text returns a negative number of seconds. For example, `TIME_TO_SEC('-22:23:00')` returns `-80580`.
- Legal time text outside `-838:59:59` through `838:59:59` is clipped to the boundary with the same sign, and the microseconds are set to `0`.
- Fractional seconds are discarded because the return type is `BIGINT` (MySQL 8 returns a `DECIMAL` value that retains the fractional part). For example, `TIME_TO_SEC('01:00:00.999999')` returns `3600`, whereas MySQL 8 returns `3600.999999`.
- A minute or second greater than `59` is invalid and returns NULL. It is not clipped.
- If `time` is NULL or invalid, the function returns NULL.

**Example**:

```sql
taos> SELECT time_to_sec('22:23:00');
 time_to_sec('22:23:00') |
==========================
                   80580 |

taos> SELECT time_to_sec('2024-01-02 03:04:05');
 time_to_sec('2024-01-02 03:04:05') |
=====================================
                              11045 |
```

### CONVERT_TZ

```sql
CONVERT_TZ(dt, from_tz, to_tz)
```

**Function Classification**: Scalar function.

**Function Description**: Converts the datetime argument `dt` from time zone `from_tz` to time zone `to_tz` and returns the result as a text string.

**Version**: `v3.4.5.0`

**Return Type**: `VARCHAR`, in the format `YYYY-MM-DD HH:MM:SS[.ffffff]`.

**Applicable Data Types**: `dt` accepts TIMESTAMP, VARCHAR, NCHAR, or NULL. `from_tz` and `to_tz` accept VARCHAR, NCHAR, or NULL.

**Nested Subquery Support**: Applicable to both inner and outer queries.

**Applicable to**: Tables and supertables.

**Usage**:

- `dt` is interpreted as a wall-clock datetime in time zone `from_tz`; the result is the corresponding wall-clock datetime in time zone `to_tz`.
- `from_tz` and `to_tz` accept fixed offsets such as `'+08:00'`, `'-05:00'`, `'+0800'`, or `'-5'`, as well as IANA time zone names such as `'UTC'`, `'America/New_York'`, or `'Asia/Shanghai'`.
- IANA time zone names rely on the operating system `zoneinfo` database (e.g. `/usr/share/zoneinfo`). If the database is missing on the deployment host, IANA names are treated as invalid and return NULL; fixed offsets are unaffected.
- If `dt` contains fractional seconds, the result preserves the same fractional part. Otherwise, no `.ffffff` suffix is output.
- Daylight saving time transitions follow MySQL 8 semantics: during the spring-forward gap, the skipped wall-clock is interpreted using the offset before the switch; during the fall-back overlap, the first occurrence (DST offset) is used.
- The year is restricted to the range `[1000, 9999]`. If `dt` or the converted result is outside this range, the function returns NULL.
- If `dt`, `from_tz`, or `to_tz` is NULL, or if `dt` is an invalid datetime string, or if `from_tz` / `to_tz` cannot be resolved, the function returns NULL.

**Example**:

```sql
taos> SELECT convert_tz('2023-01-01 00:00:00', '+00:00', '+08:00');
 convert_tz('2023-01-01 00:00:00', '+00:00', '+08:00') |
========================================================
 2023-01-01 08:00:00                                   |

taos> SELECT convert_tz('2023-01-01 00:00:00', 'UTC', 'America/New_York');
 convert_tz('2023-01-01 00:00:00', 'UTC', 'America/New_York') |
===============================================================
 2022-12-31 19:00:00                                         |

taos> SELECT convert_tz('2023-11-05 01:30:00', 'America/New_York', 'UTC');
 convert_tz('2023-11-05 01:30:00', 'America/New_York', 'UTC') |
==============================================================
 2023-11-05 05:30:00                                         |
```

### TODAY

```sql
TODAY()
```

**Function Classification**: Scalar function.

**Function Description**: Returns the system time at midnight of the current day for the client.

**Return Data Type**: TIMESTAMP.

**Applicable Fields**: Can only be used with TIMESTAMP type fields when used in WHERE or INSERT statements.

**Applicable to**: Tables and supertables.

**Usage Instructions**:

- Supports time addition and subtraction operations, such as TODAY() + 1s. Supported time units are listed in [Time Units](../../01-datatype.md#time-units) (milliseconds through weeks only).
- The precision of the returned timestamp is consistent with the time precision set for the current DATABASE.
- Timezone resolution uses the current connection timezone first; if not set, it uses the client timezone; if still unavailable, it falls back to the system default timezone.

### UNIX_TIMESTAMP

```sql
UNIX_TIMESTAMP([date])
```

**Function Classification**: Scalar function.

**Function Description**: With no argument, returns the Unix timestamp of the current time. With `date`, returns the Unix timestamp of that date and time. The unit is seconds in both cases.

**Version**: `v3.4.3.12`

**Return Type**: `BIGINT` with no argument, and `DECIMAL(17,6)` when `date` is specified.

**Applicable Data Types**: TIMESTAMP, or VARCHAR and NCHAR in a date and time format.

**Nested Subquery Support**: Applicable to both inner and outer queries.

**Applicable to**: Tables and supertables.

**Usage**:

- With no argument, no matter how many times it appears in one SQL statement, it uses the same statement time (the translation time).
- When `date` is specified, the result keeps six decimal places, that is, microseconds. A TIMESTAMP value or a text column also returns `DECIMAL(17,6)`.
- When the text falls in a local time that does not exist because daylight saving time springs forward, the function returns the Unix timestamp of the first valid instant after the gap and keeps the input microseconds.
- A date and time earlier than `1970-01-01 00:00:00 UTC` returns NULL.
- Unlike [TO_UNIXTIMESTAMP](./05-conversion-and-comparison.md#to_unixtimestamp), the unit of UNIX_TIMESTAMP is always seconds and does not follow the database precision.
- If `date` is NULL, cannot be parsed, or is an invalid date (for example, `2023-02-29`), the function returns NULL.
- Text arguments accept the `YYYY-MM-DD[ HH:MM:SS[.ffffff]]` format. Two-digit years are also accepted (`00` through `69` map to 2000 through 2069, and `70` through `99` map to 1970 through 1999), as are separators such as `/`, `^`, and `@`. Fractional seconds with more than six digits are rounded to microseconds.
- Text without a timezone is parsed in the current connection timezone. Text with `Z` or an offset is resolved to an absolute instant first, and then calculated in the current connection timezone. A `TIMESTAMP` input uses the current connection timezone to determine the local date and time.

**Example**:

(note: the statements in this example are executed in the UTC timezone)

```sql
taos> SELECT unix_timestamp('1970-01-01 00:00:01');
  unix_timestamp('1970-01-01 00:00:01')   |
===========================================
                                 1.000000 |

taos> SELECT unix_timestamp('1970-01-01 00:00:01.123456');
 unix_timestamp('1970-01-01 00:00:01.123456') |
===============================================
                                     1.123456 |

taos> SELECT unix_timestamp('2024-03-10T02:30:00-05:00');
 unix_timestamp('2024-03-10T02:30:00-05:00') |
==============================================
                           1710055800.000000 |
```

### WEEK

```sql
WEEK(expr [, mode])
```

**Function Classification**: Scalar function.

**Function Description**: Returns the week number of the input date.

**Version**: ver-3.3.3.0

**Return Result Type**: BIGINT.

**Applicable Data Types**:

- `expr`: BIGINT, TIMESTAMP type representing a timestamp, or VARCHAR, NCHAR type conforming to ISO8601/RFC3339 date and time standards.
- `mode`: An integer between 0 - 7.

**Nested Subquery Support**: Applicable to both inner and outer queries.

**Applicable to**: Tables and supertables.

**Usage Instructions**:

- If `expr` is NULL, returns NULL.
- The precision of the input timestamp is determined by the precision of the table queried; if no table is specified, the precision is milliseconds.
- `mode` is used to specify whether the week starts on Sunday or Monday, and whether the return value range is 1 - 53 or 0 - 53. The following table details the calculation methods corresponding to different modes:

| Mode | First Day of the Week | Return Value Range  | Calculation Method for the 1st Week         |
| ---- | --------------------- | ------------------- | ------------------------------------------ |
| 0    | Sunday                | 0 - 53              | The first week containing Sunday is week 1 |
| 1    | Monday                | 0 - 53              | The first week containing at least four days is week 1 |
| 2    | Sunday                | 1 - 53              | The first week containing Sunday is week 1 |
| 3    | Monday                | 1 - 53              | The first week containing at least four days is week 1 |
| 4    | Sunday                | 0 - 53              | The first week containing at least four days is week 1 |
| 5    | Monday                | 0 - 53              | The first week containing Monday is week 1 |
| 6    | Sunday                | 1 - 53              | The first week containing at least four days is week 1 |
| 7    | Monday                | 1 - 53              | The first week containing Monday is week 1 |

- When the return value range is 0 - 53, dates before the 1st week are considered week 0.
- When the return value range is 1 - 53, dates before the 1st week are considered the last week of the previous year.
- For example, with `2000-01-01`,
  - In `mode=0`, the return value is `0` because the first Sunday of that year is `2000-01-02`, making `2000-01-02` the start of week 1, thus `2000-01-01` is week 0, returning 0.
  - In `mode=1`, the return value is `0` because the week containing `2000-01-01` only has two days, `2000-01-01 (Saturday)` and `2000-01-02 (Sunday)`, making `2000-01-03` the start of the first week, thus `2000-01-01` is week 0, returning 0.
  - In `mode=2`, the return value is `52` because `2000-01-02` starts week 1, and with the return value range being 1-53, `2000-01-01` is considered the last week of the previous year, i.e., the 52nd week of 1999, returning 52.
- For a BIGINT or TIMESTAMP input representing a fixed instant, the local calendar date is determined in the current connection timezone before computing; for a string input, a carried timezone only determines the corresponding absolute instant, while a timezone-less string is parsed in the connection timezone and the result is timezone-independent. Regardless of whether the input carries a timezone, the local calendar date is always determined in the connection-level timezone before computing.

**Example**:

```sql
taos> SELECT WEEK('2000-01-01', 0);
 week('2000-01-01',0)  |
========================
                     0 |
Query OK, 1 row(s) in set

taos> SELECT WEEK('2000-01-01', 1);
 week('2000-01-01',1)  |
========================
                     0 |
Query OK, 1 row(s) in set

taos> SELECT WEEK('2000-01-01', 2);
 week('2000-01-01',2)  |
========================
                    52 |
Query OK, 1 row(s) in set

taos> SELECT WEEK('2000-01-01', 3);
 week('2000-01-01',3)  |
========================
                    52 |
Query OK, 1 row(s) in set
```

### WEEKDAY

```sql
WEEKDAY(expr)
```

**Function Classification**: Scalar function.

**Function Description**: Returns the weekday of the input date.

**Version**: ver-3.3.3.0

**Return Type**: BIGINT.

**Applicable Data Types**: BIGINT, TIMESTAMP types representing timestamps, or VARCHAR, NCHAR types in ISO8601/RFC3339 date-time format.

**Nested Subquery Support**: Applicable to both inner and outer queries.

**Applicable to**: Tables and supertables.

**Usage**:

- Return value 0 represents Monday, 1 represents Tuesday ... 6 represents Sunday.
- If `expr` is NULL, returns NULL.
- The precision of the input timestamp is determined by the precision of the table queried; if no table is specified, the precision is milliseconds.
- For a BIGINT or TIMESTAMP input representing a fixed instant, the local calendar date is determined in the current connection timezone before computing; for a string input, a carried timezone only determines the corresponding absolute instant, while a timezone-less string is parsed in the connection timezone and the result is timezone-independent. Regardless of whether the input carries a timezone, the local calendar date is always determined in the connection-level timezone before computing.

**Example**:

```sql
taos> SELECT WEEKDAY('2000-01-01');
 weekday('2000-01-01') |
========================
                     5 |
Query OK, 1 row(s) in set
```

### WEEKOFYEAR

```sql
WEEKOFYEAR(expr)
```

**Function Classification**: Scalar function.

**Function Description**: Returns the week number of the input date.

**Version**: ver-3.3.3.0

**Return Type**: BIGINT.

**Applicable Data Types**: BIGINT, TIMESTAMP types representing timestamps, or VARCHAR, NCHAR types in ISO8601/RFC3339 date-time format.

**Nested Subquery Support**: Applicable to both inner and outer queries.

**Applicable to**: Tables and supertables.

**Usage**:

- Equivalent to `WEEK(expr, 3)`, where the first day of the week is Monday, and the return value ranges from 1 to 53, with the first week containing four or more days being week 1.
- If `expr` is NULL, returns NULL.
- The precision of the input timestamp is determined by the precision of the table queried; if no table is specified, the precision is milliseconds.
- For a BIGINT or TIMESTAMP input representing a fixed instant, the local calendar date is determined in the current connection timezone before computing; for a string input, a carried timezone only determines the corresponding absolute instant, while a timezone-less string is parsed in the connection timezone and the result is timezone-independent. Regardless of whether the input carries a timezone, the local calendar date is always determined in the connection-level timezone before computing.

**Example**:

```sql
taos> SELECT WEEKOFYEAR('2000-01-01');
 weekofyear('2000-01-01') |
===========================
                       52 |
Query OK, 1 row(s) in set
```

### YEAR

```sql
YEAR(date)
```

**Function Classification**: Scalar function.

**Function Description**: Returns the year of the date.

**Version**: `v3.4.3.12`

**Return Type**: `BIGINT`.

**Applicable Data Types**: TIMESTAMP, or VARCHAR and NCHAR in a date and time format.

**Nested Subquery Support**: Applicable to both inner and outer queries.

**Applicable to**: Tables and supertables.

**Usage**:

- The result is from `0` through `9999`.
- If `date` is NULL, cannot be parsed, or is an invalid date (for example, `2023-02-29`), the function returns NULL.
- Text arguments accept the `YYYY-MM-DD[ HH:MM:SS[.ffffff]]` format. Two-digit years are also accepted (`00` through `69` map to 2000 through 2069, and `70` through `99` map to 1970 through 1999), as are separators such as `/`, `^`, and `@`. Fractional seconds with more than six digits are rounded to microseconds.
- Text without a timezone is parsed in the current connection timezone. Text with `Z` or an offset is resolved to an absolute instant first, and then calculated in the current connection timezone. A `TIMESTAMP` input uses the current connection timezone to determine the local date and time.

**Example**:

```sql
taos> SELECT year('1987-01-01');
  year('1987-01-01')   |
========================
                  1987 |
```

### YEARWEEK

```sql
YEARWEEK(date [, mode])
```

**Function Classification**: Scalar function.

**Function Description**: Returns the year of the week and the week number of the date. The result is `year of the week * 100 + week number`.

**Version**: `v3.4.3.12`

**Return Type**: `BIGINT`.

**Applicable Data Types**

- `date`: TIMESTAMP, or VARCHAR and NCHAR in a date and time format.
- `mode`: an integer from `0` through `7`. The default is `0`.

**Nested Subquery Support**: Applicable to both inner and outer queries.

**Applicable to**: Tables and supertables.

**Usage**:

- `mode` has the same meaning as in [WEEK](#week). It specifies the first day of the week and how week 1 is determined.
- The week number is always from `1` through `53`. A date at the start of the year that is not in week 1 of that year belongs to the last week of the previous year, so the year of the week can differ from the calendar year of the date.
- If `date` is NULL, cannot be parsed, or is an invalid date (for example, `2023-02-29`), the function returns NULL.
- Text arguments accept the `YYYY-MM-DD[ HH:MM:SS[.ffffff]]` format. Two-digit years are also accepted (`00` through `69` map to 2000 through 2069, and `70` through `99` map to 1970 through 1999), as are separators such as `/`, `^`, and `@`. Fractional seconds with more than six digits are rounded to microseconds.
- Text without a timezone is parsed in the current connection timezone. Text with `Z` or an offset is resolved to an absolute instant first, and then calculated in the current connection timezone. A `TIMESTAMP` input uses the current connection timezone to determine the local date and time.

**Example**:

```sql
taos> SELECT yearweek('2000-01-01');
 yearweek('2000-01-01') |
=========================
                 199952 |

taos> SELECT yearweek('2021-01-01', 1);
 yearweek('2021-01-01', 1) |
============================
                    202053 |
```

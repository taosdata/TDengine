---
sidebar_label: Mathematical Functions
title: Mathematical Functions
description: Syntax and usage of mathematical functions
---

## Mathematical Functions

### ABS

```sql
ABS(expr)
```

**Function Classification**: Scalar function.

**Function Description**: Gets the absolute value of the specified field.

**Return Type**: Consistent with the original data type of the specified field.

**Applicable Data Types**: Numeric types.

**Nested Subquery Support**: Applicable to both inner and outer queries.

**Applicable to**: Tables and supertables.

**Usage Notes**: Can only be used with normal columns, selection, and projection functions, not with aggregation functions.

### ACOS

```sql
ACOS(expr)
```

**Function Classification**: Scalar function.

**Function Description**: Gets the arccosine of the specified field.

**Return Type**: DOUBLE.

**Applicable Data Types**: Numeric types.

**Nested Subquery Support**: Applicable to both inner and outer queries.

**Applicable to**: Tables and supertables.

**Usage Notes**: Can only be used with normal columns, selection, and projection functions, not with aggregation functions.

### ASIN

```sql
ASIN(expr)
```

**Function Classification**: Scalar function.

**Function Description**: Gets the arcsine of the specified field.

**Return Type**: DOUBLE.

**Applicable Data Types**: Numeric types.

**Nested Subquery Support**: Applicable to both inner and outer queries.

**Applicable to**: Tables and supertables.

**Usage Notes**: Can only be used with normal columns, selection, and projection functions, not with aggregation functions.

### ATAN

```sql
ATAN(expr)
ATAN(y, x)
ATAN2(y, x)
```

**Function Classification**: Scalar function.

**Function Description**: The single-argument form returns the arctangent of `expr`. The two-argument forms return the arctangent of `y/x`, using the signs of `y` and `x` to determine the quadrant. Results are in radians. If either argument is NULL, the result is NULL. If `x` is 0 and `y` is nonzero, the result is positive or negative π/2. If both arguments are 0, the result is 0.

**Return Type**: DOUBLE.

**Applicable Data Types**: Numeric types.

**Nested Subquery Support**: Applicable to both inner and outer queries.

**Applicable to**: Tables and supertables.

**Usage Notes**: Can only be used with normal columns, selection, and projection functions, not with aggregation functions.

### BIT_COUNT

```sql
BIT_COUNT(expr)
```

**Function Classification**: Scalar function.

**Function Description**: Returns the number of bits set to 1 in the binary representation of `expr` (population count). Numeric, temporal and textual arguments are counted as 64-bit integers; binary arguments are counted byte by byte.

**Version**: v3.4.5.0

**Return Type**: BIGINT. Numeric, temporal and textual arguments return 0 to 64; `VARBINARY`, `BLOB` and `MEDIUMBLOB` arguments return 0 to 8 × byte length.

**Applicable Data Types**: TINYINT, SMALLINT, INT, BIGINT and their unsigned variants, BOOL, FLOAT, DOUBLE, DECIMAL, VARCHAR, NCHAR, VARBINARY, BLOB, MEDIUMBLOB, TIMESTAMP.

**Nested Subquery Support**: Applicable to both inner and outer queries.

**Applicable to**: Tables and supertables.

**Usage Notes**

- Returns NULL when `expr` is NULL.
- Signed integers are counted in 64-bit two's complement.
- Unsigned integers are zero-extended to 64 bits before counting.
- BOOL TRUE is treated as 1 and FALSE as 0.
- FLOAT, DOUBLE and DECIMAL are rounded to the nearest integer (half away from zero) first, then counted in 64-bit two's complement; NaN, positive or negative infinity, and values outside the BIGINT range after rounding return NULL.
- VARCHAR and NCHAR are parsed as a decimal integer prefix: leading blanks are skipped, an optional sign is accepted, and parsing stops at the first non-digit character. Text that cannot be parsed returns 0; an integer prefix beyond the BIGINT range saturates at the BIGINT boundary without a warning.
- VARBINARY, BLOB and MEDIUMBLOB are counted bit by bit over the raw bytes without numeric parsing or charset conversion; an empty value returns 0.
- TIMESTAMP is formatted in the connection time zone as the decimal value `YYYYMMDDHHMMSS`, with the fractional second rounded to the nearest second; the resulting value is then counted in 64-bit two's complement.

### BIN

```sql
BIN(expr)
```

**Function Classification**: Scalar function.

**Function Description**: Returns the binary string representation of `expr` interpreted as a 64-bit integer. This is equivalent to MySQL `CONV(expr,10,2)`.

**Version**: v3.4.5.0

**Return Type**: VARCHAR, at most 64 characters without leading zeros.

**Applicable Data Types**: TINYINT, SMALLINT, INT, BIGINT and their unsigned variants, BOOL, FLOAT, DOUBLE, DECIMAL, VARCHAR, NCHAR, TIMESTAMP.

**Nested Subquery Support**: Applicable to both inner and outer queries.

**Applicable to**: Tables and supertables.

**Usage Notes**

- Returns NULL when `expr` is NULL.
- Signed integers are printed in 64-bit two's complement, so negative values produce exactly 64 characters; unsigned integers are zero-extended and leading zeros are omitted.
- BOOL TRUE is treated as 1 and FALSE as 0.
- FLOAT, DOUBLE and DECIMAL are rounded to the nearest integer (half away from zero) first; NaN, infinities and values outside the BIGINT range return NULL.
- VARCHAR and NCHAR are parsed as a decimal integer prefix: leading blanks are skipped, an optional sign is accepted, parsing stops at the first non-digit, and text that cannot be parsed returns 0. Overflow saturates at the BIGINT boundary without a warning.
- TIMESTAMP is formatted in the connection time zone as `YYYYMMDDHHMMSS` before printing.
- `VARBINARY`, `BLOB`, `MEDIUMBLOB`, `JSON` and `GEOMETRY` are not supported.

**Examples**

```sql
SELECT BIN(12);                                  -- '1100'
SELECT BIN(0);                                   -- '0'
SELECT BIN(-1);                                  -- 64 '1' characters
SELECT BIN('12abc');                             -- '1100'
SELECT BIN(CAST(18446744073709551615 AS BIGINT UNSIGNED)); -- 64 '1' characters
```

### CEIL

```sql
CEIL(expr)
CEILING(expr)
```

**Function Classification**: Scalar function.

**Function Description**: Gets the ceiling of the specified field.

**Return Type**: Consistent with the original data type of the specified field.

**Applicable Data Types**: Numeric types.

**Applicable to**: Tables and supertables.

**Nested Subquery Support**: Applicable to both inner and outer queries.

**Usage Notes**: Can only be used with normal columns, selection, and projection functions, not with aggregation functions. `CEILING` is a synonym for `CEIL`; it returns identical values and types for all inputs, including `NULL`, negative numbers, and exact-value numeric types.

### CORR

```sql
CORR(expr1, expr2)
```

**Function Classification**: Aggregate function.

**Function Description**: Calculates the Pearson correlation coefficient between two columns of data. This value reflects the strength and direction of the linear relationship between two sequences, and the return value is between -1 and 1.

**Version**: v3.3.8.0

**Return Data Type**: DOUBLE.

**Applicable Data Types**:

- `expr1`: Numeric types.
- `expr2`: Numeric types.

**Nested Subquery Support**: Applicable to both inner and outer queries.

**Applicable to**: Tables and supertables.

**Usage Notes**:

- If `expr1` or `expr2` is NULL, returns NULL.

**Example**:

```sql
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

**Function Classification**: Scalar function.

**Function Description**: Gets the cosine of the specified field.

**Return Type**: DOUBLE.

**Applicable Data Types**: Numeric types.

**Nested Subquery Support**: Applicable to both inner and outer queries.

**Applicable to**: Tables and supertables.

**Usage Notes**: Can only be used with normal columns, selection, and projection functions, not with aggregation functions.

### FLOOR

```sql
FLOOR(expr)
```

**Function Classification**: Scalar function.

**Function Description**: Gets the floor of the specified field.
 Other usage notes see [CEIL](#ceil) function description.

### GREATEST

```sql
GREATEST(expr1, expr2[, expr]...)
```

**Function Classification**: Scalar function.

**Function Description**: Get the maximum value of all input parameters. The minimum number of parameters for this function is 2.

**Version**: ver-3.3.6.0

**Return Type**: Refer to the comparison rules. The comparison type is the final return type.

**Applicable Data Types**:

- Numeric types: timestamp, bool, integer and floating point types
- Strings types: nchar and varchar types.

**Comparison rules**: The following rules describe the conversion method of the comparison operation:

- If any parameter is NULL, the comparison result is NULL. (See `ignoreNullInGreatest` below to skip NULL arguments instead.)
- If all parameters in the comparison operation are string types, compare them as string types
- If all parameters are numeric types, compare them as numeric types.
- If there are both string types and numeric types in the parameters, according to the `compareAsStrInGreatest` configuration item, they are uniformly compared as strings or numeric values. By default, they are compared as strings.
- In all cases, when different types are compared, the comparison type will choose the type with a larger range for comparison. For example, when comparing integer types, if there is a BIGINT type, BIGINT will definitely be selected as the comparison type.

**Related configuration items**:

- `compareAsStrInGreatest` (client configuration): `1` means that when both string types and numeric types are present they are uniformly compared as strings; `0` means they are uniformly compared as numeric values. The default is `1`.
- `ignoreNullInGreatest` (client configuration, available since ver-3.4.2.0): `0` (default) makes the result NULL when any argument is NULL. `1` skips NULL arguments and compares only the non-NULL values; if every argument is NULL, the result is still NULL. This option is orthogonal to `compareAsStrInGreatest`: it only controls NULL handling, the comparison rules above for non-NULL values are unchanged.

### LEAST

```sql
LEAST(expr1, expr2[, expr]...)
```

**Function Classification**: Scalar function.

**Function Description**: Get the minimum value of all input parameters. The rest of the description is the same as the [GREATEST](#greatest) function.

### LOG

```sql
LOG(expr1[, expr2])
```

**Function Classification**: Scalar function.

**Function Description**: Gets the logarithm of expr1 to the base expr2. If the expr2 parameter is omitted, it returns the natural logarithm of the specified field.

**Return Type**: DOUBLE.

**Applicable Data Types**: Numeric types.

**Nested Subquery Support**: Applicable to both inner and outer queries.

**Applicable to**: Tables and supertables.

**Usage Notes**: Can only be used with normal columns, selection, and projection functions, not with aggregation functions.

### LOG2

```sql
LOG2(expr)
```

**Function Classification**: Scalar function.

**Function Description**: Returns the base-2 logarithm of a numeric expression. Exact powers of two return the exact integer exponent, matching MySQL; for example, `LOG2(1024)` returns 10 and `LOG2(536870912)` returns 29. Results can differ in the last bit from `LOG(expr, 2)`. NULL, zero, and negative inputs return NULL.

**Return Type**: DOUBLE.

**Applicable Data Types**: Numeric types and NULL.

**Applicable to**: Tables and supertables.

### LOG10

```sql
LOG10(expr)
```

**Function Classification**: Scalar function.

**Function Description**: Returns the base-10 logarithm of a numeric expression, equivalent to `LOG(expr, 10)`. Returns NULL if the input is NULL or not greater than zero.

**Return Type**: DOUBLE.

### POW

```sql
POW(expr1, expr2)
POWER(expr1, expr2)
```

**Function Classification**: Scalar function.

**Function Description**: Gets the power of expr1 raised to the exponent expr2.

**Synonym**: `POWER` is a synonym of `POW`; both have identical semantics and return values.

**Return Type**: DOUBLE.

**Applicable Data Types**: Numeric types.

**Nested Subquery Support**: Applicable to both inner and outer queries.

**Applicable to**: Tables and supertables.

**Usage Instructions**: Can only be used with regular columns, selection (Selection), projection (Projection) functions, and cannot be used with aggregation (Aggregation) functions.

### ROUND

```sql
ROUND(expr[, digits])
```

**Function Classification**: Scalar function.

**Function Description**: Obtains the rounded result of the specified field.

**Return Result Type**: For `DECIMAL64`/`DECIMAL` inputs the result is DECIMAL; integer inputs return BIGINT; `FLOAT`/`DOUBLE` inputs return DOUBLE. For DECIMAL inputs, the result precision and scale depend on `digits` as described below.

**Applicable Data Types**:

- `expr`: Numeric type.
- `digits`: Numeric type.

**Nested Subquery Support**: Applicable to both inner and outer queries.

**Applicable to**: Tables and supertables.

**Usage Instructions**:

- If `expr` or `digits` is NULL, returns NULL.
- If `digits` is specified, it retains `digits` decimal places, default is 0.
- If the input value is of INTEGER type, regardless of the value of `digits`, it will only return INTEGER type, without retaining decimals.
- `digits` greater than zero means operating on the decimal places, rounding to `digits` decimal places. If the number of decimal places is less than `digits`, no rounding operation is performed, and it is returned directly.
- `digits` less than zero means discarding the decimal places and rounding the number to the left of the decimal point by `digits` places. If the number of places to the left of the decimal point is less than `digits`, returns 0.
- `DECIMAL64` and `DECIMAL` inputs are supported. Exact values are rounded half away from zero (for example, 2.5 becomes 3 and -2.5 becomes -3), while `FLOAT` and `DOUBLE` inputs keep the C library `round()` behavior.
- For DECIMAL inputs with input precision `p` and scale `s`, a constant `digits` that requires fewer decimal places sets the result scale to `digits` (or 0 when `digits` is negative) and the precision to `(p-s)+1+digits` for non-negative `digits`, or `(p-s)+|digits|` for negative `digits`. A DECIMAL64 result is promoted to DECIMAL128 when its precision exceeds 18. A non-constant `digits` copies the input type attributes. If the rounded value does not fit the result precision, NULL is returned.
- Any `|digits|` greater than 30 is truncated to 30.
- Can only be used with regular columns, selection (Selection), projection (Projection) functions, and cannot be used with aggregation (Aggregation) functions.
- `digits` is supported from version 3.3.3.0.

**Example**:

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

### SIN

```sql
SIN(expr)
```

**Function Classification**: Scalar function.

**Function Description**: Obtains the sine result of the specified field.

**Return Result Type**: DOUBLE.

**Applicable Data Types**: Numeric types.

**Nested Subquery Support**: Applicable to both inner and outer queries.

**Applicable to**: Tables and supertables.

**Usage Instructions**: Can only be used with regular columns, selection (Selection), projection (Projection) functions, and cannot be used with aggregation (Aggregation) functions.

### SQRT

```sql
SQRT(expr)
```

**Function Classification**: Scalar function.

**Function Description**: Obtains the square root of the specified field.

**Return Result Type**: DOUBLE.

**Applicable Data Types**: Numeric types.

**Nested Subquery Support**: Applicable to both inner and outer queries.

**Applicable to**: Tables and supertables.

**Usage Instructions**: Can only be used with regular columns, selection (Selection), projection (Projection) functions, and cannot be used with aggregation (Aggregation) functions.

### TAN

```sql
TAN(expr)
```

**Function Classification**: Scalar function.

**Function Description**: Obtains the tangent result of the specified field.

**Version**: ver-3.3.3.0

**Return Result Type**: DOUBLE.

**Applicable Data Types**: Numeric types.

**Nested Subquery Support**: Applicable to both inner and outer queries.

**Applicable to**: Tables and supertables.

**Usage Instructions**: Can only be used with regular columns, selection (Selection), projection (Projection) functions, and cannot be used with aggregation (Aggregation) functions.

### COT

```sql
COT(expr)
```

**Function Classification**: Scalar function.

**Function Description**: Returns the cotangent of `expr`, expressed in radians. Returns `NULL` for a `NULL` input. A zero input causes the query to return an out-of-range error.

**Return Result Type**: DOUBLE.

**Applicable Data Types**: Numeric types, including `DECIMAL`.

**Nested Subquery Support**: Applicable to both inner and outer queries.

**Applicable to**: Tables and supertables.

### PI

```sql
PI()
```

**Function Classification**: Scalar function.

**Function Description**: Returns the value of π (pi).

**Return Result Type**: DOUBLE.

**Applicable Data Types**: None.

**Nested Subquery Support**: Applicable to both inner and outer queries.

**Applicable to**: Tables and supertables.

**Usage Instructions**:

- π ≈ 3.141592653589793.
- Can only be used with regular columns, selection (Selection), projection (Projection) functions, and cannot be used with aggregation (Aggregation) functions.

**Example**:

```sql
taos> SELECT PI();
           pi()            |
============================
         3.141592653589793 |
Query OK, 1 row(s) in set
```

### TRUNCATE

```sql
TRUNCATE(expr, digits)
```

**Function Classification**: Scalar function.

**Function Description**: Gets the truncated value of the specified field to the specified number of digits.

**Version**: ver-3.3.3.0

**Return Type**: Consistent with the original data type of the `expr` field.

**Applicable Data Types**:

- `expr`: Numeric type.
- `digits`: Numeric type.

**Nested Subquery Support**: Applicable to both inner and outer queries.

**Applicable to**: Tables and supertables.

**Usage Instructions**:

- If `expr` or `digits` is NULL, return NULL.
- Truncation is done directly to the specified number of digits without rounding.
- `digits` greater than zero means operating on the decimal places, truncating to `digits` decimal places. If the number of decimal places is less than `digits`, no truncation is performed, and the value is returned directly.
- `digits` equal to zero means dropping the decimal places.
- `digits` less than zero means dropping the decimal places and zeroing the positions to the left of the decimal point up to `digits`. If the number of positions to the left of the decimal point is less than `digits`, return 0.
- Since the DECIMAL type is not yet supported, this function uses DOUBLE and FLOAT to represent results containing decimals, but DOUBLE and FLOAT have precision limits, and using this function may be meaningless when the number of digits is too large.
- Can only be used with regular columns, selection, and projection functions, not with aggregation functions.

**Example**:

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

**Function Classification**: Scalar function.

**Function Description**: Returns the factorial of `expr`. For non-negative inputs whose value truncated toward zero is in `[0, 20]`, it returns the factorial, where `0! = 1` and `20! = 2432902008176640000`. It returns `NULL` for `NULL`, negative values, values greater than `20` after truncation, and `NaN`/`±Inf`.

**Version**: v3.4.5.0

**Return Result Type**: BIGINT.

**Applicable Data Types**: Signed and unsigned integer types, `FLOAT`, `DOUBLE`, `DECIMAL`, and `NULL`. Unsigned integers are evaluated using their unsigned value. Positive fractional `FLOAT`, `DOUBLE`, and `DECIMAL` values are truncated toward zero and evaluated with the integer rules; negative values return `NULL`.

**Nested Subquery Support**: Applicable to both inner and outer queries.

**Applicable to**: Tables, supertables, virtual tables, and scalar expressions in stream calculations.

**Usage Instructions**:

- Positive fractional inputs (such as `1.5`, `5.5`, `20.9`, and `20.0000000001`) are truncated toward zero before evaluation, for example `5.5` returns `5! = 120`, `20.9` returns `20!`, and values greater than `20` after truncation (such as `21.5`) return `NULL`; negative values (such as `-0.5` and `-1.5`) return `NULL`.
- Unsigned integers and `DECIMAL` are evaluated with their exact original-type values, without converting to signed integers or floating point first.
- Non-numeric types (such as strings, timestamps, and booleans) cause a parameter type error.

**Example**:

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

### EXP

```sql
EXP(expr)
```

**Function Classification**: Scalar function.

**Function Description**: Returns the value of e (the base of natural logarithms) raised to the specified power.

**Version**: ver-3.3.3.0

**Return Type**: DOUBLE.

**Applicable Data Types**: Numeric type.

**Nested Subquery Support**: Applicable to both inner and outer queries.

**Applicable to**: Tables and supertables.

**Usage Instructions**:

- If `expr` is NULL, return NULL.
- Can only be used with regular columns, selection, and projection functions, not with aggregation functions.

**Example**:

```sql
taos> SELECT EXP(2);
          exp(2)           |
============================
         7.389056098930650 |
Query OK, 1 row(s) in set
```

### LN

```sql
LN(expr)
```

**Function Classification**: Scalar function.

**Function Description**: Returns the natural logarithm of the specified parameter.

**Version**: ver-3.3.3.0

**Return Type**: DOUBLE.

**Applicable Data Types**: Numeric type.

**Nested Subquery Support**: Applicable to both inner and outer queries.

**Applicable to**: Tables and supertables.

**Usage Instructions**:

- If `expr` is NULL, return NULL.
- If `expr` is less than or equal to 0, return NULL.
- Can only be used with regular columns, selection, and projection functions, not with aggregation functions.

**Example**:

```sql
taos> SELECT LN(10);
          ln(10)           |
============================
         2.302585092994046 |
Query OK, 1 row(s) in set
```

### MOD

```sql
MOD(expr1, expr2)
```

**Function Classification**: Scalar function.

**Function Description**: Calculates the result of expr1 % expr2.

**Version**: ver-3.3.3.0

**Return Type**: `DECIMAL` when one argument is `DECIMAL` and the other is an integer or `DECIMAL`, with precision and scale following the remainder operator rules. Mixing `DECIMAL` and floating-point arguments returns `DOUBLE`. Mixing `DECIMAL` and `NULL` yields the `NULL` type; otherwise, the return type is `DOUBLE`.

**Applicable Data Types**: Numeric type.

**Nested Subquery Support**: Applicable to both inner and outer queries.

**Applicable to**: Tables and supertables.

**Usage Instructions**:

- Returns NULL if `expr2` is 0.
- Returns NULL if `expr1` or `expr2` is NULL.
- Can only be used with regular columns, selection (Selection), and projection (Projection) functions, not with aggregation (Aggregation) functions.

**Example**:

```sql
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

**Function Classification**: Scalar function.

**Function Description**: Returns the octal string representation of `N`, equivalent to MySQL's `CONV(N,10,8)`. `N` is treated as an unsigned 64-bit integer.

**Version**: `v3.4.5.0`

**Return Type**: `VARCHAR`, up to 22 characters long.

**Applicable Data Types**:

- `N`: TINYINT, SMALLINT, INT, BIGINT and their unsigned variants, BOOL, FLOAT, DOUBLE, DECIMAL, VARCHAR, NCHAR, TIMESTAMP.
- VARBINARY, BLOB, MEDIUMBLOB, JSON and GEOMETRY are not supported.

**Nested Subquery Support**: Applicable to both inner and outer queries.

**Applicable to**: Tables and supertables.

**Usage Notes**:

- Returns NULL if `N` is NULL.
- The result contains no leading zeros, and `OCT(0)` returns `0`.
- Signed negative numbers wrap in 64-bit two's complement, and the result carries no minus sign. The `from_base` of `CONV(N,10,8)` is positive, so `N` is treated as unsigned. For example, `OCT(-1)` returns `1777777777777777777777`, and `OCT(-2)` returns `1777777777777777777776`.
- Unsigned integers are zero-extended to 64 bits. `OCT(18446744073709551615)` returns `1777777777777777777777`, which is the upper bound of 22 characters.
- BOOL TRUE returns `1` and FALSE returns `0`.
- FLOAT, DOUBLE and DECIMAL are first rounded to the nearest integer (half values away from zero), then converted to octal in 64-bit two's complement; NaN, positive or negative infinity, and values outside the BIGINT range after rounding return NULL. For example, `OCT(16.5)` returns `21` (16.5 rounds to 17), and `OCT(-2.5)` returns `1777777777777777777775` (rounds to -3).
- VARCHAR and NCHAR are parsed as a decimal integer prefix: leading blanks are skipped, an optional sign is accepted, and parsing stops at the first non-digit character. Text that cannot be parsed returns 0; an integer part beyond the BIGINT range saturates at the BIGINT boundary without a warning. For example, `OCT('20')` returns `24`.
- TIMESTAMP is formatted in the connection time zone as the decimal value `YYYYMMDDHHMMSS`, with the fractional second rounded to the nearest second, and the resulting value is then converted to octal. For the same timestamp text parsed in each session's own time zone, `OCT` returns the same result (the value is built from the local date-time components only); conversely, one instant (the same tick value) renders as different digits in different session time zones. Values that cannot be converted to a local date-time within years 0 to 9999 return NULL.
- The rounding, two's complement and text parsing rules are identical to those of [BIT_COUNT](#bit_count).

**Differences from MySQL 8.0**:

- Return type: MySQL returns a string in the current character set, while TDengine returns `VARCHAR`. The content always consists of ASCII octal digits, so there is no character set ambiguity.
- Binary arguments: MySQL parses `VARBINARY` and `BLOB` with the string-to-number rules before converting them to octal, while TDengine rejects them at translation time. If you need that behavior, `BLOB` and `MEDIUMBLOB` can first go through an explicit `CAST(... AS VARCHAR)`. `VARBINARY` columns and bound parameters are not accepted as `CAST` input; binary and hexadecimal literals are an exception.
- Floating-point special values and out-of-range values: NaN, positive or negative infinity, and values outside the 64-bit integer range after rounding return NULL in TDengine, while the MySQL result varies with the version and the conversion rules.
- Text arguments: TDengine raises no per-row warning and saturates the integer part at the signed 64-bit boundary on overflow, while MySQL uses the unsigned 64-bit range and its own warning rules.
- TIMESTAMP: both sides use the `+0` `YYYYMMDDHHMMSS` numeric context; MySQL `DATETIME` supports years 1000 to 9999, while the range of the TDengine `TIMESTAMP` type is defined by the engine. A time text that cannot be parsed reports an error at the `CAST` stage when it is a literal, but converts to 0 (the epoch) without an error when a column value fails at run time, in which case `OCT` returns the octal form of that 0 value.
- Result length limit: MySQL returns NULL when the result of a string function exceeds `max_allowed_packet`; TDengine has no such variable, and the result of `OCT` is always at most 22 bytes, so this path is never triggered.
- Other types: TDengine rejects JSON and GEOMETRY arguments at translation time.

**Example**:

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

**Function Classification**: Scalar function.

**Function Description**: Converts `N` from base `from_base` to base `to_base` and returns the result as a string. `N` is interpreted with 64-bit precision. Compatible with MySQL 8.0 `CONV()`.

**Version**: `v3.4.5.0`

**Return Type**: `VARCHAR`, up to 65 characters long (at most 64 binary digits plus a leading minus sign for signed output; the NUL terminator is not counted).

**Applicable Data Types**:

- `N`: TINYINT, SMALLINT, INT, BIGINT and their unsigned variants, BOOL, FLOAT, DOUBLE, DECIMAL, VARCHAR, NCHAR, TIMESTAMP.
- `from_base`, `to_base`: numeric types, BOOL, VARCHAR, NCHAR, DECIMAL.
- VARBINARY, BLOB, MEDIUMBLOB, JSON and GEOMETRY are not supported.

**Nested Subquery Support**: Applicable to both inner and outer queries.

**Applicable to**: Tables and supertables.

**Usage Notes**:

- Returns NULL if any argument (`N`, `from_base`, or `to_base`) is NULL.
- Valid base ranges are `[-36, -2]` and `[2, 36]`. If `from_base` or `to_base` is out of range, returns NULL.
- Non-integer base arguments are truncated toward zero before validation. For example, `16.9` becomes `16` and `-2.9` becomes `-2`.
- If `from_base < 0`, `N` is interpreted as signed; if `from_base > 0`, `N` is interpreted as unsigned. Negative signed integers wrap in 64-bit two's complement.
- If `to_base < 0`, the result is interpreted as signed 64-bit and a minus sign is emitted for negative values (including `INT64_MIN`, which is handled safely; for example, `CONV(-17,10,-18)` returns `-H`); if `to_base > 0`, the result is formatted as unsigned (for example, `CONV(-17,10,16)` returns `FFFFFFFFFFFFFFEF`).
- VARCHAR and NCHAR values of `N` are parsed as follows: leading blanks are skipped, an optional `+` or `-` is accepted, only characters in `[0-9a-zA-Z]` whose digit value is less than `abs(from_base)` are accepted, and parsing stops at the first invalid character. If no valid digit is found, the value is 0. For example, `CONV('11Z1',16,10)` returns `17`, and `CONV('Z11',16,10)` returns `0`.
- FLOAT, DOUBLE and DECIMAL are first rounded to the nearest integer (half values away from zero), then converted in 64-bit two's complement; NaN, positive or negative infinity, and values outside the BIGINT range after rounding return NULL.
- TIMESTAMP is formatted in the connection time zone as the decimal value `YYYYMMDDHHMMSS`, with the fractional second rounded to the nearest second, and the resulting value is then converted. Values that cannot be converted to a local date-time within years 0 to 9999 return NULL.
- Arithmetic wraps modulo 2^64. The output alphabet uses uppercase `0-9A-Z`, and the result contains no leading zeros (except `0`).
- The rounding, two's complement and TIMESTAMP conversion rules are identical to those of [BIT_COUNT](#bit_count).

**Differences from MySQL 8.0**:

- Return type: MySQL returns a string in the current character set, while TDengine returns `VARCHAR`. The content always consists of ASCII characters (`0-9A-Z` and an optional `-`), so there is no character set ambiguity.
- 64-bit precision: Both sides process values with 64-bit precision and wrap modulo 2^64, matching MySQL 8.0 semantics.
- String arguments: Both sides truncate parsing at the first character invalid for `from_base` and treat input without valid digits as 0, matching MySQL 8.0. TDengine emits no per-row warning.
- NULL behavior: Both sides return NULL when any argument is NULL or a base is invalid.
- Binary arguments: MySQL parses `VARBINARY` and `BLOB` with the string-to-number rules before converting them, while TDengine rejects them at translation time. If you need that behavior, `BLOB` and `MEDIUMBLOB` can first go through an explicit `CAST(... AS VARCHAR)`. `VARBINARY` columns and bound parameters are not accepted as `CAST` input; binary and hexadecimal literals are an exception.
- Floating-point special values and out-of-range values: NaN, positive or negative infinity, and values outside the 64-bit integer range after rounding return NULL in TDengine, while the MySQL result varies with the version and the conversion rules.
- Numeric `N` (including FLOAT, DOUBLE, DECIMAL and TIMESTAMP): MySQL 8.0 first converts `N` to a string and then parses that text in `from_base` (for example, `CONV(10.5,10,16)` returns `A`, and a TIMESTAMP string stops at the date separator); TDengine reuses the numeric normalization rules of `OCT/BIT_COUNT` (round half away from zero, and convert TIMESTAMP to `YYYYMMDDHHMMSS` in numeric context), so `CONV(10.5,10,16)` returns `B`. This difference is intentional. MySQL `DATETIME` supports years 1000 to 9999, while the range of the TDengine `TIMESTAMP` type is defined by the engine.
- String base arguments: TDengine parses them with `taosStr2Double` (strtod-style, accepting fractional and exponent forms) and then truncates toward zero; MySQL parses an integer prefix with `val_int()`, so extreme forms such as `'1e2'` may produce different results.
- Result length limit: MySQL returns NULL when the result of a string function exceeds `max_allowed_packet`; TDengine has no such variable, and the result of `CONV` is always at most 65 bytes, so this path is never triggered.
- Other types: TDengine rejects JSON and GEOMETRY arguments at translation time.

**Example**:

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

### RAND

```sql
RAND([seed])
```

**Function Classification**: Scalar function.

**Function Description**: Returns a uniformly distributed random number from 0 to 1.

**Version**: ver-3.3.3.0

**Return Result Type**: DOUBLE.

**Applicable Data Types**:

- `seed`: INTEGER.

**Nested Subquery Support**: Applicable to inner and outer queries.

**Applicable to**: Tables and supertables.

**Usage Instructions**:

- If a `seed` value is specified, it will use the specified `seed` as the random seed to ensure the generated random number sequence is deterministic.
- Can only be used with regular columns, selection (Selection), and projection (Projection) functions, not with aggregation (Aggregation) functions.

**Example**:

```sql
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

### SIGN

```sql
SIGN(expr)
```

**Function Classification**: Scalar function.

**Function Description**: Returns the sign of the specified parameter.

**Version**: ver-3.3.3.0

**Return Result Type**: Consistent with the original data type of the specified field.

**Applicable Data Types**: Numeric types.

**Nested Subquery Support**: Applicable to inner and outer queries.

**Applicable to**: Tables and supertables.

**Usage Instructions**:

- Returns -1 if `expr` is negative,
- Returns 1 if `expr` is positive,
- Returns 0 if `expr` is 0,
- Returns NULL if `expr` is NULL,
- Can only be used with regular columns, selection (Selection), and projection (Projection) functions, not with aggregation (Aggregation) functions.

**Example**:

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

### DEGREES

```sql
DEGREES(expr)
```

**Function Classification**: Scalar function.

**Function Description**: Calculates the value of the specified parameter converted from radians to degrees.

**Version**: ver-3.3.3.0

**Return Result Type**: DOUBLE.

**Applicable Data Types**: Numeric types.

**Nested Subquery Support**: Applicable to inner and outer queries.

**Applicable to**: Tables and supertables.

**Usage**:

- If `expr` is NULL, it returns NULL.
- degree = radian * 180 / π.
- Can only be used with regular columns, selection (Selection), and projection (Projection) functions, not with aggregation (Aggregation) functions.

**Example**:

```sql
taos> SELECT DEGREES(PI());
       degrees(pi())       |
============================
       180.000000000000000 |
Query OK, 1 row(s) in set
```

### RADIANS

```sql
RADIANS(expr)
```

**Function Classification**: Scalar function.

**Function Description**: Calculates the value of the specified parameter converted from degrees to radians.

**Version**: ver-3.3.3.0

**Return Type**: DOUBLE.

**Applicable Data Types**: Numeric types.

**Nested Subquery Support**: Applicable to both inner and outer queries.

**Applicable to**: Tables and supertables.

**Usage**:

- If `expr` is NULL, it returns NULL.
- radian = degree * π / 180.
- Can only be used with regular columns, selection (Selection), and projection (Projection) functions, not with aggregation (Aggregation) functions.

**Example**:

```sql
taos> SELECT RADIANS(180);
       radians(180)        |
============================
         3.141592653589793 |
Query OK, 1 row(s) in set
```

---
sidebar_label: Statistical Aggregate Functions
title: Statistical Aggregate Functions
description: Syntax and usage of statistical aggregate functions
toc_max_heading_level: 4
---

## Statistical Aggregate Functions

Aggregate functions return a single result row for each group of the result set of a query. Groups can be specified by a GROUP BY or window partition clause; if none is specified, the entire result set is considered a single group.

TDengine supports aggregate queries on data. The following aggregate functions are provided.

### DISTINCT Aggregation

Aggregate functions support the `DISTINCT` keyword to deduplicate values before performing the aggregation. Syntax:

```sql
AGG_FUNC(DISTINCT expr)
```

**Supported aggregate functions**: `COUNT`, `SUM`, `AVG`, `MIN`, `MAX`.

**Applicable data types**: `expr` can be a column or expression; data type must satisfy the requirements of the corresponding aggregate function.

**Applicable to**: Tables and supertables.

**Usage notes**:

- `COUNT(DISTINCT expr)` returns the number of distinct non-NULL values.
- `SUM(DISTINCT expr)` computes the sum of distinct values.
- Can be combined with `GROUP BY`, `PARTITION BY`, and window clauses.
- Supports `INTERVAL`, `SESSION`, `STATE_WINDOW`, `EVENT_WINDOW`, `COUNT_WINDOW`, and `EXTERNAL_WINDOW`. Deduplication is performed independently within each window.
- A single query may mix DISTINCT and non-DISTINCT aggregates, for example:

  ```sql
  SELECT
    COUNT(DISTINCT voltage),
    AVG(current)
  FROM meters;
  ```

- When the deduplicated data exceeds the memory threshold (`pqSortMemThreshold`, default 16 MB), the engine automatically switches to a sort-based deduplication mode using disk-backed buffers. No user intervention is required.

**Limitations**:

- Only `COUNT`, `SUM`, `AVG`, `MIN`, `MAX` support DISTINCT; using it with other functions returns error code `0x26B4` ("Function does not support DISTINCT").

**Examples**:

```sql
-- Count distinct voltage values
SELECT COUNT(DISTINCT voltage)
FROM meters;

-- Distinct count per 10-minute window
SELECT
  _wstart,
  COUNT(DISTINCT voltage)
FROM meters
INTERVAL(10m);

-- Sum of distinct voltages grouped by location
SELECT
  location,
  SUM(DISTINCT voltage)
FROM meters
GROUP BY location;
```

### Basic Numeric Aggregation

#### AVG

```sql
AVG(expr)
AVG(expr) OVER(window_spec)
```

**Function Classification**: Aggregate function.

**Window Usage**: With `OVER(window_spec)`, `AVG` evaluates the current window frame and returns a result for each input row. For the syntax, default frame, and restrictions of `window_spec`, see [Window Functions](../07-window-function.md). The following descriptions apply to calls without `OVER`.

**Function Description**: Calculates the average value of the specified field.

**Return Data Type**: DOUBLE, DECIMAL.

**Applicable Data Types**: Numeric types.

**Applicable to**: Tables and supertables.

**Description**: When the input type is DECIMAL, the output type is also DECIMAL. The precision and scale of the output conform to the rules described in the data type section. The result type is obtained by dividing the SUM type by UINT64. If the SUM result causes a DECIMAL type overflow, a DECIMAL OVERFLOW error is reported.

#### COUNT

```sql
COUNT({* | expr})
COUNT({* | expr}) OVER(window_spec)
```

**Function Classification**: Aggregate function.

**Window Usage**: With `OVER(window_spec)`, `COUNT` evaluates the current window frame and returns a result for each input row. For the syntax, default frame, and restrictions of `window_spec`, see [Window Functions](../07-window-function.md). The following descriptions apply to calls without `OVER`.

**Function Description**: Counts the number of record rows for the specified field.

**Return Data Type**: BIGINT.

**Applicable Data Types**: All field types.

**Applicable to**: Tables and supertables.

**Usage Notes**:

- An asterisk (*) can be used to replace a specific field, using an asterisk (*) returns the total number of records.
- If the counting field is a specific column, it returns the number of non-NULL value records in that column.

#### BIT_AND

```sql
BIT_AND(expr)
```

**Function Classification**: Aggregate function.

**Function Description**: Returns the bitwise AND of all values in the group.

**Return Data Type**: `UBIGINT` (8-byte unsigned integer) for integer, `BOOL`, and `NULL` input; the same type as the input for `VARBINARY`, `BLOB`, and `MEDIUMBLOB` input, with the result length equal to the input length.

**Applicable Data Types**: `TINYINT`, `SMALLINT`, `INT`, `BIGINT`, `UTINYINT`, `USMALLINT`, `UINT`, `UBIGINT`, `BOOL`, `NULL`, and `VARBINARY`, `BLOB`, `MEDIUMBLOB`.

**Applicable to**: Tables and supertables.

**Usage Notes**:

- Integer and `BOOL` values are evaluated as 64-bit unsigned integers: signed values are sign-extended, `true` becomes `1` and `false` becomes `0`, and the result ranges from `0` to `18446744073709551615`.
- `VARBINARY`, `BLOB`, and `MEDIUMBLOB` values are evaluated byte by byte and the result length equals the input length. All non-NULL values in the same group must have the same length; otherwise an error is returned.
- NULL rows are skipped. When a group contains no non-NULL value, integer input returns all 64 bits set, that is `18446744073709551615`, while binary input returns `NULL`.
- Whether an empty input returns a result row is controlled by the configuration parameter `countAlwaysReturnValue`. The default value `1` returns one row, consistent with `COUNT`; `0` returns no row.
- Implicit conversion of `FLOAT`, `DOUBLE`, `DECIMAL`, and character types is not supported; use an explicit `CAST`.

#### BIT_OR

```sql
BIT_OR(expr)
```

**Function Classification**: Aggregate function.

**Function Description**: Returns the bitwise OR of all values in the group.

**Return Data Type**: `UBIGINT` (8-byte unsigned integer) for integer, `BOOL`, and `NULL` input; the same type as the input for `VARBINARY`, `BLOB`, and `MEDIUMBLOB` input, with the result length equal to the input length.

**Applicable Data Types**: `TINYINT`, `SMALLINT`, `INT`, `BIGINT`, `UTINYINT`, `USMALLINT`, `UINT`, `UBIGINT`, `BOOL`, `NULL`, and `VARBINARY`, `BLOB`, `MEDIUMBLOB`.

**Applicable to**: Tables and supertables.

**Usage Notes**:

- Integer and `BOOL` values are evaluated as 64-bit unsigned integers: signed values are sign-extended, `true` becomes `1` and `false` becomes `0`, and the result ranges from `0` to `18446744073709551615`.
- `VARBINARY`, `BLOB`, and `MEDIUMBLOB` values are evaluated byte by byte and the result length equals the input length; all non-NULL values in the same group must have the same length, otherwise an error is returned.
- NULL rows are skipped. When a group contains no non-NULL value, integer input returns `0` and binary input returns `NULL`.
- Whether an empty input returns a result row is controlled by the configuration parameter `countAlwaysReturnValue`. The default value `1` returns one row, consistent with `COUNT`; `0` returns no row.
- Implicit conversion of `FLOAT`, `DOUBLE`, `DECIMAL`, and character types is not supported; use an explicit `CAST`.

#### BIT_XOR

```sql
BIT_XOR(expr)
```

**Function Classification**: Aggregate function.

**Function Description**: Returns the bitwise XOR of all values in the group.

**Return Data Type**: `UBIGINT` (8-byte unsigned integer) for integer, `BOOL`, and `NULL` input; the same type as the input for `VARBINARY`, `BLOB`, and `MEDIUMBLOB` input, with the result length equal to the input length.

**Applicable Data Types**: `TINYINT`, `SMALLINT`, `INT`, `BIGINT`, `UTINYINT`, `USMALLINT`, `UINT`, `UBIGINT`, `BOOL`, `NULL`, and `VARBINARY`, `BLOB`, `MEDIUMBLOB`.

**Applicable to**: Tables and supertables.

**Usage Notes**:

- Integer and `BOOL` values are evaluated as 64-bit unsigned integers: signed values are sign-extended, `true` becomes `1` and `false` becomes `0`, and the result ranges from `0` to `18446744073709551615`.
- `VARBINARY`, `BLOB`, and `MEDIUMBLOB` values are evaluated byte by byte and the result length equals the input length; all non-NULL values in the same group must have the same length, otherwise an error is returned.
- NULL rows are skipped. When a group contains no non-NULL value, integer input returns `0` and binary input returns `NULL`.
- Whether an empty input returns a result row is controlled by the configuration parameter `countAlwaysReturnValue`. The default value `1` returns one row, consistent with `COUNT`; `0` returns no row.
- Implicit conversion of `FLOAT`, `DOUBLE`, `DECIMAL`, and character types is not supported; use an explicit `CAST`.

#### SUM

```sql
SUM(expr)
SUM(expr) OVER(window_spec)
```

**Function Classification**: Aggregate function.

**Window Usage**: With `OVER(window_spec)`, `SUM` evaluates the current window frame and returns a result for each input row. For the syntax, default frame, and restrictions of `window_spec`, see [Window Functions](../07-window-function.md). The following descriptions apply to calls without `OVER`.

**Function Description**: Calculates the sum of a column in a table/supertable.

**Return Data Type**: DOUBLE, BIGINT,DECIMAL.

**Applicable Data Types**: Numeric types.

**Applicable to**: Tables and supertables.

**Description**: When the input type is DECIMAL, the output type is DECIMAL(38, scale), where precision is the maximum value currently supported, and scale is the scale of the input type. If the SUM result overflows, a DECIMAL OVERFLOW error is reported.

#### LEASTSQUARES

```sql
LEASTSQUARES(expr, start_val, step_val)
```

**Function Classification**: Aggregate function.

**Function Description**: Calculates the linear equation of the values of a column in the table. start_val is the initial value of the independent variable, step_val is the step value of the independent variable.

**Return Data Type**: String expression (slope, intercept).

**Applicable Data Types**: expr must be a numeric type.

**Applicable to**: Tables.

### Dispersion Measures

#### STDDEV/STDDEV_POP/STD

```sql
STDDEV / STDDEV_POP / STD(expr)
```

**Function Classification**: Aggregate function.

**Function Description**: Calculates the population standard deviation of a column in the table.

**Return Data Type**: DOUBLE.

**Applicable Data Types**: Numeric types.

**Applicable to**: Tables and supertables.

**Description**:

- Function `STDDEV_POP` equals `STDDEV` and is supported from ver-3.3.3.0.
- Function `STD` equals `STDDEV` and is supported from ver-3.3.8.0.

**Example**:

```sql
taos> SELECT id
      FROM test_stddev;
     id      |
==============
           1 |
           2 |
           3 |
           4 |
           5 |
Query OK, 5 row(s) in set

taos> SELECT STDDEV_POP(id)
      FROM test_stddev;
      stddev_pop(id)       |
============================
         1.414213562373095 |
Query OK, 1 row(s) in set
```

#### STDDEV_SAMP

```sql
STDDEV_SAMP
```

**Function Classification**: Aggregate function.

**Function Description**: Calculates the sample standard deviation of a column in the table.

**Version**: ver-3.3.8.0

**Return Data Type**: DOUBLE.

**Applicable Data Types**: Numeric types.

**Applicable to**: Tables and supertables.

**Example**:

```sql
taos> SELECT id
      FROM test_stddev;
     id      |
==============
           1 |
           2 |
           3 |
           4 |
           5 |
Query OK, 5 row(s) in set

taos> SELECT STDDEV_SAMP(id)
      FROM test_stddev;
      stddev_samp(id)       |
============================
         1.58113883008419   |
Query OK, 1 row(s) in set
```

#### VARIANCE/VAR_POP

```sql
VARIANCE / VAR_POP(expr)
```

**Function Classification**: Aggregate function.

**Function Description**: Calculates the population variance of a column in a table.

**Version**: ver-3.3.3.0

**Return Data Type**: DOUBLE.

**Applicable Data Types**: Numeric types.

**Applicable to**: Tables and supertables.

**Description**:

- Function `VARIANCE` equals `VAR_POP` and is supported from ver-3.3.8.0.

**Example**:

```sql
taos> SELECT id
      FROM test_var;
     id      |
==============
           3 |
           1 |
           2 |
           4 |
           5 |
Query OK, 5 row(s) in set

taos> SELECT VAR_POP(id)
      FROM test_var;
        var_pop(id)        |
============================
         2.000000000000000 |
Query OK, 1 row(s) in set
```

#### VAR_SAMP

```sql
VAR_SAMP(expr)
```

**Function Classification**: Aggregate function.

**Function Description**: Calculates the sample variance of a column in a table.

**Version**: ver-3.3.8.0

**Return Data Type**: DOUBLE.

**Applicable Data Types**: Numeric types.

**Applicable to**: Tables and supertables.

**Example**:

```sql
taos> SELECT id
      FROM test_var;
     id      |
==============
           3 |
           1 |
           2 |
           4 |
           5 |
Query OK, 5 row(s) in set

taos> SELECT VAR_SAMP(id)
      FROM test_var;
        var_samp(id)        |
============================
         2.500000000000000 |
Query OK, 1 row(s) in set
```

#### SPREAD

```sql
SPREAD(expr)
```

**Function Classification**: Aggregate function.

**Function Description**: Calculates the difference between the maximum and minimum values of a column in the table.

**Return Data Type**: DOUBLE.

**Applicable Data Types**: INTEGER, TIMESTAMP.

**Applicable to**: Tables and supertables.

### Percentile and Cardinality Estimation

#### APERCENTILE

```sql
APERCENTILE(expr, p [, algo_type])

algo_type: {
    "default"
  | "t-digest"
}
```

**Function Classification**: Aggregate function.

**Function Description**: Calculates the approximate percentile ranks of values in a specified column of a table/supertable, similar to the PERCENTILE function but returns an approximate result.

**Return Data Type**: DOUBLE.

**Applicable Data Types**: Numeric types.

**Applicable to**: Tables and supertables.

**Description**:

- The range of p is [0,100], where 0 is equivalent to MIN and 100 is equivalent to MAX.
- algo_type can be "default" or "t-digest". When the input is "default", the function uses a histogram-based algorithm for calculation. When the input is "t-digest", it uses the t-digest algorithm to calculate the approximate percentile. If algo_type is not specified, the "default" algorithm is used.
- The approximate result of the "t-digest" algorithm is sensitive to the order of input data, and different input orders may result in slight discrepancies in supertable queries.

#### HYPERLOGLOG

```sql
HYPERLOGLOG(expr)
```

**Function Classification**: Aggregate function.

**Function Description**:

- Uses the hyperloglog algorithm to return the cardinality of a column. This algorithm significantly reduces memory usage with large data volumes, providing an estimated cardinality with a standard error of 0.81%.
- For smaller data volumes, this algorithm may not be very accurate. Alternatively, use `select count(data) from (select unique(col) as data from table)`.

**Return Result Type**: INTEGER.

**Applicable Data Types**: Any type.

**Applicable to**: Tables and supertables.

#### PERCENTILE

```sql
PERCENTILE(expr, p [, p1] ... )
PERCENTILE(expr, p) OVER(window_spec)
```

**Function Classification**: Aggregate function.

**Window Usage**: With `OVER(window_spec)`, `PERCENTILE` evaluates the current window frame and returns a result for each input row. For the syntax, default frame, and restrictions of `window_spec`, see [Window Functions](../07-window-function.md). The following descriptions apply to calls without `OVER`.

**Function Description**: Calculates the percentile values for a column in a table.

**Return Data Type**: The function requires a minimum of 2 parameters and can accept up to 11 parameters. It can return up to 10 percentile values at once. When the number of parameters is 2, it returns one percentile as a DOUBLE. When the number of parameters is more than 2, it returns a VARCHAR type, formatted as a JSON array containing multiple return values.

**Applicable Fields**: Numeric types.

**Applicable to**: Tables.

**Usage Instructions**:

- The PERCENTILE function is not applicable to virtual table.
- *P* values range from 0≤*P*≤100, where P=0 is equivalent to MIN and P=100 is equivalent to MAX;
- When calculating multiple percentiles for the same column, it is recommended to use one PERCENTILE function with multiple parameters to significantly reduce the response time of the query.
  For example, using the query SELECT percentile(col, 90, 95, 99) FROM table performs better than SELECT percentile(col, 90), percentile(col, 95), percentile(col, 99) from table.

### String Aggregation

#### GROUP_CONCAT

```sql
GROUP_CONCAT(expr)
```

**Function Classification**: Aggregate function.

**Function Description**: Concatenate the non-null fields of a table.

**Version**: ver-3.3.8.0

**Return Data Type**: VARCHAR.

**Applicable Data Types**: String types.

**Applicable to**: Tables and supertables.

**Example**:

```sql
taos> SELECT
        str1,
        str2
      FROM test_var;
     id      |      id      |
=============================
          a1 |       b1     |
          a2 |       b2     |
          a3 |       b3     |
Query OK, 3 row(s) in set

taos> SELECT GROUP_CONCAT(str1, str2, ':')
      FROM test_var;
         group_concat(str1, str2, ':')   |
==========================================
         a1b1:a2b2:a3b3                  |
Query OK, 1 row(s) in set
```

### Distribution Statistics

#### HISTOGRAM

```sql
HISTOGRAM(expr, bin_type, bin_description, normalized)
```

**Function Classification**: Set function.

**Function Description**: Statistics of data distribution according to user-specified intervals.

**Return Result Type**: If the normalized parameter is set to 1, the result type is DOUBLE, otherwise it is BIGINT.

**Applicable Data Types**: Numeric fields.

**Applicable to**: Tables and supertables.

**Detailed Description**:

- bin_type: User-specified bucket type, valid inputs are "user_input", "linear_bin", "log_bin".
- bin_description: Describes how to generate bucket intervals, for the three types of buckets, the descriptions are as follows (all in JSON format strings):
  - "user_input": "[1, 3, 5, 7]"
       User specifies the exact values for bins.

  - "linear_bin": "\{"start": 0.0, "width": 5.0, "count": 5, "infinity": true}"
       "start" indicates the starting point of data, "width" indicates the offset for each bin, "count" is the total number of bins, "infinity" indicates whether to add (-inf, inf) as the interval start and end points,
       generating intervals as [-inf, 0.0, 5.0, 10.0, 15.0, 20.0, +inf].

  - "log_bin": "\{"start":1.0, "factor": 2.0, "count": 5, "infinity": true}"
       "start" indicates the starting point of data, "factor" indicates the exponential growth factor, "count" is the total number of bins, "infinity" indicates whether to add (-inf, inf) as the interval start and end points,
       generating intervals as [-inf, 1.0, 2.0, 4.0, 8.0, 16.0, +inf].
- normalized: Whether to normalize the results to between 0 and 1. Valid inputs are 0 and 1.

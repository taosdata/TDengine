---
sidebar_label: Time-Series Functions
title: Time-Series Functions
description: Syntax and usage of sequential analysis, time-series aggregate, and interpolation functions
---

## Sequential Analysis Functions

Sequential analysis functions are tailor-made by TDengine to meet the query scenarios of time-series data. In general databases, implementing similar functionalities usually requires complex query syntax and is inefficient. TDengine has built these functionalities into functions, greatly reducing the user's cost of use.

When the input result set contains no `TIMESTAMP` column, `DIFF`, `CSUM`, `MAVG`, `STATECOUNT`, `LAG`, `LEAD`, and `FILL_FORWARD` can run on the upstream operator's input row order. To make the row order stable, use an explicit `ORDER BY` in the subquery; otherwise, the row order comes from the execution plan's natural output order and is not guaranteed to remain stable across executions, versions, or data distribution changes.

### CSUM

```sql
CSUM(expr)
CSUM(expr) OVER(window_spec)
```

**Function Classification**: Pipeline set function.

**Window Usage**: `CSUM(expr) OVER(window_spec)` requires a window `ORDER BY` and accumulates independently within each window partition. Only the `ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW` frame is supported; this frame is used automatically when omitted. For the full syntax and restrictions of `window_spec`, see [Window Functions](../07-window-function.md). The following descriptions apply to calls without `OVER`.

**Function Description**: Cumulative sum, ignoring NULL values.

When used with `PARTITION BY`, `CSUM` starts an independent cumulative sum for each partition. State is not carried between partitions. Within each partition, values are accumulated in effective timeline order. If the input has no `TIMESTAMP` column, accumulation follows the upstream input row order; use `ORDER BY` in a subquery when that order must be stable.

For example, the following query calculates an independent cumulative current for each subtable. The partition expression can also be a tag or ordinary column when valid in the query.

```sql
SELECT
  tbname,
  ts,
  CSUM(current) AS cumulative_current
FROM meters
PARTITION BY tbname
ORDER BY tbname, ts;
```

**Return Result Type**: If the input column is an integer type, the return value is long integer (int64_t), for floating-point numbers, the return value is double precision floating point (Double). For unsigned integer types, the return value is unsigned long integer (uint64_t).

**Applicable Data Types**: Numeric types.

**Nested Subquery Support**: Applicable to inner and outer queries.

**Applicable to**: Tables and supertables.

**Usage Instructions**:

- Does not support +, -, *, / operations, such as csum(col1) + csum(col2).
- Cannot be used together with aggregation functions. This function can be applied to both basic tables and supertables.
- With a self-selected timeline, csum does not depend on time values and computes by row order. Still reports errors for real (non-NULL) duplicate timestamps; NULL time rows do not trigger duplicate timestamp checks.
- When the input result set contains no `TIMESTAMP` column, `CSUM` accumulates values in input row order.

### DERIVATIVE

```sql
DERIVATIVE(expr, time_interval, ignore_negative)

ignore_negative: {
    0
  | 1
}
```

**Function Classification**: Pipeline set function.

**Function Description**: Calculates the rate of change per unit of a column in the table. The length of the unit time interval can be specified by the time_interval parameter, which can be as short as 1 second (1s); the value of the ignore_negative parameter can be 0 or 1, where 1 means to ignore negative values. For queries on tables with composite primary keys, if there are multiple records with the same timestamp, only the data with the smallest composite primary key is involved in the calculation.

**Return Data Type**: DOUBLE.

**Applicable Data Types**: Numeric types.

**Applicable to**: Tables and supertables.

**Usage Instructions**:

- Can be used with the columns associated with the selection. For example: select _rowts, DERIVATIVE(col1, 1s, 1) from tb1.
- With a self-selected timeline, duplicate timestamp rows output NULL (avoiding division by zero) without updating the previous value; NULL time rows also output NULL. Output row count is always N-1.
- With a disordered self-selected timeline, derivative can still execute but time differences alternate between positive and negative, producing physically meaningless slope values. Use `ORDER BY` in the subquery to ensure ordering.
- In `CREATE STREAM ... AS SELECT`, `time_interval` can directly reference a native point's tag, for example `DERIVATIVE(current, rate_interval, 0)`. A supertable trigger requires `PARTITION BY tbname`; a fixed child table can omit partitioning. Supported inputs are `%%tbname`, `%%trows`, and single-source subqueries that project the tag unchanged. Ordinary `SELECT` does not support tag arguments. Ordinary columns and expressions over tags are not accepted as the second argument; `ignore_negative` remains a literal `0` or `1`.
- String tags (`VARCHAR`, `BINARY`, `NCHAR`) contain a positive integer duration with a fixed unit: `b`, `u`, `a`, `s`, `m`, `h`, `d`, or `w`. Integer tags contain ticks at the source database precision. The duration must be at least one second, exactly representable at that precision, and no greater than `INT64_MAX` ticks. This unit does not change the window width: the same input produces twice the numerical rate with `'2s'` as with `'1s'`.
- Tag arguments support single-level `INTERVAL`, `SESSION`, `COUNT_WINDOW`, `STATE_WINDOW`, and `EVENT_WINDOW` triggers. Nested windows, multiple START conditions, `PERIOD`, and standalone `SLIDING` are excluded. An invalid tag value produces NULL rates for that call while other valid result columns and points continue computing. A unit tag that is not an explicit partition key can be changed with `SET TAG`; subsequent calculations use the effective value. The update alone does not recalculate historical results. A unit tag referenced by an active stream cannot be dropped.

### DIFF

```sql
DIFF(expr [, ignore_option])

ignore_option: {
    0
  | 1
  | 2
  | 3
}
```

**Function Classification**: Pipeline set function.

**Function Description**: Calculates the difference between a specific column in the table and the current column's previous valid value. ignore_option can be 0|1|2|3, and can be omitted, defaulting to 0.

- `0` means do not ignore (diff result) negative values and do not ignore null values
- `1` means treat (diff result) negative values as null values
- `2` means do not ignore (diff result) negative values but ignore null values
- `3` means ignore (diff result) negative values and ignore null values
- For queries on tables with composite primary keys, if there are multiple records with the same timestamp, only the data with the smallest composite primary key is involved in the calculation.

**Return Data Type**: For bool, timestamp, and integer value types, returns int_64; for floating-point types, returns double; if the diff result overflows, it returns the overflowed value.

**Applicable Data Types**: Numeric types, timestamp, and bool types.

**Applicable to**: Tables and supertables.

**Usage Instructions**:

- diff calculates the difference between the specific column of the current row and the previous valid data of the same column, where the previous valid data refers to the nearest non-null value in the same column with a smaller timestamp.
- For numeric types, the diff result is the corresponding arithmetic difference; for timestamp types, the difference is calculated based on the timestamp precision of the database; for bool types, true is considered as 1, and false as 0
- If the current row data is null or no previous valid data is found in the same column, the diff result is null
- When ignoring negative values (ignore_option set to 1 or 3), if the diff result is negative, the result is set to null, then filtered according to the null value filtering rules
- When the diff result overflows, whether the result is `a negative value to be ignored` depends on whether the logical operation result is positive or negative, for example, the value of 9223372036854775800 - (-9223372036854775806) exceeds the range of BIGINT, the diff result will show the overflow value -10, but it will not be ignored as a negative value
- A single statement can use one or multiple diffs, and each diff can specify the same or different ignore_option; when there is more than one diff in a single statement, only when all diff results of a row are null and all ignore_options are set to ignore null values, the row is excluded from the result set
- Can be used with associated columns. For example: select _rowts, DIFF() from.
- When there is no composite primary key, if different subtables have data with the same timestamp, a "Duplicate timestamps not allowed" message will be displayed
- When using composite primary keys, the timestamp and composite primary key combinations of different subtables may be the same, which row is used depends on which one is found first, meaning that the results of running diff() multiple times in this situation may vary.
- With a self-selected timeline, duplicate timestamp rows output NULL without updating the previous value (the next non-duplicate row uses the last valid row for calculation); NULL time rows also output NULL. Output row count is always N-1.
- When the input result set contains no `TIMESTAMP` column, `DIFF` computes adjacent-row differences in input row order. The output row count is still N-1.

### FILL_FORWARD

```sql
FILL_FORWARD(expr)
```

**Function Classification**: Pipeline set function.

**Function Description**: Replace the nulls with the previous nonnull value, and keep it null if all previous ones are null.

**Return Result Type**: Same as the input type.

**Applicable Data Types**: Numeric types, String types.

**Applicable to**: Tables and supertables.

**Usage Notes**:

- Support +, -, *, / operations, such as fill_forward(col1) + fill_forward(col2);
- When the input result set contains no `TIMESTAMP` column, `FILL_FORWARD` fills NULL values from the previous non-NULL value in input row order.

**Example**:

```sql
taos> SELECT
        _rowts,
        f1,
        f2,
        FILL_FORWARD(f1),
        FILL_FORWARD(f2),
        FILL_FORWARD(f1) * FILL_FORWARD(f2)
      FROM db.tb;
         _rowts          |     f1      |       f2       |   fill_forward(f1)   |   fill_forward(f2)     | fill_forward(f1)*fill_forward(f2) |
============================================================================================================================================
 2025-12-02 01:01:01.000 |           1 |       2.000000 |                    1 |               2.000000 |                          2.000000 |
 2025-12-02 01:01:02.000 |        NULL |       4.000000 |                    1 |               4.000000 |                          4.000000 |
 2025-12-02 01:01:03.000 |           5 |           NULL |                    5 |               4.000000 |                         20.000000 |
 2025-12-02 01:01:04.000 |           7 |       8.000000 |                    7 |               8.000000 |                         56.000000 |
Query OK, 4 row(s) in set
```

### MAVG

```sql
MAVG(expr, k)
```

**Function Classification**: Pipeline set function.

**Function Description**: Calculates the moving average of consecutive k values. If the number of input rows is less than k, no result is output. The valid input range for parameter k is 1 ≤ k ≤ 1000.

**Return Result Type**: DOUBLE.

**Applicable Data Types**: Numeric types.

**Nested Subquery Support**: Applicable to inner and outer queries.

**Applicable to**: Tables and supertables.

**Usage Notes**:

- Does not support +, -, *, / operations, such as mavg(col1, k1) + mavg(col2, k1);
- Can only be used with regular columns, selection, and projection functions, not with aggregation functions;
- When the input result set contains no `TIMESTAMP` column, `MAVG` calculates the moving average over the input row order.
- When used with a window clause, `MAVG` is calculated only from samples inside the current window and does not continue state across windows.

### STATECOUNT

```sql
STATECOUNT(expr, oper, val)
```

**Function Classification**: Pipeline set function.

**Function Description**: Returns the number of consecutive records that meet a certain condition, with the result appended as a new column to each row. The condition is calculated based on the parameters, adding 1 if the condition is true, resetting to -1 if false, and skipping the data if it is NULL.

**Parameter Range**:

- oper: "LT" (less than), "GT" (greater than), "LE" (less than or equal to), "GE" (greater than or equal to), "NE" (not equal to), "EQ" (equal to), case insensitive.
- val: Numeric

**Return Result Type**: INTEGER.

**Applicable Data Types**: Numeric types.

**Nested Subquery Support**: Applicable to inner and outer queries.

**Applicable to**: Tables and supertables.

**Usage Notes**:

- When the input result set contains no `TIMESTAMP` column, `STATECOUNT` counts consecutive states in input row order.
- When used with a window clause, `STATECOUNT` counts consecutive records only inside the current window and does not accumulate across windows.

### STATEDURATION

```sql
STATEDURATION(expr, oper, val, unit)
```

**Function Classification**: Pipeline set function.

**Function Description**: Returns the duration of time for consecutive records that meet a certain condition, with the result appended as a new column to each row. The condition is calculated based on the parameters, adding the time length between two records if the condition is true (the time length of the first record meeting the condition is counted as 0), resetting to -1 if false, and skipping the data if it is NULL.

**Parameter Range**:

- oper: `'LT'` (less than), `'GT'` (greater than), `'LE'` (less than or equal to), `'GE'` (greater than or equal to), `'NE'` (not equal to), `'EQ'` (equal to), case insensitive, but must be enclosed in `''`.
- val: Numeric
- unit: Time unit of the duration, possible values: 1b (nanoseconds), 1u (microseconds), 1a (milliseconds), 1s (seconds), 1m (minutes), 1h (hours), 1d (days), 1w (weeks). If omitted, defaults to the current database precision.

**Return Result Type**: INTEGER.

**Applicable Data Types**: Numeric types.

**Nested Subquery Support**: Not applicable to subqueries.

**Applicable to**: Tables and supertables.

**Usage Notes**:

- When used with a window clause, `STATEDURATION` measures continuous duration only inside the current window and does not accumulate across windows.
- With a self-selected timeline, NULL time rows output -1 (do not participate in time difference calculation).
- With a disordered self-selected timeline, stateduration can still execute but time differences may be negative, causing negative or jumping duration values. Use `ORDER BY` in the subquery to ensure ordering.

### LAG

```sql
LAG(expr, offset[, default_val])
```

**Function Classification**: Pipeline set function.

**Function Description**: Returns the value of `expr` from the row that is `offset` rows before the current row.

**Return Data Type**: Same as the data type of `expr`.

**Applicable Data Types**: All data types.

**Applicable to**: Tables and supertables.

**Usage Instructions**:

- `offset` must be an integer greater than 0. When used as a SQL standard window function with an `OVER` clause, `offset` may be 0, which refers to the current row. See [Window Functions](../07-window-function.md#value-window-functions).
- `default_val` is optional. It is returned when the target row does not exist; if omitted, `NULL` is returned.
- `default_val` must be type-compatible with `expr`.
- `LAG` is evaluated on the row order of the input result set; you can use `ORDER BY` to change the evaluation order.
- When the input result set contains no `TIMESTAMP` column, `LAG` still returns the value from the row that is `offset` rows before the current row in input row order.
- It can be used together with `_rowts`, `tbname`, tag columns, and also in subqueries and `PARTITION BY` scenarios.
- When used with a window clause, `LAG` is evaluated only within the current window in window-local row order and does not carry state across windows.

### LEAD

```sql
LEAD(expr, offset[, default_val])
```

**Function Classification**: Pipeline set function.

**Function Description**: Returns the value of `expr` from the row that is `offset` rows after the current row.

**Return Data Type**: Same as the data type of `expr`.

**Applicable Data Types**: All data types.

**Applicable to**: Tables and supertables.

**Usage Instructions**:

- `offset` must be an integer greater than 0. When used as a SQL standard window function with an `OVER` clause, `offset` may be 0, which refers to the current row. See [Window Functions](../07-window-function.md#value-window-functions).
- `default_val` is optional. It is returned when the target row does not exist; if omitted, `NULL` is returned.
- `default_val` must be type-compatible with `expr`.
- `LEAD` is evaluated on the row order of the input result set; you can use `ORDER BY` to change the evaluation order.
- When the input result set contains no `TIMESTAMP` column, `LEAD` still returns the value from the row that is `offset` rows after the current row in input row order.
- It can be used together with `_rowts`, `tbname`, tag columns, and also in subqueries and `PARTITION BY` scenarios.
- When used with a window clause, `LEAD` is evaluated only within the current window in window-local row order and does not read rows from the next window.

## Time-Series Special Aggregate Functions

Time-series special aggregate functions are aggregate functions specifically designed for time-series data scenarios in TDengine.

### ELAPSED

```sql
ELAPSED(ts_primary_key [, time_unit])
```

**Function Classification**: Aggregate function.

**Function Description**: The elapsed function expresses the continuous duration within the statistical period, and when used in conjunction with the twa function, it can calculate the area under the statistical curve. When specifying a window with the INTERVAL clause, it calculates the time range covered by data in each window within the given time range; if there is no INTERVAL clause, it returns the time range covered by data for the entire given time range. Note that ELAPSED does not return the absolute value of the time range, but the number of units obtained by dividing the absolute value by the time_unit. Stream computing only supports this function in FORCE_WINDOW_CLOSE mode.

**Return Result Type**: DOUBLE.

**Applicable Data Types**: TIMESTAMP.

**Applicable to**: Tables, supertables, outer queries of nested queries

**Notes**:

- The `ts_primary_key` parameter can be the primary key column or a regular TIMESTAMP column from a subquery output. When the subquery does not output a primary key column, elapsed can use the self-selected timeline column (the first TIMESTAMP column in the output schema).
- elapsed can specify a TIMESTAMP column different from the current effective timeline. In this case, elapsed computes the time span using the specified column without affecting other functions' timeline selection in the same query.
- The time unit of the returned value is specified by the `time_unit` parameter, with the minimum being the time resolution of the database. If the `time_unit` parameter is not specified, the time resolution of the database is used as the time unit. Supported time units `time_unit` include: 1b (nanosecond), 1u (microsecond), 1a (millisecond), 1s (second), 1m (minute), 1h (hour), 1d (day), 1w (week).
- Can be used in combination with interval, returning the timestamp difference for each time window. It is important to note that, except for the first and last time windows, the timestamp differences for the middle windows are all the length of the window.
- order by asc/desc does not affect the calculation of the difference.
- For supertables, it needs to be used in combination with the group by tbname clause, and cannot be used directly.
- For regular tables, it is not supported in combination with the group by clause.
- For nested queries, elapsed can use any TIMESTAMP column output by the inner query. If no TIMESTAMP column is output, elapsed cannot be used.
- With a disordered self-selected timeline, elapsed results depend on the time difference between the first and last input rows, which may not equal the actual time span. Use `ORDER BY` in the subquery to ensure ordering.
- Not supported in combination with leastsquares, diff, derivative, top, bottom, last_row, interp, and other functions.

### IRATE

```sql
IRATE(expr)
```

**Function Classification**: Aggregate function.

**Function Description**: Calculates the instantaneous growth rate. It uses the last two sample data points in the time interval to calculate the instantaneous growth rate; if these two values are decreasing, then only the last value is used for the calculation, rather than the difference between the two. For queries on tables with composite primary keys, if there are multiple data points with the same timestamp, only the data corresponding to the smallest composite primary key is used in the calculation.

**Return Data Type**: DOUBLE.

**Applicable Data Types**: Numeric types.

**Applicable to**: Tables and supertables.

**Usage Instructions**:

- With a self-selected timeline, duplicate timestamp points are skipped; if all timestamps are identical, returns 0. NULL time rows are skipped.
- irate internally selects the two points with the largest time values, so results remain meaningful even with disordered input.

### TWA

```sql
TWA(expr)
```

**Function Classification**: Aggregate function.

**Function Description**: Time-weighted average function. Calculates the time-weighted average of a column in a table over a period of time. For queries on tables with composite primary keys, if there are multiple data points with the same timestamp, only the data corresponding to the smallest composite primary key is used in the calculation. Stream computing supports this function only in FORCE_WINDOW_CLOSE mode.

**Return Data Type**: DOUBLE.

**Applicable Data Types**: Numeric types.

**Applicable to**: Tables and supertables.

**Usage Instructions**:

- With a self-selected timeline, duplicate timestamp points are skipped (zero area contribution); NULL time rows are skipped for weighting calculation.
- With a disordered self-selected timeline, twa can still execute but negative time differences produce negative weights, causing the weighted average to deviate from the true mean. Use `ORDER BY` in the subquery to ensure ordering.

### TWAVG_LINEAR/TWAVG_LOCF

```sql
TWAVG_LINEAR(expr)
TWAVG_LOCF(expr)
```

**Function Classification**: Aggregate function.

**Function Description**: Time-weighted average over the query time range, i.e. the integral of `expr` over time divided by the covered time span. The two variants differ only in how the value between two consecutive points is weighted: `TWAVG_LINEAR` assumes the value changes linearly (trapezoidal area) and `TWAVG_LOCF` holds the previous value constant until the next point (last observation carried forward, rectangular area). `TWAVG_LINEAR` is equivalent to `TWA`.

**Version**: ver-3.4.3.0

**Return Data Type**: DOUBLE.

**Applicable Data Types**: Numeric types (including DECIMAL).

**Applicable to**: Tables and supertables.

**Usage Instructions**:

- At an INTERVAL window boundary, `TWAVG_LINEAR` linearly interpolates the boundary value while `TWAVG_LOCF` carries the previous point forward.
- Duplicate timestamps and NULL value rows are skipped. Use `ORDER BY` in a subquery to guarantee timeline ordering.
- DECIMAL input is computed as DOUBLE and the return type is still DOUBLE (unlike `AVG`, which preserves a DECIMAL output).

### TWSUM_LINEAR/TWSUM_LOCF

```sql
TWSUM_LINEAR(expr [, time_unit])
TWSUM_LOCF(expr [, time_unit])
```

**Function Classification**: Aggregate function.

**Function Description**: Time-weighted sum, i.e. the time-integral of `expr` (the area under the curve). `TWSUM_LINEAR` uses linear (trapezoidal) weighting between points; `TWSUM_LOCF` uses last-observation-carried-forward (rectangular) weighting. Unlike the average and variance functions, the result carries a time unit; `time_unit` sets that unit (e.g. `1s`, `1m`, `1h`) and defaults to seconds (`1s`) when omitted. The `time_unit` follows the same rules as `ELAPSED` and must not be smaller than the database time precision.

**Version**: ver-3.4.3.0

**Return Data Type**: DOUBLE.

**Applicable Data Types**: Numeric types including DECIMAL (`expr`); the optional `time_unit` is a time-duration literal.

**Applicable to**: Tables and supertables.

**Usage Instructions**:

- A single-point window has zero span and returns 0.
- Boundary handling and timeline requirements match `TWAVG_LINEAR`/`TWAVG_LOCF`.
- DECIMAL input is computed as DOUBLE and the return type is still DOUBLE.

### TWVAR_LINEAR/TWVAR_LOCF

```sql
TWVAR_LINEAR(expr)
TWVAR_LOCF(expr)
```

**Function Classification**: Aggregate function.

**Function Description**: Time-weighted population variance over the query time range: the time-weighted mean of the squared deviation from the time-weighted average, i.e. `(1/T)·∫(v−μ)² dt` where `μ` is the time-weighted average. `TWVAR_LINEAR` uses linear (trapezoidal) weighting between points; `TWVAR_LOCF` uses last-observation-carried-forward (rectangular) weighting. The result is unit-free.

**Version**: ver-3.4.3.0

**Return Data Type**: DOUBLE.

**Applicable Data Types**: Numeric types (including DECIMAL).

**Applicable to**: Tables and supertables.

**Usage Instructions**:

- A single-point window has zero spread and returns 0.
- Boundary handling and timeline requirements match `TWAVG_LINEAR`/`TWAVG_LOCF`.
- DECIMAL input is computed as DOUBLE and the return type is still DOUBLE.

### BIT_DURATION

```sql
BIT_DURATION(expr [, mask [, flag]])
```

**Function Classification**: Aggregate function.

**Version**: v3.4.3.7.

**Function Description**: Calculates the duration of the masked binary state for an integer measurement. `mask` defaults to `1` and ranges from `1` to `INT64_MAX`; `flag` defaults to `0`.

- `flag=0`: Accumulates the duration for which the masked state is non-zero.
- `flag=1`: Accumulates the duration for which the masked state is zero.
- `flag=2`: Returns the total duration from the first valid record to the last valid record.

**Return Data Type**: BIGINT.

**Applicable Data Types**: TINYINT, SMALLINT, INT, BIGINT, corresponding unsigned types, and BOOL.

**Applicable to**: Tables and supertables.

**Usage Notes**:

- The result uses the database timestamp precision as its unit.
- Interval windows carry the preceding valid state to the window start using LOCF. If a non-window plan does not provide an out-of-range predecessor, calculation starts at the first valid row visible to the aggregate.
- In interval windows with a right-side boundary record, the final state is carried to the window end using LOCF. Boundary masks are evaluated on the original integer value without floating-point conversion. Windows, groups, and supertable subtables do not share state.
- NULL rows are skipped without changing the previous valid state. An empty table produces no result row; a non-window aggregate with input rows that are all NULL returns 0. A window with a valid predecessor follows the boundary state-carrying rules above.
- With `flag=2`, `mask` is accepted for signature consistency but does not affect the first-to-last timestamp difference; fewer than two valid records return 0.
- `mask` and `flag` must be constants; `mask` cannot be 0, and `flag` must be 0, 1, or 2. Floating-point, string, binary, JSON, and timestamp inputs are not supported.
- Input must be in ascending timestamp order; descending or otherwise invalid timelines are rejected.

### VALUE_CHANGES

```sql
VALUE_CHANGES(expr [, ignore_null])

ignore_null: {
    0
  | 1
}
```

**Function Classification**: Aggregate function.

**Version**: ver-3.4.3.0

**Function Description**: Counts how many times the value of a column changes between adjacent points along the effective timeline. Scanning rows in ascending timestamp order, each value is compared to the previous participating value; a change is counted when they differ. The first row is never counted. The optional `ignore_null` controls NULL handling and defaults to `1`.

- `1` (default): NULL is ignored; comparison happens only between adjacent non-NULL values, and NULL rows are skipped transparently.
- `0`: NULL participates in the comparison; a non-NULL↔NULL transition counts as one change, while NULL↔NULL is not a change.

**Return Data Type**: BIGINT.

**Applicable Data Types**: All types (numeric types, timestamp, BOOL, VARCHAR, NCHAR, VARBINARY, DECIMAL).

**Applicable to**: Tables and supertables.

**Usage Instructions**:

- The first row has no predecessor and is not counted; `n` rows yield at most `n-1` changes.
- Equality reuses the engine's built-in per-type comparison: floating point uses epsilon-tolerant equality, adjacent `NaN` and `NaN` are treated as unchanged, and `NaN` versus a number counts as a change; strings and VARBINARY are compared byte-wise; BOOL is compared as 0/1; DECIMAL is compared as DOUBLE.
- When used with a window clause (`INTERVAL`/`STATE_WINDOW`/`SESSION`/`EVENT_WINDOW`/`COUNT_WINDOW`), each window is counted independently and the first row of a window is not compared to the previous window's last row.
- With `PARTITION BY`/`GROUP BY`, each group is counted independently and no comparison crosses groups.
- For tables with a composite primary key, when multiple rows share the same timestamp only the row with the smallest composite key participates; without a composite key, duplicate timestamps raise "Duplicate timestamps not allowed".
- An out-of-order effective timeline raises an error; use `ORDER BY ts` in a subquery to enforce ordering before counting.
- Cannot be used on system tables.

**Examples**:

```sql
taos> SELECT VALUE_CHANGES(current)
      FROM meters;
 value_changes(current) |
=========================
                      2 |

taos> SELECT VALUE_CHANGES(current, 0)
      FROM meters;
 value_changes(current, 0) |
============================
                         4 |
```

### BIT_CHANGES

```sql
BIT_CHANGES(expr [, mask [, flag]])

mask: a non-negative integer constant from 0 to INT64_MAX; default is 1

flag: {
    0
  | 1
  | 2
}
```

**Function Classification**: Aggregate function.

**Version**: ver-3.4.3.0

**Function Description**: Counts changes in selected bits of an integer measurement. For each row, the function first computes `expr & mask`, compares the masked value with the previous participating row, and counts the transition according to `flag`. The first row has no predecessor and is not counted.

**Parameters**:

- `expr`: Required. Supports `TINYINT`, `SMALLINT`, `INT`, `BIGINT`, the corresponding unsigned integer types, and `BOOL`.
- `mask`: Optional integer constant. Defaults to `1`, which checks the least significant bit. When `mask=0`, every masked value is zero and the result is 0.
- `flag`: Optional constant `0`, `1`, or `2`. Defaults to `0`.
  - `0`: Count transitions from `0` to non-zero.
  - `1`: Count transitions from non-zero to `0`.
  - `2`: Count transitions in both directions.

**Return Data Type**: BIGINT.

**Applicable to**: Tables and supertables.

**Usage Instructions**:

- NULL/None rows are skipped. They do not participate in comparison and do not reset the previous participating value. For example, `1, NULL, 0` produces one change with `flag=2`.
- The first row is not counted, so `n` rows produce at most `n-1` comparisons. Empty input produces no result row; a single row or all-NULL input returns 0.
- With `PARTITION BY` or `GROUP BY`, each group is counted independently and no comparison crosses groups.
- With a window clause, each window is counted independently; the first row of a window is not compared with the last row of the previous window.
- `mask` and `flag` must be constants. Column references, strings, and floating-point expressions are invalid.
- Non-integer `expr`, invalid `mask`/`flag`, and system-table input are rejected.

**Examples**:

Assume that `status_bits` contains `0, 1, 3, 2, 0` in timestamp order:

```sql
-- Check the least significant bit and count 0 -> non-zero transitions
SELECT BIT_CHANGES(status_bits)
FROM device_status;

-- Check the low four bits and count both directions
SELECT BIT_CHANGES(status_bits, 15, 2)
FROM device_status;

-- Count alarm-bit clears independently for each subtable
SELECT
  tbname,
  BIT_CHANGES(status_bits, 4, 1)
FROM meters
PARTITION BY tbname;

-- Count both directions independently in each 10-minute window
SELECT
  _wstart,
  BIT_CHANGES(status_bits, 1, 2)
FROM device_status
INTERVAL(10m);
```

## Interpolation Functions

Interpolation functions are used to return interpolated values at specified time slices.

### INTERP

```sql
INTERP(expr [, ignore_null_values])

ignore_null_values: {
    0
  | 1
}
```

**Function Classification**: Set function.

**Function Description**: Returns the record value or interpolated value of a specified column at a specified time slice. The ignore_null_values parameter can be 0 or 1, where 1 means to ignore NULL values, default is 0. When ignore_null_values is set to 1, other NULL value samples will be ignored during interpolation.

**Return Data Type**: Same as the field type.

**Applicable Data Types**: Numeric types.

**Applicable to**: Tables and supertables.

Usage Instructions:

- INTERP is used to obtain the record value of a specified column at the specified time slice. It has a dedicated syntax (interp_clause) when used. For syntax introduction, see [reference link](../01-query.md#interp).
- When there is no row data that meets the conditions at the specified time slice, the INTERP function will interpolate according to the settings of the [FILL clause](../01-query.md#fill-clause).
- When INTERP is applied to a supertable, it will sort all the subtable data under that supertable by primary key column and perform interpolation calculations, and can also be used with PARTITION BY tbname to force the results to a single timeline.
- When using INTERP with FILL PREV/NEXT/NEAR modes, its behavior differs from window queries: the `ignore_null_values` parameter affects the search for adjacent valid data. If the parameter is set to ignore NULL data, adjacent NULL data will not be used for interpolation. Instead, the search will continue until a non-NULL value is found.
- INTERP can be used with the pseudocolumn _irowts to return the timestamp corresponding to the interpolation point (supported from version 3.0.2.0).
- INTERP can be used with the pseudocolumn _isfilled to display whether the return result is from the original record or generated by the interpolation algorithm (supported from version 3.0.3.0).
- INTERP can only use the pseudocolumn `_irowts_origin` when using FILL PREV/NEXT/NEAR modes. `_irowts_origin` is supported from version 3.3.4.9.
- For queries on tables with composite primary keys, if there are data with the same timestamp, only the data with the smallest composite primary key participates in the calculation.
- With a self-selected timeline, NULL time rows are skipped; interpolation uses non-NULL time rows only. With a disordered self-selected timeline, interp can still execute but adjacent points have non-contiguous time values, making linear interpolation results physically meaningless. Use `ORDER BY` in the subquery to ensure ordering.

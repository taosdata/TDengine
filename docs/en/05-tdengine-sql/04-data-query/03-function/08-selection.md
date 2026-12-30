---
sidebar_label: Selection Functions
title: Selection Functions
description: Syntax and usage of selection functions
toc_max_heading_level: 4
---

## Selection Functions

Selection functions choose one or more rows from the query result set based on semantics. Users can specify the output of the ts column or other columns (including tbname and tag columns), making it easy to know which data row the selected values originate from.

| Function | Classification | Rows returned |
|----------|----------------|---------------|
| FIRST, LAST, LAST_ROW, MAX, MIN, MODE | Aggregate function | One selected row |
| TOP, BOTTOM, SAMPLE, TAIL | Set function | The target is K rows. |
| SAMPLE_M4 | Set function | Returns the rows selected by the specified criteria and retention condition. |
| UNIQUE | Set function | One row per distinct value |
| COLS | Set function | Additional columns from the rows selected by its first argument |

### BOTTOM

```sql
BOTTOM(expr, k)
```

**Function Classification**: Pipeline set function.

**Function Description**: Calculates the smallest *k* non-NULL values of a column in a table/supertable. If multiple data entries have the same value and exceed the limit of k entries, the system randomly selects the required number of entries from those with the same value.

**Return Data Type**: Same as the applied field.

**Applicable Data Types**: Numeric types.

**Applicable to**: Tables and supertables.

**Usage Instructions**:

- *k* value range is 1≤*k*≤100;
- The system also returns the associated timestamp column;
- Limitation: BOTTOM function does not support the FILL clause.

### FIRST

```sql
FIRST(expr)
FIRST(expr) OVER(window_spec)
```

**Function Classification**: Pipeline aggregate function.

**Window Usage**: With `OVER(window_spec)`, `FIRST` returns the first non-`NULL` value in the current frame, with a result for each input row. The window `ORDER BY` determines the selection order. For the syntax, default frame, and restrictions of `window_spec`, see [Window Functions](../07-window-function.md). The following descriptions apply to calls without `OVER`.

**Function Description**: Returns the non-NULL value of the column on the earliest row of the effective timeline. The comparison uses the effective timeline, not the argument column. An argument that is a non-primary-key `TIMESTAMP` is not sorted by that column's value.

**Return Data Type**: Same as the applied field.

**Applicable Data Types**: All fields.

**Applicable to**: Tables and supertables.

**Usage Instructions**:

- To return the first non-NULL value of each column (earliest on the effective timeline), use `FIRST(*)`. When querying a supertable, if `multiResultFunctionStarReturnTags` is set to 0 (the default), `FIRST(*)` returns only the ordinary columns of the supertable; if set to 1, it returns both ordinary columns and tag columns.
- `FIRST(expr)` is not equivalent to `ORDER BY expr ASC LIMIT 1`. When querying a table or supertable directly, the effective timeline is the primary-key timestamp. To select the row with the smallest non-primary-key timestamp column, use `ORDER BY ... ASC LIMIT 1` on that column. For how the effective timeline is chosen, see [Timeline](../01-query.md#timeline).
- If all values in a column in the result set are NULL, the return for that column is also NULL;
- If all columns in the result set are NULL, no results are returned.
- For tables with composite primary keys, if there are multiple entries with the smallest timestamp, only the data with the smallest composite primary key is returned.
- With a self-selected timeline, NULL time rows are skipped during time-value comparison; the row with the smallest non-NULL time is returned. If all time values are NULL, an empty result is returned. When no TIMESTAMP column exists, the first row in input order is returned.

**Example**

The primary key of table `t` is `ts`. `pub_ts` is an ordinary timestamp column:

```sql
taos> SELECT
        ts,
        pub_ts,
        val
      FROM t;
           ts            |         pub_ts          | val |
==========================================================
 2026-01-01 00:00:00.000 | 2026-01-03 00:00:00.000 | a   |
 2026-01-02 00:00:00.000 | 2026-01-01 00:00:00.000 | b   |
Query OK, 2 row(s) in set

taos> SELECT FIRST(ts)
      FROM t;
        first(ts)        |
==========================
 2026-01-01 00:00:00.000 |
Query OK, 1 row(s) in set

taos> SELECT FIRST(pub_ts)
      FROM t;
      first(pub_ts)      |
==========================
 2026-01-03 00:00:00.000 |
Query OK, 1 row(s) in set
```

`FIRST(ts)` returns the earliest primary-key timestamp, `2026-01-01 00:00:00.000`. `FIRST(pub_ts)` returns `pub_ts` on that row, which is `2026-01-03 00:00:00.000`. To select the earliest row by `pub_ts` itself, use:

```sql
SELECT
  pub_ts,
  val
FROM t
ORDER BY pub_ts ASC
LIMIT 1;
```

This statement returns the row whose `pub_ts` is `2026-01-01 00:00:00.000` and whose `val` is `b`.

### LAST

```sql
LAST(expr)
LAST(expr) OVER(window_spec)
```

**Function Classification**: Pipeline aggregate function.

**Window Usage**: With `OVER(window_spec)`, `LAST` returns the last non-`NULL` value in the current frame, with a result for each input row. The window `ORDER BY` determines the selection order. For the syntax, default frame, and restrictions of `window_spec`, see [Window Functions](../07-window-function.md). The following descriptions apply to calls without `OVER`.

**Function Description**: Same as [FIRST](#first), but returns the non-NULL value of the column on the latest row of the effective timeline. The argument column is not used for ordering, and this is not equivalent to `ORDER BY expr DESC LIMIT 1`.

**Return Data Type**: Same as the applied field.

**Applicable Data Types**: All fields.

**Applicable to**: Tables and supertables.

**Usage Instructions**:

- To return the last non-NULL value of each column (latest on the effective timeline), use LAST(\*); when querying a supertable, and if multiResultFunctionStarReturnTags is set to 0 (default), LAST(\*) only returns the normal columns of the supertable; if set to 1, it returns both the normal and tag columns of the supertable.
- If all values in a column in the result set are NULL, the return result for that column is also NULL; if all columns in the result set are NULL, no result is returned.
- When used with supertables, if there are multiple rows with the same timestamp and it is the largest, one will be randomly returned, and it is not guaranteed that the same row will be selected in multiple runs.
- For tables with composite primary keys, if there are multiple records with the maximum timestamp, only the data with the largest corresponding composite primary key is returned.
- With a self-selected timeline, NULL time rows are skipped; the row with the largest non-NULL time is returned. If all time values are NULL, an empty result is returned. When no TIMESTAMP column exists, the last row in input order is returned.

### LAST_ROW

```sql
LAST_ROW(expr)
LAST_ROW(expr) OVER(window_spec)
```

**Function Classification**: Pipeline aggregate function.

**Window Usage**: With `OVER(window_spec)`, `LAST_ROW` returns the value from the last row in the current frame, including `NULL`, with a result for each input row. The window `ORDER BY` determines the selection order. For the syntax, default frame, and restrictions of `window_spec`, see [Window Functions](../07-window-function.md). The following descriptions apply to calls without `OVER`.

**Function Description**: Returns the last record of a table/supertable.

**Return Data Type**: Same as the applied field.

**Applicable Data Types**: All fields.

**Applicable to**: Tables and supertables.

**Usage Instructions**:

- To return the last record (timestamp largest) of each column, you can use LAST_ROW(\*); when querying a supertable, and if multiResultFunctionStarReturnTags is set to 0 (default), LAST_ROW(\*) only returns the normal columns of the supertable; if set to 1, it returns both the normal and tag columns of the supertable.
- When used with supertables, if there are multiple rows with the same timestamp and it is the largest, one will be randomly returned, and it is not guaranteed that the same row will be selected in multiple runs.
- Similar to the LAST function, for tables with composite primary keys, if there are multiple records with the maximum timestamp, only the data with the largest corresponding composite primary key is returned.
- With a self-selected timeline, NULL time rows are skipped; the row with the largest non-NULL time is returned. Behavior is consistent with LAST. When no TIMESTAMP column exists, the last row in input order is returned.

### MAX

```sql
MAX(expr)
MAX(expr) OVER(window_spec)
```

**Function Classification**: Pipeline aggregate function.

**Window Usage**: With `OVER(window_spec)`, `MAX` evaluates the current window frame and returns a result for each input row. For the syntax, default frame, and restrictions of `window_spec`, see [Window Functions](../07-window-function.md). The following descriptions apply to calls without `OVER`.

**Function Description**: Calculates the maximum value of a column in a table/supertable.

**Return Data Type**: Same as the applied field.

**Applicable Data Types**: Numeric types, VARCHAR, NCHAR.

**Applicable to**: Tables and supertables.

**Usage Instructions**:

- The max function can accept strings as input parameters, and when the input parameter is a string type, it returns the largest string value(supported from ver-3.3.3.0, function `max` only accept numeric parameter before ver-3.3.3.0).

### MIN

```sql
MIN(expr)
MIN(expr) OVER(window_spec)
```

**Function Classification**: Pipeline aggregate function.

**Window Usage**: With `OVER(window_spec)`, `MIN` evaluates the current window frame and returns a result for each input row. For the syntax, default frame, and restrictions of `window_spec`, see [Window Functions](../07-window-function.md). The following descriptions apply to calls without `OVER`.

**Function Description**: Calculates the minimum value of a column in a table/supertable.

**Return Data Type**: Same as the applied field.

**Applicable Data Types**: Numeric types, VARCHAR, NCHAR.

**Applicable to**: Tables and supertables.

**Usage Instructions**:

- The min function can accept strings as input parameters, and when the input parameter is a string type, it returns the smallest string value (supported from ver-3.3.3.0; before ver-3.3.3.0, `min` only accepted numeric parameters).

### MODE

```sql
MODE(expr)
```

**Function Classification**: Pipeline aggregate function.

**Function Description**: Returns the most frequently occurring value, if there are multiple values with the same highest frequency, it randomly outputs one of them.

**Return Data Type**: Consistent with the input data type.

**Applicable Data Types**: All field types.

**Applicable to**: Tables and supertables.

### SAMPLE

```sql
SAMPLE(expr, k)
```

**Function Classification**: Pipeline set function.

**Function Description**: `SAMPLE` uses reservoir sampling to randomly select up to `k` non-NULL values per group or window. To keep the first, last, minimum, and maximum values, use [SAMPLE_M4](#sample_m4).

**Parameters**

- `expr` is the column or expression to sample.
- `k` is an integer from 1 to 1000. If fewer than `k` non-NULL values are available, the function returns all of them. If the input contains rows but all values are NULL, it returns one NULL row.

**Return Result Type**: Same as the original data type.

**Applicable Data Types**: All types except BLOB.

**Nested Subquery Support**: Applicable to both inner and outer queries.

**Applicable to**: Regular tables, child tables, supertables, virtual tables, views, and external tables in federated queries.

**Example**

To draw three random non-NULL readings from the `motor_temperature` table and display them in time order, use the query below. If only one or two such readings exist, it returns those readings.

```sql
taos> SELECT
        ts,
        SAMPLE(temperature, 3) AS temp
      FROM motor_temperature
      ORDER BY ts;
           ts            |    temp     |
========================================
 2026-12-01 10:02:00.000 |          24 |
 2026-12-01 10:03:00.000 |          15 |
 2026-12-01 10:04:00.000 |          22 |
Query OK, 3 row(s) in set
```

The sampled rows may differ each time you run the query.

### SAMPLE_M4

```sql
SAMPLE_M4(expr [, selectors [, preserve_when]])
```

**Function Classification**: Pipeline set function.

**Function Description**: `SAMPLE_M4` downsamples a time series. By default, it selects the original rows with the first, last, minimum, and maximum non-NULL values in each group or window. For example, `SAMPLE_M4(temperature)` keeps the first, last, lowest, and highest temperatures. **A row that matches several selectors appears only once.**

**Parameters**

- `expr` is the column or expression to sample.
- `selectors` is optional and defaults to `'m4'`, which is equivalent to `'first,last,min,max'`. You can also choose one or more of `first` (earliest), `last` (latest), `min` (lowest), and `max` (highest). Separate the names with commas inside a single quoted string. You cannot combine `'m4'` with individual selectors. Names are case-insensitive. The function ignores surrounding spaces, order, and duplicates. Empty or unknown names cause an error. For example, `SAMPLE_M4(temperature, 'min,max')` keeps only the rows with the lowest and highest temperatures. For tied extrema, the earliest reading wins.
- `preserve_when` accepts a single Boolean expression to retain one additional row that meets a condition, such as an abnormal reading. A row matches when the expression evaluates to `TRUE`. In each group or window, if any row chosen by `selectors` matches, no extra row is added. Otherwise, `SAMPLE_M4` adds the matching row with the smallest primary timestamp (`ts`), even if its `expr` is NULL. This parameter is optional. If you use it, you must specify `selectors`. Use `'m4'` for the default selectors.

**Return Result Type**: Same as the original data type.

**Applicable Data Types**: All field types except BLOB types. With the default selectors, `min`, or `max`, the data type must be orderable (GEOMETRY and JSON are not supported).

**Applicable to**: Regular tables, child tables, supertables, virtual tables, views, and external tables in federated queries.

**Nested Subquery Support**: Applicable to both inner and outer queries.

#### Usage Instructions

The table shows five temperature readings from one motor. Temperature is in °C, and `quality = 0` marks a bad reading.

| ts    | temperature | quality |
| ----- | ----------- | ------- |
| 10:00 | 20          | 1       |
| 10:01 | 35          | 1       |
| 10:02 | 24          | 0       |
| 10:03 | 15          | 1       |
| 10:04 | 22          | 1       |

Without `ORDER BY`, `SAMPLE_M4` does not guarantee the order of the results. The following examples use `ORDER BY ts` to list readings in chronological order.

#### Use M4 to keep the first, last, minimum, and maximum values

```sql
taos> SELECT
        ts,
        SAMPLE_M4(temperature) AS temp
      FROM motor_temperature
      ORDER BY ts;
           ts            |    temp     |
========================================
 2026-12-01 10:00:00.000 |          20 |
 2026-12-01 10:01:00.000 |          35 |
 2026-12-01 10:03:00.000 |          15 |
 2026-12-01 10:04:00.000 |          22 |
Query OK, 4 row(s) in set
```

The first and last readings are at 10:00 and 10:04. The temperature peaks at 35 °C at 10:01 and reaches its minimum of 15 °C at 10:03. The result alone cannot tell you whether the time window contains any bad readings.

#### Keep a bad reading when downsampling

```sql
taos> SELECT
        ts,
        SAMPLE_M4(temperature, 'm4', quality = 0) AS temp,
        quality
      FROM motor_temperature
      ORDER BY ts;
           ts            |    temp     |   quality   |
======================================================
 2026-12-01 10:00:00.000 |          20 |           1 |
 2026-12-01 10:01:00.000 |          35 |           1 |
 2026-12-01 10:02:00.000 |          24 |           0 |
 2026-12-01 10:03:00.000 |          15 |           1 |
 2026-12-01 10:04:00.000 |          22 |           1 |
Query OK, 5 row(s) in set
```

None of the four rows selected by M4 contains a bad reading. The expression `quality = 0` evaluates to `TRUE` for the 10:02 reading (24 °C), so `SAMPLE_M4` adds that row, bringing the total to five.

#### Downsample each hour separately

```sql
taos> SELECT
        _wstart,
        ts,
        SAMPLE_M4(temperature) AS temp
      FROM motor_temperature
      INTERVAL(1h)
      ORDER BY ts;
         _wstart         |           ts            |    temp     |
==================================================================
 2026-12-01 10:00:00.000 | 2026-12-01 10:00:00.000 |          20 |
 2026-12-01 10:00:00.000 | 2026-12-01 10:01:00.000 |          35 |
 2026-12-01 10:00:00.000 | 2026-12-01 10:03:00.000 |          15 |
 2026-12-01 10:00:00.000 | 2026-12-01 10:04:00.000 |          22 |
Query OK, 4 row(s) in set
```

All five readings fall in the hour starting at 10:00. The four selected rows share the same window start (`_wstart`), while `ts` shows when each reading was taken. `SAMPLE_M4` selects a new set of points for the next hour.

#### Primary timestamp

`SAMPLE_M4` requires a valid primary timestamp to select rows by time or resolve ties. If the input lacks a valid primary timestamp, the query fails before execution with `Valid primary timestamp required`. This requirement also applies to views, [external tables](../06-federated-query.md#timestamp-primary-key-requirements), subqueries, and join results. A windowed subquery can use `_wstart` as its timeline.

When timestamps tie, the other column of the composite primary key determines the order. `last` takes the larger key. `first`, tied extrema, and rows added by `preserve_when` use the smaller key. If the key cannot break the tie, the result may depend on input order.

### TAIL

```sql
TAIL(expr, k [, offset_rows])
```

**Function Classification**: Pipeline set function.

**Function Description**: Returns the last k records after skipping the last offset_val records, not ignoring NULL values. offset_val can be omitted. In this case, it returns the last k records. When offset_val is provided, the function is equivalent to `order by ts desc LIMIT k OFFSET offset_val`.

**Parameter Range**: k: [1,100] offset_val: [0,100].

**Return Data Type**: Same as the applied field.

**Applicable Data Types**: Suitable for any type except the time primary key column.

**Applicable to**: Tables, supertables.

### TOP

```sql
TOP(expr, k)
```

**Function Classification**: Pipeline set function.

**Function Description**: Calculates the top k largest non-NULL values of a column in a table/supertable. If multiple data entries have the same value and including all would exceed the limit of k, the system will randomly select the required number from those with the same value.

**Return Data Type**: Same as the field of the application.

**Applicable Data Types**: Numeric types.

**Applicable to**: Tables and supertables.

**Usage Instructions**:

- *k* value range is 1≤*k*≤100;
- The system also returns the timestamp column associated with the record;
- Limitation: TOP function does not support the FILL clause.

### UNIQUE

```sql
UNIQUE(expr)
```

**Function Classification**: Pipeline set function.

**Function Description**: Returns representative rows after deduplicating the expression. This function is similar to `DISTINCT`. When a valid timeline exists, for the same `expr` value, it returns the row with the smallest timestamp. For queries on tables with composite primary keys, if there are multiple records with the smallest timestamp, only the data with the smallest composite primary key is returned. See Usage Notes for representative-row selection in no-timeline mode.

**Return Data Type**: Same as the field of the application.

**Applicable Data Types**: All types of fields.

**Applicable to**: Tables and supertables.

**Usage Notes**:

- For the same `expr` value, `UNIQUE` returns only one representative row. If the query also returns other regular columns or scalar expressions, those results all come from the same representative row.
- When the input result set contains no `TIMESTAMP` column, that is, in no-timeline mode, `UNIQUE` deduplicates values in the upstream operator's input row order and uses the first row where each value appears as the representative row.
- In no-timeline mode, `UNIQUE` does not introduce an additional sort. To make representative-row selection stable, use an explicit `ORDER BY` in the subquery to specify the input row order. To make the display order stable, use an explicit `ORDER BY` in the outer query.

### COLS

```sql
COLS (func(expr), output_expr1, [, output_expr2] ... )
```

**Function Classification**: Pipeline set function.

**Function Description**: On the data row where the execution result of function func(expr) is located, execute the expression output_expr1, [, output_expr2], return its result, and the result of func (expr) is not output.

**Return Data Type**: Returns multiple columns of data, and the data type of each column is the type of the result returned by the corresponding expression.

**Applicable Data Types**: All type fields.

**Applicable to**: Tables and Super Tables.

**Usage Instructions**:

- Func function type: must be a single-line selection function (output result is a single-line selection function, for example, last is a single-line selection function, but top is a multi-line selection function).
- Mainly used to obtain the associated columns of multiple selection function results in a single SQL query. For example: select cols(max(c0), ts), cols(max(c1), ts) from ... can be used to get the different ts values of the maximum values of columns c0 and c1.
- The result of the parameter func is not returned. If you need to output the result of func, you can add additional output columns, such as: select first(ts), cols(first(ts), c1) from ..
- When there is only one column in the output, you can set an alias for the function. For example, you can do it like this: "select cols(first (ts), c1) as c11 from ...".
- Output one or more columns, and you can set an alias for each output column of the function. For example, you can do it like this: "select (first (ts), c1 as c11, c2 as c22) from ...".

---
sidebar_label: Table Functions
title: Table Functions
description: Syntax and usage of table functions
toc_max_heading_level: 4
---

## Table Functions

A table function returns a row set. It is called through `TABLE(...)` in the `FROM` clause. The result of a table function can participate in `JOIN`, subqueries, aggregation, windows, sorting, `LIMIT`, and other queries like a table.

A table function is not an expression function: it cannot appear in the `SELECT` list, `WHERE`, `GROUP BY`, `HAVING`, `ORDER BY`, or other expressions, and cannot be used as a parameter of a scalar, aggregate, or set function. Table function results are read-only and do not support subscriptions. A stream can use TIME_ALIGN on a local virtual trigger table.

### TIME_ALIGN

The function parameter form is `TIME_ALIGN([db_name.]table_name [, output_raw] [, 'column_list'])`; in a query, call it through `TABLE(...)` in the `FROM` clause.

```sql
TABLE(TIME_ALIGN([db_name.]table_name [, output_raw] [, 'column_list']))

output_raw: {
    TRUE
  | FALSE
}

column_list:
  column_def [';' column_def ...]

column_def:
  column_name [':' [method]] [':' suffix]

method:
  (PREV | NEXT | LINEAR) ['(' duration ')']

duration:
  non_negative_integer time_unit

time_unit:
  b | u | a | s | m | h | d | w | n | q | y
```

**Function Classification**: Table function.

**Function Description**: `TIME_ALIGN` is a table function that fills NULL values for one, several, or all columns of an input table (virtual tables, non-virtual tables, and views). It supports forward (`PREV`), backward (`NEXT`), and linear (`LINEAR`) interpolation, optionally outputs the original columns, optionally adds a suffix to the filled column names, and optionally limits the time distance to the source value used for interpolation.

**Version**: `v3.4.3.12`; the `LINEAR` method is supported starting from `v3.4.4.8`.

**Return Data Type**: Row set.

**Nested Subquery Support**: Can be used as the `FROM` table source of a subquery.

**Applicable to**: Basic tables, subtables, supertables, virtual tables, virtual subtables, virtual supertables, external tables, and views (`LINEAR` is not available for views or external tables without a primary key).

#### Parameters

| Parameter | Required | Type | Default | Description |
| --- | --- | --- | --- | --- |
| `table_name` | Yes | `[db_name.]table_name` | None | Input table. Write the table name directly, optionally qualified by a database name or an external table reference path. |
| `output_raw` | No | `TRUE` / `FALSE` | `FALSE` | Whether to output the original data columns referenced by the column definitions. |
| `column_list` | No | String | `*:PREV:` | Column definition list. Multiple definitions are separated by `;`. |

- Parameter order is fixed: `output_raw`, then `column_list`.
- If `output_raw` is omitted, the column definition string can be passed directly as the second argument. When a third argument is present, the second argument must be `output_raw` and must be `TRUE` or `FALSE`.
- Omitting both `output_raw` and `column_list` is equivalent to `TIME_ALIGN(t, FALSE, '*:PREV:')`.
- With `output_raw=TRUE` and an omitted column definition, the default definition has empty suffixes and conflicts with the original columns. Provide explicit definitions with non-empty suffixes in that case.

Examples:

```sql
TIME_ALIGN(t)
TIME_ALIGN(t, FALSE)
TIME_ALIGN(t, 'v:PREV:_p')
TIME_ALIGN(t, TRUE, 'v:PREV:_p')
TIME_ALIGN(power.t, FALSE, '*::_a')
```

#### Column Definitions

Column definitions are written in the string argument. Multiple definitions are separated by `;`, and at least one is required.

```sql
column_def:
  column_name [':' [method]] [':' suffix]
```

| Form | Method | Suffix | Equivalent Form |
| --- | --- | --- | --- |
| `col` | `PREV` | Empty | `col:PREV:` |
| `col:` | `PREV` | Empty | `col:PREV:` |
| `col::` | `PREV` | Empty | `col:PREV:` |
| `col:METHOD` | `METHOD` | Empty | `col:METHOD:` |
| `col::suffix` | `PREV` | `suffix` | `col:PREV:suffix` |
| `col:METHOD:suffix` | `METHOD` | `suffix` | Same as left |
| `col:PREV(duration)` | `PREV`, with time range | Empty | `col:PREV(duration):` |
| `col:METHOD(duration):suffix` | `METHOD`, with time range | `suffix` | Same as left |

- `METHOD` can be `PREV`, `NEXT`, or `LINEAR`, case-insensitive. `LINEAR` applies only to table input and is not supported for view input or external tables without a primary key.
- An omitted method defaults to `PREV`; an omitted suffix is empty.
- To specify only a suffix, use `::`, for example `*::_a`. Writing `*:_a` treats `_a` as the method name and reports an error.
- `col` can be a column name or `*`. For table input, `*` expands to all data columns and excludes the primary timestamp column and tag columns. For view input, `*` expands to all view output columns, including timestamp and tag columns. An external table without a primary key is treated as view input, so `*` expands to all of its output columns. `*` can appear multiple times and can coexist with other column definitions.
- Column names support backtick-quoted identifiers. Separator scanning ignores `:` and `;` inside backticks. A suffix cannot contain `:` or `;`.
- Whitespace around the column name, method, and suffix in a column definition is ignored. Whitespace between the method name and the opening parenthesis, and inside the parentheses, is also ignored.
- A column definition has at most three segments; a fourth segment or later reports an error.
- The same source column can be defined multiple times, but every output column name must be unique.
- For table input, the primary timestamp column and tag columns cannot be used as aligned columns. For view input, every output column can be used as an aligned column. An external table without a primary key is treated as view input, so every output column can be used.
- For table input, output column names cannot conflict with original columns included in the output (when `output_raw=TRUE`), tag columns, or the primary timestamp column. For view input and an external table without a primary key, output column names cannot conflict with original columns included in the output (when `output_raw=TRUE`).

#### Output Columns

For table input, the output columns are ordered as follows:

1. Primary timestamp column: always output exactly once, as the first column. Its name and type match the input table. It is not aligned or suffixed.
2. Original columns: when `output_raw=TRUE`, only original data columns referenced by `column_list` are output, in input-table order, without renaming or suffixing. Each source column is output once even if referenced by multiple definitions. Unreferenced original data columns are not output.
3. Aligned columns: output in column-definition order. `*` expands in input-table column order. The same source column can produce multiple aligned columns.
4. Tag columns: when `output_raw=TRUE` and the input is a supertable, tag columns are output at the end. When the input is a subtable, tag columns are not output.

An external table without a primary key is treated as view input: no timestamp column is forced; `output_raw=TRUE` outputs the referenced original columns once in external-table order, followed by the aligned columns, and `output_raw=FALSE` outputs only the aligned columns. See "View Input" below.

Tag columns in table input are not aligned and cannot be referenced by column definitions. Regardless of `output_raw`, table-input tag columns can be queried, filtered, and grouped by name on the table function result. When `output_raw=FALSE`, `SELECT *` does not include table-input tag columns. The `tbname` pseudocolumn of a supertable can be used for grouping (for example, `PARTITION BY tbname`).

#### Alignment Rules

For table input, for each output row (let its timestamp be t) and each aligned column:

- `PREV`: returns the non-`NULL` value with the largest timestamp less than or equal to t in the same series. If there is no candidate, returns `NULL`.
- `NEXT`: returns the non-`NULL` value with the smallest timestamp greater than or equal to t in the same series. If there is no candidate, returns `NULL`.
- `LINEAR`: uses the nearest non-`NULL` value before the current row `(t1, v1)` and the nearest non-`NULL` value after it `(t2, v2)` in the same series. When both endpoints exist, `t1 != t2`, and the current row timestamp `t` lies strictly between `t1` and `t2`, returns `v = v1 + (v2 - v1) * (t - t1) / (t2 - t1)`; if either endpoint is missing (for example, only predecessor data or only successor data exists, or the series has no non-`NULL` values), the current row lies outside the endpoints, or the interval is degenerate, returns `NULL`.
- `LINEAR` interpolates only numeric columns (integer, unsigned integer, floating-point, `DECIMAL`/`DECIMAL64`) and `TIMESTAMP` data columns. `BOOL`, variable-length, binary, string, geometry, and `BLOB` types are not linearly interpolated: non-`NULL` values are returned unchanged and `NULL` remains `NULL`. The output column type matches the source column.
- If the current row has a non-`NULL` value for the column, that value is returned directly without alignment.
- A source `NULL` is treated as no value and skipped. The row itself remains in the output row set.
- Alignment is performed independently per series and never propagates values across series. A supertable is divided into series by subtable, a virtual supertable by virtual subtable, and a tagged basic table by tag combination.
- The same source column can define multiple aligned columns. Each aligned column is computed independently with its own method and time range.

#### Time Range Parameter

The method can carry an optional time range parameter, written as `PREV(duration)`, `NEXT(duration)`, or `LINEAR(duration)`. It takes effect for table input as described below; it does not take effect for view input or an external table without a primary key, as described in "View Input" (these inputs also do not support `LINEAR`).

- `duration` is a non-negative integer followed by a time unit. Supported units are `b` (nanosecond), `u` (microsecond), `a` (millisecond), `s` (second), `m` (minute), `h` (hour), `d` (day), `w` (week), `n` (month), `q` (quarter), and `y` (year), case-insensitive.
- Negative values, fractions, compound durations, and omitted units are not supported. For example, `PREV(8)`, `PREV(-8s)`, `PREV(1.5s)`, `PREV(8x)`, `PREV()`, and `PREV(8s,1h)` all report errors.
- `PREV(0s)`, `NEXT(0s)`, and `LINEAR(0s)` are valid. With `LINEAR(0s)`, the target timestamp must lie strictly between two endpoints, so no `NULL` row is interpolated; non-`NULL` values on the current row are still returned unchanged.
- `LINEAR(duration)` requires both the predecessor distance `t - t1` and the successor distance `t2 - t` to be no greater than `duration` (closed interval; equality is accepted). If either side exceeds the range, `NULL` is returned and farther candidates are not used. For calendar units `n`, `q`, and `y`, the predecessor side uses endpoint timestamp `t1` as the base and the successor side uses current row timestamp `t` as the base.
- Omitting the parentheses means the time distance is unlimited.
- The time range applies only to `NULL` rows that need alignment. A row with a non-`NULL` value returns that value directly.
- The distance is checked as a closed interval: a candidate whose distance equals `duration` is still used.
- Only the nearest candidate is considered. If the nearest candidate is outside the range, `NULL` is returned and farther candidates are not used.
- Fixed units `b`, `u`, `a`, `s`, `m`, `h`, `d`, and `w` are converted using the precision of the input timeline. If a unit is smaller than the timeline precision, the converted value is rounded at that precision and may become 0.
- Calendar units `n`, `q`, and `y` advance by calendar rules, with `q` treated as 3 months. `PREV` uses the candidate value's timestamp as the base, and `NEXT` uses the current row's timestamp as the base.
- The query result time range is independent of the interpolation range: an outer `WHERE` or query time range does not change endpoint selection or `duration` checks.
- Each column definition carries its own time range and interpolation method. The same source column can define different directions, methods, and ranges at the same time.

#### Row Set

For table input, the output row set is determined by the referenced source columns; for view input, all view output rows are used; an external table without a primary key follows view input. Projecting only some columns in the outer `SELECT` does not change the row set or the alignment results.

Table input:

| Configuration | Columns That Contribute to the Row Set |
| --- | --- |
| `output_raw=TRUE` or `FALSE` | Source columns referenced by column definitions, counted once per source; for a virtual table, the union of their source timestamps |
| Column definitions containing `*` | All data columns, that is, the complete input row set |

- For a basic table, all data columns share the same timeline, so `output_raw` does not change the row set.
- For a virtual table, the timeline is the union of timestamps from sources referenced by the column definitions. Changing the definitions may change the row count; changing only `output_raw` does not change the row set or alignment results.
- If a column referenced by a column definition has no data in the input table, the output is an empty set.
- With the default arguments, `*` covers all data columns, so the complete input row set is output.
- Output row order is not guaranteed to follow timestamp order. Use `ORDER BY` when a stable order is required.

#### View Input

A view does not distinguish column types. Every output column can be used as an aligned column, including `TIMESTAMP` and tag columns. `TIME_ALIGN` interpolates in the view output row order and does not reorder by timestamp or primary-key columns. View input does not support the `LINEAR` method; using `LINEAR` reports an error.

An external table without a primary key follows the same rules as view input: a `TIMESTAMP` column is not required, interpolation follows the external scan output row order, and the time range parameter is ignored. Such input also does not support the `LINEAR` method; using `LINEAR` reports an error.

- `PREV` uses the previous output row (skipping `NULL`), and `NEXT` uses the next output row (skipping `NULL`). A timestamp-descending view output is also processed in that descending row order, with no direction compensation.
- When `output_raw=TRUE`, referenced original columns are output once in view output order, followed by the aligned columns. Unreferenced original columns are not output.
- When `output_raw=FALSE`, only the aligned columns produced by the column definitions are output. `*` expands to all view output columns (including timestamp and tag columns); explicit definitions expose only the referenced columns.
- The view's own filtering, `LIMIT`, `ORDER BY`, aggregation, and windows execute first. `TIME_ALIGN` runs on the view output rows, and a view `LIMIT` limits the rows that participate in alignment.
- If the view declares `PARTITION BY` or `GROUP BY` and the view itself has no `ORDER BY` or `DISTINCT`, each group is an independent series, and `PREV` and `NEXT` do not take values across groups.
- If the view itself has `ORDER BY` or `DISTINCT`, the entire view output is treated as one series.
- If the view has no grouping, the entire output is treated as one series.
- View input supports only `PREV` and `NEXT`; the time range parameter has no effect for `PREV`/`NEXT` with view input (ignored).

#### Interaction with Query Clauses

- `TIME_ALIGN` is evaluated before the outer `WHERE`. The `WHERE` clause only filters output rows; it does not change the input rows used for alignment or the alignment results.
- Outer `GROUP BY`, aggregate functions, windows, `ORDER BY`, and `LIMIT` operate on the table function output row set.
- `COUNT(*)` counts the number of table function output rows. `COUNT(col)` counts the non-`NULL` rows after alignment.
- `LIMIT` applies to table function output rows and does not truncate the alignment input.
- To limit the data used for alignment, use an input view with a filter condition. The outer `WHERE` does not change the alignment input.
- A `TIME_ALIGN` result can be used as one side of a `JOIN`, the `FROM` table source of a subquery, or one side of a `UNION`, and can be wrapped in a view and used again as the input of `TIME_ALIGN`.
- `TIME_ALIGN` cannot be nested directly as the table argument of another `TIME_ALIGN`. Create a view first when nesting is required.

#### Descending Order and Composite Primary Keys

- For table input, when a query outputs rows in descending timestamp order (for example, `ORDER BY ts DESC`), the `PREV`, `NEXT`, and `LINEAR` values are the same as in the ascending query; only the output row order differs.
- For table input with a composite primary key, ascending scans are ordered by timestamp and then by the composite primary key. For multiple rows at the same timestamp, `PREV` uses the row earlier in primary-key order and `NEXT` uses the row later in primary-key order. In descending scans this order is reversed together with the timestamp, while the timestamp semantics above are preserved. `LINEAR` also requires the target row timestamp to lie strictly between the two endpoint timestamps; rows sharing the same timestamp do not interpolate each other.
- A virtual table reference to a composite-primary-key source is restricted by the engine and cannot reference such a source.

#### Supported Inputs and Limitations

Supported inputs:

- Basic tables, subtables, and supertables.
- Virtual tables, virtual subtables, and virtual supertables.
- External tables.
- Views.
- `LINEAR` supports basic tables, subtables, supertables, virtual tables, virtual subtables, virtual supertables, and external tables with a primary key; it does not support views or external tables without a primary key.

Limitations:

- Except for an external table without a primary key, table input must have exactly one primary timestamp column (when a composite primary key is used, only one primary-key column can be a timestamp).
- An external table without a primary key follows view input: a `TIMESTAMP` column is not required, interpolation follows output row order, the time range parameter is ignored, and `LINEAR` is not supported. An external table with a primary key follows table input and supports `PREV`, `NEXT`, and `LINEAR`.
- View input does not distinguish column types and does not require a `TIMESTAMP` column. The time range parameter is ignored, and the `LINEAR` method is not supported.
- System tables, streams, and topics cannot be used as input.
- For table input, tag columns and the primary timestamp column cannot be used as aligned columns. For view input and an external table without a primary key, every output column can be used as an aligned column.
- A virtual table cannot reference a composite-primary-key source, so such a source can use time alignment only through a basic table or supertable.
- For stream triggers, local virtual tables support `PREV` and `PREV(duration)`. A calculation query can specify `TIME_ALIGN` independently, but `TIME_ALIGN` in stream computation does not currently support `LINEAR` (using `LINEAR` in a stream statement reports an unsupported-method error); `LINEAR` is supported at query time. See [stream syntax](../../../07-stream-processing/07-reference/01-create-stream.md).
- The following positions are not supported: `INSERT INTO ... SELECT`, `CREATE TOPIC`, column references in `CREATE VTABLE` or `ALTER VTABLE`, `DELETE`, and `CREATE TABLE ... AS`.
- The default column definition `*:PREV:` (as well as `*` rules such as `*:LINEAR:`) references many columns. To reduce scanned columns, explicitly provide column definitions containing only the required columns.

#### Privileges

Executing `TIME_ALIGN` requires `SELECT` privilege on the input table or view. The privilege model is the same as querying that table or view directly, with no privilege escalation.

#### Examples

```sql
-- Input table: meters(ts TIMESTAMP, voltage INT, current FLOAT)
-- Default arguments: output the timestamp and PREV-aligned columns for all data columns
SELECT *
FROM TABLE (TIME_ALIGN(meters))
ORDER BY ts;

-- Output original columns and use different methods and suffixes for different columns
SELECT
  ts,
  voltage,
  current,
  voltage_p,
  current_n
FROM TABLE (TIME_ALIGN(meters, TRUE, 'voltage:PREV:_p;current:NEXT:_n')) t
ORDER BY ts;

-- Time range: use only candidates within 5 seconds
SELECT
  ts,
  voltage_p,
  voltage_n
FROM TABLE (TIME_ALIGN(meters, 'voltage:PREV(5s):_p;voltage:NEXT(5s):_n')) t
ORDER BY ts;

-- Supertable meters_st(ts TIMESTAMP, voltage INT, current FLOAT) TAGS(site INT):
-- align each subtable independently and group by tag
SELECT
  site,
  ts,
  voltage_p
FROM TABLE (TIME_ALIGN(meters_st, 'voltage:PREV:_p')) t
PARTITION BY site
ORDER BY site, ts;

-- View: the view filter runs first, and the outer WHERE does not affect the alignment input
CREATE VIEW v_meters
  AS
    SELECT
      ts,
      voltage
    FROM meters
    WHERE voltage IS NOT NULL;

SELECT
  ts,
  voltage_p
FROM TABLE (TIME_ALIGN(v_meters, TRUE, 'voltage:PREV:_p')) t
ORDER BY ts;

-- Every view output column can be aligned, including tag columns; the time range is ignored
CREATE VIEW v_meters_tag
  AS
    SELECT
      site,
      ts,
      voltage
    FROM meters_st;

SELECT
  site_p,
  ts_tp,
  voltage_p
FROM TABLE (TIME_ALIGN(v_meters_tag, 'site:PREV:_p;ts:PREV:_tp;voltage:PREV(5s):_p')) t
ORDER BY ts_tp;

-- Descending output: alignment values match ascending order; only the output order differs
SELECT
  ts,
  voltage_p
FROM TABLE (TIME_ALIGN(meters, 'voltage:PREV:_p')) t
ORDER BY ts DESC;

-- Linear interpolation: uses the nearest non-NULL values before and after the row;
-- can be mixed with PREV/NEXT; leading/trailing gaps or one-sided data return NULL
SELECT
  ts,
  current_l,
  voltage_p
FROM TABLE (TIME_ALIGN(meters, 'current:LINEAR:_l;voltage:PREV:_p')) t
ORDER BY ts;

-- LINEAR(duration): interpolates only when both endpoint distances are within 10 seconds;
-- the outer WHERE only filters output and does not change the interpolation input or endpoints
SELECT
  ts,
  current_l
FROM TABLE (TIME_ALIGN(meters, 'current:LINEAR(10s):_l')) t
WHERE ts >= '2026-01-01 10:05:00'
  AND ts <= '2026-01-01 10:08:00'
ORDER BY ts;

-- Output both original columns and linear-interpolated columns
SELECT
  ts,
  current,
  current_l
FROM TABLE (TIME_ALIGN(meters, TRUE, 'current:LINEAR:_l')) t
ORDER BY ts;
```

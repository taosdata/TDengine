---
title: Data Querying
---

## Query Syntax

```sql
SELECT {DATABASE() | CLIENT_VERSION() | SERVER_VERSION() | SERVER_STATUS() | NOW() | TODAY() | TIMEZONE() | CURRENT_USER() | USER() }

SELECT [hints] [DISTINCT] [TAGS] [SCALAR | AGG] select_list
    [from_clause]
    [WHERE condition]
    [partition_by_clause]
    [interp_clause]
    [window_clause]
    [group_by_clause]
    [having_clause]
    [order_by_clause]
    [SLIMIT limit_val [SOFFSET offset_val]]
    [LIMIT limit_val [OFFSET offset_val]]
    [>> export_file]

hints: /*+ [hint_option] ... */

hint_option:
    hint([hint_param_list])

hint:
    BATCH_SCAN | NO_BATCH_SCAN | SORT_FOR_GROUP | PARTITION_FIRST
  | PARA_TABLES_SORT | SMALLDATA_TS_SORT | SMALLDATA_SCAN_SORT
  | FAST_INTERVAL | EX_INTERVAL | INTERVAL_LIMIT | JOIN_ALGO
  | HASH_JOIN | MERGE_JOIN | NO_CONCURRENT_LAST_SCAN
  | NO_DECORRELATE

select_list:
    select_expr [, select_expr] ...

select_expr: {
    *
  | query_name.*
  | [schema_name.] {table_name | view_name} .*
  | t_alias.*
  | expr [[AS] c_alias]
}

from_clause: {
    table_reference [, table_reference] ...
  | table_reference join_clause [, join_clause] ...
}

table_reference:
    table_expr t_alias

table_expr: {
    table_name
  | view_name
  | ( subquery )
  | TEXT(column_list) VALUES (val [, ...]) [(...)] ...
  | FILE('file_path', 'column_list' [, header=true] [, delimiter='char'])
  | TABLE(table_function_call)
}

column_list:
    col_name type_name [, col_name type_name] ...

join_clause: {
    [INNER] JOIN table_reference ON condition
  | {LEFT|RIGHT|FULL} [OUTER] JOIN table_reference ON condition
  | {LEFT|RIGHT} {SEMI|ANTI} JOIN table_reference ON condition
  | CROSS JOIN table_reference
  | {LEFT|RIGHT} ASOF JOIN table_reference [ON condition] [JLIMIT jlimit_num]
  | {LEFT|RIGHT} WINDOW JOIN table_reference [ON condition] WINDOW_OFFSET(start_offset, end_offset) [JLIMIT jlimit_num]
}

window_clause: {
    SESSION(ts_col, tol_val)
    | STATE_WINDOW(state_expr [, state_expr ...]) [EXTEND(extend_val)] [ZEROTH_STATE(zeroth_val [, zeroth_val ...])] [TRUE_FOR(true_for_expr)]
  | INTERVAL(interval_val [, interval_offset]) [SLIDING (sliding_val)] [WATERMARK(watermark_val)] [fill_clause]
  | EXTERNAL_WINDOW((subquery) window_alias) [fill_clause]
  | EVENT_WINDOW START WITH start_trigger_condition END WITH end_trigger_condition [TRUE_FOR(true_for_expr)]
  | COUNT_WINDOW(count_val[, sliding_val][, col_name ...])
}

interp_clause:
    RANGE(ts_val [, ts_val]) EVERY(every_val) fill_clause

fill_clause:
    FILL(fill_mode_and_val) [SURROUND(surrounding_time_val [, fill_vals])]

fill_mode_and_val:
    NONE
  | NULL|NULL_F
  | VALUE|VALUE_F [, fill_vals]
  | PREV|NEXT|NEAR
  | LINEAR
 
partition_by_clause:
    PARTITION BY partition_by_expr [, partition_by_expr] ...

partition_by_expr:
    {expr | position | c_alias}

group_by_clause:
    GROUP BY group_by_expr [, group_by_expr] ...

group_by_expr:
    {expr | position | c_alias}

having_clause:
    HAVING condition

order_by_clause:
    ORDER BY order_expr [, order_expr] ...

order_expr:
    {expr | position | c_alias} [DESC | ASC] [NULLS FIRST | NULLS LAST]

true_for_expr:
    true_for_arg [, true_for_arg [, true_for_arg]]

true_for_arg: {
    limit_expr
  | START(limit_expr)
  | END(limit_expr)
}

limit_expr: {
    duration_time
  | COUNT count_val
  | duration_time AND COUNT count_val
  | duration_time OR COUNT count_val
}
```

### Partial Field Description

- select_expr: Select list expressions that can be constants, columns, operations, functions, and their mixed operations, and not support nested aggregate functions.
- from_clause: Specify the data source for the query, which can be a single table (super table, sub table, regular table, virtual table), a view or a table function result, support multiple table association queries.
- table_reference: Specify the name of a single table (including views), and optionally specify an alias for the table.
- table_expr: Specify the query data source, which can be a table name, view name, subquery, table function result (`TABLE(...)`), or an inline data source (`TEXT` or `FILE`). See [TABLE Table Function Data Source](#table-table-function-data-source), [TEXT Inline Data Source](#text-inline-data-source), and [FILE CSV Data Source](#file-csv-data-source) for details.
- column_list: Column definition list shared by `TEXT` and `FILE`. Each entry is `col_name type_name`. All types except JSON, GEOMETRY, and BLOB are supported.
- join_clause: Join query. Starting with `v3.4.3.0`, ordinary joins support equality and general Boolean conditions between subtables, regular tables, supertables, virtual tables, table function results, and subqueries. For the applicable scope of ASOF JOIN and WINDOW JOIN, see the join query chapter. In window join, WINDOW_OFFSET uses start_offset and end_offset to specify the offset of the left and right boundaries of the window relative to the primary keys of the left and right tables. There is no size correlation between the two, this is a required field. Precision options are listed in [Time Units](../01-datatype.md#time-units) (months/quarters/years not supported), such as window_offset (-1a, 1a). JLIMIT limits the maximum number of matching rows, with a value range of [0, 1024]. ASOF JOIN defaults to one matching row; WINDOW JOIN returns all matching rows in the window when JLIMIT is omitted. For detailed information, please refer to the join query chapter [TDengine Join Queries](./05-join.md).
- window_clause: Specifies data to be split and aggregated according to the window, it is a distinctive query of time-series databases. For detailed information, please refer to the distinctive query chapter [TDengine Distinctive Queries](./04-distinguished.md).
  - SESSION: Session window, ts_col specifies the timestamp primary key column, tol_val specifies the time interval, positive value. Supported time units are listed in [Time Units](../01-datatype.md#time-units) (milliseconds through weeks only), such as SESSION (ts, 12s).
  - STATE_WINDOW: State window, using one or more state keys to divide windows. Multiple state keys are supported from v3.4.2.0. `EXTEND(extend_val)` specifies the boundary extension strategy. `ZEROTH_STATE(...)` specifies the zero state. TRUE_FOR specifies the filtering condition for windows.
  - INTERVAL: Time window, interval_val specifies the window size, sliding_val specifies the window sliding time, sliding_val time is limited to the interval_val range, interval_val and sliding_val time ranges are positive values. Supported time units are listed in [Time Units](../01-datatype.md#time-units), such as interval_val (2d) and SLIDING (1d).
  - EVENT_WINDOW: The event window uses start_trigger_condition and end_trigger_condition to specify start and end conditions, supports any expression, and can specify different columns. TRUE_FOR specifies the filtering condition for windows, as well as `start(...)` / `end(...)` for open/close streak thresholds.
  - COUNT_WINDOW: Count window, specifying the division of the window by the number of rows, count_val window contains the maximum number of rows, with a range of [2, 2147483647]. The sliding quantity of the window is [1, count_val]. The col_name parameter starts to be supported after version 3.3.7.0. col_name specifies one or more columns. When counting in the count_window, for each row of data in the window, at least one of the specified columns must be non-null; otherwise, that row of data is not included in the counting window. If col_name is not specified, it means there is no non-null restriction.
  - EXTERNAL_WINDOW: External window. The time range of each window is explicitly defined by a subquery instead of being generated by built-in rules. The first two columns of the subquery must be of timestamp type, representing the window start and end times. Columns from the third column onward become window attribute columns and can be referenced through `window_alias.column_name`. The outer query calculates aggregate results independently within each window. It supports PARTITION BY alignment, HAVING filtering, nested usage, and `FILL` for empty windows. For details, see [TDengine Distinctive Queries](./04-distinguished.md#external-window).
- interp_clause: Interp clause, used in conjunction with the interp function, specifying the recorded value or interpolation of the time section, can specify the time range of interpolation, output time interval, and interpolation type.
  - RANGE: Specify a single or start end time value, the end time must be greater than the start time. ts_val is a standard timestamp type. surrounding_time_val is optional, specifying the time range for valid data, as a positive value. Supported time units are listed in [Time Units](../01-datatype.md#time-units) (months/quarters/years not supported). Such as ```RANGE('2023-10-01T00:00:00.000')``` or ```RANGE('2023-10-01T00:00:00.000', '2023-10-01T23:59:59.999')```.
  - EVERY: Time interval range, with every_val being a positive value. Supported time units are listed in [Time Units](../01-datatype.md#time-units) (milliseconds through weeks only), such as EVERY (1s).
- SCALAR | AGG: Window query mode keywords (supported from version 3.4.2.0). When the SELECT list in a window query contains column expressions or indefinite-row functions, the query automatically enters **window projection mode**, where each window outputs all its original rows; when the SELECT list contains only aggregate functions, it enters **window aggregation mode**, where each window outputs one aggregated row. When the SELECT list contains only pseudocolumns, tag columns, tbname, constants, group keys, and state keys, INTERVAL, SESSION, STATE_WINDOW, EVENT_WINDOW, and COUNT_WINDOW default to aggregation mode, while EXTERNAL_WINDOW defaults to projection mode. Use the `SCALAR` or `AGG` keyword to explicitly specify the mode. See [TDengine Distinctive Queries](./04-distinguished.md#window-projection-mode) for details.
- fill_clause: Fill clause, can be used with the interp function, INTERVAL window, or EXTERNAL_WINDOW to specify the data filling method when data is missing. The supported modes differ by context.
- group_by_expr: Specify data grouping and aggregation rules. Supports expressions, functions, positions, columns, and aliases. When using positional syntax, it must appear in the selection column, such as `select ts, current from meters order by ts desc, 2`, where 2 corresponds to the current column.
- partition_by_expr: Specify the data slicing conditions, and calculate the data independently within the slice. Supports expressions, functions, positions, columns, and aliases. When using positional syntax, it must appear in the selection column, such as `select current from meters partition by 1`, where 1 corresponds to the current column.
- order_expr: Specify the sorting rule for the output data, which is not sorted by default. Supports expressions, functions, positions, columns, and aliases. Different sorting rules can be used for each column in a single or multiple columns, and null values can be specified to be sorted first or last.
- SLIMIT: Specify the number of output slices. `limit_val` specifies the number of outputs, and `offset_val` specifies the optional starting offset; both are positive values. Use it with `PARTITION BY`, `GROUP BY`, or an implicit partition created by `HAVING`. When `ORDER BY` is used, only one slice is output.
- LIMIT: Specify the number of output data, limit_val specifies the number of outputs, offset_val specifies the start position of the offset, offset_val is optional, both limit_val and offset_val are positive values. When using the PARTITION BY clause, the number of shards per shard is controlled.

## Hints

Hints are a means for users to control the optimization of individual statement queries. When a Hint is not applicable to the current query statement, it will be automatically ignored. The specific instructions are as follows:

- Hints syntax starts with `/*+` and ends with `*/`, spaces may exist before and after.
- Hints syntax can only follow the SELECT keyword.
- A Hints comment can contain multiple Hints, separated by spaces; when multiple Hints conflict or are identical, the first one takes effect.
- When a Hint causes an error, valid preceding Hints remain effective and the current and subsequent Hints are ignored.
- hint_param_list is the parameter list for each Hint, which varies depending on the Hint.

The currently supported Hints list is as follows:

|      **Hint**       | **Parameter** | **Description**                                                                                                                                                                       | **Applicable Scope**                            |
|:-------------------:|---------------|---------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------|-------------------------------------------------|
|     BATCH_SCAN      | None          | Use batch table reading                                                                                                                                                               | Supertable JOIN statements                      |
|    NO_BATCH_SCAN    | None          | Use sequential table reading                                                                                                                                                          | Supertable JOIN statements                      |
|   SORT_FOR_GROUP    | None          | Use sort method for grouping, conflicts with PARTITION_FIRST                                                                                                                          | When partition by list includes regular columns |
| [`PARTITION_FIRST`](#partition_first) | None | Collect rows from the same group before computing its result. Conflicts with `SORT_FOR_GROUP` | `PARTITION BY` with regular columns, state windows partitioned by tags or `tbname` since v3.4.3.0, and simple grouped aggregates with at least one regular grouping column since v3.4.5. Try it when rows from a few groups are frequently interleaved |
|  PARA_TABLES_SORT   | None          | When sorting supertable data by timestamp, use memory instead of temporary disk space. When there are many subtables and rows are large, it will use a lot of memory and may cause OOM | When sorting supertable data by timestamp       |
|  SMALLDATA_TS_SORT  | None          | When sorting supertable data by timestamp, if the query column length is greater than or equal to 256 but the number of rows is not large, using this hint can improve performance    | When sorting supertable data by timestamp       |
| SMALLDATA_SCAN_SORT | None          | When a supertable query needs timestamp-ordered scan output, use a plain table scan plus a sort instead of a table merge scan; for small per-vnode data this can be faster. It applies wherever the engine would otherwise use a table merge scan to produce timestamp order: ORDER BY ts, and also SESSION / STATE_WINDOW (no explicit ORDER BY required). It has no effect on INTERVAL windows (which do not use a table merge scan), nor on ORDER BY of non-timestamp columns | Small per-vnode supertable data needing timestamp order |
|      SKIP_TSMA      | None          | Explicitly disable TSMA query optimization                                                                                                                                            | Queries with Agg functions                      |
|    FAST_INTERVAL    | None          | Enable partial or merge FAST execution for eligible fixed-window `INTERVAL` aggregate queries                                                                                      | Supports unpartitioned queries, tag partitions, partitions by `tbname` with other tags, and eligible TSMA-rewritten plans; see the window and partition restrictions below |
|     EX_INTERVAL     | None          | Enable the EX execution path for eligible fixed-window `INTERVAL` aggregate queries                                                                                                 | Queries meeting the base `FAST_INTERVAL` window conditions, without `PARTITION BY`, `LIMIT`, or `SLIMIT`, with one table scan whose vgroups are on one dnode, and with a select list limited to `_wstart`, `_wend`, `_wduration`, and supported `COUNT`, `SUM`, or `AVG` expressions |
|   INTERVAL_LIMIT    | None          | Prune subsequent scans per subtable for eligible `INTERVAL` queries that need only the first few windows; disabled by default                                                       | A positive `LIMIT`, a window directly above a Table Scan, and matching scan and window-output order; see the full restrictions below |
| `JOIN_ALGO` | One of `HASH`, `MERGE`, `THETA` | Available from `v3.4.3.0`; join algorithm preference with fallback when inapplicable; see [Join Algorithms and Hints](./05-join.md#join-algorithms-and-hints) | Ordinary joins |
| `HASH_JOIN` | None | Existing form corresponding to `JOIN_ALGO(HASH)` | Ordinary joins |
| `MERGE_JOIN` | None | Available from `v3.4.3.0`; corresponds to `JOIN_ALGO(MERGE)` | Ordinary joins |
| `NO_CONCURRENT_LAST_SCAN` | None | Shared scan | Grouped and ungrouped mixed aggregates |
| [`NO_DECORRELATE`](#no_decorrelate) | None | Disable the default JOIN rewrite for correlated scalar subqueries and evaluate them per row | Outermost `SELECT` or one of its immediate correlated scalar subqueries |

Examples:

```sql
SELECT /*+ BATCH_SCAN() */ a.ts
FROM stable1 a, stable2 b
WHERE a.tag0 = b.tag0
  AND a.ts = b.ts;

SELECT
  /*+ SORT_FOR_GROUP() */ COUNT(*),
  c1
FROM stable1
PARTITION BY c1;

SELECT
  /*+ PARTITION_FIRST() */ COUNT(*),
  c1
FROM stable1
GROUP BY c1;

SELECT
  /*+ PARTITION_FIRST() */ gid,
  _wstart,
  COUNT(*)
FROM meters
PARTITION BY gid
STATE_WINDOW(status);

SELECT
  /*+ PARTITION_FIRST() */ category,
  _wstart,
  COUNT(*)
FROM meters
PARTITION BY category
STATE_WINDOW(status);

SELECT /*+ PARA_TABLES_SORT() */ *
FROM stable1
ORDER BY ts;

SELECT /*+ SMALLDATA_TS_SORT() */ *
FROM stable1
ORDER BY ts;

SELECT /*+ SMALLDATA_SCAN_SORT() */ *
FROM stable1
ORDER BY ts;

SELECT
  /*+ FAST_INTERVAL() */ _wstart,
  COUNT(*),
  SUM(c1)
FROM stable1
WHERE ts >= '2024-01-01 00:00:00'
  AND ts < '2024-01-01 01:00:00'
INTERVAL(10s);

SELECT
  /*+ EX_INTERVAL() */ _wstart,
  COUNT(*),
  SUM(c1),
  AVG(c2)
FROM stable1
WHERE ts >= '2024-01-01 00:00:00'
  AND ts < '2024-01-01 01:00:00'
INTERVAL(10s);

SELECT
  /*+ INTERVAL_LIMIT() */ _wstart,
  MAX(c1)
FROM stable1
INTERVAL(1m)
LIMIT 5;
```

### PARTITION_FIRST

#### Grouped aggregates without windows

Since v3.4.5, a simple `GROUP BY` or `PARTITION BY` aggregate on a single normal table, child table, or supertable can use `PARTITION_FIRST()` to collect rows by key before aggregating each group. The grouping key must include a regular column and may also include tags or `tbname`. If the key consists only of tags, `tbname`, or both, the hint has no effect on these aggregates.

The query may include `WHERE`. The select list may contain only grouping keys and supported aggregate results. This optimization does not apply to queries with `DISTINCT`, `HAVING`, `ORDER BY`, `LIMIT`, `SLIMIT`, or subqueries, or to queries that also return other columns from the row containing an extreme value.

:::tip

Try `PARTITION_FIRST()` when rows from different groups are frequently interleaved (for example, A, B, A, B), each group has many rows, and the grouped data fits in memory. The default is usually sufficient when rows from each group occur in long runs, each group has few rows, or the grouped data spills to disk. Use `EXPLAIN ANALYZE` to compare the execution time of the same query with and without the hint.

:::

#### Supertable state windows

`PARTITION BY … STATE_WINDOW(…)` always computes state windows in timestamp order within each partition.

- **The key includes a regular column** (possibly alongside tags or `tbname`). Rows from the same child table can belong to different partitions. TDengine partitions the rows by key first, with or without `PARTITION_FIRST()`.
- **The key consists only of tags, `tbname`, or both.** All rows from a child table belong to the same partition. By default, TDengine can compute windows directly using each child table’s partition. Starting in v3.4.3.0, use `PARTITION_FIRST()` to collect rows by partition before computing windows. Try the hint when there are many partitions with few rows each.

### FAST_INTERVAL

`FAST_INTERVAL()` applies to eligible supertable window aggregations and eligible window calculations after TSMA rewriting. It can optimize only the partial stage or both the partial and merge stages. The chosen path depends on the partitioning, aggregate functions, and intermediate-result size in the execution plan.

Eligibility conditions include:

- A query time range with both bounds determined, fixed-duration tumbling windows with the slide equal to the interval, and no window offset or `FILL`.
- No `d`, `w`, `n`, or `y` calendar units. The number of windows must also fit the execution-path limits.
- Partitions may contain `tbname` and other tags, but no regular data columns. Without `tbname`, only direct tag columns are supported, partition expressions are unsupported, and the query must have no `LIMIT` or `SLIMIT`.

For example, this query partitions by the tag `tag0`:

```sql
SELECT
  /*+ FAST_INTERVAL() */ tag0,
  _wstart,
  AVG(c1)
FROM stable1
WHERE ts >= '2024-01-01 00:00:00'
  AND ts < '2024-01-01 01:00:00'
PARTITION BY tag0
INTERVAL(10m);
```

TSMA execution also requires an existing usable pre-aggregation and enabled TSMA query optimization; this hint does not create a TSMA. TSMA rewriting can change FAST eligibility, so check plans separately for individual and combined use. Use `EXPLAIN VERBOSE TRUE` to check whether a window operator shows `mode=fast`, and compare the total query time with `EXPLAIN ANALYZE`.

### INTERVAL_LIMIT

`INTERVAL_LIMIT()` takes no parameters and is disabled by default. Place it immediately after the `SELECT` at the same query level as the `INTERVAL` and `LIMIT` clauses. An outer-query hint does not enable scan pruning inside a subquery. A parameterized form such as `INTERVAL_LIMIT(1)` does not enable this optimization.

When enabled, each subtable keeps its first `LIMIT + OFFSET` nonempty input windows in full. Subsequent data from that subtable is skipped only after the last retained window is known to be complete. Other subtables still contribute to aggregation, preserving query-result semantics. `LIMIT 5 OFFSET 20` retains the first 25 windows.

Current scope and restrictions:

- A regular, nonoverlapping `INTERVAL` aggregation with a positive `LIMIT`, a window directly above a Table Scan, and matching scan and window-output order.
- Supported functions are `COUNT`, `SUM`, `AVG`, `MIN`, and `MAX`, together with the corresponding window pseudocolumns and group keys.
- Virtual tables and stream processing are not supported.
- Ineligible queries keep the original execution path. Examples include `HAVING`, `FILL`, overlapping sliding windows, ordering by aggregate values, or an independent `Partition` between the window and scan. Pruning is also disabled when the scan remains ascending but output must be descending.

Use a verbose execution plan to verify eligibility, for example:

```sql
EXPLAIN VERBOSE TRUE
SELECT
  /*+ INTERVAL_LIMIT() */ _wstart,
  MAX(c1)
FROM stable1
INTERVAL(1m)
LIMIT 5
OFFSET 20;
```

An `interval_limit=25` field on Table Scan indicates that pruning is enabled. For queries that meet both sets of conditions, combine `FAST_INTERVAL()` and `INTERVAL_LIMIT()` in one comment, such as `/*+ FAST_INTERVAL() INTERVAL_LIMIT() */`.

This optimization is intended mainly for queries needing only a few windows. A large `LIMIT`, or a plan that cannot reduce scanning, can incur additional window-tracking overhead. Use `EXPLAIN ANALYZE` to compare scanned rows and query time before enabling it for a workload.

### NO_CONCURRENT_LAST_SCAN

Eligible grouped and ungrouped queries combining last-value and other
aggregates use parallel cache and table scans by default. Add
`/*+ NO_CONCURRENT_LAST_SCAN() */` after the owning `SELECT` to disable this
split and use the shared scan path. The name is case-insensitive and takes
no parameters. Use empty parentheses; omitting them or supplying parameters
causes the hint to be ignored, preserving the default behavior.

```sql
-- Concurrent scans by default
SELECT
  tbname,
  COUNT(*),
  LAST(current)
FROM meters
PARTITION BY tbname;

-- Disable grouped concurrent splitting
SELECT
  /*+ NO_CONCURRENT_LAST_SCAN() */ tbname,
  COUNT(*),
  LAST(current)
FROM meters
PARTITION BY tbname;

-- Disable ungrouped concurrent splitting
SELECT
  /*+ NO_CONCURRENT_LAST_SCAN() */ COUNT(*),
  LAST(current)
FROM meters;
```

For eligible grouped queries, the planner splits cache-eligible `LAST` and
`LAST_ROW` from other aggregates into cache-scan and ordinary-scan branches. A parent
aggregate combines their results by the complete grouping key. Eligible
`TAG` and `tbname` grouping, including equivalent `GROUP BY` queries, is
supported. Cache mode, filters, time ranges, grouping expressions, and
function arguments must still meet the existing eligibility rules.
Ineligible queries keep their original plans.

The hint also controls mixed aggregates without `PARTITION BY` or `GROUP BY`.
They use the existing split rules by default and share an ordinary scan
when the hint is specified.
Standalone last-value cache scans retain their existing behavior.

The hint applies only to its own `SELECT`. An outer hint does not disable
concurrent scans inside a subquery or another `UNION` branch. Use
`EXPLAIN VERBOSE TRUE` to check for `Last Row Scan` and `Table Scan` in the
default plan. Grouped queries also use a combining `GroupAggregate`.
Branches and the parent aggregate add fixed overhead, so use workload
measurements to decide whether to apply the hint when there are many groups
with few rows each.

Compare the plans for state windows partitioned by meter. The second statement specifies the hint without changing the window results:

```sql
EXPLAIN
SELECT
  _wstart,
  tbname,
  COUNT(*)
FROM meters
PARTITION BY tbname
STATE_WINDOW(voltage);

EXPLAIN
SELECT
  /*+ PARTITION_FIRST() */ _wstart,
  tbname,
  COUNT(*)
FROM meters
PARTITION BY tbname
STATE_WINDOW(voltage);
```

## List

Query statements can specify some or all columns as the return results. Both data columns and tag columns can appear in the list.

### Wildcard

The wildcard * can be used to refer to all columns. For basic tables and subtables, only regular columns are included in the results. For supertables, tag columns are also included.

```sql
SELECT *
FROM d1001;
```

The wildcard supports table name prefixes, the following two SQL statements both return all columns:

```sql
SELECT *
FROM d1001;

SELECT d1001.*
FROM d1001;
```

In JOIN queries, there is a difference between a prefixed *and an unprefixed*; * returns all column data from all tables (excluding tags), while a prefixed wildcard returns only the column data from that table.

```sql
SELECT *
FROM d1001, d1003
WHERE d1001.ts = d1003.ts;

SELECT d1001.*
FROM d1001, d1003
WHERE d1001.ts = d1003.ts;
```

In the above query statements, the former returns all columns from both d1001 and d1003, while the latter only returns all columns from d1001.

In the process of using SQL functions for queries, some SQL functions support wildcard operations. The difference is:
The `count(*)` function only returns one column. The `first`, `last`, `last_row` functions return all columns.

### Tag Columns

In queries involving supertables and subtables, *tag columns* can be specified, and the values of the tag columns are returned along with the data of the regular columns.

```sql
SELECT
  location,
  groupid,
  current
FROM d1001
LIMIT 2;
```

### Aliases

The naming rules for aliases are the same as for columns, supporting direct specification of Chinese aliases in UTF-8 encoding format.

For example, name the sample time and the product of current and voltage, then return three rows ordered by sample time:

```sql
SELECT
  ts AS sample_time,
  current * voltage AS power
FROM d1001
ORDER BY sample_time
LIMIT 3;
```

### Deduplication of Results

The `DISTINCT` keyword can be used to deduplicate one or more columns in the result set, and the columns can be either tag columns or data columns.

Deduplication of tag columns:

```sql
SELECT DISTINCT tag_name [, tag_name ...] FROM stb_name;
```

Deduplication of data columns:

```sql
SELECT DISTINCT col_name [, col_name ...] FROM tb_name;
```

:::info

1. The configuration parameter maxNumOfDistinctRes in the cfg file limits the number of data rows that DISTINCT can output. The minimum value is 100000, the maximum value is 100000000, and the default value is 10000000. If the actual calculation result exceeds this limit, only a portion within this range will be output.
2. Due to the inherent precision mechanism of floating-point numbers, using DISTINCT on FLOAT and DOUBLE columns may not guarantee the complete uniqueness of the output values under specific conditions.

:::

The following query returns distinct combinations of location and group ID, rather than deduplicating the two columns separately:

```sql
SELECT
  DISTINCT location,
  groupId
FROM meters
ORDER BY location, groupId;
```

### Tag Query

When only tag columns are queried, the `TAGS` keyword can specify the return of tag columns for all subtables. Each subtable returns one row of tag columns.

Return the tag columns of all subtables:

```sql
SELECT TAGS tag_name [, tag_name ...] FROM stb_name
```

### Result Set Column Names

In the `SELECT` clause, if the column names of the result set are not specified, the default column names of the result set use the expression names in the `SELECT` clause. Additionally, users can use `AS` to rename the columns in the result set. For example:

```sql
SELECT
  ts,
  ts AS primary_key_ts
FROM d1001;
```

However, renaming individual columns is not supported for `first(*)`, `last(*)`, `last_row(*)`.

### Pseudo Columns

**Pseudo Columns**: The behavior of pseudocolumns is similar to regular data columns, but they are not actually stored in the table. Pseudocolumns can be queried, but cannot be inserted, updated, or deleted. Pseudo columns are somewhat like functions without parameters. Below are the available pseudo columns:

**TBNAME**
`TBNAME` can be considered a special tag in a supertable, representing the table name of a subtable.

Retrieve all subtable names and related tag information from a supertable:

```sql
SELECT
  TAGS TBNAME,
  location
FROM meters;
```

It is recommended that users query the subtable tag information of supertables using the INS_TAGS system table under INFORMATION_SCHEMA, for example, to get all subtable names and tag values of the supertable meters:

```sql
SELECT
  table_name,
  tag_name,
  tag_type,
  tag_value
FROM information_schema.ins_tags
WHERE stable_name = 'meters';
```

Count the number of subtables under a supertable:

```sql
SELECT COUNT(*)
FROM (
  SELECT DISTINCT TBNAME
  FROM meters
);
```

Both queries only support adding filtering conditions for tags (TAGS) in the WHERE clause.

**\_QSTART/\_QEND**

\_qstart and \_qend represent the query time range input by the user, i.e., the time range limited by the primary key timestamp condition in the WHERE clause. If there is no valid primary key timestamp condition in the WHERE clause, the time range is [-2^63, 2^63-1].

\_qstart and \_qend cannot be used in the WHERE clause.

**\_WSTART/\_WEND/\_WDURATION**
\_wstart pseudocolumn, \_wend pseudo column, and \_wduration pseudo column
\_wstart represents the window start timestamp, \_wend represents the window end timestamp, \_wduration represents the window duration.

These three pseudocolumns can only be used in window slicing queries within time windows, and must appear after the window slicing clause.

**\_c0/\_ROWTS**

In TDengine, the first column of all tables must be of timestamp type and serve as the primary key. The pseudocolumns `_rowts` and `_c0` both represent the value of this column. Compared to the actual primary key timestamp column, using pseudo-columns is more flexible and semantically standard. For example, they can be used with functions like max and min.

```sql
SELECT
  _rowts,
  MAX(current)
FROM meters;
```

**\_RECV\_TIME**

`_recv_time` is the time when the data reached the server, of type `TIMESTAMP`. Only tables with the table option [`RECORD_RECV_TIME`](../02-ddl/02-table.md#record-receive-time) enabled have this pseudo column; referencing it on a table where the option is off raises an error instead of returning `NULL`.

```sql
-- View the receive time of each row
SELECT ts, current, _recv_time FROM meters;

-- Count the rows that reached the server in a time range
SELECT COUNT(*) FROM meters
  WHERE _recv_time >= '2026-11-20 00:00:00'
    AND _recv_time < '2026-11-20 01:00:00';
```

- The receive time is unrelated to the data timestamp `ts`: `ts` is provided by the writer, so the two are close for real-time writes but may differ greatly for backfilled historical data. When measuring link latency, restrict both `ts` and `_recv_time` to the same window. For query examples, see [Analyzing Out-of-Order Writes](../../12-operations-and-tooling/02-operations/13-analysis-and-debug/07-disorder-analysis.md).
- All rows in the same write request share the same value; overwriting a row with the same primary key updates it to the receive time of the new request.
- Rows written before the option was enabled read `NULL`.
- `SELECT *` and `DESCRIBE` do not show the column; the hidden column is generated by the server and cannot be written by users.
- The value is the local clock of the leader node, with the same precision as the database (millisecond resolution in microsecond- and nanosecond-precision databases). It does not include Raft replication or storage write time and does not mean the data is already queryable.
- It can be used in the `SELECT` list, `WHERE`, and `ORDER BY`, and is available for supertables, subtables, and basic tables.

**\_IROWTS**

The `_irowts` pseudocolumn can only be used with the interp function to return the timestamp column corresponding to the interpolation result of the interp function.

```sql
SELECT
  _irowts,
  INTERP(current)
FROM meters
RANGE ('2020-01-01 10:00:00', '2020-01-01 10:30:00')
EVERY(1s)
FILL(linear);
```

**\_IROWTS\_ORIGIN**
The `_irowts_origin` pseudocolumn can only be used with the interp function, and is only applicable for FILL types PREV/NEXT/NEAR. It returns the timestamp column of the original data used by the interp function. If there are no values within the range, it returns NULL.

```sql
SELECT
  _irowts_origin,
  INTERP(current)
FROM meters
RANGE ('2020-01-01 10:00:00', '2020-01-01 10:30:00')
EVERY(1s)
FILL(NEXT);
```

## Query Objects

The FROM keyword can be followed by a list of tables (supertables), the result of a subquery, a TABLE table function result, or a TEXT or FILE inline data source (see below).
If the user's current database is not specified, the database name can be used before the table name to specify the database to which the table belongs. For example, using `power.d1001` to cross-database use tables.

Inner joins support a FROM table list combined with a WHERE condition, or explicit JOIN ... ON ... syntax. Since `v3.4.3.0`, ordinary JOINs can match business columns, expressions, ranges, or combined Boolean conditions without an additional primary timestamp equality condition. Both inputs can be subqueries. ASOF JOIN and Window JOIN retain their own time-matching and timeline requirements. Combining JOIN with the FILL clause is not supported.

For more join types and usage, see [TDengine Join Queries](./05-join.md).

## TEXT Inline Data Source

`TEXT` allows row data to be embedded directly in an SQL statement as a temporary table source, without needing to create a table in advance.

### Syntax

```sql
TEXT(column_list)
  VALUES (val [, val] ...) [(val [, val] ...)] ...
  [alias]
```

### Description

- The column schema must be declared explicitly; type inference is not supported.
- Each `VALUES` group represents one row. All rows must match the declared schema column count.
- NULL values are supported using the `NULL` keyword.
- An optional alias assigns a table alias to the data source, useful in JOIN or subquery contexts.
- `TEXT` can be used as a `FROM` table source, in subqueries, JOIN, window queries, `INSERT INTO … SELECT`, and EXTERNAL_WINDOW subquery definitions.
- All types except JSON, GEOMETRY, and BLOB are supported.
- The first column must be of type `TIMESTAMP` (serves as the primary key). Input data does not need to be ordered.

### Volume Limits

| Constraint | Limit |
|---|---|
| Maximum rows | 10,000 |
| Maximum columns | 4,096 |
| Maximum cells (rows × cols) | 1,000,000 |
| Inline text size | 8 MB |

### Examples

```sql
-- Basic query: inline smart-meter readings
SELECT
  ts,
  current,
  voltage
FROM TEXT(ts TIMESTAMP, current FLOAT, voltage INT) VALUES ('2024-01-01 08:00:00', 10.2, 220) ('2024-01-01 09:00:00', 10.8, 221) t1;

-- Filter: find readings with voltage above threshold
SELECT
  ts,
  current,
  voltage
FROM TEXT(ts TIMESTAMP, current FLOAT, voltage INT) VALUES ('2024-01-01 08:00:00', 10.2, 220) ('2024-01-01 09:00:00', 10.8, 221) ('2024-01-01 10:00:00', 11.5, 219) t2
WHERE voltage > 220;

-- Subquery: secondary filter on inline data
SELECT *
FROM (
  SELECT
    ts,
    current,
    voltage
  FROM TEXT(ts TIMESTAMP, current FLOAT, voltage INT) VALUES ('2024-01-01 08:00:00', 10.2, 220) ('2024-01-01 09:00:00', 10.8, 221) readings
) sub
WHERE current > 10.5;

-- Window aggregation: average current and peak voltage per 6-hour window
SELECT
  _wstart,
  AVG(current),
  MAX(voltage)
FROM TEXT(ts TIMESTAMP, current FLOAT, voltage INT) VALUES ('2024-01-01 08:00:00', 10.2, 220) ('2024-01-01 09:00:00', 10.8, 221) ('2024-01-01 10:00:00', 11.5, 219) ('2024-01-01 14:00:00', 9.8, 218) t3
INTERVAL(6h);

-- JOIN: correlate inline calibration data with real meter table
SELECT
  m.ts,
  m.current,
  cal.factor
FROM meters m
JOIN TEXT(ts TIMESTAMP, factor FLOAT) VALUES ('2024-01-01 08:00:00', 1.02) ('2024-01-01 09:00:00', 0.98) cal
  ON m.ts = cal.ts;
```

## FILE CSV Data Source

`FILE` uses a local CSV file as a query table source, allowing direct queries without importing data into the database.

### Syntax

```sql
FILE('file_path', 'column_list' [, header=true] [, delimiter='char'])
  [alias]
```

### Description

- Only CSV text format is currently supported.
- `file_path`: Path to the CSV file. The file is read by the process that performs query planning (typically the client process such as `taos` CLI or client driver). Both relative paths (relative to that process's working directory) and absolute paths are accepted.
- The second argument is a schema declaration string; column definitions are comma-separated and must match the CSV column order.
- Columns in the CSV that exceed the declared schema count are ignored. You can read a subset of the file's columns by declaring only the columns you need.
- `header=true`: The first row of the CSV is treated as a column header and skipped during data reading. When enabled, columns are matched by name rather than position, and the schema may declare a subset of the file's columns in any order. Defaults to `false`.
- `delimiter`: Field separator character (single character). Defaults to `,`.
- NULL values are supported; empty fields in the CSV are parsed as NULL.
- Both the file path and schema must be string literals; runtime expressions are not supported.
- `FILE` can be used in the same contexts as `TEXT`: `FROM` clause, subqueries, JOIN, window queries, UNION, `INSERT INTO … SELECT`, and EXTERNAL_WINDOW subquery definitions.
- Supported column types: same as `TEXT`. All types except JSON, GEOMETRY, and BLOB are supported.
- The first column of the Schema declaration must be of type `TIMESTAMP` (serves as the primary key), and the input is not required to be ordered.

### Volume Limits

Same as `TEXT`: maximum 10,000 rows, 4,096 columns, 1,000,000 cells, and 8 MB per read.

### Examples

```sql
-- Read all four columns from a meter readings CSV
SELECT
  ts,
  current,
  voltage,
  phase
FROM FILE('./meter_readings.csv', 'ts TIMESTAMP, current FLOAT, voltage INT, phase FLOAT') f;

-- CSV has 4 columns; read only current and voltage
SELECT
  ts,
  current
FROM FILE('./meter_readings.csv', 'ts TIMESTAMP, current FLOAT, voltage INT, phase FLOAT') f;

-- CSV has a header row; skip it with header=true
SELECT
  ts,
  current,
  voltage,
  phase
FROM FILE('./meter_readings_with_header.csv', 'ts TIMESTAMP, current FLOAT, voltage INT, phase FLOAT', header = true) f;

-- Subquery: filter and aggregate CSV data
SELECT
  AVG(current),
  MAX(voltage)
FROM (
  SELECT
    ts,
    current,
    voltage
  FROM FILE('./meter_readings.csv', 'ts TIMESTAMP, current FLOAT, voltage INT, phase FLOAT') src
) sub
WHERE voltage BETWEEN 200 AND 250;

-- JOIN: correlate CSV calibration data with real meter table
SELECT
  m.ts,
  m.current,
  cal.factor
FROM meters m
JOIN FILE('./calibration.csv', 'ts TIMESTAMP, factor FLOAT') cal
  ON m.ts = cal.ts;

-- Window aggregation: per-hour statistics from CSV
SELECT
  _wstart,
  AVG(current),
  MAX(voltage)
FROM FILE('./meter_readings.csv', 'ts TIMESTAMP, current FLOAT, voltage INT, phase FLOAT') f
INTERVAL(1h);
```

## TABLE(...) Table Function Data Source

`TABLE` uses the result of a table function as a query table source. A table function returns a row set; its parameters are defined by the specific function. For the available functions, their parameters, and output columns, see [Functions](./03-function/11-table.md#table-functions).

### Syntax

```sql
TABLE (table_function_call)
```

### Description

- `TABLE(...)` is the fixed form of a table function data source. The table function call inside the parentheses (function name, parameter count, parameter types, and syntax) is defined by the specific table function. See [Functions](./03-function/11-table.md#table-functions).
- The table function result can be given a table alias for referencing its columns in a `JOIN` or subquery. For example, write an alias `a` after `TABLE(...)` and reference columns as `a.column`.
- `TABLE(...)` can appear only in the `FROM` clause. It can be used as a `FROM` table source, one side of a `JOIN`, the `FROM` of a subquery, and one side of a `UNION`.
- The row set returned by a table function can participate in `WHERE`, `GROUP BY`, aggregate functions, windows, `ORDER BY`, `LIMIT`, and other query operations.
- A table function result is not a persistent table. It does not support writes, `ALTER`, deletion, subscriptions, or stream processing, and cannot be used directly as a column reference in `CREATE VTABLE` or as the data source of `CREATE TABLE ... AS`.

### Example

Use the interpolated voltage column as a table source for filtering, sorting, and limiting rows. `TIME_ALIGN` generates `voltage_p` using previous-value interpolation. The outer WHERE filters its output without changing the interpolation input:

```sql
SELECT
  t.ts,
  t.voltage_p
FROM TABLE (TIME_ALIGN(d1001, 'voltage:PREV:_p')) t
WHERE t.ts >= '2026-01-01 00:00:00'
  AND t.ts < '2026-01-01 00:01:00'
ORDER BY t.ts
LIMIT 3;
```

## INTERP

The INTERP clause is a dedicated syntax for the [INTERP function](./03-function/09-time-series.md#interp). When an SQL statement contains an INTERP clause, it can only query the INTERP function and cannot be used with other functions. Additionally, the INTERP clause cannot be used simultaneously with window clauses (window_clause) or group by clauses (group_by_clause). The INTERP function must be used with the RANGE, EVERY, and FILL clauses.

- The output time range for INTERP is specified by the RANGE(timestamp1, timestamp2) field, which must satisfy timestamp1 \<= timestamp2. Here, timestamp1 is the start value of the output time range, i.e., if the conditions for interpolation are met at timestamp1, then timestamp1 is the first record output, and timestamp2 is the end value of the output time range, i.e., the timestamp of the last record output cannot be greater than timestamp2.
- INTERP determines the number of results within the output time range based on the EVERY(time_unit) field, starting from timestamp1 and interpolating at fixed intervals of time (time_unit value). The time_unit options are listed in [Time Units](../01-datatype.md#time-units), supporting milliseconds through weeks only (months/quarters/years not allowed). For example, EVERY(500a) will interpolate the specified data every 500 milliseconds.
- INTERP determines how to interpolate at each time point that meets the output conditions based on the FILL field. For how to use the FILL clause, refer to [FILL Clause](./01-query.md#fill-clause). Note: The sampled data used for interpolation is not limited to the constraints of the RANGE field, but rather to all data that meets the conditions of the WHERE clause; if no WHERE clause is specified, the entire table data is used. When the parameter of the FILL clause is PREV/NEXT/NEAR, adjacent valid data will be used for interpolation. Whether NULL data is considered valid data depends on the ignore_null_values parameter of the INTERP function. To limit the scope of sampled data, you can use the SURROUND clause.
- When INTERP is used with PARTITION BY and the partition key contains a regular column or an expression over regular columns, only groups that contain at least one source row within RANGE after WHERE filtering participate in the output. A group with source rows only before or after RANGE is not output. If the partition key consists only of static keys such as tags or TBNAME, candidate groups are determined from rows that satisfy the WHERE condition, so a group with no row within RANGE may still be output. Whether such a group produces a result ultimately depends on the FILL mode and the available adjacent reference data. (Supported from version 3.4.3.0)
- INTERP can interpolate at a single time point specified in the RANGE field, in which case the EVERY field can be omitted. For example: `SELECT INTERP(col) FROM tb RANGE('2023-01-01 00:00:00') FILL(linear)`.
- INTERP query supports NEAR FILL mode, i.e., when FILL is needed, it uses the valid data closest to the current time point for interpolation. When the timestamps before and after are equally close to the current time slice, FILL the previous row's value. This mode is not supported in window queries. For example: `SELECT INTERP(col) FROM tb RANGE('2023-01-01 00:00:00', '2023-01-01 00:10:00') FILL(NEAR)` (Supported from version 3.3.4.9).

The following query produces linear interpolation results every second from the specified start, including the end instant when interpolation is possible:

```sql
SELECT
  _irowts,
  INTERP(current) AS interpolated_current
FROM d1001
RANGE ('2026-01-01 00:00:00', '2026-01-01 00:00:04')
EVERY(1s)
FILL(LINEAR);
```

To retrieve the nearest sample at one instant, omit EVERY. When the preceding and following samples are equally distant, the preceding sample is used:

```sql
SELECT
  _irowts,
  INTERP(current) AS nearest_current
FROM d1001
RANGE ('2026-01-01 00:00:06')
FILL(NEAR);
```

## FILL Clause

The FILL statement specifies how missing values are produced in INTERVAL queries, EXTERNAL_WINDOW queries, and INTERP queries. The filling modes include:

1. No filling: NONE (default filling mode).
2. VALUE filling: Fixed value filling, where the fill value must be specified. For example `FILL(VALUE, 1.23)`. Note that the final fill value is determined by the type of the corresponding column, such as `FILL(VALUE, 1.23)`, if the corresponding column is of INT type, then the fill value is 1. If multiple columns in the query list need FILL, then each FILL column must specify a VALUE, such as `SELECT _wstart, min(c1), max(c1) FROM ... FILL(VALUE, 0, 0)`. Note, only ordinary columns in the SELECT expression need to specify FILL VALUE, such as `_wstart`, `_wstart+1a`, `now`, `1+1` and the `partition key` (like tbname) used with `partition by` do not need to specify VALUE, like `timediff(last(ts), _wstart)` needs to specify VALUE.
3. NULL filling: Fill data with NULL. For example `FILL(NULL)`.
4. PREV filling: Fill data with the previous valid value. For example `FILL(PREV)`.
5. NEXT filling: Fill data with the next valid value. For example `FILL(NEXT)`.
6. NEAR filling: Fill data with the nearest valid value. For example `FILL(NEAR)`. Not supported in window queries.
7. LINEAR filling: Perform linear interpolation filling based on the nearest valid values before and after. For example `FILL(LINEAR)`.

Among all filling modes above, except for the NONE mode which does not fill by default, other modes will not produce fill values if there is no data in the entire query time range, and the query result will be empty. For PREV, NEXT, LINEAR modes, this is reasonable because without valid data, filling cannot be performed.

The definition of "valid data" differs between the INTERVAL clause and the INTERP clause: in the INTERVAL clause, all scanned data are valid data, for example FILL(PREV) uses the data from the adjacent previous window for filling; in the INTERP clause, whether NULL values are valid depends on the ignore_null_values parameter of the INTERP function, for example FILL(PREV) with NULL values invalid, will skip all NULL values and keep searching forward for non-NULL data, if all data are NULL, no filling is performed. In the INTERP clause, under PREV, NEXT, and NEAR modes, it will continue to search forward/backward/both directions for valid data within the WHERE condition range, if all data are NULL, no filling is performed.

For other modes (NULL, VALUE), theoretically fill values can be generated, whether to output fill values depends on the application's needs. To meet the needs of applications that require forced filling of data or NULL, while not breaking the compatibility of existing filling modes, starting from version 3.0.3.0, two new filling modes have been added:

1. NULL_F: Force fill with NULL values
1. VALUE_F: Force fill with VALUE values

The differences between NULL, NULL_F, VALUE, VALUE_F filling modes for different scenarios are as follows:

- INTERVAL clause: NULL_F, VALUE_F are forced filling modes; NULL, VALUE are non-forced modes. In this mode, their semantics match their names.
- Stream computing's INTERVAL clause: NULL_F behaves the same as NULL, both are non-forced modes; VALUE_F behaves the same as VALUE, both are non-forced modes. Thus, there are no forced modes in the INTERVAL of stream computing.
- INTERP clause: NULL and NULL_F behave the same, both are forced modes; VALUE and VALUE_F behave the same, both are forced modes. Thus, there are no non-forced modes in INTERP.

For EXTERNAL_WINDOW queries, the supported modes are `NONE`, `NULL`, `NULL_F`, `VALUE`, `VALUE_F`, `PREV`, and `NEXT`. `LINEAR`, `NEAR`, and `SURROUND` are not supported in EXTERNAL_WINDOW.

For window projection mode (when the SELECT list contains column expressions or indefinite-row functions), FILL only supports `NONE`, `NULL`, `NULL_F`, `VALUE`, and `VALUE_F`. `PREV`, `NEXT`, `LINEAR`, and `NEAR` are not supported in projection mode.

:::info

1. When using the FILL statement, a large amount of fill output may be generated, so be sure to specify the query time range. For each query, the system can return up to 10 million results with interpolation.
2. FILL has continuity, if only the first value in a column is not NULL, then fill(prev) will fill all subsequent rows with that value.
3. When using indefinite rows functions (such as CSUM, DIFF, DERIVATIVE, MAVG, STATECOUNT, STATEDURATION, LAG, LEAD, FILL_FORWARD) with INTERVAL queries, only FILL(NONE), FILL(NULL), FILL(NULL_F), FILL(VALUE), and FILL(VALUE_F) are supported. FILL(PREV), FILL(NEXT), FILL(LINEAR), and FILL(NEAR) are not supported with these functions.

:::

### SURROUND Clause

The SURROUND clause is used to limit the filling range of the FILL clause. It can only be used in PREV, NEXT, NEAR (only supported in INTERP queries) modes.

The SURROUNDING_TIME_VAL parameter specifies the time range that the valid data must meet. It takes a positive number and the unit can be any time unit except for month(n), quarter(q), and year(y).
In an INTERVAL window query, its value must be greater than or equal to the time length of the INTERVAL window.

In an INTERP query, if the time difference between a valid data row and the current row exceeds this parameter, that row will not be used; instead, `FILL_VALS` is used to fill the gap.
In an INTERVAL window query, if the time difference between a valid data window and the current window (the difference of the windows' start timestamps) exceeds this parameter, that window's data will not be used; instead, `FILL_VALS` is used to fill the gap.

The FILL_VALS parameter specifies the filling values. The number and format are the same as the VALUE filling mode of the FILL clause. It can be constants or constant expressions, and subqueries are not supported.

Example:

```sql
taos> SELECT *
      FROM fill_example;
           ts            |   c1        |
========================================
 2026-01-01 00:00:00.000 | 2026        |
 2026-01-01 00:00:01.000 | NULL        |
 2026-01-01 00:00:02.000 | NULL        |
 2026-01-01 00:00:03.000 | NULL        |
 2026-01-01 00:00:04.000 | NULL        |
 2026-01-01 00:00:05.000 | NULL        |
 2026-01-01 00:00:06.000 | 6202        |
Query OK, 7 row(s) in set

taos> SELECT
        _irowts AS ts,
        INTERP(c1)
      FROM fill_example
      RANGE ('2026-01-01 00:00:01', '2026-01-01 00:00:05')
      EVERY(1s)
      FILL(near);
           ts            |   c1        |
========================================
 2026-01-01 00:00:01.000 | 2026        |
 2026-01-01 00:00:02.000 | 2026        |
 2026-01-01 00:00:03.000 | 2026        |
 2026-01-01 00:00:04.000 | 6202        |
 2026-01-01 00:00:05.000 | 6202        |
Query OK, 5 row(s) in set

taos> SELECT
        _irowts AS ts,
        INTERP(c1)
      FROM fill_example
      RANGE ('2026-01-01 00:00:01', '2026-01-01 00:00:05')
      EVERY(1s)
      FILL(near) SURROUND(2s, 0);
           ts            |   c1        |
========================================
 2026-01-01 00:00:01.000 | 2026        |
 2026-01-01 00:00:02.000 | 2026        |
 2026-01-01 00:00:03.000 | 0           |
 2026-01-01 00:00:04.000 | 6202        |
 2026-01-01 00:00:05.000 | 6202        |
Query OK, 5 row(s) in set

taos> SELECT
        _wstart,
        _wend,
        AVG(c1),
        LAST(c1)
      FROM fill_example
      WHERE ts BETWEEN "2026-01-01 00:00:00" AND "2026-01-01 00:00:06"
      INTERVAL(1s)
      FILL(prev) SURROUND(5s, 0, 0);
         _wstart         |          _wend          |  avg(c1)   |  last(c1)   |
===============================================================================
 2026-01-01 00:00:00.000 | 2026-01-01 00:00:01.000 |       2026 |        2026 |
 2026-01-01 00:00:01.000 | 2026-01-01 00:00:02.000 |       2026 |        2026 |
 2026-01-01 00:00:02.000 | 2026-01-01 00:00:03.000 |       2026 |        2026 |
 2026-01-01 00:00:03.000 | 2026-01-01 00:00:04.000 |       2026 |        2026 |
 2026-01-01 00:00:04.000 | 2026-01-01 00:00:05.000 |       2026 |        2026 |
 2026-01-01 00:00:05.000 | 2026-01-01 00:00:06.000 |       2026 |        2026 |
 2026-01-01 00:00:06.000 | 2026-01-01 00:00:07.000 |       6202 |        6202 |
Query OK, 7 row(s) in set

taos> SELECT
        _wstart,
        _wend,
        AVG(c1),
        LAST(c1)
      FROM fill_example
      WHERE ts BETWEEN "2026-01-01 00:00:00" AND "2026-01-01 00:00:06"
      INTERVAL(1s)
      FILL(next) SURROUND(2s, 0, 0);
         _wstart         |          _wend          |  avg(c1)   |  last(c1)   |
===============================================================================
 2026-01-01 00:00:00.000 | 2026-01-01 00:00:01.000 |       2026 |        2026 |
 2026-01-01 00:00:01.000 | 2026-01-01 00:00:02.000 |          0 |           0 |
 2026-01-01 00:00:02.000 | 2026-01-01 00:00:03.000 |          0 |           0 |
 2026-01-01 00:00:03.000 | 2026-01-01 00:00:04.000 |          0 |           0 |
 2026-01-01 00:00:04.000 | 2026-01-01 00:00:05.000 |       6202 |        6202 |
 2026-01-01 00:00:05.000 | 2026-01-01 00:00:06.000 |       6202 |        6202 |
 2026-01-01 00:00:06.000 | 2026-01-01 00:00:07.000 |       6202 |        6202 |
Query OK, 7 row(s) in set
```

## GROUP BY

If a GROUP BY clause is specified in the statement, the SELECT list can only contain the following expressions:

1. Constants
2. Aggregate functions
3. Expressions identical to those after GROUP BY.
4. Expressions containing the above expressions

The GROUP BY clause groups each row of data according to the value of the expression after GROUP BY and returns a summary row for each group.

The GROUP BY clause can group by any column in the table or view by specifying the column name, which does not need to appear in the SELECT list.

The GROUP BY clause can use positional syntax, where the position is a positive integer starting from 1, indicating the grouping by the nth expression in the SELECT list.

The GROUP BY clause can use the result set column name, indicating grouping by the specified expression in the SELECT list.

When using positional syntax and result set column names for grouping in the GROUP BY clause, the corresponding expressions in the SELECT list cannot be aggregate functions.

This clause groups rows but does not guarantee the order of the result set. To sort the groups, use the ORDER BY clause.

The following query groups by a select-list position to compute average voltage by location; ORDER BY separately determines result order:

```sql
SELECT
  location,
  AVG(voltage) AS avg_voltage
FROM meters
GROUP BY 1
ORDER BY avg_voltage DESC;
```

## PARTITION BY

The PARTITION BY clause is a distinctive syntax introduced in TDengine 3.0, used to partition data based on part_list, allowing various calculations within each partition slice.

PARTITION BY is similar in basic meaning to GROUP BY, both involving grouping data by a specified list and then performing calculations. The difference is that PARTITION BY does not have the various restrictions of the GROUP BY clause's SELECT list, allowing any operation within the group (constants, aggregates, scalars, expressions, etc.), thus PARTITION BY is fully compatible with GROUP BY, and all places using the GROUP BY clause can be replaced with PARTITION BY. Note that without aggregate queries, the results of the two may differ.

Since PARTITION BY does not require returning a single row of aggregated data, it also supports various window operations after group slicing, and all window operations requiring grouping can only use the PARTITION BY clause.

See [TDengine Distinctive Queries](./04-distinguished.md)

## HAVING

The `HAVING` clause filters results after grouping, partitioning, or window calculation. It can be used with `GROUP BY`, `PARTITION BY`, or a window clause, and it can also be used when the current query block has none of these clauses and no Window Join. In that case, TDengine treats all input as one implicit partition, which is equivalent to applying `PARTITION BY` to a column whose value is constant.

`WHERE` filters input rows before grouping, partitioning, or window calculation, whereas `HAVING` filters the results produced by those calculations. The condition following `HAVING` can use ordinary columns or aggregate functions. An ordinary column expression filters by column value, while an aggregate expression filters by aggregate result.

The filtering unit of `HAVING` depends on the calculation unit of the current query block. When the calculation unit is a group (`GROUP BY`, or `PARTITION BY` combined with `GROUP BY`), each group produces exactly one result row, and `HAVING` applies to the whole group: the group is kept if the condition is satisfied and discarded otherwise. When the calculation unit is a partition or window (`PARTITION BY`, a window, `PARTITION BY` combined with a window, or the implicit partition used when no grouping clause exists), `HAVING` applies to each row produced by the partition or window: rows that satisfy the condition are kept and rows that do not are discarded. When multiple rows are produced, filtering is row by row; one failing row does not discard the entire partition or window.

The following restrictions apply when using `HAVING`:

1. In aggregate and window queries, every unaggregated ordinary column in `HAVING` must be a grouping, partition, or window key; a non-key column cannot be used for filtering. These queries include `GROUP BY` queries and queries that use `PARTITION BY` or a window clause to perform aggregation or window calculation. A non-aggregate query uses only `PARTITION BY` to partition data without aggregation or window calculation. It does not collapse rows within each partition, so `HAVING` can reference any ordinary column, including a non-partition-key column.
2. When the query has no `GROUP BY`, `PARTITION BY`, window clause, or Window Join, ordinary column expressions and aggregate expressions are each valid on their own, but cannot be mixed in the same query block. TDengine treats all input as one implicit partition whose partition key is constant. In `SELECT current FROM meters HAVING COUNT(*) > 5`, the ordinary column `current` in the `SELECT` list conflicts with the aggregate expression in `HAVING`. In `SELECT COUNT(*) FROM meters HAVING COUNT(*) > 5 AND current > 10`, the ordinary column expression `current > 10` in `HAVING` conflicts with the aggregate expressions. Both statements are invalid.
3. Window Join supports only aggregate filters in `HAVING`; scalar filters are not supported. For details, see [Left/Right Window Join](05-join.md#leftright-window-join).

The following examples show valid usage in aggregate, non-aggregate, and implicit-partition queries:

```sql
-- Aggregate query: the ordinary column location is a grouping key
SELECT
  location,
  COUNT(*)
FROM meters
GROUP BY location
HAVING location = 'California.SanFrancisco'
  AND COUNT(*) > 10;

-- Non-aggregate PARTITION BY: current need not be a partition key
SELECT
  ts,
  current
FROM meters
PARTITION BY location
HAVING current > 10;

-- Implicit partition using only an ordinary column expression
SELECT
  ts,
  current
FROM meters
HAVING current > 10;

-- Implicit partition using only aggregate expressions
SELECT
  COUNT(*),
  AVG(current)
FROM meters
HAVING COUNT(*) > 100;
```

## ORDER BY

The ORDER BY clause sorts the result set. If ORDER BY is not specified, the order of the result set returned by the same query multiple times cannot be guaranteed.

ORDER BY can use positional syntax, where the position is indicated by a positive integer starting from 1, representing the expression in the SELECT list used for sorting.

ASC indicates ascending order, and DESC indicates descending order.

The NULLS syntax is used to specify the position of NULL values in the output of the sorting. NULLS FIRST is the default for ascending order, and NULLS LAST is the default for descending order.

The first query sorts voltage in descending order with NULLs last by default. The second explicitly places NULLs first. Equal voltages are ordered by timestamp ascending:

```sql
SELECT
  ts,
  voltage
FROM d1001
ORDER BY voltage DESC, ts;

SELECT
  ts,
  voltage
FROM d1001
ORDER BY voltage DESC NULLS FIRST, ts;
```

## Window Functions

Starting from v3.4.2.0, TDengine supports the SQL standard `OVER` clause and window functions. A window function computes a value for each row in the result set while referencing other rows in the same window, but keeps every original row instead of collapsing them. This differs from the time windows in [TDengine Distinctive Queries](./04-distinguished.md), which aggregate multiple rows in a window into a single row.

A window function call has the following basic form:

```sql
function_name ( [ arguments ] ) OVER (
  [ PARTITION BY expr [, ...] ]
    [ ORDER BY expr [ ASC | DESC ] [, ...] ]
    [ { ROWS | RANGE } frame_extent ]
)
```

Window functions support both existing aggregate/selection functions (such as `avg`, `sum`, `first`) used with an `OVER` clause, and dedicated window functions such as `row_number`, `rank`, `dense_rank`, `percent_rank`, `cume_dist`, `lag`, `lead`, `first_value`, `last_value`, and `nth_value`. Window functions may only appear in the `SELECT` list and `ORDER BY`. For the complete syntax, frame rules, named windows, and function list, see [Window Functions](./07-window-function.md).

Keep every sample while computing the table total, the cumulative sum through the current row, and the sum of the current and preceding row. ROWS defines a row-count frame, not a fixed duration:

```sql
SELECT
  ts,
  current,
  SUM(current) OVER() AS total_current,
  SUM(current) OVER(ORDER BY ts ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW) AS cumulative_current,
  SUM(current) OVER(ORDER BY ts ROWS BETWEEN 1 PRECEDING AND CURRENT ROW) AS rolling_current
FROM d1001
ORDER BY ts;
```

Number samples by descending voltage separately for each meter without collapsing its rows. Ordering inside OVER determines the numbering; the outer ORDER BY controls display order:

```sql
SELECT
  tbname,
  ts,
  voltage,
  ROW_NUMBER() OVER(PARTITION BY tbname ORDER BY voltage DESC, ts) AS rn
FROM meters
ORDER BY tbname, rn;
```

## LIMIT

LIMIT controls the number of output rows, and OFFSET specifies starting from which row to begin output. The execution order of LIMIT/OFFSET is after ORDER BY. LIMIT 5 OFFSET 2 can be abbreviated as LIMIT 2, 5, both outputting data from row 3 to row 7.

When there is a PARTITION BY/GROUP BY clause, LIMIT controls the output within each partition slice, not the total result set output.

Starting from v3.4.2.0, `OFFSET N` can be used independently without `LIMIT`, which is useful for skipping the warm-up rows after a [window function](./07-window-function.md) computation.

Skip one row after sorting by time, then return two rows:

```sql
SELECT
  ts,
  current
FROM d1001
ORDER BY ts
LIMIT 2
OFFSET 1;
```

With PARTITION BY, the following query returns at most two rows per meter, not two rows across all meters:

```sql
SELECT
  tbname,
  ts,
  current
FROM meters
PARTITION BY tbname
LIMIT 2;
```

OFFSET alone skips the first two moving-average results. Those input rows still participate in window calculations for later rows:

```sql
SELECT
  ts,
  AVG(current) OVER(ORDER BY ts ROWS BETWEEN 2 PRECEDING AND CURRENT ROW) AS moving_avg
FROM d1001
ORDER BY ts
OFFSET 2;
```

## SLIMIT

SLIMIT is used with `PARTITION BY` or `GROUP BY` to control the number of output slices. It can also be used with an implicit partition created by `HAVING`. `SLIMIT 5 SOFFSET 2` can be abbreviated as `SLIMIT 2, 5`; both forms output the third through seventh slices.

Note that if there is an ORDER BY clause, only one slice is output.

Return at most two meter partitions with at most two rows each. Without ORDER BY, do not rely on which partitions are selected or their global output order:

```sql
SELECT
  tbname,
  ts,
  current
FROM meters
PARTITION BY tbname
SLIMIT 2
LIMIT 2;
```

## Common Time-Range Expressions

Time-series queries usually constrain the primary timestamp column in the `WHERE` clause. Prefer left-closed, right-open intervals (`ts >= start AND ts < end`) so adjacent ranges do not double-count boundary rows.

Common patterns:

```sql
-- Last 1 hour
SELECT *
FROM meters
WHERE ts >= NOW() - 1h;

-- Today
SELECT *
FROM meters
WHERE ts >= TODAY()
  AND ts < TODAY() + 1d;

-- Yesterday
SELECT *
FROM meters
WHERE ts >= TODAY() - 1d
  AND ts < TODAY();

-- Since the start of this week
SELECT *
FROM meters
WHERE ts >= TIMETRUNCATE(NOW(), 1w);

-- Since the start of this month
SELECT *
FROM meters
WHERE ts >= TIMETRUNCATE(NOW(), 1n);

-- Fixed time range
SELECT *
FROM meters
WHERE ts >= '2024-01-01 00:00:00'
  AND ts < '2024-02-01 00:00:00';
```

Here, [NOW()](./03-function/04-datetime.md#now) returns the current time, [TODAY()](./03-function/04-datetime.md#today) returns midnight of the current date, and [TIMETRUNCATE()](./03-function/04-datetime.md#timetruncate) truncates a timestamp to a given unit. Parsing and display of time strings depend on the connection timezone; see [Timezone](../10-time/01-timezone.md).

## Special Features

Some special query functions can be executed without using the FROM clause.

### Get Current Database

The following command retrieves the current database with database(). If no default database was specified at login, and the `USE` command was not used to switch databases, it returns NULL.

```sql
SELECT DATABASE();
```

### Get Server and Client Version Numbers

```sql
SELECT CLIENT_VERSION();

SELECT SERVER_VERSION();
```

### Get Server Status

Server status check statement. If the server is normal, it returns a number (e.g., 1). If the server is abnormal, it returns an error code. This SQL syntax is compatible with connection pools checking the status of TDengine and third-party tools checking the status of database servers. It can also prevent connection pool disconnections caused by incorrect heartbeat check SQL statements.

```sql
SELECT SERVER_STATUS();
```

### Get Current Time

```sql
SELECT NOW();
```

### Get Current Date

```sql
SELECT TODAY();
```

### Get Current Time Zone

```sql
SELECT TIMEZONE();
```

### Get Current User

```sql
SELECT CURRENT_USER();
```

## Regular Expression Filtering

### Syntax

```text
WHERE (column|tbname) match/MATCH/nmatch/NMATCH _regex_
```

### Regular Expression Standards

Ensure that the regular expressions used comply with the POSIX standards, specific standards can be found at [Regular Expressions](https://pubs.opengroup.org/onlinepubs/9699919799/basedefs/V1_chap09.html)

### Usage Restrictions

Regular expression filtering can only be applied to table names (i.e., tbname filtering), binary/nchar type values.

The length of the regular match string cannot exceed 128 bytes. You can set and adjust the maximum allowed regular match string length through the parameter *maxRegexStringLen*, which is a client configuration parameter and requires a restart to take effect.

Regular expression matching uses the connection charset. On Linux and macOS, queries fail if the server does not have a locale for that charset. On Windows, queries fail if the input cannot be decoded using the connection charset.

### Examples

Match subtables named d1001 or d1002, and query locations that do not start with California:

```sql
SELECT DISTINCT tbname FROM meters WHERE tbname MATCH '^d100[12]$' ORDER BY tbname;

SELECT DISTINCT location
FROM meters
WHERE location NMATCH '^California'
ORDER BY location;
```

## CASE Expression

### Syntax

```sql
CASE value
  WHEN compare_value THEN result
  [WHEN compare_value THEN result ...]
  [ELSE result]
END

CASE
  WHEN condition THEN result
  [WHEN condition THEN result ...]
  [ELSE result]
END
```

### Description

TDengine allows users to use IF ... THEN ... ELSE logic in SQL statements through CASE expressions.

The first CASE syntax returns the result where the first value equals compare_value, if no compare_value matches, it returns the result after ELSE, if there is no ELSE part, it returns NULL.

The second syntax returns the result where the first condition is true. If no condition matches, it returns the result after ELSE, if there is no ELSE part, it returns NULL.

The return type of the CASE expression is the result type of the first WHEN THEN part, and the result types of the other WHEN THEN parts and the ELSE part must be convertible to it, otherwise TDengine will report an error.

### Example

A device has three status codes, displaying its status, the statement is as follows:

```sql
SELECT
  CASE dev_status
    WHEN 1 THEN 'Running'
    WHEN 2 THEN 'Warning'
    WHEN 3 THEN 'Downtime'
    ELSE 'Unknown'
  END
FROM dev_table;
```

Calculate the average voltage of smart meters, and if the voltage is less than 200 or greater than 250, it is considered a statistical error, and the value is corrected to 220, the statement is as follows:

```sql
SELECT AVG(
  CASE
    WHEN voltage < 200 OR voltage > 250 THEN 220
    ELSE voltage
  END)
FROM meters;
```

## JOIN Clause

Before version v3.3.0.0, TDengine only supported inner joins. From version v3.3.0.0, TDengine supports a wider range of JOIN types, including traditional database joins like LEFT JOIN, RIGHT JOIN, FULL JOIN, SEMI JOIN, ANTI-SEMI JOIN, and time-series-specific joins like ASOF JOIN and WINDOW JOIN. Starting with `v3.4.3.0`, TDengine also supports explicit CROSS JOIN and unconditional comma joins. See [Conditions Supported by Ordinary Joins](./05-join.md#conditions-supported-by-ordinary-joins) and [Join Algorithms and Hints](./05-join.md#join-algorithms-and-hints). Starting with `v3.4.3.0`, ordinary joins support equality and general Boolean conditions between subtables, regular tables, supertables, virtual tables, and subqueries. For detailed syntax and the applicable scope of ASOF JOIN and WINDOW JOIN, see the join query chapter.

Ordinary JOIN inputs can lack a timeline. The optimizer can choose Hash or Theta when the inputs do not meet Merge requirements; see [Primary Key Timeline for JOIN](./05-join.md#primary-key-timeline). If a subquery contains both `ORDER BY` and `LIMIT`, its own ordering and row-selection semantics remain unchanged.

### Example

JOIN operation between regular tables:

```sql
SELECT *
FROM temp_tb_1 t1, pressure_tb_1 t2
WHERE t1.ts = t2.ts
```

LEFT JOIN operation between supertables:

```sql
SELECT *
FROM temp_stable t1
LEFT JOIN temp_stable t2
       ON t1.ts = t2.ts
      AND t1.deviceid = t2.deviceid
      AND t1.status = 0;
```

LEFT ASOF JOIN operation between a subtable and a supertable:

```sql
SELECT *
FROM temp_ctable t1
LEFT ASOF JOIN temp_stable t2
            ON t1.ts = t2.ts
           AND t1.deviceid = t2.deviceid;
```

For more information on JOIN operations, see the page [TDengine Join Queries](./05-join.md)

## Timeline

Starting with `v3.4.3.0`, ordinary JOINs do not require a primary timestamp column in the join condition, and the optimizer selects an applicable algorithm based on the condition and input order. This broader JOIN support does not remove the timeline requirements of subsequent timeline functions or window operators. See [Primary Key Timeline for JOIN](./05-join.md#primary-key-timeline).

Functions that need a time value or a time difference (such as `DERIVATIVE`, `TWA`, and `ELAPSED`) and window operators (such as `INTERVAL`, `SESSION`, and `STATE_WINDOW`) require a valid timeline. Functions that depend only on row order can run in no-timeline mode, as described below.

When you query a physical or virtual table directly, the system time column (the primary key `ts` / `_rowts`, and derived window pseudocolumns such as `_wstart`) is used automatically as the effective timeline. No extra action is required.

When the outer query reads from a subquery and the subquery result has no system time column, or that column is unordered, TDengine automatically selects the first `TIMESTAMP` column in the output as a **self-selected timeline**.

If the input contains no `TIMESTAMP` column, the query enters no-timeline mode. `FIRST`, `LAST`, `LAST_ROW`, `DIFF`, `CSUM`, `MAVG`, `STATECOUNT`, `LAG`, `LEAD`, `FILL_FORWARD`, and `UNIQUE` run in input-row order. Functions and window operators that need a time value, a time difference, time weighting, or a window boundary still report an error, including `DERIVATIVE`, `TWA`, `ELAPSED`, `STATEDURATION`, `INTERP`, and `INTERVAL`. Use an explicit `ORDER BY` in the subquery when the row order must be stable. See [Sequential Analysis Functions](./03-function/09-time-series.md#sequential-analysis-functions) for each function, and [UNIQUE](./03-function/08-selection.md#unique) for `UNIQUE`.

```sql
-- Subquery does not output the system time column ts; event_time becomes the self-selected timeline
SELECT DIFF(val)
FROM (
  SELECT
    event_time,
    val
  FROM sensor_data
  ORDER BY event_time
);
```

```sql
-- With no TIMESTAMP column in the result, adjacent differences follow the subquery ORDER BY
SELECT DIFF(avg_v)
FROM (
  SELECT
    groupId,
    AVG(voltage) AS avg_v
  FROM meters
  GROUP BY groupId
  ORDER BY groupId
);
```

**Note:** You are responsible for the quality of a self-selected timeline. If it is out of order, results from time-difference-dependent functions (`DERIVATIVE`, `TWA`, `ELAPSED`, `STATEDURATION`, `INTERP`) may have no physical meaning. Use `ORDER BY` in the subquery to keep the self-selected timeline ordered. In no-timeline mode, the input row order is not stable across executions unless the subquery specifies `ORDER BY`.

## Nested Queries

"Nested queries," also known as "subqueries," mean that in a single SQL statement, the result of the "inner query" can be used as the computation object for the "outer query."

Starting from version 2.2.0.0, TDengine's query engine began to support non-correlated subqueries in the FROM clause (meaning the subquery does not use parameters from the parent query). That is, in the tb_name_list position of a regular SELECT statement, an independent SELECT statement is used instead (enclosed in English parentheses), thus a complete nested query SQL statement looks like:

```sql
SELECT ... FROM (SELECT ... FROM ...) ...;
```

:::info

- The result of the inner query will serve as a "virtual table" for the outer query, and it is recommended to alias this virtual table for easy reference in the outer query.
- The outer query supports direct referencing of columns or pseudocolumns from the inner query by column name or `column name`.
- Both inner and outer queries support regular table-to-table/supertable joins. The result of the inner query can also participate in ordinary joins with data subtables using equality or general Boolean conditions. The subquery input restrictions for ASOF JOIN and WINDOW JOIN remain unchanged; see the join query chapter for details.
- The functional features supported by the inner query are consistent with those of non-nested queries.
  - When inner ordering is not needed for `LIMIT` row selection or subsequent timeline operations, generally omit the inner `ORDER BY` to avoid unnecessary sorting costs. Specify `ORDER BY` in the outer query when ordered final results are required.
  - If the inner query contains both `ORDER BY` and `LIMIT`, its own ordering and row-selection semantics remain unchanged.
- Compared to non-nested queries, the outer query has the following limitations in supported functional features:
  - Part of calculation functions:
    - For the time-column and ordering requirements of subsequent timeline functions and window queries, see [Timeline](#timeline). A valid ordinary JOIN does not imply that its output meets these requirements.
    - Functions that require two passes of scanning will not work properly in the outer query. Examples of such functions include: PERCENTILE.

:::

## Non-Correlated Scalar Subqueries

A non-correlated scalar subquery is a type of independent executable subquery in SQL, with its core characteristic being that it returns only a single value (one row, one column), and the execution process is completely independent of any fields from the outer query. Any query statement that conforms to this characteristic can be used as a non-correlated scalar subquery. Non-correlated scalar subqueries can be used in any clause, function, or expression within a query statement, as long as it is syntactically defined as an expression. Non-correlated scalar subqueries can also be nested.

Non-correlated scalar subqueries can independently compute the result first, and then substitute that result into the outer query as a filter condition or reference value. They are commonly used in scenarios involving filtering based on aggregate values (such as average, maximum) or combining results from multiple table queries. Non-correlated scalar subqueries have higher execution efficiency than correlated subqueries.

Since version 3.4.0.0, TDengine TSDB supports non-correlated scalar subqueries in query statements. Starting from version 3.4.1.0, stream computing also supports them. Other statements (such as subscriptions, DDL, and DML, except for INSERT INTO ... SELECT) are not yet supported.

Examples of non-correlated scalar subqueries appearing in SELECT and WHERE clauses are as follows:

```sql
SELECT
  col1,
(
  SELECT SUM(col1)
  FROM tb1
  )
FROM tb2;

SELECT col1
FROM tb2
WHERE col1 >= (
  SELECT AVG(col1)
  FROM tb1
);
```

## Correlated Scalar Subqueries

A correlated scalar subquery refers to a column in an outer query block. For example, the following query finds the latest history record for the device in each reading:

```sql
SELECT
  r.ts,
  r.c1,
(
  SELECT h.c1
  FROM history h
  WHERE h.device_id = r.device_id
  ORDER BY h.ts DESC
  LIMIT 1
  )
FROM readings r;
```

The inner query must return one column. Zero rows produce a typed `NULL`; one row produces its value; multiple rows cause an error. Use `LIMIT 1` when the result must contain at most one row. A correlated reference can target the immediate outer query block or another ancestor query block.

Correlated scalar subqueries are supported in queries and in the query part of `INSERT INTO ... SELECT`. Non-correlated subqueries in the same statement retain their independent execution and result reuse. Correlated `IN`, `EXISTS`, `ANY`, `ALL`, row subqueries, and references to outer columns from derived tables in `FROM` are not supported. This does not restrict existing non-correlated subqueries. Stream processing, subscriptions, DDL, and other DML statements do not support correlated scalar subqueries. `queryPolicy` `4` (client-side aggregation) does not support them either; the query fails with `Client query policy does not support correlated scalar subqueries`. `queryPolicy` `1`, `2`, and `3` are supported.

### NO_DECORRELATE

By default, TDengine decorrelates eligible equality-correlated scalar subqueries by rewriting them into a grouped `LEFT JOIN`: the inner table is grouped by the correlation key(s) and left-joined with the outer table. This preserves scalar subquery semantics (returning `NULL` when no inner rows match and raising an error if multiple rows match a direct column lookup) while avoiding repeated inner-query execution for every outer row.

This rewrite applies to ordinary `SELECT` queries meeting the following main conditions: both the outer and inner queries read a single regular table, child table, or supertable without grouping or window clauses, and the outer query has no aggregate functions; the subquery appears directly in the outermost `SELECT` list or `WHERE` clause and correlates via equality (`=`) on columns of matching integer types or matching-precision `TIMESTAMP` types; the inner query has no `ORDER BY` or `LIMIT` and returns either a single plain non-`BLOB` data column or a supported single-value aggregate (such as `AVG`, `SUM`, `MIN`, or `MAX`). Ineligible correlated scalar subqueries (for example, range-correlated subqueries or those using `ORDER BY ... LIMIT`) automatically keep per-row evaluation.

The default JOIN rewrite is typically faster when the outer query produces many rows, especially with repeated correlation keys. However, if the outer query returns only a few rows after filtering while the inner table is very large, scanning and grouping the entire inner table can cost more than evaluating the subquery per row. In that case, use `/*+ NO_DECORRELATE() */` to disable the JOIN rewrite and fall back to per-row evaluation.

Place the hint immediately after `SELECT`. The name is case-insensitive, takes no parameters, and requires empty parentheses `()`. Omitting the parentheses (for example, `/*+ NO_DECORRELATE */`) or passing parameters (for example, `/*+ NO_DECORRELATE(1) */`) causes the hint to be ignored, preserving the default behavior. Its scope depends on where it is placed:

- After the outermost `SELECT`: disables the JOIN rewrite for all correlated scalar subqueries directly contained in that `SELECT`.
- After a specific correlated scalar subquery's `SELECT`: disables the JOIN rewrite for that subquery only; other eligible correlated scalar subqueries in the same query still use the default JOIN rewrite.

For example, assuming the `k` columns in both `alarms` and `readings` are `INT`:

```sql
-- Disable the JOIN rewrite for all immediate correlated scalar subqueries in the outer SELECT
SELECT /*+ NO_DECORRELATE() */ a.ts,
       (SELECT AVG(r.v) FROM readings r WHERE r.k = a.k),
       (SELECT MAX(r.v) FROM readings r WHERE r.k = a.k)
FROM alarms a
WHERE a.ts >= '2026-01-01 00:00:00' AND a.ts < '2026-01-01 00:05:00';

-- Disable the JOIN rewrite only for the first subquery; the second still uses the default rewrite
SELECT a.ts,
       (SELECT /*+ NO_DECORRELATE() */ AVG(r.v) FROM readings r WHERE r.k = a.k),
       (SELECT MAX(r.v) FROM readings r WHERE r.k = a.k)
FROM alarms a
WHERE a.ts >= '2026-01-01 00:00:00' AND a.ts < '2026-01-01 00:05:00';
```

Use `EXPLAIN` to confirm whether the rewrite is enabled or disabled, and use `EXPLAIN ANALYZE` to compare actual execution times with and without the hint. For how to read the plan output, see [EXPLAIN](./10-explain.md#correlated-scalar-subqueries).

## Subquery expression

Starting from version 3.4.1.0, TDengine TSDB supports the following subquery expressions. These subqueries must be non-correlated and are currently supported in query statements and stream computing, but not yet in subscriptions, DDL (Data Definition Language), or DML (Data Manipulation Language) statements (except for INSERT INTO ... SELECT).

### IN Subquery

 The IN operator is used in combination with subqueries, where the result of the subquery serves as the matching list for the IN operator, enabling flexible multi-value query logic to meet the requirements of complex data filtering scenarios. The subquery within it can only output single-column data and supports any query statement (including nested queries) that meets the output requirements.

```sql
-- Basic usage of the WHERE clause
SELECT col1
FROM tb2
WHERE col1 IN (
  SELECT col1
  FROM tb1
  WHERE f2 > 10
);

-- Used in JOIN association conditions
SELECT a.ts
FROM tb1 a
JOIN tb2 b
  ON a.ts = b.ts
 AND a.f1 IN (
    SELECT col1
  FROM tb1
  UNION
  SELECT col1
  FROM tb2
);

-- Used in CASE expressions
SELECT
  CASE
    WHEN f1 IN (
      SELECT f2
      FROM tb1
    ) THEN 0
    ELSE 1
  END
FROM tb1;
```

### NOT IN subquery

The combination of the NOT IN operator and subqueries is used to determine whether the value of an expression is not equal to all results returned by the subquery, implementing reverse multi-value filtering logic to meet the requirements of complex data filtering scenarios. The subquery within it can only output single-column data and can support any query statement (including nested queries) that meets the output requirements.

```sql
-- Basic usage of the WHERE clause
SELECT col1
FROM tb2
WHERE col1 NOT IN (
  SELECT col1
  FROM tb1
  WHERE f2 < 100
);

-- Usage in the HAVING clause
SELECT AVG(f1)
FROM tb1
GROUP BY f1
HAVING f1 NOT IN (
  SELECT f1
  FROM tb2
  INTERVAL(10s)
);

-- Usage in JOIN conditions
SELECT
  a.ts,
  b.val
FROM tb1 a
JOIN tb2 b
  ON a.ts = b.ts
 AND a.f2 NOT IN (
    SELECT col2
  FROM tb3
  WHERE ts > '2026-01-01'
);
```

### ALL Subquery

When using the ALL operator in combination with a subquery, ALL must be combined with comparison operators (`=`, `>`, `<`, `>=`, `<=`, `<>`) to determine whether the expression meets all the results returned by the subquery. The subquery within it can only output single-column data and can support any query statement (including nested queries) that meets the output requirements.

```sql
-- Greater than all results of the subquery
SELECT
  col1,
  col2
FROM tb1
WHERE col1 > ALL (
  SELECT f1
  FROM tb2
  WHERE f2 > 10
);

-- Not equal to all results of the subquery
SELECT col1
FROM tb1
WHERE col1 <> ALL (
  SELECT AVG(f1)
  FROM tb2
  GROUP BY f2
);

-- Used in the HAVING clause
SELECT SUM(f1)
FROM tb1
GROUP BY f1
HAVING MAX(f2) <= ALL (
  SELECT col3
  FROM tb3
  INTERVAL(1s)
);
```

### ANY Subquery

The combination of the ANY operator and subqueries requires ANY to be used in conjunction with comparison operators (`=`, `>`, `<`, `>=`, `<=`, `<>`) to determine whether an expression meets any of the results returned by the subquery, thereby achieving multi-value condition matching. The subquery within it can only output single-column data and supports any query statement (including nested queries) that meets the output requirements.

```sql
-- Less than any result of a subquery
SELECT
  a.ts,
  b.val
FROM tb1 a
JOIN tb2 b
  ON a.ts = b.ts
 AND a.f1 < ANY(
    SELECT col1
  FROM tb3
  UNION
  SELECT col1
  FROM tb4
);

-- Used in INSERT INTO SELECT
INSERT INTO tb6(ts, val)
SELECT
  ts,
  f1
FROM tb1
WHERE f1 = ANY(
  SELECT col1
  FROM tb7
  WHERE ts > '2026-01-01 00:00:00'
);

-- Used in a CASE expression
SELECT
  CASE
    WHEN f2 >= ANY(
      SELECT f3
      FROM tb8
    ) THEN 'high'
    ELSE 'low'
  END
FROM tb1;
```

### SOME Subquery

The combination of the SOME operator and subqueries, where SOME is fully equivalent to ANY, must be used in conjunction with comparison operators (`=`, `>`, `<`, `>=`, `<=`, `<>`) to determine whether an expression meets any of the results returned by the subquery. The subquery within it can only output single-column data and can support any query statement (including nested queries) that meets the output requirements.

```sql
-- Used in HAVING clause
SELECT AVG(f1)
FROM tb1
GROUP BY f1
HAVING SUM(f2) >= SOME(
  SELECT f3
  FROM tb2
  INTERVAL(1s)
);

-- Used in SELECT list
SELECT
  col1,
f2 > SOME(
  SELECT f1
  FROM tb3
  ) AS flag
FROM tb1;

-- Basic usage in WHERE clause
SELECT col1
FROM tb1
WHERE f3 = SOME(
  SELECT col2
  FROM tb4
  WHERE f4 < 50
);
```

### EXISTS Subquery

The combination of the EXISTS operator and subqueries: EXISTS only determines whether the subquery returns at least one row of data, without paying attention to the specific content of the returned data. The subquery has no column count limit and can support any query statement (including nested queries) that meets the logical requirements.

```sql
-- Used in CASE expression
SELECT
  CASE
    WHEN EXISTS (
      SELECT 1
      FROM tb2
      WHERE tb2.col1 = 1
    ) THEN 'exist'
    ELSE 'not exist'
  END AS status
FROM tb1;

-- Used in combination with UNION
SELECT col1
FROM tb1
WHERE EXISTS (
  SELECT 1
  FROM tb4
)
UNION
SELECT col2
FROM tb2
WHERE EXISTS (
  SELECT 1
  FROM tb5
  WHERE f2 > 0
);

-- Basic usage in WHERE clause
SELECT col1
FROM tb1
WHERE EXISTS (
  SELECT *
  FROM tb3
  WHERE f3 = 1
);
```

### NOT EXISTS Subquery

The combination of the NOT EXISTS operator and subqueries, where NOT EXISTS is logically the opposite of EXISTS, is used to determine whether the subquery returns no data. The subquery has no column count limit and can support any query statement (including nested queries) that meets the logical requirements.

```sql
-- Used in the SELECT list
SELECT
  col1,
NOT EXISTS (
  SELECT f1
  FROM tb3
  WHERE f1 = 1
  ) AS flag
FROM tb1;

-- Used in the WHERE clause
SELECT col1
FROM tb1
WHERE NOT EXISTS (
  SELECT 1
  FROM tb2
  WHERE f2 BETWEEN 10 AND 20
);

-- Used in the JOIN condition
SELECT a.ts
FROM tb1 a
LEFT JOIN tb2 b
       ON a.ts = b.ts
WHERE NOT EXISTS (
  SELECT 1
  FROM tb3
  WHERE tb3.col1 = 1
);
```

## UNION Clause

```sql title="Syntax"
SELECT ...
UNION [ALL] SELECT ...
[UNION [ALL] SELECT ...]
```

In TDengine, the UNION [ALL] operator is used to combine the results of multiple SELECT clauses. When using this operator, the multiple SELECT clauses must satisfy the following two conditions:

1. Each SELECT clause must return results with the same number of columns;
2. Columns in corresponding positions must be in the same order and have the same or compatible data types.

After combination, the column names of the result set are determined by those defined in the first SELECT clause.

The first query retains the location from every reading of both meters, including duplicates. The second removes duplicates after combining the inputs and returns one row per location:

```sql
SELECT location
FROM d1001
UNION ALL
SELECT location
FROM d1002;

SELECT location
FROM d1001
UNION
SELECT location
FROM d1002;
```

## SQL Examples

For the following example, the table tb1 is created with the statement:

```sql
CREATE TABLE tb1 (
  ts   TIMESTAMP,
  col1 INT,
  col2 FLOAT,
  col3 BINARY(50)
);
```

Query all records from tb1 for the past hour:

```sql
SELECT *
FROM tb1
WHERE ts >= NOW - 1h;
```

Query the table tb1 for the time range from 2018-06-01 08:00:00.000 to 2018-06-02 08:00:00.000, and records where the string of col3 ends with 'nny', results ordered by timestamp in descending order:

```sql
SELECT *
FROM tb1
WHERE ts > '2018-06-01 08:00:00.000'
  AND ts <= '2018-06-02 08:00:00.000'
  AND col3 LIKE '%nny'
ORDER BY ts DESC;
```

Query the sum of col1 and col2, named as complex, where the time is greater than 2018-06-01 08:00:00.000, col2 is greater than 1.2, and only output the first 10 records starting from the 5th:

```sql
SELECT (col1 + col2) AS 'complex'
FROM tb1
WHERE ts > '2018-06-01 08:00:00.000'
  AND col2 > 1.2
LIMIT 10
OFFSET 5;
```

Query records from the past 10 minutes where col2 is greater than 3.14, and output the results to the file `/home/testoutput.csv`:

```sql
SELECT COUNT(*) FROM tb1 WHERE ts >= NOW - 10m AND col2 > 3.14 >> /home/testoutput.csv;
```

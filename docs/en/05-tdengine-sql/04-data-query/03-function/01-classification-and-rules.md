---
sidebar_label: Classification and Usage Rules
title: Classification and Usage Rules
description: Classification and usage rules for built-in functions
toc_max_heading_level: 4
---

## Function Classification

### Three Types of Expression Functions: Scalar, Aggregate, and Set

Expression functions are divided into three categories based on the **input-to-output row relationship**, which is the primary classification dimension:

1. **Scalar Functions**: Each input row produces one output row (1 → 1). Each row's calculation depends only on the current row's input values.

2. **Aggregate Functions**: Multiple input rows produce a single result value (N → 1). The result can only be produced after seeing all input rows.

3. **Set Functions**: Multiple input rows produce one or more result rows (N → M, where M ≥ 1). The number of output rows is determined by the function semantics, parameters, or data. M=1 is a degenerate case (e.g., `TOP(col,1)`); the difference from aggregate functions is that aggregate functions always output exactly 1 row while set functions may output more than 1. The difference from scalar functions is that each output row of a set function may depend on multiple input rows (e.g., neighboring row context), whereas scalar functions depend only on the current row.

### Window Function Description

Window functions with an `OVER` clause preserve one output row for each input row (N → N) and can compute within partitions and window frames. Some existing aggregate, selection, and cumulative functions support this usage; dedicated window functions require `OVER`. The ordinary function classification, nesting rules, and co-location rules on this page apply to calls without `OVER`. For the syntax, execution order, and restrictions of calls with `OVER`, see [Window Functions](../07-window-function.md). Dedicated functions are described under [Window Functions](./10-window.md#window-functions) below.

### Table Function Classification

In addition to the three expression function types above, functions also include **table functions**. A table function returns a row set and is used as a query table source; its parameters (including whether it accepts a table) are defined by the specific function. It is independent of the scalar, aggregate, and set classification based on the input-to-output row relationship.

| Function Type | Output | Usage Position | Representative Function |
| --- | --- | --- | --- |
| Table function | Row set | `TABLE(...)` in the `FROM` clause | `TIME_ALIGN` |

Table functions have the following characteristics:

- They can be called only in the `FROM` clause through `TABLE(...)`. They cannot appear in the `SELECT` list, `WHERE`, `GROUP BY`, `HAVING`, `ORDER BY`, or other expressions, and cannot be used as parameters of scalar, aggregate, or set functions.
- The returned row set can participate in `JOIN`, subqueries, `UNION`, aggregation, windows, sorting, `LIMIT`, and other query operations like a table.
- The nesting rules and co-location rules below do not apply to table functions.

For the list, parameters, and output columns of table functions, see [Table Functions](./11-table.md#table-functions).

### Pipeline Function Description

Beyond the three primary categories, some functions also have an **orthogonal attribute — Pipeline**:

> **Pipeline Functions**: Each output row of the function maintains a correspondence with one input row, so scalar expressions or regular columns on the same output row can continue to use that input row's timestamp and other column values. A pipeline function itself may directly return a value from the corresponding input row, or compute a result from that input row, neighboring rows, cumulative state, sliding windows, or candidate sets.

The pipeline attribute can appear in both aggregate and set function categories:

- **Pipeline Aggregate Functions** (N→1): FIRST, LAST, LAST_ROW, MAX, MIN, MODE
- **Pipeline Set Functions** (N→M): LAG, LEAD, FILL_FORWARD, CSUM, MAVG, STATECOUNT, STATEDURATION, DIFF, DERIVATIVE, TOP, BOTTOM, SAMPLE, SAMPLE_M4, TAIL, UNIQUE, COLS

#### Core Characteristics

The essential characteristic that distinguishes pipeline functions from ordinary aggregate functions is that **they execute before scalar functions, their output serves as input for co-located scalar/regular columns, and there is a row-correspondence relationship between output and input** — each output row corresponds to a specific row in the original input, and that row's timestamp and other column values can be used in subsequent scalar operations.

Pipeline functions are divided into two types based on their computation mode:

| Mode | Description | Representative Functions |
|------|-------------|--------------------------|
| **Row-by-Row Transformation** | Scans input row by row in order; each row is processed by the function to produce a corresponding output row; computation may depend on context (neighboring rows, cumulative state, sliding window, etc.), but output rows maintain positional correspondence with input rows | LAG, LEAD, FILL_FORWARD, CSUM, MAVG, STATECOUNT, STATEDURATION, DIFF, DERIVATIVE |
| **Subset Selection** | Selects a subset of original rows from the full input based on sorting, random sampling, or positional criteria; each selected row is still a complete original row with unchanged timestamp and column values | FIRST, LAST, LAST_ROW, MAX, MIN, MODE, TOP, BOTTOM, SAMPLE, SAMPLE_M4, TAIL, UNIQUE |

#### Execution Order When Coexisting with Other Functions

When multiple functions appear together in the same SELECT, execution proceeds in two phases:

1. **Phase 1: Non-scalar functions compute independently and in parallel**

Pipeline functions and other aggregate/set functions each **independently and in parallel** process the same input sequence without interfering with each other. Note that scalar functions nested within other non-scalar functions also execute in this phase.

2. **Phase 2: Scalar function post-processing**

Co-located scalar functions do not participate in Phase 1. Instead, after Phase 1 pipeline functions have determined the output row set, scalar functions **evaluate independently on each output row**, effectively post-processing the results of the previous phase. The original column values referenced by scalar expressions are taken from the input row corresponding to the current output row. When multiple pipeline functions are present, the constraints and behavior are described in "Uniqueness Constraint When Scalar and Pipeline Functions Coexist."

3. **Complete Example**

```sql
SELECT
  ABS(voltage),
  CSUM(current),
  LAG(voltage, 1)
FROM meters;
```

Assume 4 input rows:

| ts | voltage | current |
|----|---------|---------|
| t1 | 220     | 1.0     |
| t2 | 215     | 1.5     |
| t3 | 225     | 2.0     |
| t4 | 210     | 1.2     |

**Phase 1**: `CSUM(current)` and `LAG(voltage, 1)` each independently scan the same input, both outputting N=4 rows. Both are row-by-row transformation type; the i-th output row comes from the same input row, so they are concatenated by timestamp alignment:

| ts | CSUM(current) | LAG(voltage,1) | voltage (original column, for scalar use) |
|----|--------------|----------------|-------------------------------------------|
| t1 | 1.0          | NULL           | 220 |
| t2 | 2.5          | 220            | 215 |
| t3 | 4.5          | 215            | 225 |
| t4 | 5.7          | 225            | 210 |

**Phase 2**: `abs(voltage)` takes the voltage value on each output row and computes the absolute value (voltage values are all positive here, so the result is unchanged — shown for illustration only):

| ts | abs(voltage) | CSUM(current) | LAG(voltage,1) |
|----|-------------|--------------|----------------|
| t1 | 220         | 1.0          | NULL           |
| t2 | 215         | 2.5          | 220            |
| t3 | 225         | 4.5          | 215            |
| t4 | 210         | 5.7          | 225            |

## Function Usage Rules

The nesting and co-location rules below apply to scalar, aggregate, and set functions used in expressions, not to table functions.

### Nesting Rules

1. **Scalar functions can nest with any expression function** as long as parameter requirements are satisfied:
   - Scalar functions can be used as arguments to aggregate, set, or other scalar functions (scalar as inner layer): `SUM(abs(voltage))`
   - Results of aggregate, set, or other scalar functions can be used as arguments to scalar functions (scalar as outer layer): `abs(SUM(voltage))`, `ROUND(AVG(voltage), 2)`, `abs(TOP(voltage, 1))`
2. **Aggregate and set functions cannot nest with each other**: Aggregate functions and set functions cannot be directly or indirectly nested with each other, with no exceptions.

### Co-location Rules

1. **Scalar ↔ Scalar**: Can coexist.
2. **Aggregate ↔ Aggregate** (aggregate co-location rule): Can coexist; pipeline aggregate functions and non-pipeline aggregate functions can also be mixed. Valid: `SELECT MAX(voltage), SUM(current), COUNT(*) FROM meters`
3. **Set ↔ Set** (set co-location rule): Can coexist when output row counts are equal; not allowed when row counts differ.
4. **Scalar ↔ Aggregate** (scalar-aggregate co-location rule): Scalar expressions need a pipeline aggregate function to provide a row anchor.
   - **SELECT contains a pipeline aggregate function**: Scalars can coexist with it; non-pipeline aggregate functions in the same SELECT can also coexist via the aggregate co-location rule. Valid: `SELECT abs(voltage), MAX(voltage) FROM meters`, `SELECT abs(voltage), MAX(voltage), SUM(current) FROM meters`
   - **SELECT contains only non-pipeline aggregate functions (no pipeline aggregate functions)**: Scalars cannot coexist — there is no row anchor. Invalid: `SELECT abs(voltage), SUM(voltage) FROM meters`
5. **Scalar ↔ Set** (scalar-set co-location rule), two cases:
   - **Scalar ↔ Pipeline Set Function**: Can coexist; row count does not need to be considered. Valid: `SELECT abs(voltage), TOP(voltage, 5) FROM meters`, `SELECT voltage + 1, DIFF(voltage) FROM meters`
   - **Scalar ↔ Non-pipeline Set Function (HISTOGRAM, etc.)**: **Cannot coexist**. Invalid: `SELECT abs(voltage), HISTOGRAM(voltage, 'linear_bin', '...', 0) FROM meters`
6. **Aggregate ↔ Set** (aggregate-set co-location rule): Can coexist when output row counts are equal; not allowed when row counts differ.

### Uniqueness Constraint When Scalar and Pipeline Functions Coexist

When pipeline functions are present and the SELECT clause also contains scalar expressions, pipeline functions that **select a specific subset** from the input (FIRST, LAST, LAST_ROW, MAX, MIN, MODE, TOP, BOTTOM, SAMPLE, SAMPLE_M4, TAIL, UNIQUE) may have at most **one** such function; as an exception, multiple `SAMPLE_M4` calls share a single selected row set and can coexist with scalar expressions from those rows. Pipeline set functions that perform **row-by-row transformation** on input rows (LAG, LEAD, FILL_FORWARD, CSUM, MAVG, STATECOUNT, STATEDURATION, DIFF, DERIVATIVE) are not subject to this constraint, but multiple set functions coexisting must still satisfy the equal output row count requirement.

> - Valid: `SELECT abs(voltage), MAX(voltage) FROM meters` — only one subset-selection pipeline function, row context is unambiguous
> - Invalid: `SELECT abs(voltage), MAX(voltage), MIN(current) FROM meters` — two subset-selection pipeline functions, each anchoring a different row, scalar row context is ambiguous
> - Invalid: `SELECT abs(voltage), TOP(voltage,5), TOP(current,5) FROM meters` — two subset-selection pipeline functions, each selecting different sets of original rows
> - Valid: `SELECT voltage + 1, LAG(voltage, 1), CSUM(current) FROM meters` — all are row-by-row transformation pipeline set functions, not subject to the uniqueness constraint (but must satisfy the set co-location rule: LAG and CSUM both output N rows)

---
title: Functions
toc_max_heading_level: 4
---

## Function Classification

### Three Types of Expression Functions: Scalar, Aggregate, and Set

Expression functions are divided into three categories based on the **input-to-output row relationship**, which is the primary classification dimension:

1. **Scalar Functions**: Each input row produces one output row (1 → 1). Each row's calculation depends only on the current row's input values.

2. **Aggregate Functions**: Multiple input rows produce a single result value (N → 1). The result can only be produced after seeing all input rows.

3. **Set Functions**: Multiple input rows produce one or more result rows (N → M, where M ≥ 1). The number of output rows is determined by the function semantics, parameters, or data. M=1 is a degenerate case (e.g., `TOP(col,1)`); the difference from aggregate functions is that aggregate functions always output exactly 1 row while set functions may output more than 1. The difference from scalar functions is that each output row of a set function may depend on multiple input rows (e.g., neighboring row context), whereas scalar functions depend only on the current row.

### Window Function Description

Window functions with an `OVER` clause preserve one output row for each input row (N → N) and can compute within partitions and window frames. Some existing aggregate, selection, and cumulative functions support this usage; dedicated window functions require `OVER`. The ordinary function classification, nesting rules, and co-location rules on this page apply to calls without `OVER`. For the syntax, execution order, and restrictions of calls with `OVER`, see [Window Functions](./07-window-function.md). Dedicated functions are described under [Window Functions](#window-functions) below.

### Table Function Classification

In addition to the three expression function types above, functions also include **table functions**. A table function returns a row set and is used as a query table source; its parameters (including whether it accepts a table) are defined by the specific function. It is independent of the scalar, aggregate, and set classification based on the input-to-output row relationship.

| Function Type | Output | Usage Position | Representative Function |
| --- | --- | --- | --- |
| Table function | Row set | `TABLE(...)` in the `FROM` clause | `TIME_ALIGN` |

Table functions have the following characteristics:

- They can be called only in the `FROM` clause through `TABLE(...)`. They cannot appear in the `SELECT` list, `WHERE`, `GROUP BY`, `HAVING`, `ORDER BY`, or other expressions, and cannot be used as parameters of scalar, aggregate, or set functions.
- The returned row set can participate in `JOIN`, subqueries, `UNION`, aggregation, windows, sorting, `LIMIT`, and other query operations like a table.
- The nesting rules and co-location rules below do not apply to table functions.

For the list, parameters, and output columns of table functions, see [Table Functions](#table-functions).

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

**Version**: v3.5.0.0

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

## String Functions

For VARCHAR strings, `CHAR_LENGTH`, `SUBSTRING/SUBSTR`, `SUBSTRING_INDEX`, `POSITION`, `REPLACE`, and `TRIM` with an explicit removal string use the current connection charset when counting, extracting, or matching characters.

The input parameters for string functions are of string type, and the return results are of numeric type or string type.

### STRCMP

```sql
STRCMP(expr1, expr2)
```

**Function Classification**: Scalar function.

**Function Description**: Compares two strings. Returns 0 if they are equal, -1 if `expr1` is less than `expr2`, and 1 otherwise.

**Return Type**: INT.

**Applicable Data Types**: `expr1` and `expr2` must be VARCHAR or NCHAR.

**Nested Subquery Support**: Applicable to both inner and outer queries.

**Applicable to**: Tables and supertables.

**Usage**:

- Returns NULL if either argument is NULL. An empty string is not NULL and is less than any non-empty string.
- The comparison is binary: case-sensitive, trailing spaces are significant, and `STRCMP('A', 'a')` returns -1. This differs from MySQL's case-insensitive default collation; use `LOWER()` on both arguments for case-insensitive comparison.
- When VARCHAR and NCHAR are mixed, the VARCHAR value is converted from UTF-8 to NCHAR and compared by code point. If the VARCHAR value contains invalid UTF-8, the conversion fails and an error is returned.
- A UDF named `STRCMP` is shadowed by the built-in function after upgrade; rename it beforehand.

**Example**:

```sql
taos> select strcmp('abc', 'abe');
 strcmp('abc', 'abe') |
=======================
                   -1 |
```

### BIT_LENGTH

```sql
BIT_LENGTH(expr)
```

**Function Classification**: Scalar function.

**Function Description**: String length counted in bits, which is the byte length multiplied by 8.

**Return Type**: BIGINT.

**Applicable Data Types**: VARCHAR, NCHAR, VARBINARY, BLOB, MEDIUMBLOB.

**Nested Subquery Support**: Applicable to both inner and outer queries.

**Applicable to**: Tables and supertables.

**Usage**:

- `BIT_LENGTH()` returns the byte length multiplied by 8, that is, `BIT_LENGTH(expr) = LENGTH(expr) * 8`.
- For VARCHAR it counts the stored bytes, which depend on the connection character set. For NCHAR it uses the internal UCS-4 encoding, so every character occupies 4 bytes (32 bits). For VARBINARY, BLOB, and MEDIUMBLOB it counts the raw bytes without any character set decoding.
- If `expr` is NULL, it returns NULL; an empty string returns 0.
- A UDF named `BIT_LENGTH` is shadowed by the built-in function after upgrade; rename it beforehand.

**Example**:

```sql
taos> SELECT BIT_LENGTH('Hello world');
 bit_length('Hello world') |
============================
                        88 |
Query OK, 1 row(s) in set
```

### CHAR_LENGTH

```sql
CHAR_LENGTH(expr)
```

**Function Classification**: Scalar function.

**Function Description**: String length counted in characters; returns the byte count for binary types.

**Return Type**: BIGINT.

**Applicable Data Types**: VARCHAR, NCHAR, VARBINARY, BLOB, MEDIUMBLOB.

**Nested Subquery Support**: Applicable to both inner and outer queries.

**Applicable to**: Tables and supertables.

**Nested Subquery Support**: Applicable to both inner and outer queries.

**Applicable to**: Tables and supertables.

**Usage**:

- For VARCHAR and NCHAR, `CHAR_LENGTH()` returns the character count, while `LENGTH()` returns the byte count. For the VARCHAR string `'你好'`, `CHAR_LENGTH()` returns 2; `LENGTH()` returns 6 in UTF-8 and 4 in GBK.
- For VARBINARY, BLOB, and MEDIUMBLOB, `CHAR_LENGTH()` applies binary-string semantics where one byte counts as one character, so it returns the byte count, the same as `OCTET_LENGTH()`, without character-set decoding.
- `CHARACTER_LENGTH()` is an exact synonym of `CHAR_LENGTH()`; their accepted parameter types and results are identical.
- If `expr` is NULL, it returns NULL.

**Example**:

```sql
taos> SELECT CHAR_LENGTH('Hello world');
 char_length('Hello world') |
=============================
                         11 |
Query OK, 1 row(s) in set

taos> SELECT CHAR_LENGTH('你好 世界');
      char_length('你好 世界') |
===============================
                            5 |
Query OK, 1 row(s) in set

taos> SELECT CHAR_LENGTH(CAST('ABCD' AS VARBINARY));
 char_length(cast('ABCD' as varbinary)) |
==========================================
                                       4 |
Query OK, 1 row(s) in set
```

### CHARACTER_LENGTH

```sql
CHARACTER_LENGTH(expr)
```

**Function Classification**: Scalar function.

**Function Description**: String length counted in characters; an exact synonym of `CHAR_LENGTH()`.

**Return Type**: BIGINT.

**Applicable Data Types**: VARCHAR, NCHAR, VARBINARY, BLOB, MEDIUMBLOB.

**Nested Subquery Support**: Applicable to both inner and outer queries.

**Applicable to**: Tables and supertables.

**Usage**:

- `CHARACTER_LENGTH()` and `CHAR_LENGTH()` have identical accepted parameter types and results. For VARCHAR and NCHAR, they return the character count. For example, the VARCHAR string `'你好 世界'` returns 5 in UTF-8, and NCHAR uses the internal UCS-4 encoding with 4 bytes per character.
- For VARBINARY, BLOB, and MEDIUMBLOB, both functions apply binary-string semantics where one byte counts as one character, so they return the byte count, the same as `OCTET_LENGTH()`, without character-set decoding.
- If `expr` is NULL, it returns NULL; an empty string returns 0.
- A UDF named `CHARACTER_LENGTH` is shadowed by the built-in function after upgrade; rename it beforehand.

**Example**:

```sql
taos> SELECT CHARACTER_LENGTH('你好 世界');
 character_length('你好 世界') |
================================
                              5 |
Query OK, 1 row(s) in set

taos> SELECT CHARACTER_LENGTH(CAST('ABCD' AS VARBINARY));
 character_length(cast('ABCD' as varbinary)) |
==============================================
                                           4 |
Query OK, 1 row(s) in set
```

### CONCAT

```sql
CONCAT(expr1, expr2 [, expr] ... )
```

**Function Classification**: Scalar function.

**Function Description**: String concatenation function.

**Return Type**: If all parameters are of VARCHAR type, the result type is VARCHAR. If parameters include NCHAR type, the result type is NCHAR. If parameters include NULL values, the output is NULL.

**Applicable Data Types**: VARCHAR, NCHAR. The function requires a minimum of 2 parameters and a maximum of 8 parameters.

**Nested Subquery Support**: Applicable to both inner and outer queries.

**Applicable to**: Tables and supertables.

### CONCAT_WS

```sql
CONCAT_WS(separator_expr, expr1, expr2 [, expr] ... )
```

**Function Classification**: Scalar function.

**Function Description**: String concatenation function with a separator.

**Return Type**: If all parameters are of VARCHAR type, the result type is VARCHAR. If parameters include NCHAR type, the result type is NCHAR. If parameters include NULL values, the output is NULL.

**Applicable Data Types**: VARCHAR, NCHAR. The function requires a minimum of 3 parameters and a maximum of 9 parameters.

**Nested Subquery Support**: Applicable to both inner and outer queries.

**Applicable to**: Tables and supertables.

### FORMAT

```sql
FORMAT(X, D [, locale])
```

**Function Classification**: Scalar function.

**Function Description**: Rounds the number `X` to `D` decimal places and formats it as a string with thousands grouping, in the form `#,###,###.##`. The semantics follow [MySQL FORMAT](https://mysql.net.cn/doc/refman/8.0/en/string-functions.html#function_format).

**Version**: `v3.4.5.0`

**Return Type**: `VARCHAR`.

**Applicable Data Types**: `X` is a numeric type (integer or floating point) or `DECIMAL`; `D` is a numeric type; `locale` is a string constant.

**Nested Subquery Support**: Applicable to both inner and outer queries.

**Applicable to**: Tables and supertables.

**Usage Notes**

- Returns NULL when `X` or `D` is NULL.
- A negative `D` is treated as 0, so the result has no decimal point or fractional part; a non-integer `D` is rounded to an integer first; a `D` greater than 30 is treated as 30.
- When `locale` is omitted or NULL, the default `en_US` is used.
- The supported locales are `en_US` (thousands separator `,`, decimal point `.`) and `de_DE` (thousands separator `.`, decimal point `,`). Both group digits in threes.
- Specifying an unsupported `locale` raises an error.
- For a negative number the minus sign comes first, and thousands grouping applies only to its absolute value.
- `DECIMAL` values are rounded in exact decimal arithmetic without a floating-point conversion.

**Examples**

```sql
taos> SELECT FORMAT(12332.123456, 4);
 format(12332.123456,4) |
==========================
            12,332.1235 |
Query OK, 1 row(s) in set

taos> SELECT FORMAT(12332.2, 0);
 format(12332.2,0) |
====================
            12,332 |
Query OK, 1 row(s) in set

taos> SELECT FORMAT(12332.2, 2, 'de_DE');
 format(12332.2,2,'de_DE') |
============================
                   12.332,20 |
Query OK, 1 row(s) in set

taos> SELECT FORMAT(NULL, 2);
 format(null,2) |
=================
 NULL           |
Query OK, 1 row(s) in set
```

### EXPORT_SET

```sql
EXPORT_SET(bits, on, off[, separator[, number_of_bits]])
```

**Function Classification**: Scalar function.

**Function Description**: Expands each bit of `bits` into a readable string. Bit i (starting from 0, where 0 is the least significant bit) emits `on` when it is 1 and `off` when it is 0, with adjacent items joined by `separator`. The result is ordered from the least significant to the most significant bit and only the low `number_of_bits` bits are checked, up to 64.

**Version**: `v3.4.5.0`

**Return Type**: `NCHAR` if any of `on`, `off`, or `separator` is NCHAR; otherwise, `VARCHAR`.

**Applicable Data Types**:

- `bits`: integer types (including unsigned), BOOL, FLOAT, DOUBLE, DECIMAL, VARCHAR, NCHAR, NULL.
- `on`, `off`: VARCHAR, NCHAR, NULL. Empty strings are allowed.
- `separator`: VARCHAR, NCHAR, NULL. May be empty or multi-character; defaults to `,`.
- `number_of_bits`: integer types (including unsigned), BOOL, FLOAT, DOUBLE, DECIMAL, VARCHAR, NCHAR, NULL; defaults to 64.

**Nested Subquery Support**: Applicable to both inner and outer queries.

**Applicable to**: Tables and supertables.

**Usage**:

- `bits` is converted to a 64-bit integer and reinterpreted as an unsigned bit pattern; negative values use the 64-bit two's complement form, for example all low 64 bits of `-1` are 1. Strings use the decimal integer prefix, so `'5'`, `'5.9'`, and `'5abc'` all yield 5 and unparsable strings yield 0; FLOAT, DOUBLE, and DECIMAL are first rounded half away from zero.
- `number_of_bits` is converted to a 64-bit integer, interpreted as an unsigned 64-bit value, and clipped to 64: 0 returns an empty string, 1 to 64 expand that many bits, and values above 64 together with negative integers (such as `-1` or `-4.9`) are treated as 64; `number_of_bits` may be a column or expression and applies per row.
- `on`, `off`, and `separator` may be empty strings. Empty `on`/`off` still emit the separators, and an empty `separator` concatenates the items directly.
- If any parameter is NULL, the result is NULL.

### FIND_IN_SET

```sql
FIND_IN_SET(expr1, expr2[, expr3])
```

**Function Classification**: Scalar function.

**Function Description**: Split `expr2` into a list of strings using `expr3` as the separator, then return the index of `expr1` in the list, return 0 if not exist.  `expr3` cannot be NULL or empty string, if not provided, the default is `,`.

**Return Type**: BIGINT. If `expr1` or `expr2` is NULL, then return NULL.

**Applicable Data Types**: VARCHAR, NCHAR. The function requires a minimum of 2 parameters and a maximum of 3 parameters.

**Nested Subquery Support**: Applicable to both inner and outer queries.

**Applicable to**: Tables and supertables.

### LENGTH

```sql
LENGTH(expr)
```

**Function Classification**: Scalar function.

**Function Description**: Length in bytes.

**Return Result Type**: BIGINT.

**Applicable Data Types**: VARCHAR, NCHAR, VARBINARY, BLOB, MEDIUMBLOB.

**Nested Subquery Support**: Applicable to both inner and outer queries.

**Applicable to**: Tables and supertables.

**Usage**:

- `OCTET_LENGTH()` is a synonym of `LENGTH()` with identical parameter constraints and return value, see [OCTET_LENGTH](#octet_length).
- For VARCHAR it returns the stored byte count, which depends on the connection character set. For NCHAR it returns the byte count of the internal UCS-4 encoding, equal to the character count multiplied by 4. For VARBINARY, BLOB, and MEDIUMBLOB it returns the raw byte count.
- If `expr` is NULL, it returns NULL; an empty string returns 0.

### OCTET_LENGTH

```sql
OCTET_LENGTH(expr)
```

**Function Classification**: Scalar function.

**Function Description**: String length counted in bytes, a synonym of `LENGTH()`.

**Return Result Type**: BIGINT.

**Applicable Data Types**: VARCHAR, NCHAR, VARBINARY, BLOB, MEDIUMBLOB.

**Nested Subquery Support**: Applicable to both inner and outer queries.

**Applicable to**: Tables and supertables.

**Usage**:

- `OCTET_LENGTH()` has exactly the same parameter constraints and return value as `LENGTH()`, and returns the byte count for every supported type.
- For VARCHAR it returns the stored byte count, so the same text has different byte counts under different character sets. For NCHAR it returns the byte count of the internal UCS-4 encoding, 4 bytes per character, independent of the connection character set. For VARBINARY, BLOB, and MEDIUMBLOB it returns the raw byte count without any character set decoding.
- If `expr` is NULL, it returns NULL; an empty string returns 0.
- A UDF named `OCTET_LENGTH` is shadowed by the built-in function after upgrade; rename it beforehand.

**Example**:

```sql
taos> SELECT OCTET_LENGTH('Hello world');
 octet_length('Hello world') |
==============================
                           11 |
Query OK, 1 row(s) in set

taos> SELECT OCTET_LENGTH('你好 世界');
 octet_length('你好 世界') |
============================
                         13 |
Query OK, 1 row(s) in set
```

### LIKE_IN_SET

```sql
LIKE_IN_SET(expr1, expr2[, expr3])
```

**Function Classification**: Scalar function.

**Function Description**: Split `expr2` into a list of strings using `expr3` as the separator, then match `expr1` with the items using the semantics of the `LIKE` operator, return the index of the first matched item, return 0 if there's no match.  `expr3` cannot be NULL or empty string, if not provided, the default is `,`.

**Return Type**: BIGINT. If `expr1` or `expr2` is NULL, then return NULL.

**Applicable Data Types**: VARCHAR, NCHAR. The function requires a minimum of 2 parameters and a maximum of 3 parameters.

**Nested Subquery Support**: Applicable to both inner and outer queries.

**Applicable to**: Tables and supertables.

### LOWER

```sql
LOWER(expr)
```

**Function Classification**: Scalar function.

**Function Description**: Converts the string argument value to all lowercase letters.

**Return Result Type**: Same as the original type of the input field.

**Applicable Data Types**: VARCHAR, NCHAR.

**Nested Subquery Support**: Applicable to both inner and outer queries.

**Applicable to**: Tables and supertables.

### LTRIM

```sql
LTRIM(expr)
```

**Function Classification**: Scalar function.

**Function Description**: Returns the string after removing left-side spaces.

**Return Result Type**: Same as the original type of the input field.

**Applicable Data Types**: VARCHAR, NCHAR.

**Nested Subquery Support**: Applicable to both inner and outer queries.

**Applicable to**: Tables and supertables.

### REGEXP_EXTRACT

```sql
REGEXP_EXTRACT(expr, pattern [, group_idx])
```

**Function Classification**: Scalar function.

**Function Description**: Applies the POSIX extended regular expression `pattern` to `expr` and returns the substring matched by capture group `group_idx`. Returns NULL when there is no match or when `expr` or `pattern` is NULL.

**Return Type**: Same as `expr` (VARCHAR or NCHAR).

**Applicable Data Types**: `expr`: VARCHAR, NCHAR. `pattern`: VARCHAR, NCHAR.

**Nested Subquery Support**: Applicable to both inner and outer queries.

**Applicable to**: Tables and supertables.

**Usage**:

- If omitted, `group_idx` defaults to `1`.
- If provided as a non-`NULL` value, `group_idx` must be a non-negative integer constant. `0` returns the entire match; `1` returns the first capture group, `2` the second, and so on. The maximum value is 512.
- If `group_idx` is SQL `NULL`, the function returns `NULL`.
- Returns NULL if `group_idx` exceeds the number of capture groups in `pattern`, or if the addressed group did not participate in the match.
- `pattern` must be provided as a constant literal or parameter placeholder; it cannot reference a column or be computed from other expressions.

**Example**:

```sql
taos> SELECT REGEXP_EXTRACT('2026-04-22', '([0-9]{4})-([0-9]{2})-([0-9]{2})', 1);
 regexp_extract('2026-04-22', '([0-9]{4})-([0-9]{2})-([0-9]{2})', 1) |
=======================================================================
 2026                                                                  |
Query OK, 1 row(s) in set

taos> SELECT REGEXP_EXTRACT('2026-04-22', '([0-9]{4})-([0-9]{2})-([0-9]{2})', 0);
 regexp_extract('2026-04-22', '([0-9]{4})-([0-9]{2})-([0-9]{2})', 0) |
=======================================================================
 2026-04-22                                                            |
Query OK, 1 row(s) in set

taos> SELECT REGEXP_EXTRACT('no-digits-here', '[0-9]+', 1);
 regexp_extract('no-digits-here', '[0-9]+', 1) |
===============================================
 NULL                                          |
Query OK, 1 row(s) in set
```

### REGEXP_IN_SET

```sql
REGEXP_IN_SET(expr1, expr2[, expr3])
```

**Function Classification**: Scalar function.

**Function Description**: Split `expr2` into a list of strings using `expr3` as the separator, then using `expr1` as a regular expression to match the items, return the index of the first matched item, return 0 if there's no match.  `expr3` cannot be NULL or empty string, if not provided, the default is `,`.

**Return Type**: BIGINT. If `expr1` or `expr2` is NULL, then return NULL.

**Applicable Data Types**: VARCHAR, NCHAR. The function requires a minimum of 2 parameters and a maximum of 3 parameters.

**Nested Subquery Support**: Applicable to both inner and outer queries.

**Applicable to**: Tables and supertables.

### REGEXP_LIKE

```sql
REGEXP_LIKE(expr, pattern [, match_type])
```

**Function Classification**: Scalar function.

**Function Description**: Returns `TRUE` if `expr` contains a substring matching `pattern`, otherwise `FALSE`. Equivalent to the operator `expr RLIKE pattern`.

**Version**: `v3.4.5.0`

**Return Type**: BOOL.

**Applicable Data Types**: `expr`, `pattern`, `match_type`: VARCHAR, NCHAR. Minimum 2 parameters, maximum 3.

**Nested Subquery Support**: Applicable to both inner and outer queries.

**Applicable to**: Tables and supertables.

**Usage**:

- `pattern` is not required to match the whole string; add `^` and `$` yourself when a full match is needed.
- `pattern` may be a constant, a column or an expression. A column is compiled row by row, and a value that is not a valid regular expression fails the statement with `TSDB_CODE_PAR_REGULAR_EXPRESSION_ERROR`.
- `match_type` must be a constant; see [match_type](#match_type). An empty string is the same as omitting it.
- Returns `NULL` if any argument is `NULL`, including a `NULL` `match_type`.
- An empty pattern `''` keeps the `MATCH` behavior and does not match, so the result is `FALSE`.
- Matching is case-sensitive by default, as with `MATCH`. Pass `'i'` for case-insensitive matching.

**Example**:

```sql
taos> SELECT 'abc123' RLIKE '[0-9]+';
 'abc123' rlike '[0-9]+' |
==========================
 true                     |
Query OK, 1 row(s) in set

taos> SELECT REGEXP_LIKE('Hello', 'hello');
 regexp_like('Hello', 'hello') |
================================
 false                         |
Query OK, 1 row(s) in set

taos> SELECT REGEXP_LIKE('Hello', 'hello', 'i');
 regexp_like('Hello', 'hello', 'i') |
=====================================
 true                                |
Query OK, 1 row(s) in set
```

### REGEXP_SUBSTR

```sql
REGEXP_SUBSTR(expr, pattern [, pos [, occurrence [, match_type]]])
```

**Function Classification**: Scalar function.

**Function Description**: Searches `expr` from character position `pos` and returns the substring matched by the `occurrence`-th match of `pattern`. Returns `NULL` when there is no such match.

**Version**: `v3.4.5.0`

**Return Type**: Same as `expr` (VARCHAR or NCHAR).

**Applicable Data Types**: `expr`, `pattern`, `match_type`: VARCHAR, NCHAR. `pos`, `occurrence`: integer types. Minimum 2 parameters, maximum 5.

**Nested Subquery Support**: Applicable to both inner and outer queries.

**Applicable to**: Tables and supertables.

**Usage**:

- `pos` starts at `1`, defaults to `1`, and counts characters rather than bytes. The searchable range is `1` to "number of characters + 1": at characters + 1 only a trailing zero-width match is possible, and beyond that the result is `NULL`.
- `occurrence` defaults to `1` and must be at least `1`.
- `pattern` and `match_type` must be constants (a literal or a prepared-statement placeholder). `pos` and `occurrence` may be columns or expressions.
- A zero-width match returns an empty string, not `NULL`.
- Returns `NULL` if any argument is `NULL`, including an optional argument passed explicitly as `NULL`. Omitting an optional argument uses its default.
- `pos` and `occurrence` accept integer types only. A floating-point value, `DECIMAL` or string fails with `Invalid function para type`; an out-of-range value fails with an invalid parameter value error.
- An empty pattern `''` is treated as a zero-width match and returns an empty string.
- Positions count characters, and `.` and `[^...]` always match a complete character, never part of a multi-byte character.

**Example**:

```sql
taos> SELECT REGEXP_SUBSTR('abc123def456', '[0-9]+');
 regexp_substr('abc123def456', '[0-9]+') |
==========================================
 123                                     |
Query OK, 1 row(s) in set

taos> SELECT REGEXP_SUBSTR('abc123def456', '[0-9]+', 1, 2);
 regexp_substr('abc123def456', '[0-9]+', 1, 2) |
===============================================
 456                                           |
Query OK, 1 row(s) in set

taos> SELECT REGEXP_SUBSTR('abc', '[0-9]+');
 regexp_substr('abc', '[0-9]+') |
=================================
 NULL                           |
Query OK, 1 row(s) in set
```

### REGEXP_INSTR

```sql
REGEXP_INSTR(expr, pattern [, pos [, occurrence [, return_option [, match_type]]]])
```

**Function Classification**: Scalar function.

**Function Description**: Returns the character position of the `occurrence`-th match of `pattern` in `expr`, or `0` when there is no match.

**Version**: `v3.4.5.0`

**Return Type**: BIGINT.

**Applicable Data Types**: `expr`, `pattern`, `match_type`: VARCHAR, NCHAR. `pos`, `occurrence`, `return_option`: integer types. Minimum 2 parameters, maximum 6.

**Nested Subquery Support**: Applicable to both inner and outer queries.

**Applicable to**: Tables and supertables.

**Usage**:

- The returned position is relative to the whole `expr`, starts at `1`, and counts characters rather than bytes, independent of `pos`.
- `return_option` `0` (the default) returns the start of the match, `1` returns the position right after the match; any other value fails with an invalid parameter value error.
- `pos`, `occurrence`, `return_option`, `NULL` handling and the constant requirements follow [REGEXP_SUBSTR](#regexp_substr).
- `pos` equal to the number of characters + 1 is accepted (as in PostgreSQL) and can only produce a trailing zero-width match; a larger `pos` returns `0`. MySQL raises an error here, which matters when migrating.
- For a zero-width match, `return_option` `0` and `1` return the same position.

**Example**:

```sql
taos> SELECT REGEXP_INSTR('abc123def456', '[0-9]+');
 regexp_instr('abc123def456', '[0-9]+') |
=========================================
 4                                      |
Query OK, 1 row(s) in set

taos> SELECT REGEXP_INSTR('abc123def456', '[0-9]+', 1, 2, 1);
 regexp_instr('abc123def456', '[0-9]+', 1, 2, 1) |
==================================================
 13                                              |
Query OK, 1 row(s) in set

taos> SELECT REGEXP_INSTR('你好 abc', 'abc');
 regexp_instr('你好 abc', 'abc') |
==================================
 4                               |
Query OK, 1 row(s) in set
```

### REGEXP_REPLACE

```sql
REGEXP_REPLACE(expr, pattern, repl [, pos [, occurrence [, match_type]]])
```

**Function Classification**: Scalar function.

**Function Description**: Replaces the substrings of `expr` that match `pattern` with `repl` and returns the result. When nothing matches, `expr` is returned unchanged.

**Version**: `v3.4.5.0` (the three-argument Hive form is supported as well)

**Return Type**: VARCHAR when both `expr` and `repl` are VARCHAR, NCHAR when either of them is NCHAR.

**Applicable Data Types**: `expr`, `pattern`, `repl`, `match_type`: VARCHAR, NCHAR. `pos`, `occurrence`: integer types. Minimum 3 parameters, maximum 6.

**Nested Subquery Support**: Applicable to both inner and outer queries.

**Applicable to**: Tables and supertables.

**Usage**:

- The three-argument form `REGEXP_REPLACE(str, pattern, repl)` replaces every match and has the same meaning as Hive's `regexp_replace`.
- `occurrence` defaults to `0`, which replaces all matches from `pos`; a value greater than `0` replaces only that occurrence. Content before `pos` is kept as is.
- `repl` may be a column or an expression and may be empty. `$0` is the whole match and `$1`-`$9` are the capture groups. `\` takes the following character literally, so a literal `$` is written `\$` and a literal `\` is written `\\` (with the SQL string escaping applied on top).
- A `$` not followed by a digit, including a trailing `$`, is output literally. Only one digit is consumed, so `$10` is `$1` followed by a literal `0`. A lone trailing `\` is output literally. A capture group that did not take part in the match is replaced with an empty string. A reference to a capture group that does not exist fails with an invalid parameter value error.
- The replacement can be longer than the declared length of `expr`; the result column reserves the maximum length of the result type. A result longer than that maximum fails with `Query buffer limit has reached` (`0x8000070B`) instead of being truncated.
- The pattern may match zero width: `REGEXP_REPLACE('abc', 'x*', '-')` returns `-a-b-c-`.
- An empty pattern `''` is a zero-width match. `REGEXP_REPLACE('abc', '', '-')` returns `-a-b-c-`, unlike PostgreSQL which replaces only the first position.

**Example**:

```sql
taos> SELECT REGEXP_REPLACE('abc123def456', '[0-9]+', '#');
 regexp_replace('abc123def456', '[0-9]+', '#') |
================================================
 abc#def#                                       |
Query OK, 1 row(s) in set

taos> SELECT REGEXP_REPLACE('2026-12-18', '([0-9]+)-([0-9]+)-([0-9]+)', '$3/$2/$1');
 regexp_replace('2026-12-18', '([0-9]+)-([0-9]+)-([0-9]+)', '$3/$2/$1') |
=========================================================================
 18/12/2026                                                              |
Query OK, 1 row(s) in set

taos> SELECT REGEXP_REPLACE('abc', 'x*', '-');
 regexp_replace('abc', 'x*', '-') |
===================================
 -a-b-c-                          |
Query OK, 1 row(s) in set
```

### match_type

The `match_type` argument of `REGEXP_LIKE`, `REGEXP_SUBSTR`, `REGEXP_INSTR` and `REGEXP_REPLACE` is a constant string made of the characters below, which may be combined and repeated in any order. When `c` and `i` conflict, the rightmost one wins. Only the lower case `c`, `i`, `m`, `n` and `u` are accepted; upper case letters such as `I` and `C`, and any other character, fail with an invalid parameter value error.

| Character | Meaning | Notes |
| --- | --- | --- |
| `c` | Case sensitive | The default. |
| `i` | Case insensitive | Applies to ASCII letters and to the case pairs of the current character set. |
| `m` | Multi-line mode | `^` and `$` match the start and end of every line, not only of the whole string. |
| `n` | `.` matches a newline | Windows only, see the platform note below. |
| `u` | Only `\n` ends a line | The engine already treats only `\n` as a line terminator; the option is accepted and changes nothing. |

**Platform note**: Linux and macOS use POSIX extended regular expressions, where `.` matches a newline by default. With `m`, both `.` and negated bracket expressions `[^...]` stop matching a newline, and `n` cannot undo this, so `n` has no effect when combined with `m`. Windows uses PCRE2, where `.` does not match a newline by default, `n` makes it match, and `m` only affects `^` and `$`. For behavior that is consistent across platforms, do not let `.` or `[^...]` cross a newline, or keep `expr` free of newlines. Do not use constructs such as `[\s\S]` or `(.|\n)`: inside a POSIX bracket expression `\` is an ordinary character.

### RTRIM

```sql
RTRIM(expr)
```

**Function Classification**: Scalar function.

**Function Description**: Returns the string after removing right-side spaces.

**Return Result Type**: Same as the original type of the input field.

**Applicable Data Types**: VARCHAR, NCHAR.

**Nested Subquery Support**: Applicable to both inner and outer queries.

**Applicable to**: Tables and supertables.

### TRIM

```sql
TRIM([{LEADING | TRAILING | BOTH} [remstr] FROM] expr)
TRIM([remstr FROM] expr)
```

**Function Classification**: Scalar function.

**Function Description**: Returns the string expr with all prefixes or suffixes of remstr removed.

**Version**: ver-3.3.3.0

**Return Result Type**: Same as the original type of the input field expr.

**Applicable Data Types**:

- remstr: VARCHAR, NCHAR.
- expr: VARCHAR, NCHAR.

**Nested Subquery Support**: Applicable to both inner and outer queries.

**Applicable to**: Tables and supertables.

**Usage Instructions**:

- The first optional variable [LEADING | BOTH | TRAILING] specifies which side of the string to trim:
  - LEADING removes specified characters from the beginning of the string.
  - TRAILING removes specified characters from the end of the string.
  - BOTH (default) removes specified characters from both the beginning and the end of the string.
- The second optional variable [remstr] specifies the string to be trimmed:
  - If remstr is not specified, spaces are trimmed by default.
  - remstr can specify multiple characters, such as trim('ab' from 'abacd'), where 'ab' is treated as a whole to be trimmed, resulting in the trimmed result 'acd'.
- If expr is NULL, returns NULL.
- This function is multibyte safe.

**Examples**:

```sql
taos> SELECT TRIM('        a         ');
 trim('        a         ') |
=============================
 a                          |
Query OK, 1 row(s) in set

taos> SELECT TRIM(leading FROM '        a         ');
 trim(leading from '        a         ') |
==========================================
 a                                       |
Query OK, 1 row(s) in set

taos> SELECT TRIM(leading 'b' FROM 'bbbbbbbba         ');
 trim(leading 'b' from 'bbbbbbbba         ') |
==============================================
 a                                           |
Query OK, 1 row(s) in set

taos> SELECT TRIM(both 'b' FROM 'bbbbbabbbbbb');
 trim(both 'b' from 'bbbbbabbbbbb') |
=====================================
 a                                  |
Query OK, 1 row(s) in set
```

### SUBSTRING/SUBSTR

```sql
SUBSTRING/SUBSTR(expr, pos [, len])
SUBSTRING/SUBSTR(expr FROM pos [FOR len])
```

**Function Classification**: Scalar function.

**Function Description**: Returns a substring of string `expr` starting at position `pos`. If `len` is specified, it returns the substring starting at position `pos` with length `len`.

**Return Result Type**: Same as the original type of the input field `expr`.

**Applicable Data Types**:

- `expr`: VARCHAR, NCHAR.
- `pos`: Integer type; non-integer values are truncated.
- `len`: Integer type; non-integer values are truncated.

**Nested Subquery Support**: Applicable to both inner and outer queries.

**Applicable to**: Tables and supertables.

**Usage Instructions**:

- If `pos` is positive, the result is the substring of `expr` starting from the left to the right from position `pos`.
- If `pos` is negative, the result is the substring of `expr` starting from the right to the left from position `pos`.
- If any argument is NULL, returns NULL.
- This function is multi-byte safe.
- If `len` is less than 1, returns an empty string.
- `pos` is 1-based; if `pos` is 0, returns an empty string.
- If `pos` + `len` exceeds `len(expr)`, returns the substring from `pos` to the end of the string, equivalent to executing `substring(expr, pos)`.
- Function `SUBSTRING` is equal to `SUBSTR`, supported from ver-3.3.3.0.
- Syntax `SUBSTRING/SUBSTR(expr FROM pos [FOR len])` is supported from ver-3.3.3.0.

**Examples**:

```sql
taos> SELECT SUBSTRING('tdengine', 0);
 substring('tdengine', 0) |
===========================
                          |
Query OK, 1 row(s) in set

taos> SELECT SUBSTRING('tdengine', 3);
 substring('tdengine', 3) |
===========================
 engine                   |
Query OK, 1 row(s) in set

taos> SELECT SUBSTRING('tdengine', 3, 3);
 substring('tdengine', 3,3) |
=============================
 eng                        |
Query OK, 1 row(s) in set

taos> SELECT SUBSTRING('tdengine', -3, 3);
 substring('tdengine', -3,3) |
==============================
 ine                         |
Query OK, 1 row(s) in set

taos> SELECT SUBSTRING('tdengine', -3, -3);
 substring('tdengine', -3,-3) |
===============================
                              |
Query OK, 1 row(s) in set
```

### SUBSTRING_INDEX

```sql
SUBSTRING_INDEX(expr, delim, count)
```

**Function Classification**: Scalar function.

**Function Description**: Returns a substring of `expr` cut at the position where the delimiter appears the specified number of times.

**Version**: ver-3.3.3.0

**Return Result Type**: Same as the original type of the input field `expr`.

**Applicable Data Types**:

- `expr`: VARCHAR, NCHAR.
- `delim`: VARCHAR, NCHAR.
- `count`: INTEGER.

**Nested Subquery Support**: Applicable to both inner and outer queries.

**Applicable to**: Tables and supertables.

**Usage Instructions**:

- If `count` is positive, the result is the substring of `expr` from the left to the right up to the position where `delim` appears for the `count` time.
- If `count` is negative, the result is the substring of `expr` from the right to the left up to the position where `delim` appears for the absolute value of `count`.
- If any argument is NULL, returns NULL.
- This function is multi-byte safe.

**Examples**:

```sql
taos> SELECT SUBSTRING_INDEX('www.tdengine.com', '.', 2);
 substring_index('www.tdengine.com','.',2) |
============================================
 www.tdengine                              |
Query OK, 1 row(s) in set

taos> SELECT SUBSTRING_INDEX('www.tdengine.com', '.', -2);
 substring_index('www.tdengine.com','.',-2) |
=============================================
 tdengine.com                               |
Query OK, 1 row(s) in set
```

### UPPER

```sql
UPPER(expr)
```

**Function Classification**: Scalar function.

**Function Description**: Converts the string argument value to all uppercase letters.

**Return Result Type**: Same as the original type of the input field.

**Applicable Data Types**: VARCHAR, NCHAR.

**Nested Subquery Support**: Applicable to both inner and outer queries.

**Applicable to**: Tables and supertables.

### CHAR

```sql
CHAR(expr1 [, expr2] [, expr3] ...)
```

**Function Classification**: Scalar function.

**Function Description**: Treats the input parameters as integers and returns the characters corresponding to these integers in ASCII encoding.

**Version**: ver-3.3.3.0

**Return Result Type**: VARCHAR.

**Applicable Data Types**: Integer types, VARCHAR, NCHAR.

**Nested Subquery Support**: Applicable to both inner and outer queries.

**Applicable to**: Tables and supertables.

**Usage Instructions**:

- Values exceeding 255 will be converted into multi-byte results, such as `CHAR(256)` equivalent to `CHAR(1,0)`, `CHAR(256 * 256)` equivalent to `CHAR(1,0,0)`.
- NULL values in input parameters will be skipped.
- If the input parameters are of string type, they will be converted to numeric type for processing.
- If the character corresponding to the input parameter is a non-printable character, the return value will still contain the character corresponding to that parameter, but it may not be displayed.
- This function can have at most 2^31 - 1 input parameters.

**Examples**:

```sql
taos> SELECT CHAR(77);
 char(77) |
===========
 M        |
Query OK, 1 row(s) in set

taos> SELECT CHAR(77, 77);
 char(77,77) |
==============
 MM          |
Query OK, 1 row(s) in set

taos> SELECT CHAR(77 * 256 + 77);
 char(77 * 256 + 77) |
======================
 MM                  |
Query OK, 1 row(s) in set

taos> SELECT CHAR(77, NULL, 77);
 char(77,null,77) |
===================
 MM               |
Query OK, 1 row(s) in set
```

### ASCII

```sql
ASCII(expr)
```

**Function Classification**: Scalar function.

**Function Description**: Returns the ASCII code of the first character of the string.

**Version**: ver-3.3.3.0

**Return Result Data Type**: BIGINT.

**Applicable Data Types**: VARCHAR, NCHAR.

**Nested Subquery Support**: Applicable to both inner and outer queries.

**Applicable to**: Tables and supertables.

**Usage Instructions**:

- If `expr` is NULL, return NULL.
- If the first character of `expr` is a multi-byte character, only the ASCII code of the first byte of that character will be returned.

**Examples**:

```sql
taos> SELECT ASCII('testascii');
 ascii('testascii') |
=====================
                116 |
Query OK, 1 row(s) in set
```

### POSITION

```sql
POSITION(expr1 IN expr2)
```

**Function Classification**: Scalar function.

**Function Description**: Calculates the position of string `expr1` in string `expr2`.

**Version**: ver-3.3.3.0

**Return Result Type**: BIGINT.

**Applicable Data Types**:

- `expr1`: VARCHAR, NCHAR.
- `expr2`: VARCHAR, NCHAR.

**Nested Subquery Support**: Applicable to both inner and outer queries.

**Applicable to**: Tables and supertables.

**Usage Instructions**:

- If `expr1` or `expr2` is NULL, return NULL.
- If `expr1` does not exist in `expr2`, return 0.
- If `expr1` is an empty string, it is considered to always successfully match in `expr2`, returning 1.
- The returned position is 1-based.
- This function is multi-byte safe.

**Examples**:

```sql
taos> SELECT POSITION('a' IN 'cba');
 position('a' in 'cba') |
=========================
                      3 |
Query OK, 1 row(s) in set

taos> SELECT POSITION('' IN 'cba');
 position('' in 'cba') |
========================
                     1 |
Query OK, 1 row(s) in set

taos> SELECT POSITION('d' IN 'cba');
 position('d' in 'cba') |
=========================
                      0 |
Query OK, 1 row(s) in set
```

### REPLACE

```sql
REPLACE(expr, from_str, to_str)
```

**Function Classification**: Scalar function.

**Function Description**: Replaces all occurrences of `from_str` in the string with `to_str`.

**Version**: ver-3.3.3.0

**Return Type**: Same as the original type of the input field `expr`.

**Applicable Data Types**:

- `expr`: VARCHAR, NCHAR.
- `from_str`: VARCHAR, NCHAR.
- `to_str`: VARCHAR, NCHAR.

**Nested Subquery Support**: Applicable to both inner and outer queries.

**Applicable to**: Tables and supertables.

**Usage Notes**:

- This function is case-sensitive.
- If any argument is NULL, returns NULL.
- This function is multibyte safe.

**Example**:

```sql
taos> SELECT REPLACE('aabbccAABBCC', 'AA', 'DD');
 replace('aabbccAABBCC', 'AA', 'DD') |
======================================
 aabbccDDBBCC                        |
Query OK, 1 row(s) in set
```

### REPEAT

```sql
REPEAT(expr, count)
```

**Function Classification**: Scalar function.

**Function Description**: Returns a string that repeats the string `expr` a specified number of times.

**Version**: ver-3.3.3.0

**Return Type**: Same as the original type of the input field `expr`.

**Applicable Data Types**:

- `expr`: VARCHAR, NCHAR.
- `count`: INTEGER.

**Nested Subquery Support**: Applicable to both inner and outer queries.

**Applicable to**: Tables and supertables.

**Usage Notes**:

- If `count < 1`, returns an empty string.
- If `expr` or `count` is NULL, returns NULL.

**Example**:

```sql
taos> SELECT REPEAT('abc', 5);
      repeat('abc',5)      |
============================
 abcabcabcabcabc           |
Query OK, 1 row(s) in set

taos> SELECT REPEAT('abc', -1);
 repeat('abc',-1) |
===================
                  |
Query OK, 1 row(s) in set
```

### SPACE

```sql
SPACE(N)
```

**Function Classification**: Scalar function.

**Function Description**: Returns a string consisting of `N` spaces.

**Return Type**: VARCHAR.

**Applicable Data Types**: `N` must be an integer type: TINYINT, SMALLINT, INT, BIGINT, or their unsigned variants.

**Nested Subquery Support**: Applicable to both inner and outer queries.

**Applicable to**: Tables and supertables.

**Usage Notes**:

- Returns an empty string when `N` is 0 or negative.
- Returns NULL when `N` is NULL.
- Returns an error when the result exceeds the maximum column length (65517 bytes); it is not silently truncated.
- A UDF named `SPACE` is shadowed by the built-in function after upgrade; rename it beforehand.

**Example**:

```sql
taos> SELECT LENGTH(SPACE(3));
 length(space(3)) |
===================
                3 |
Query OK, 1 row(s) in set
```

### REVERSE

```sql
REVERSE(str)
```

**Function Classification**: Scalar function.

**Function Description**: Reverses a string by character and returns the reversed string.

**Return Type**: Same as the type of `str` (VARCHAR or NCHAR).

**Applicable Data Types**: `str` must be VARCHAR or NCHAR.

**Nested Subquery Support**: Applicable to both inner and outer queries.

**Applicable to**: Tables and supertables.

**Usage Notes**:

- Returns NULL when `str` is NULL; returns an empty string for an empty input.
- Reversal is by character, not by byte, so multibyte characters stay intact.
- VARCHAR character boundaries follow the connection character set, consistent with `LEFT`, `RIGHT`, and `LOCATE`. An invalid encoded sequence returns an encoding conversion error.
- A UDF named `REVERSE` is shadowed by the built-in function after upgrade; rename it beforehand.

**Example**:

```sql
taos> SELECT REVERSE('abc');
 reverse('abc') |
=================
 cba            |
Query OK, 1 row(s) in set

taos> SELECT REVERSE('太平洋');
 reverse('太平洋') |
====================
 洋平太             |
Query OK, 1 row(s) in set
```

### QUOTE

```sql
QUOTE(str)
```

**Function Classification**: Scalar function.

**Function Description**: Wraps a string in single quotes and escapes special characters so the result can be used directly as an SQL string literal.

**Return Type**: Same as the type of `str` (VARCHAR or NCHAR).

**Applicable Data Types**: `str` must be VARCHAR or NCHAR.

**Nested Subquery Support**: Applicable to both inner and outer queries.

**Applicable to**: Tables and supertables.

**Usage Notes**:

- Returns the four unquoted characters `NULL` when `str` is NULL. This is the only NULL input for which `QUOTE` does not return NULL, matching MySQL.
- Returns two single quotes `''` for an empty string.
- Escaping rules: backslash `\` becomes `\\`, single quote `'` becomes `\'`, ASCII NUL (0x00) becomes `\0`, and Control+Z (0x1A) becomes `\Z`. Other characters, including multibyte characters, are copied unchanged.
- Escaping is per character: VARCHAR is split by the connection character set, so a multibyte character's trail byte is not mistaken for `\` or `'` even when the byte value matches.
- The worst-case result is `2 × byte count + 2` bytes for VARCHAR and `2 × character count + 2` characters for NCHAR; an error is returned when it exceeds the maximum column length.
- A UDF named `QUOTE` is shadowed by the built-in function after upgrade; rename it beforehand.

**Example**:

```sql
taos> SELECT QUOTE('it''s');
 quote('it''s') |
=================
 'it\'s'        |
Query OK, 1 row(s) in set
```

### MID

```sql
MID(str, pos)
MID(str, pos, len)
```

**Function Classification**: Scalar function.

**Function Description**: A synonym of `SUBSTRING(str, pos, len)` that returns the substring starting at `pos` with length `len`. Behaves the same as `SUBSTRING`, and `str` can also be a BLOB.

**Return Type**: Same as the type of `str` (VARCHAR, NCHAR, or BLOB).

**Applicable Data Types**: `str` must be VARCHAR, NCHAR, or BLOB; `pos` and `len` must be integer types.

**Nested Subquery Support**: Applicable to both inner and outer queries.

**Applicable to**: Tables and supertables.

**Usage Notes**:

- Behaves like `SUBSTRING`: `pos` starts at 1 and counts from the end when negative; omitting `len` returns the rest of the value.
- Returns NULL when any argument is NULL.
- For VARCHAR and NCHAR input, positions and lengths are counted in characters; multibyte characters are never split.
- For BLOB input, positions and lengths are counted in bytes and the result is a BLOB. A NULL BLOB returns NULL and an empty BLOB returns an empty value.
- A `MID` expression on a BLOB column cannot be used in `GROUP BY`, the same as `SUBSTRING` and `SUBSTR`.
- A UDF named `MID` is shadowed by the built-in function after upgrade; rename it beforehand.

**Example**:

```sql
taos> SELECT MID('Quadratically', 5, 6);
 mid('Quadratically',5,6) |
===========================
 ratica                   |
Query OK, 1 row(s) in set
```

### RPAD

```sql
RPAD(str, len, padstr)
```

**Function Classification**: Scalar function.

**Function Description**: Pads `str` on the right with `padstr` until the result is `len` characters long.

**Return Type**: VARCHAR if both `str` and `padstr` are VARCHAR; otherwise NCHAR (the VARCHAR side is converted to NCHAR).

**Applicable Data Types**: `str` and `padstr` must be VARCHAR or NCHAR; `len` must be an integer type.

**Nested Subquery Support**: Applicable to both inner and outer queries.

**Applicable to**: Tables and supertables.

**Usage Notes**:

- Truncates `str` to `len` characters when it is longer; multibyte characters are never split.
- Returns an empty string when `len` is 0, and NULL when `len` is negative.
- Returns `str` unchanged when `padstr` is empty and padding is required (same as MySQL 9.7; MySQL 8.0.46 returns an empty string); when no padding is required (`str` is at least `len` characters), `str` is only truncated to `len`.
- Returns NULL when any argument is NULL.
- Returns an error when the result exceeds the maximum column length; it is not silently truncated.
- A UDF named `RPAD` is shadowed by the built-in function after upgrade; rename it beforehand.

**Example**:

```sql
taos> SELECT RPAD('hi', 5, '?');
 rpad('hi',5,'?') |
===================
 hi???            |
Query OK, 1 row(s) in set
```

### LPAD

```sql
LPAD(str, len, padstr)
```

**Function Classification**: Scalar function.

**Function Description**: Pads `str` on the left with `padstr` until the result is `len` characters long.

**Return Type**: VARCHAR if both `str` and `padstr` are VARCHAR; otherwise NCHAR (the VARCHAR side is converted to NCHAR).

**Applicable Data Types**: `str` and `padstr` must be VARCHAR or NCHAR; `len` must be an integer type.

**Nested Subquery Support**: Applicable to both inner and outer queries.

**Applicable to**: Tables and supertables.

**Usage Notes**:

- Truncates `str` to `len` characters when it is longer; multibyte characters are never split.
- Returns an empty string when `len` is 0, and NULL when `len` is negative.
- Returns `str` unchanged when `padstr` is empty and padding is required (same as MySQL 9.7; MySQL 8.0.46 returns an empty string); when no padding is required (`str` is at least `len` characters), `str` is only truncated to `len`.
- Returns NULL when any argument is NULL.
- Returns an error when the result exceeds the maximum column length; it is not silently truncated.
- A UDF named `LPAD` is shadowed by the built-in function after upgrade; rename it beforehand.

**Example**:

```sql
taos> SELECT LPAD('hi', 5, '?');
 lpad('hi',5,'?') |
===================
 ???hi            |
Query OK, 1 row(s) in set
```

### LOCATE

```sql
LOCATE(substr, str)
LOCATE(substr, str, pos)
```

**Function Classification**: Scalar function.

**Function Description**: Returns the 1-based position of the first occurrence of `substr` in `str`, starting the search at `pos`; returns 0 when not found.

**Return Type**: BIGINT.

**Applicable Data Types**: `substr` and `str` must be VARCHAR or NCHAR; `pos` must be an integer type.

**Nested Subquery Support**: Applicable to both inner and outer queries.

**Applicable to**: Tables and supertables.

**Usage Notes**:

- Returns NULL when any argument is NULL.
- Returns 0 when `pos` is less than 1; omitting `pos` is equivalent to 1.
- For an empty `substr`, returns `pos` when `1 ≤ pos ≤ character count + 1`, and 0 otherwise.
- Positions are counted in characters and the comparison is case-sensitive.
- When `substr` and `str` have different types, `substr` is converted to the type of `str` before comparison, as `POSITION` does. Converting NCHAR to VARCHAR returns a conversion error if `substr` contains characters the connection character set cannot represent.
- Without `pos`, the result matches `POSITION(substr IN str)`.
- A UDF named `LOCATE` is shadowed by the built-in function after upgrade; rename it beforehand.

**Example**:

```sql
taos> SELECT LOCATE('bar', 'foobarbar');
 locate('bar','foobarbar') |
============================
                         4 |
Query OK, 1 row(s) in set
```

### RIGHT

```sql
RIGHT(str, len)
```

**Function Classification**: Scalar function.

**Function Description**: Returns the rightmost `len` characters of `str`.

**Return Type**: Same as the type of `str` (VARCHAR or NCHAR).

**Applicable Data Types**: `str` must be VARCHAR or NCHAR; `len` must be an integer type.

**Nested Subquery Support**: Applicable to both inner and outer queries.

**Applicable to**: Tables and supertables.

**Usage Notes**:

- Returns an empty string when `len` is 0 or negative.
- Returns the whole string when `len` exceeds the character count.
- Returns NULL when `str` is NULL.
- Counts by character; multibyte characters are never split.
- `RIGHT` is a JOIN keyword. As a function it must be written as `RIGHT(str, len)` and cannot be used as an unescaped column or table name.
- A UDF named `RIGHT` is shadowed by the built-in function after upgrade; rename it beforehand.

**Example**:

```sql
taos> SELECT RIGHT('foobarbar', 4);
 right('foobarbar',4) |
=======================
 rbar                 |
Query OK, 1 row(s) in set
```

### LEFT

```sql
LEFT(str, len)
```

**Function Classification**: Scalar function.

**Function Description**: Returns the leftmost `len` characters of `str`.

**Return Type**: Same as the type of `str` (VARCHAR or NCHAR).

**Applicable Data Types**: `str` must be VARCHAR or NCHAR; `len` must be an integer type.

**Nested Subquery Support**: Applicable to both inner and outer queries.

**Applicable to**: Tables and supertables.

**Usage Notes**:

- Returns an empty string when `len` is 0 or negative.
- Returns the whole string when `len` exceeds the character count.
- Returns NULL when `str` is NULL.
- Counts by character; multibyte characters are never split.
- `LEFT` is a JOIN keyword. As a function it must be written as `LEFT(str, len)` and cannot be used as an unescaped column or table name.
- A UDF named `LEFT` is shadowed by the built-in function after upgrade; rename it beforehand.

**Example**:

```sql
taos> SELECT LEFT('foobarbar', 5);
 left('foobarbar',5) |
======================
 fooba               |
Query OK, 1 row(s) in set
```

### UCASE

```sql
UCASE(str)
```

**Function Classification**: Scalar function.

**Function Description**: A synonym of `UPPER(str)` that converts the string to uppercase.

**Return Type**: Same as the type of `str` (VARCHAR or NCHAR).

**Applicable Data Types**: `str` must be VARCHAR or NCHAR.

**Nested Subquery Support**: Applicable to both inner and outer queries.

**Applicable to**: Tables and supertables.

**Usage Notes**:

- Returns NULL when `str` is NULL.
- The result is identical to `UPPER(str)`.
- A UDF named `UCASE` is shadowed by the built-in function after upgrade; rename it beforehand.

**Example**:

```sql
taos> SELECT UCASE('Hello');
 ucase('Hello') |
=================
 HELLO          |
Query OK, 1 row(s) in set
```

### LCASE

```sql
LCASE(str)
```

**Function Classification**: Scalar function.

**Function Description**: A synonym of `LOWER(str)` that converts the string to lowercase.

**Return Type**: Same as the type of `str` (VARCHAR or NCHAR).

**Applicable Data Types**: `str` must be VARCHAR or NCHAR.

**Nested Subquery Support**: Applicable to both inner and outer queries.

**Applicable to**: Tables and supertables.

**Usage Notes**:

- Returns NULL when `str` is NULL.
- The result is identical to `LOWER(str)`.
- A UDF named `LCASE` is shadowed by the built-in function after upgrade; rename it beforehand.

**Example**:

```sql
taos> SELECT LCASE('Hello');
 lcase('Hello') |
=================
 hello          |
Query OK, 1 row(s) in set
```

### INSTR

```sql
INSTR(str, substr)
```

**Function Classification**: Scalar function.

**Function Description**: Returns the 1-based position of the first occurrence of `substr` in `str`; returns 0 when not found.

**Return Type**: BIGINT.

**Applicable Data Types**: `str` and `substr` must be VARCHAR or NCHAR.

**Nested Subquery Support**: Applicable to both inner and outer queries.

**Applicable to**: Tables and supertables.

**Usage Notes**:

- Returns NULL when any argument is NULL.
- Returns 1 when `substr` is empty.
- Positions are counted in characters and the comparison is case-sensitive.
- When `substr` and `str` have different types, `substr` is converted to the type of `str` before comparison, as `POSITION` does. Converting NCHAR to VARCHAR returns a conversion error if `substr` contains characters the connection character set cannot represent.
- The result matches `POSITION(substr IN str)`.
- A UDF named `INSTR` is shadowed by the built-in function after upgrade; rename it beforehand.

**Example**:

```sql
taos> SELECT INSTR('foobarbar', 'bar');
 instr('foobarbar','bar') |
===========================
                        4 |
Query OK, 1 row(s) in set
```

### INSERT

```sql
INSERT(str, pos, len, newstr)
```

**Function Classification**: Scalar function.

**Function Description**: Replaces the substring of `str` that starts at `pos` and is `len` characters long with `newstr`.

**Return Type**: VARCHAR if both `str` and `newstr` are VARCHAR; otherwise NCHAR (the VARCHAR side is converted to NCHAR).

**Applicable Data Types**: `str` and `newstr` must be VARCHAR or NCHAR; `pos` and `len` must be integer types.

**Nested Subquery Support**: Applicable to both inner and outer queries.

**Applicable to**: Tables and supertables.

**Usage Notes**:

- `pos` starts at 1. Returns `str` unchanged when `pos` is less than 1 or greater than the string length.
- Replaces through the end of the string when `len` exceeds the remaining characters. When `len` is 0, inserts `newstr` at `pos`.
- Returns NULL when any argument is NULL.
- Positions and lengths are counted in characters; multibyte characters are never split.
- Returns an error when the result exceeds the maximum column length.
- `INSERT` is a keyword. As a function it must be written as `INSERT(...)`; `INSERT INTO` statements are unaffected.
- A UDF named `INSERT` is shadowed by the built-in function after upgrade; rename it beforehand.

**Example**:

```sql
taos> SELECT INSERT('Quadratic', 3, 4, 'What');
 insert('Quadratic',3,4,'What') |
=================================
 QuWhattic                      |
Query OK, 1 row(s) in set
```

### FIELD

```sql
FIELD(str, str1, str2, ...)
```

**Function Classification**: Scalar function.

**Function Description**: Returns the 1-based position of the first argument in the following argument list; returns 0 when not found or when `str` is NULL.

**Return Type**: BIGINT.

**Applicable Data Types**: All arguments accept numeric, DECIMAL, VARCHAR, NCHAR, and NULL types; the number of arguments must be between 2 and 64.

**Nested Subquery Support**: Applicable to both inner and outer queries.

**Applicable to**: Tables and supertables.

**Usage Notes**:

- Returns 0 when `str` is NULL; NULL values in the following arguments never match.
- Numeric arguments (including unsigned integers and DECIMAL) are compared exactly without losing precision; when strings and numbers are mixed, the comparison is done as DOUBLE (consistent with MySQL), so integers above 2^53 may compare equal after rounding.
- Strings are compared byte by byte, so the comparison is case- and accent-sensitive, like a MySQL `_bin` collation; a mix of VARCHAR and NCHAR is compared after converting to NCHAR.
- Returns a parameter-count error when more than 64 arguments are given.
- A UDF named `FIELD` is shadowed by the built-in function after upgrade; rename it beforehand.

**Example**:

```sql
taos> SELECT FIELD('Bb', 'Aa', 'Bb', 'Cc');
 field('Bb','Aa','Bb','Cc') |
=============================
                          2 |
Query OK, 1 row(s) in set
```

### ELT

```sql
ELT(N, str1, str2, ...)
```

**Function Classification**: Scalar function.

**Function Description**: Returns the `N`th string; returns NULL when `N` is less than 1 or greater than the number of strings.

**Return Type**: VARCHAR or NCHAR. When VARCHAR and NCHAR are mixed, the result is NCHAR.

**Applicable Data Types**: `N` must be an integer type; `str1`, `str2`, and so on must be VARCHAR or NCHAR; the number of arguments must be between 2 and 64.

**Nested Subquery Support**: Applicable to both inner and outer queries.

**Applicable to**: Tables and supertables.

**Usage Notes**:

- Returns NULL when `N` is NULL, less than 1, or greater than the number of strings.
- `N` is evaluated per row and may come from a column or an expression.
- Returns a parameter-count error when more than 64 arguments are given.
- A UDF named `ELT` is shadowed by the built-in function after upgrade; rename it beforehand.

**Example**:

```sql
taos> SELECT ELT(2, 'Aa', 'Bb', 'Cc');
 elt(2,'Aa','Bb','Cc') |
========================
 Bb                    |
Query OK, 1 row(s) in set
```

## Data Security and Codec Functions

### Encoding Functions

#### TO_BASE64

```sql
TO_BASE64(expr)
```

**Function Classification**: Scalar function.

**Function Description**: Returns the base64 encoding of `expr`. For non-string types, the value is first converted to its string representation before encoding.

**Return Type**: VARCHAR.

**Applicable Data Types**:

- `expr`: BOOL, numeric types, TIMESTAMP, VARCHAR, NCHAR.

**Nested Subquery Support**: Applicable to both inner and outer queries.

**Applicable to**: Tables and supertables.

**Usage Notes**:

- If `expr` is NULL, returns NULL.
- If the base64-encoded result exceeds the maximum VARCHAR length, an error is returned.
- BOOL type: TRUE is encoded as the string `'1'`, FALSE as `'0'`.
- TIMESTAMP type: always formatted in UTC as `yyyy-mm-dd hh24:mi:ss.{precision}+00` (where precision is ms/us/ns depending on the column) before encoding. This ensures results are timezone-independent and preserve full precision.

**Example**:

```sql
taos> SELECT TO_BASE64(NULL);
 to_base64(null) |
==================
 NULL            |
Query OK, 1 row(s) in set

taos> SELECT TO_BASE64("");
 to_base64("") |
================
               |
Query OK, 1 row(s) in set

taos> SELECT TO_BASE64(14324);
 to_base64(14324) |
====================
 MTQzMjQ=         |
Query OK, 1 row(s) in set

taos> SELECT TO_BASE64("14324");
 to_base64("14324") |
====================
 MTQzMjQ=         |
Query OK, 1 row(s) in set

taos> SELECT TO_BASE64("Hello, world!");
 to_base64("Hello, world!") |
=============================
 SGVsbG8sIHdvcmxkIQ==       |
Query OK, 1 row(s) in set

taos> SELECT TO_BASE64("你好 世界");
 to_base64("你好 世界")      |
==============================
 5L2g5aW9IOS4lueVjA==        |
Query OK, 1 row(s) in set
```

#### FROM_BASE64

```sql
FROM_BASE64(expr)
```

**Function Classification**: Scalar function.

**Function Description**: Decode the base64 encoded string `expr`.

**Return Type**: VARCHAR.

**Applicable Data Types**:

- `expr`: VARCHAR.

**Nested Subquery Support**: Applicable to both inner and outer queries.

**Applicable to**: Tables and supertables.

**Usage Notes**:

- If `expr` is NULL, returns NULL.

**Example**:

```sql
taos> SELECT FROM_BASE64("SGVsbG8sIHdvcmxkIQ==");
 from_base64("SGVsbG8sIHdvcmxkIQ==") |
======================================
 Hello, world!                       |
Query OK, 1 row(s) in set
```

#### HEX

```sql
HEX(N_or_S)
```

**Function Classification**: Scalar function.

**Function Description**: Returns the hexadecimal representation of a numeric or string argument. Numeric arguments are interpreted as `BIGINT` values, producing the same result as MySQL's `CONV(N,10,16)`; negative values are rendered as 64-bit two's-complement digits. For string arguments, each byte is converted to two uppercase hexadecimal digits. NCHAR values are converted to UTF-8 before encoding.

**Return Type**: VARCHAR.

**Applicable Data Types**:

- `N`: numeric types and DECIMAL.
- `S`: VARCHAR, VARBINARY, NCHAR.

**Nested Subquery Support**: Applicable to both inner and outer queries.

**Applicable to**: Tables and supertables.

**Usage Notes**:

- If the argument is NULL, returns NULL.
- An empty string returns an empty string.
- FLOAT, DOUBLE, and DECIMAL arguments are rounded to `BIGINT`, with halves rounded away from zero. Values outside the `BIGINT` range, including positive and negative infinity, are clamped to the `BIGINT` maximum or minimum. NaN returns NULL.
- If the encoded result of a string argument exceeds the maximum VARCHAR length, that row returns NULL.

**Example**:

```sql
taos> SELECT HEX(255), HEX(-1), HEX('abc'), HEX('汉'), HEX('');
 hex(255) | hex(-1)           | hex('abc') | hex('汉') | hex('') |
==========+====================+============+===========+=========
 FF       | FFFFFFFFFFFFFFFF | 616263     | E6B189    |         |
Query OK, 1 row(s) in set
```

#### UNHEX

```sql
UNHEX(str)
```

**Function Classification**: Scalar function.

**Function Description**: The inverse of `HEX(str)`. Each pair of hexadecimal digits is interpreted as one byte and the result is a VARBINARY string. Both uppercase and lowercase hexadecimal digits are accepted.

**Return Type**: VARBINARY.

**Applicable Data Types**:

- `str`: VARCHAR, VARBINARY, NCHAR.

**Nested Subquery Support**: Applicable to both inner and outer queries.

**Applicable to**: Tables and supertables.

**Usage Notes**:

- If `str` is NULL, returns NULL.
- Returns NULL when `str` has an odd number of digits or contains any non-hexadecimal character.
- An empty string returns an empty VARBINARY value.
- `UNHEX()` is not the numeric inverse of `HEX(N)`. It decodes hexadecimal digits into bytes and does not restore the original number.

**Example**:

```sql
taos> SELECT UNHEX('4D7953514C'), UNHEX('GG'), UNHEX('4D7953514'), UNHEX(HEX('abc'));
 unhex('4D7953514C') | unhex('GG') | unhex('4D7953514') | unhex(hex('abc')) |
=====================+=============+====================+====================
 MySQL               | NULL        | NULL               | abc                |
Query OK, 1 row(s) in set
```

### Hashing Functions

#### MD5

```sql
MD5(expr)
```

**Function Classification**: Scalar function.

**Function Description**: Calculates an MD5 128-bit checksum for the string `expr`.

**Return Type**: VARCHAR.

**Applicable Data Types**:

- `expr`: VARCHAR.

**Nested Subquery Support**: Applicable to both inner and outer queries.

**Applicable to**: Tables and supertables.

**Usage Notes**:

- If `expr` is NULL, returns NULL.

**Example**:

```sql
taos> select md5('mytext')\G;
*************************** 1.row ***************************
md5('mytext'): 947ef8c8db156a568d5974d71f7638f4
Query OK, 1 row(s) in set

taos> insert into db.tb values(now, md5('mytext'));
Insert OK, 1 row(s) affected
```

#### SHA1 / SHA

```sql
SHA1(expr)
```

**Function Classification**: Scalar function.

**Function Description**: Calculates an SHA-1 160-bit checksum for the string `expr`, as described in RFC 3174 (Secure Hash Algorithm).

**Return Type**: VARCHAR.

**Applicable Data Types**:

- `expr`: VARCHAR.

**Nested Subquery Support**: Applicable to both inner and outer queries.

**Applicable to**: Tables and supertables.

**Usage Notes**:

- If `expr` is NULL, returns NULL.
- SHA() is synonymous with SHA1()

**Example**:

```sql
taos> SELECT SHA('mytext') \G;
*************************** 1.row ***************************
sha('mytext'): 65d922aad93c7e165ed888a2ab85befe9841fd39
Query OK, 1 row(s) in set
```

#### SHA2

```sql
SHA2(expr, hash_length)
```

**Function Classification**: Scalar function.

**Function Description**: Calculates the SHA-2 family of hash functions (SHA-224, SHA-256, SHA-384, and SHA-512).

**Return Type**: VARCHAR.

**Applicable Data Types**:

- `expr`: VARCHAR.
- `hash_length`: 224, 256, 384, 512

**Nested Subquery Support**: Applicable to both inner and outer queries.

**Applicable to**: Tables and supertables.

**Usage Notes**:

- If `expr` is NULL, returns NULL.

**Example**:

```sql
taos> SELECT SHA2('mytext', 224) \G;
*************************** 1.row ***************************
sha2('mytext', 224): 576e8f2cf59ebc59dd7659c48916f162ae0cf35937563999d5a7800e
Query OK, 1 row(s) in set
```

#### CRC32

```sql
CRC32(expr)
```

**Function Classification**: Scalar function.

**Function Description**: Returns the unsigned 32-bit integer that represents the Cyclic Redundancy Check (CRC).

**Return Type**: INT UNSIGNED.

**Applicable Data Types**: Suitable for any type.

**Nested Subquery Support**: Applicable to both inner and outer queries.

**Applicable to**: Tables and supertables.

**Usage Instructions**:

- If `expr` is NULL, it returns NULL.
- If `expr` is the empty string, it returns 0.
- If `expr` is a non string, it is interpreted as a string.
- The function hashes the original bytes of strings. For `NCHAR`, these are the internal UCS-4LE bytes.

**Example**:

```sql
taos> SELECT CRC32(NULL);
 crc32(null) |
==============
 NULL        |
Query OK, 1 row(s) in set

taos> SELECT CRC32("");
  crc32("")  |
==============
           0 |
Query OK, 1 row(s) in set

taos> SELECT CRC32(123);
 crc32(123)  |
==============
  2286445522 |
Query OK, 1 row(s) in set

taos> SELECT CRC32(123.456);
 crc32(123.456) |
=================
      844093190 |
Query OK, 1 row(s) in set

taos> SELECT CRC32(TO_TIMESTAMP("2000-01-01", "yyyy-mm-dd hh24:mi:ss"));
 crc32(to_timestamp("2000-01-01", "yyyy-mm-dd hh24:mi:ss")) |
=============================================================
                                                 2274736693 |
Query OK, 1 row(s) in set

taos> SELECT CRC32("This is a string");
 crc32("This is a string") |
============================
                 141976383 |
Query OK, 1 row(s) in set

taos> SELECT CRC32("这是一个字符串");
 crc32("这是一个字符串") |
========================
            1902862441 |
Query OK, 1 row(s) in set

taos> SELECT CRC32(col_name)
      FROM ins_columns
      LIMIT 10;
 crc32(col_name) |
==================
      3208210256 |
      3292663675 |
      3081158046 |
      1063017838 |
      2063623452 |
      3996452140 |
      2559042119 |
      3485334036 |
      3208210256 |
      3292663675 |
Query OK, 10 row(s) in set
```

### Data Masking Functions

TDengine supports two approaches to data masking, each suited to different use cases:

| Approach | Description | Typical Usage |
|----------|-------------|---------------|
| **Masking functions** (this section) | Explicitly called by the user in a SQL query to transform a given expression before returning results. Available to any user with query privileges; masking logic is determined by the query itself. | `SELECT MASK_FULL(phone, '*') FROM t;` |
| **Grant-based column masking** (`GRANT MASK(col)`) | An administrator binds a masking policy to a column via `GRANT`. The masking is applied transparently for the specified user — the system automatically replaces the real value with `'*'` without requiring the user to modify their queries. **Enterprise Edition only.** | `GRANT SELECT (MASK(phone)) ON db.t TO user1;` |

For detailed syntax and behavior of grant-based column masking, see [GRANT — Column Permissions](../07-user-and-privilege/02-grant.md#column-permissions).

#### MASK_FULL

```sql
MASK_FULL(str, replace_value)
```

**Function Classification**: Scalar function.

**Function Description**: Mask the string `str` fully with the string `replace_value`.

**Return Type**: VARCHAR.

**Applicable Data Types**:

- `str`: VARCHAR.
- `replace_value`: string.

**Nested Subquery Support**: Applicable to both inner and outer queries.

**Applicable to**: Tables and supertables.

**Example**:

```sql
taos> SELECT MASK_FULL('mytext', 'CONFIDENTIAL');
 mask_full('mytext', 'CONFIDENTIAL') |
======================================
 CONFIDENTIAL                        |
Query OK, 1 row(s) in set
```

#### MASK_PARTIAL

```sql
MASK_PARTIAL(str, prefix_length, suffix_length, mask_char)
```

**Function Classification**: Scalar function.

**Function Description**: Mask the string `str` partially with the character `mask_char`.

**Return Type**: VARCHAR.

**Applicable Data Types**:

- `str`: VARCHAR.
- `prefix_length`: The number of characters to mask from the beginning of the string.
- `suffix_length`: The number of characters to mask from the end of the string.
- `mask_char`: The masking character.

**Nested Subquery Support**: Applicable to both inner and outer queries.

**Applicable to**: Tables and supertables.

**Example**:

```sql
taos> SELECT MASK_PARTIAL('mytext', 1, 2, '*');
 mask_partial('mytext', 1, 2, '*') |
====================================
 *yte**                            |
Query OK, 1 row(s) in set
```

#### MASK_NONE

```sql
MASK_NONE(str)
```

**Function Classification**: Scalar function.

**Function Description**: Null masking for testing only.

**Return Type**: VARCHAR.

**Applicable Data Types**:

- `str`: VARCHAR.

**Nested Subquery Support**: Applicable to both inner and outer queries.

**Applicable to**: Tables and supertables.

**Example**:

```sql
taos> SELECT MASK_NONE('mytext');
 mask_none('mytext') |
======================
 mytext              |
Query OK, 1 row(s) in set
```

### Encryption Functions

#### SM4_ENCRYPT

```sql
SM4_ENCRYPT(str, key_str)
```

**Function Classification**: Scalar function.

**Function Description**: Encrypts the string `str` using the key string `key_str`, and returns the encrypted output with SM4.

**Return Type**: VARCHAR.

**Applicable Data Types**:

- `str`: VARCHAR.
- `key_str`: The key string.

**Nested Subquery Support**: Applicable to both inner and outer queries.

**Applicable to**: Tables and supertables.

**Usage Notes**:

- Can be used in both select and inserting clauses.
- Only supported by the Enterprise edition.

**Example**:

```sql
taos> SELECT SM4_DECRYPT(SM4_ENCRYPT('mytext', 'mykeystring'), 'mykeystring');
 sm4_decrypt(sm4_encrypt('mytext', 'mykeystring'), 'mykeystring') |
===================================================================
 mytext                                                           |
Query OK, 1 row(s) in set
```

#### SM4_DECRYPT

```sql
SM4_DECRYPT(str, key_str)
```

**Function Classification**: Scalar function.

**Function Description**: Decrypts the string `str` using the key string `key_str`, and returns the decrypted output with SM4.

**Return Type**: VARCHAR.

**Applicable Data Types**:

- `expr`: VARCHAR.
- `key_str`: The key string.

**Nested Subquery Support**: Applicable to both inner and outer queries.

**Applicable to**: Tables and supertables.

**Usage Notes**:

- Can be used in both select and inserting clauses.
- Only supported by the Enterprise edition.

**Example**:

See `sm4_encrypt`.

#### AES_ENCRYPT

```sql
AES_ENCRYPT(str, key_str[, init_vector])
```

**Function Classification**: Scalar function.

**Function Description**: Encrypts the string `str` using the key string `key_str`, and returns the encrypted output with AES-128-CBC or AES-128-ECB.

**Return Type**: VARCHAR.

**Applicable Data Types**:

- `str`: VARCHAR.
- `key_str`: The key string.
- `init_vector`: The initialization vector.

**Nested Subquery Support**: Applicable to both inner and outer queries.

**Applicable to**: Tables and supertables.

**Usage Notes**:

- Can be used in both select and inserting clauses.

**Example**:

```sql
taos> SELECT AES_DECRYPT(AES_ENCRYPT('mytext', 'mykeystring'), 'mykeystring');
 aes_decrypt(aes_encrypt('mytext', 'mykeystring'), 'mykeystring') |
===================================================================
 mytext                                                           |
Query OK, 1 row(s) in set
```

#### AES_DECRYPT

```sql
AES_DECRYPT(str, key_str[, init_vector[, iv_mode]])
```

**Function Classification**: Scalar function.

**Function Description**: Decrypts the string `str` using the key string `key_str`, and returns the decrypted output with AES-128-CBC or AES-128-ECB.

**Return Type**: VARCHAR.

**Applicable Data Types**:

- `str`: VARCHAR.
- `key_str`: The key string.
- `init_vector`: A 16-byte initialization vector. Omitting it selects ECB mode.
- `iv_mode`: An optional constant VARCHAR, either `'raw'` (default) or `'legacy'`, case-insensitive. It requires `init_vector`.

**Nested Subquery Support**: Applicable to both inner and outer queries.

**Applicable to**: Tables and supertables.

**Usage Notes**:

- Can be used in both select and inserting clauses.

**Reading and migrating legacy CBC ciphertext**:

Before the scalar IV correction, `AES_ENCRYPT` in a SELECT expression used the two-byte string length header followed by the first 14 bytes of `init_vector`. This also affected `INSERT INTO ... SELECT ...`. To read ciphertext saved through that path, pass the original key and 16-byte IV to `AES_DECRYPT` with `'legacy'`:

```sql
SELECT AES_DECRYPT(FROM_BASE64('0vM8V2C54mB2YM8inkTVhaTDob2wkxRfXkptoX7n6FwOM6NY0jQclzGL1FLq4FYm'), '0123456789abcdef', '0123456789abcdef', 'legacy');
```

This example returns `0123456789abcdef0123456789abcdef`. Legacy mode reproduces the string header representation of the host that performs decryption; the example was generated on a little-endian host.

Use `'legacy'` only for ciphertext from the affected scalar path. ECB ciphertext, ciphertext generated by `INSERT ... VALUES`, and ciphertext produced after the correction use the normal two- or three-argument call (or explicit `'raw'` for CBC). The ciphertext contains no format marker. Choose the mode from the data's origin; padding cannot distinguish the formats, and the wrong mode can silently change the first plaintext block.

Before upgrading applications that read saved scalar CBC results, identify those values and change their reads to use `'legacy'`. To convert them to the current format, create a destination table with a timestamp column and a VARCHAR column large enough for the ciphertext, then re-encrypt the legacy plaintext:

```sql
INSERT INTO migrated_data
SELECT
  ts,
  AES_ENCRYPT(AES_DECRYPT(cipher, '0123456789abcdef', '0123456789abcdef', 'legacy'), '0123456789abcdef', '0123456789abcdef')
FROM legacy_data;
```

Read the migrated values with the default mode. Keep a format indicator if a dataset contains both formats. Use the original key and IV for decryption and the intended key and IV for re-encryption.

**Example**:

See `aes_encrypt`.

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

- The `timezone` parameter accepts the formats described in [Supported Timezone Formats](../10-time/01-timezone.md#supported-timezone-formats). **Only `TO_ISO8601` interprets offsets in ISO 8601 convention** (`local = UTC + offset`, i.e. `'+08:00'` = east-8 = Beijing time); `'+0800'`, `'UTC+8'`, `'UTC+0800'`, and `'UTC+08:00'` all behave identically. See [ISO 8601 sign convention](../10-time/01-timezone.md#to_iso8601).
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
- If `timezone` is provided, the accepted formats are described in [Supported Timezone Formats](../10-time/01-timezone.md#supported-timezone-formats).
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

- `format` uses `%` specifiers, which are different from the `yyyy-mm-dd` format rules of [TO_CHAR](#to_char). The supported specifiers are:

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

**Version**: `v3.5.0.0`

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

- Supports time addition and subtraction operations, such as NOW() + 1s. Supported time units are listed in [Time Units](../01-datatype.md#time-units) (milliseconds through weeks only).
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

**Version**: `v3.5.0.0`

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
- The time unit of the returned value is specified by the `time_unit` parameter, with the minimum being the time resolution of the database. If the `time_unit` parameter is not specified, the time resolution of the database is used as the time unit. Supported time units are listed in [Time Units](../01-datatype.md#time-units).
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

- Supported time units are listed in [Time Units](../01-datatype.md#time-units). For natural calendar truncation, `1n`, `1q`, and `1y` are supported.
- With a time-unit literal, TIMETRUNCATE uses the precision of its TIMESTAMP input for the calculation and preserves that precision in the returned timestamp.
- String and integer inputs use the query precision. With no table specified, they use millisecond precision.
- Returns NULL if the input contains strings that do not conform to the date-time format.
- The third parameter supports both integer flags and timezone strings.
  - Integer `0`: truncates on fixed boundaries on the UTC timeline. For example, `1d` aligns to UTC `00:00`, and `1w` aligns to UTC week boundaries. The returned timestamp is still displayed in the current connection timezone.
  - Integer `1`: truncates on local calendar boundaries in the current connection timezone.
    - String timezone: accepts the formats described in [Supported Timezone Formats](../10-time/01-timezone.md#supported-timezone-formats).
- When the third parameter is omitted, it uses the current connection timezone.
- For `1w`, week alignment uses `firstDayOfWeek`. For `firstDayOfWeek` initialization and platform differences, see [firstDayOfWeek](../../12-operations-and-tooling/03-components/02-taosc.md#region-related).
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

**Version**: `v3.5.0.0`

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

- Supports time addition and subtraction operations, such as TODAY() + 1s. Supported time units are listed in [Time Units](../01-datatype.md#time-units) (milliseconds through weeks only).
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
- Unlike [TO_UNIXTIMESTAMP](#to_unixtimestamp), the unit of UNIX_TIMESTAMP is always seconds and does not follow the database precision.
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

**Window Usage**: With `OVER(window_spec)`, `AVG` evaluates the current window frame and returns a result for each input row. For the syntax, default frame, and restrictions of `window_spec`, see [Window Functions](./07-window-function.md). The following descriptions apply to calls without `OVER`.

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

**Window Usage**: With `OVER(window_spec)`, `COUNT` evaluates the current window frame and returns a result for each input row. For the syntax, default frame, and restrictions of `window_spec`, see [Window Functions](./07-window-function.md). The following descriptions apply to calls without `OVER`.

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

**Window Usage**: With `OVER(window_spec)`, `SUM` evaluates the current window frame and returns a result for each input row. For the syntax, default frame, and restrictions of `window_spec`, see [Window Functions](./07-window-function.md). The following descriptions apply to calls without `OVER`.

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

**Window Usage**: With `OVER(window_spec)`, `PERCENTILE` evaluates the current window frame and returns a result for each input row. For the syntax, default frame, and restrictions of `window_spec`, see [Window Functions](./07-window-function.md). The following descriptions apply to calls without `OVER`.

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

**Window Usage**: With `OVER(window_spec)`, `FIRST` returns the first non-`NULL` value in the current frame, with a result for each input row. The window `ORDER BY` determines the selection order. For the syntax, default frame, and restrictions of `window_spec`, see [Window Functions](./07-window-function.md). The following descriptions apply to calls without `OVER`.

**Function Description**: Returns the non-NULL value of the column on the earliest row of the effective timeline. The comparison uses the effective timeline, not the argument column. An argument that is a non-primary-key `TIMESTAMP` is not sorted by that column's value.

**Return Data Type**: Same as the applied field.

**Applicable Data Types**: All fields.

**Applicable to**: Tables and supertables.

**Usage Instructions**:

- To return the first non-NULL value of each column (earliest on the effective timeline), use `FIRST(*)`. When querying a supertable, if `multiResultFunctionStarReturnTags` is set to 0 (the default), `FIRST(*)` returns only the ordinary columns of the supertable; if set to 1, it returns both ordinary columns and tag columns.
- `FIRST(expr)` is not equivalent to `ORDER BY expr ASC LIMIT 1`. When querying a table or supertable directly, the effective timeline is the primary-key timestamp. To select the row with the smallest non-primary-key timestamp column, use `ORDER BY ... ASC LIMIT 1` on that column. For how the effective timeline is chosen, see [Timeline](./01-query.md#timeline).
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

**Window Usage**: With `OVER(window_spec)`, `LAST` returns the last non-`NULL` value in the current frame, with a result for each input row. The window `ORDER BY` determines the selection order. For the syntax, default frame, and restrictions of `window_spec`, see [Window Functions](./07-window-function.md). The following descriptions apply to calls without `OVER`.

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

**Window Usage**: With `OVER(window_spec)`, `LAST_ROW` returns the value from the last row in the current frame, including `NULL`, with a result for each input row. The window `ORDER BY` determines the selection order. For the syntax, default frame, and restrictions of `window_spec`, see [Window Functions](./07-window-function.md). The following descriptions apply to calls without `OVER`.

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

**Window Usage**: With `OVER(window_spec)`, `MAX` evaluates the current window frame and returns a result for each input row. For the syntax, default frame, and restrictions of `window_spec`, see [Window Functions](./07-window-function.md). The following descriptions apply to calls without `OVER`.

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

**Window Usage**: With `OVER(window_spec)`, `MIN` evaluates the current window frame and returns a result for each input row. For the syntax, default frame, and restrictions of `window_spec`, see [Window Functions](./07-window-function.md). The following descriptions apply to calls without `OVER`.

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

##### Use M4 to keep the first, last, minimum, and maximum values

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

##### Keep a bad reading when downsampling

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

##### Downsample each hour separately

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

##### Primary timestamp

`SAMPLE_M4` requires a valid primary timestamp to select rows by time or resolve ties. If the input lacks a valid primary timestamp, the query fails before execution with `Valid primary timestamp required`. This requirement also applies to views, [external tables](06-federated-query.md#timestamp-primary-key-requirements), subqueries, and join results. A windowed subquery can use `_wstart` as its timeline.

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

## Window Functions

The following eight dedicated window functions require an `OVER` clause with a window `ORDER BY`. `window_spec` denotes a window specification with optional `PARTITION BY`, required `ORDER BY`, and an optional frame. To reference a named window, use `OVER window_name`. For the full syntax and restrictions, see [Window Functions](./07-window-function.md).

Ranking and distribution functions ignore the window frame and compute over the entire partition. Value functions compute over the current frame. For value functions, the current implementation defaults to `ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW` when no frame is specified. This does not automatically include subsequent peer rows, so `LAST_VALUE` returns the value from the current row by default. To select values from the first or last row of the entire partition, explicitly use `ROWS BETWEEN UNBOUNDED PRECEDING AND UNBOUNDED FOLLOWING`.

### ROW_NUMBER

```sql
ROW_NUMBER() OVER(window_spec)
```

**Function Classification**: Window function.

**Function Description**: Returns the row number of the current row within its partition, starting at `1` and increasing consecutively. Rows with equal ordering values receive different row numbers. For stable numbering, add ordering columns that uniquely determine the row order to the window `ORDER BY`.

**Return Result Type**: `BIGINT`.

**Example**

```sql
SELECT
  ts,
  groupid,
  voltage,
  ROW_NUMBER() OVER(PARTITION BY groupid ORDER BY voltage, ts) AS row_number_result
FROM meters
ORDER BY groupid, voltage, ts;
```

### RANK

```sql
RANK() OVER(window_spec)
```

**Function Classification**: Window function.

**Function Description**: Returns the rank of the current row within its partition, starting at `1`. Rows with equal values for all window `ORDER BY` expressions (peer rows) receive the same rank; subsequent ranks skip the positions occupied by tied rows. For ordering values `10, 10, 20`, the ranks are `1, 1, 3`.

**Return Result Type**: `BIGINT`.

**Example**

```sql
SELECT
  ts,
  groupid,
  voltage,
  RANK() OVER(PARTITION BY groupid ORDER BY voltage) AS rank_result
FROM meters
ORDER BY groupid, voltage, ts;
```

### DENSE_RANK

```sql
DENSE_RANK() OVER(window_spec)
```

**Function Classification**: Window function.

**Function Description**: Returns the consecutive rank of the current row within its partition, starting at `1`. Rows with equal values for all window `ORDER BY` expressions receive the same rank; subsequent ranks have no gaps. For ordering values `10, 10, 20`, the ranks are `1, 1, 2`.

**Return Result Type**: `BIGINT`.

**Example**

```sql
SELECT
  ts,
  groupid,
  voltage,
  DENSE_RANK() OVER(PARTITION BY groupid ORDER BY voltage) AS dense_rank_result
FROM meters
ORDER BY groupid, voltage, ts;
```

### PERCENT_RANK

```sql
PERCENT_RANK() OVER(window_spec)
```

**Function Classification**: Window function.

**Function Description**: Returns the relative rank of the current row within its partition, calculated as `(RANK() - 1) / (partition row count - 1)`. Returns `0` for a partition containing one row. Peer rows receive the same result. For ordering values `10, 10, 20`, the results are `0, 0, 1`.

**Return Result Type**: `DOUBLE`.

**Example**

```sql
SELECT
  ts,
  groupid,
  voltage,
  PERCENT_RANK() OVER(PARTITION BY groupid ORDER BY voltage) AS percent_rank_result
FROM meters
ORDER BY groupid, voltage, ts;
```

### CUME_DIST

```sql
CUME_DIST() OVER(window_spec)
```

**Function Classification**: Window function.

**Function Description**: Returns the cumulative distribution of the current row within its partition: the number of rows preceding or tied with the current row in the window ordering, divided by the total partition row count. Peer rows receive the same result. Returns `1` for a partition containing one row. For ordering values `10, 10, 20`, the results are `2/3, 2/3, 1`.

**Return Result Type**: `DOUBLE`.

**Example**

```sql
SELECT
  ts,
  groupid,
  voltage,
  CUME_DIST() OVER(PARTITION BY groupid ORDER BY voltage) AS cume_dist_result
FROM meters
ORDER BY groupid, voltage, ts;
```

### FIRST_VALUE

```sql
FIRST_VALUE(expr) OVER(window_spec)
```

**Function Classification**: Window function.

**Function Description**: Returns the value of `expr` from the first row in the current window frame. Returns `NULL` if the target value is `NULL`, without skipping nulls, or if the frame is empty. The window `ORDER BY` determines the row order.

**Return Result Type**: Same as `expr`.

Unlike `FIRST`, `FIRST_VALUE` does not skip a `NULL` value in the first row of the frame.

**Example**

```sql
SELECT
  ts,
  groupid,
  current,
  FIRST_VALUE(current) OVER(PARTITION BY groupid ORDER BY ts ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW) AS first_value_result
FROM meters
ORDER BY groupid, ts;
```

### LAST_VALUE

```sql
LAST_VALUE(expr) OVER(window_spec)
```

**Function Classification**: Window function.

**Function Description**: Returns the value of `expr` from the last row in the current window frame. Returns `NULL` if the target value is `NULL`, without skipping nulls, or if the frame is empty. The window `ORDER BY` determines the row order.

**Return Result Type**: Same as `expr`.

Unlike `LAST`, `LAST_VALUE` does not skip a `NULL` value in the last row of the frame.

**Example**

```sql
SELECT
  ts,
  groupid,
  current,
  LAST_VALUE(current) OVER(PARTITION BY groupid ORDER BY ts ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW) AS last_value_result
FROM meters
ORDER BY groupid, ts;
```

### NTH_VALUE

```sql
NTH_VALUE(expr, n) OVER(window_spec)
```

**Function Classification**: Window function.

**Function Description**: Returns the value of `expr` from row `n` in the current window frame, counting from the start of the frame in window order. `n` must be an integer constant greater than or equal to `1`. Returns `NULL` if the target value is `NULL` or the frame contains fewer than `n` rows. Rows with null values also occupy a position.

**Return Result Type**: Same as `expr`.

**Example**

```sql
SELECT
  ts,
  groupid,
  current,
  NTH_VALUE(current, 2) OVER(PARTITION BY groupid ORDER BY ts ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW) AS nth_value_result
FROM meters
ORDER BY groupid, ts;
```

## Sequential Analysis Functions

Sequential analysis functions are tailor-made by TDengine to meet the query scenarios of time-series data. In general databases, implementing similar functionalities usually requires complex query syntax and is inefficient. TDengine has built these functionalities into functions, greatly reducing the user's cost of use.

When the input result set contains no `TIMESTAMP` column, `DIFF`, `CSUM`, `MAVG`, `STATECOUNT`, `LAG`, `LEAD`, and `FILL_FORWARD` can run on the upstream operator's input row order. To make the row order stable, use an explicit `ORDER BY` in the subquery; otherwise, the row order comes from the execution plan's natural output order and is not guaranteed to remain stable across executions, versions, or data distribution changes.

### CSUM

```sql
CSUM(expr)
CSUM(expr) OVER(window_spec)
```

**Function Classification**: Pipeline set function.

**Window Usage**: `CSUM(expr) OVER(window_spec)` requires a window `ORDER BY` and accumulates independently within each window partition. Only the `ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW` frame is supported; this frame is used automatically when omitted. For the full syntax and restrictions of `window_spec`, see [Window Functions](./07-window-function.md). The following descriptions apply to calls without `OVER`.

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

- `offset` must be an integer greater than 0. When used as a SQL standard window function with an `OVER` clause, `offset` may be 0, which refers to the current row. See [Window Functions](./07-window-function.md#value-window-functions).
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

- `offset` must be an integer greater than 0. When used as a SQL standard window function with an `OVER` clause, `offset` may be 0, which refers to the current row. See [Window Functions](./07-window-function.md#value-window-functions).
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

- INTERP is used to obtain the record value of a specified column at the specified time slice. It has a dedicated syntax (interp_clause) when used. For syntax introduction, see [reference link](./01-query.md#interp).
- When there is no row data that meets the conditions at the specified time slice, the INTERP function will interpolate according to the settings of the [FILL clause](./01-query.md#fill-clause).
- When INTERP is applied to a supertable, it will sort all the subtable data under that supertable by primary key column and perform interpolation calculations, and can also be used with PARTITION BY tbname to force the results to a single timeline.
- When using INTERP with FILL PREV/NEXT/NEAR modes, its behavior differs from window queries: the `ignore_null_values` parameter affects the search for adjacent valid data. If the parameter is set to ignore NULL data, adjacent NULL data will not be used for interpolation. Instead, the search will continue until a non-NULL value is found.
- INTERP can be used with the pseudocolumn _irowts to return the timestamp corresponding to the interpolation point (supported from version 3.0.2.0).
- INTERP can be used with the pseudocolumn _isfilled to display whether the return result is from the original record or generated by the interpolation algorithm (supported from version 3.0.3.0).
- INTERP can only use the pseudocolumn `_irowts_origin` when using FILL PREV/NEXT/NEAR modes. `_irowts_origin` is supported from version 3.3.4.9.
- For queries on tables with composite primary keys, if there are data with the same timestamp, only the data with the smallest composite primary key participates in the calculation.
- With a self-selected timeline, NULL time rows are skipped; interpolation uses non-NULL time rows only. With a disordered self-selected timeline, interp can still execute but adjacent points have non-contiguous time values, making linear interpolation results physically meaningless. Use `ORDER BY` in the subquery to ensure ordering.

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
- For stream triggers, local virtual tables support `PREV` and `PREV(duration)`. A calculation query can specify `TIME_ALIGN` independently, but `TIME_ALIGN` in stream computation does not currently support `LINEAR` (using `LINEAR` in a stream statement reports an unsupported-method error); `LINEAR` is supported at query time. See [stream syntax](../../07-stream-processing/07-reference/01-create-stream.md).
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

## System and Metadata Functions

### DATABASE

```sql
SELECT DATABASE();
```

**Function Classification**: Scalar function.

**Description**: Returns the currently logged-in database. If no default database was specified at login and the USE command has not been used to switch databases, it returns NULL.

### CLIENT_VERSION

```sql
SELECT CLIENT_VERSION();
```

**Function Classification**: Scalar function.

**Description**: Returns the client version.

### SERVER_VERSION

```sql
SELECT SERVER_VERSION();
```

**Function Classification**: Scalar function.

**Description**: Returns the server version.

### SERVER_STATUS

```sql
SELECT SERVER_STATUS();
```

**Function Classification**: Scalar function.

**Description**: Checks if all dnodes on the server are online; if so, it returns success, otherwise, it returns an error that the connection could not be established. To check the status of the cluster, it is recommended to use `SHOW CLUSTER ALIVE;`, which, unlike `SELECT SERVER_STATUS();`, does not return an error when some nodes in the cluster are unavailable, but instead returns different status codes, see: [SHOW CLUSTER ALIVE](../09-system-info/03-show.md#show-cluster-alive)

### CURRENT_USER

```sql
SELECT CURRENT_USER();
```

**Function Classification**: Scalar function.

**Description**: Retrieves the current user.

### SLEEP

```sql
SELECT SLEEP(seconds);
```

**Function Classification**: Scalar function.

**Description**: Pauses execution for the specified number of seconds. When used in a table query, `SLEEP` is evaluated once per row; total wait time equals the sum of each row's duration.

**Parameters**:

- `seconds`: DOUBLE - Number of seconds to sleep (supports fractional values like 0.5); negative or NULL values skip the sleep and return 0

**Return value**: INT - Returns 0 on success or for negative/NULL arguments

**Examples**:

```sql
-- Sleep for 2 seconds
SELECT SLEEP(2);

-- Sleep for 500 milliseconds
SELECT SLEEP(0.5);

-- Negative argument returns 0 immediately
SELECT SLEEP(-1);

-- NULL argument returns 0 immediately
SELECT SLEEP(NULL);

-- Used with a table query: SLEEP is evaluated once per row;
-- total wait time equals the sum of each row's duration
SELECT
  SLEEP(1),
  col1
FROM table1;
```

## Geometry Functions

### Geometry Input Functions

#### ST_GeomFromText

```sql
ST_GeomFromText(VARCHAR WKT expr)
```

**Function Classification**: Scalar function.

**Function Description**: Creates geometry data from a specified geometric value based on Well-Known Text (WKT) representation.

**Return Type**: GEOMETRY

**Applicable Data Types**: VARCHAR

**Applicable Table Types**: Basic tables and supertables

**Usage Instructions**: The input can be one of the WKT strings, such as POINT, LINESTRING, POLYGON, MULTIPOINT, MULTILINESTRING, MULTIPOLYGON, GEOMETRYCOLLECTION. The output is the GEOMETRY data type defined in binary string form.

### Geometry Output Functions

#### ST_AsText

```sql
ST_AsText(GEOMETRY geom)
```

**Function Classification**: Scalar function.

**Function Description**: Returns the specified Well-Known Text (WKT) representation from geometry data.

**Return Type**: VARCHAR

**Applicable Data Types**: GEOMETRY

**Applicable Table Types**: Basic tables and supertables

**Usage Instructions**: The output can be one of the WKT strings, such as POINT, LINESTRING, POLYGON, MULTIPOINT, MULTILINESTRING, MULTIPOLYGON, GEOMETRYCOLLECTION.

### Geometry Relationship Functions

#### ST_Intersects

```sql
ST_Intersects(GEOMETRY geomA, GEOMETRY geomB)
```

**Function Classification**: Scalar function.

**Function Description**: Compares two geometry objects and returns true if they intersect.

**Return Type**: BOOL

**Applicable Data Types**: GEOMETRY, GEOMETRY

**Applicable Table Types**: Basic tables and supertables

**Usage Instructions**: If the two geometry objects share any point, they intersect.

#### ST_Equals

```sql
ST_Equals(GEOMETRY geomA, GEOMETRY geomB)
```

**Function Classification**: Scalar function.

**Function Description**: Returns TRUE if the given geometry objects are "spatially equal".

**Return Type**: BOOL

**Applicable Data Types**: GEOMETRY, GEOMETRY

**Applicable Table Types**: Basic tables and supertables

**Usage Instructions**: "Spatially equal" means that ST_Contains(A,B) = true and ST_Contains(B,A) = true, and the order of points may differ but represent the same geometric structure.

#### ST_Touches

```sql
ST_Touches(GEOMETRY geomA, GEOMETRY geomB)
```

**Function Classification**: Scalar function.

**Function Description**: Returns TRUE if A and B intersect, but their interiors do not intersect.

**Return Type**: BOOL

**Applicable Data Types**: GEOMETRY, GEOMETRY

**Applicable Table Types**: Basic tables and supertables

**Usage Instructions**: A and B have at least one common point, and these common points are located on at least one boundary. For point/point input, the relationship is always FALSE, because points have no boundaries.

#### ST_Covers

```sql
ST_Covers(GEOMETRY geomA, GEOMETRY geomB)
```

**Function Classification**: Scalar function.

**Function Description**: Returns TRUE if every point in B is inside the geometric shape A (intersecting with the interior or boundary).

**Return Type**: BOOL

**Applicable Data Types**: GEOMETRY, GEOMETRY

**Applicable Table Types**: Basic tables and supertables

**Usage Instructions**: A contains B means that no points in B are outside of A (on the outside).

#### ST_Contains

```sql
ST_Contains(GEOMETRY geomA, GEOMETRY geomB)
```

**Function Classification**: Scalar function.

**Function Description**: Returns TRUE if geometric shape A contains geometric shape B.

**Return Type**: BOOL

**Applicable Data Types**: GEOMETRY, GEOMETRY

**Applicable Table Types**: Basic tables and supertables

**Usage Instructions**: A contains B if and only if all points of B are inside A (i.e., located inside or on the boundary) (or equivalently, no points of B are outside A), and the interiors of A and B have at least one point in common.

#### ST_ContainsProperly

```sql
ST_ContainsProperly(GEOMETRY geomA, GEOMETRY geomB)
```

**Function Classification**: Scalar function.

**Function Description**: Returns TRUE if every point of B is inside A.

**Return Type**: BOOL

**Applicable Data Types**: GEOMETRY, GEOMETRY

**Applicable Table Types**: Basic tables and supertables

**Usage Instructions**: No points of B are on the boundary or outside of A.

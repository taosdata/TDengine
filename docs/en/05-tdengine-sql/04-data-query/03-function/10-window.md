---
sidebar_label: Window Functions
title: Window Functions
description: Syntax and usage of dedicated window functions
---

## Window Functions

The following eight dedicated window functions require an `OVER` clause with a window `ORDER BY`. `window_spec` denotes a window specification with optional `PARTITION BY`, required `ORDER BY`, and an optional frame. To reference a named window, use `OVER window_name`. For the full syntax and restrictions, see [Window Functions](../07-window-function.md).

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

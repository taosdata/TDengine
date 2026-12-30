---
title: Operators
---
## Arithmetic Operators

| #   | **Operator** | **Supported Types** | **Description**                   |
| --- | :----------: | ------------------- | --------------------------------- |
| 1   |    +, -      | Numeric types       | Represents positive and negative numbers, unary operators |
| 2   |    +, -      | Numeric types       | Represents addition and subtraction, binary operators |
| 3   |   \*, /      | Numeric types       | Represents multiplication and division, binary operators |
| 4   | `%`, `MOD`   | Numeric types       | Remainder, binary operators |
| 5   |    DIV       | Numeric types       | Integer division, binary operator |

`N % M` and `N MOD M` calculate the remainder using a quotient truncated toward zero. A nonzero result has the sign of `N`. The result is `NULL` if either operand is `NULL` or the divisor is zero. Both operators have the same precedence as multiplication and division, associate left to right, and have higher precedence than addition and subtraction. Parentheses can change the evaluation order. The function form `MOD(N, M)` remains available.

`N DIV M` divides the operands and truncates the quotient toward zero to a signed BIGINT. It returns NULL if either operand is NULL or the divisor is zero, and reports an error if the truncated quotient exceeds the BIGINT range. Floating-point inputs use their represented values; DECIMAL inputs retain decimal precision. `DIV` has the same precedence as `*`, `/`, and `%` and is left-associative: `7 DIV 2 * 2` is 6, while `7 DIV (2 * 2)` is 1. For example, `-5 DIV 2` is -2 and `5.5 DIV 2` is 2.

The result type of an arithmetic operation is determined by its operand types:

- When both operands are integer types (`TINYINT`, `SMALLINT`, `INT`, `BIGINT`, their unsigned forms, and `BOOL`), the result of `+`, `-`, and `*` is `BIGINT`, or `BIGINT UNSIGNED` when either operand is unsigned. `%` looks only at the dividend: the result is `BIGINT UNSIGNED` when the left operand is unsigned and `BIGINT` otherwise. Unary `-` on an integer returns `BIGINT`.
- The result type of integer division `/` is `DOUBLE`.
- When an operand is `FLOAT`, `DOUBLE`, or a character type (`BINARY`, `VARCHAR`, `NCHAR`), the result of `+`, `-`, `*`, `/`, and `%` is `DOUBLE`.
- The type and precision of operations that involve `DECIMAL` follow the `DECIMAL` rules; arithmetic between `TIMESTAMP` and an integer still returns `TIMESTAMP`.
- Integer overflow on a 64-bit operation reports `Value out of range` (`0x80000224`).
- Modulo by zero returns `NULL`, and the sign of the modulo result follows the dividend.

## Bitwise Operators

| #   | **Operator** | **Supported Types**              | **Description**           |
| --- | :----------: | -------------------------------- | ------------------------- |
| 1   |     &        | Numeric types, `VARBINARY`, `BLOB` | Bitwise AND, binary operator |
| 2   |     \|       | Numeric types, `VARBINARY`, `BLOB` | Bitwise OR, binary operator |
| 3   |     >>       | Numeric types, `VARBINARY`, `BLOB` | Logical right shift, binary operator, supported from `v3.4.5.0` |
| 4   |    \<\<      | Numeric types, `VARBINARY`, `BLOB` | Left shift, binary operator, supported from `v3.4.5.0` |
| 5   |     ~        | Numeric types, `VARBINARY`, `BLOB` | Bitwise NOT, unary operator, supported from `v3.4.5.0` |
| 6   |     ^        | Numeric types, `VARBINARY`, `BLOB` | Bitwise XOR, binary operator, supported from `v3.4.5.0` |

Bitwise operators follow MySQL 8.0 semantics:

- Numeric operands are evaluated as unsigned 64-bit integers and the result type is `BIGINT UNSIGNED` (for `&` and `|` the result type is `BIGINT UNSIGNED` since `v3.4.5.0`; it was `BIGINT` before).
- Floating-point values and `DECIMAL` are rounded half away from zero first (`1.9` becomes `2`, `2.5` becomes `3`, `-1.9` becomes `-2`); out-of-range values are treated as the maximum or minimum `BIGINT` value and `NaN` becomes `0`.
- A `TIMESTAMP` operand is converted to the `YYYYMMDDHHMMSS` integer in the connection time zone (the `timezone` setting), with the sub-second part dropped.
- `VARBINARY` and `BLOB` operands are evaluated byte by byte as binary strings, and the result has the same length as the operand. When an operand is `BLOB`, the result type is `BLOB`; otherwise it is `VARBINARY`. `&`, `|`, and `^` require both binary operands to have the same length and report an error otherwise; for `>>` and `<<` the bit operand may be a binary string while the shift count remains numeric; `~` returns a result of the same length as its operand.
- A binary operand cannot be combined with a numeric operand. `BINARY`, `VARCHAR`, and `NCHAR` are character types and are evaluated as numbers: the leading integer part is read directly and parsing stops at the first non-digit character, including a decimal point, as in MySQL.
- `GEOMETRY` is not supported as a bitwise operand.

## JSON Operators

The `->` operator can retrieve values by key from JSON type columns. The left side of `->` is the column identifier, and the right side is the key as a string constant, such as `col->'name'`, which returns the value of the key `'name'`.

## Set Operators

Set operators combine the results of two queries into one result. Queries containing set operators are called compound queries. In compound queries, the number of expressions in the select list of each query must match, and the result type must conform to that of the first query, with subsequent query result types being convertible to the first query's result type, following the same rules as the [CAST](./03-function/05-conversion-and-comparison.md#cast) function.

TDengine supports `UNION ALL` and `UNION` operators. UNION ALL combines the results of the queries and returns them without eliminating duplicates. UNION combines and returns the results of the queries after eliminating duplicates. In the same SQL statement, a maximum of 100 set operators are supported. For more usage, see [UNION Clause](./01-query.md#union-clause).

## Comparison Operators

| #   |    **Operator**     | **Supported Types**                                                       | **Description**             |
| --- | :-----------------: | ------------------------------------------------------------------------ | -------------------------- |
| 1   |         =           | All types except BLOB, MEDIUMBLOB, and JSON                              | Equal                      |
| 2   |      \<>, !=        | All types except BLOB, MEDIUMBLOB, and JSON, and not for table's timestamp primary key column | Not equal                  |
| 3   |      >, \<         | All types except BLOB, MEDIUMBLOB, and JSON                              | Greater than, less than    |
| 4   |     >=, \<=        | All types except BLOB, MEDIUMBLOB, and JSON                              | Greater than or equal, less than or equal |
| 5   |   IS [NOT] NULL     | All types                                                                 | Whether it is a null value |
| 6   | [NOT] BETWEEN AND   | All types except BOOL, BLOB, MEDIUMBLOB, JSON, and GEOMETRY              | Closed interval comparison |
| 7   |        IN           | All types except BLOB, MEDIUMBLOB, and JSON, and not for table's timestamp primary key column | Equal to any value in the list |
| 8   |      NOT IN         | All types except BLOB, MEDIUMBLOB, and JSON, and not for table's timestamp primary key column | Not equal to any value in the list |
| 9   |       LIKE          | BINARY, NCHAR, and VARCHAR                                               | Matches the specified pattern string with wildcard |
| 10  |      NOT LIKE       | BINARY, NCHAR, and VARCHAR                                               | Does not match the specified pattern string with wildcard |
| 11  |   MATCH, NMATCH     | BINARY, NCHAR, and VARCHAR                                               | Regular expression match   |
| 12  |   REGEXP / RLIKE, NOT REGEXP / NOT RLIKE     | BINARY, NCHAR, and VARCHAR                            | Regular expression match   |
| 13  |     CONTAINS        | JSON                                                                     | Whether a key exists in JSON |
| 14  |     ISNULL          | All types                                                                | Whether it is a null value      |
| 15  |     ISNOTNULL       | All types                                                                | Whether it is not a null value  |
| 16  |     COALESCE        | All types                                                                | Return the first non-null value |
| 17  |     EXISTS          | All types                                                                | Whether subquery has result, supported from 3.4.1.0 version |
| 18  |     NOT EXISTS      | All types                                                                | Whether the subquery returns no result, supported from 3.4.1.0 version |
| 19  |   IS [NOT] TRUE     | All types except BLOB, MEDIUMBLOB, and JSON                              | Boolean test: true only for non-NULL, non-zero values; never returns NULL |
| 20  |   IS [NOT] FALSE    | All types except BLOB, MEDIUMBLOB, and JSON                              | Boolean test: true only for non-NULL, zero values; never returns NULL |
| 21  |   IS [NOT] UNKNOWN  | All types except BLOB, MEDIUMBLOB, and JSON                              | Boolean test: true only for NULL values; never returns NULL |
| 22  |    \<=>             | All types except BLOB, MEDIUMBLOB, and JSON                              | NULL-safe equal: 1 when both operands are NULL, 0 when only one is NULL, same as `=` otherwise; never returns NULL |

`<=>` never returns NULL: `NULL <=> NULL` is 1, while `NULL <=> expr` and `expr <=> NULL` are 0. For non-NULL operands it uses the same type conversion rules as `=`. It is supported from v3.4.5.0.

```sql
SELECT NULL <=> NULL;  -- 1
SELECT NULL <=> 1;     -- 0
SELECT 1 <=> 1;        -- 1
SELECT ts FROM t WHERE c1 <=> NULL;
```

`IS TRUE`, `IS FALSE`, and `IS UNKNOWN` always return 0 or 1, never NULL. `NULL IS TRUE` is 0 and `NULL IS NOT TRUE` is 1. Strings are converted to numbers before the test, so `'1'` is true while `'0'` and `'abc'` are false. `IS NOT X` is the exact negation of `IS X`.

| Input | IS TRUE | IS FALSE | IS UNKNOWN | IS NOT TRUE | IS NOT FALSE | IS NOT UNKNOWN |
| --- | --- | --- | --- | --- | --- | --- |
| NULL | 0 | 0 | 1 | 1 | 1 | 0 |
| Non-zero value / `'1'` | 1 | 0 | 0 | 0 | 1 | 1 |
| Zero value / `'0'` / `'abc'` | 0 | 1 | 0 | 1 | 0 | 1 |

```sql
SELECT v IS TRUE, v IS FALSE, v IS UNKNOWN,
       v IS NOT TRUE, v IS NOT FALSE, v IS NOT UNKNOWN
FROM t;
```

LIKE conditions use wildcard strings for matching checks, with the following rules:

- '%' (percent sign) matches 0 to any number of characters; '_' (underscore) matches any single ASCII character.
- If you want to match an underscore character that is originally in the string, you can write it as \_ in the wildcard string, i.e., add a backslash to escape it.
- The wildcard string cannot exceed 100 bytes in length. It is not recommended to use too long wildcard strings, as it may severely affect the performance of the LIKE operation.

MATCH/REGEXP/RLIKE and NMATCH/NOT REGEXP/NOT RLIKE conditions use regular expressions for matching, with the following rules:

- Supports POSIX regular expressions; see [Regular Expression Filtering](./01-query.md#regular-expression-filtering) for details.
- When MATCH matches a regular expression, it returns TRUE. When NMATCH does not match a regular expression, it returns TRUE.
- `RLIKE` is a synonym of `REGEXP`, supported since v3.4.5.0, and shares the implementation of `MATCH`. If either operand is `NULL`, the result is `NULL`, and so is `NOT RLIKE`. The operator form has no `match_type`; use [REGEXP_LIKE](./03-function/03-string.md#regexp_like) for case-insensitive and other options.
- `RLIKE` is a keyword, but `rlike` can still be used unquoted as a database, table, column or tag name. The one exception is a column alias without `AS` that directly follows an expression: `SELECT c rlike FROM t` is parsed as the operator and fails with a syntax error. Write `AS rlike` or `` `rlike` `` instead.
- The result type is `BOOL` and is displayed as `true` / `false`, not `1` / `0` as in MySQL. Use `CAST(... AS INT)` when an integer is needed.
- Regular-expression filtering applies only to table names (`tbname`) and `BINARY` / `NCHAR` values. See [Regular Expression Filtering](./01-query.md#regular-expression-filtering).
- The length of the regular expression string cannot exceed 128 bytes. You can set and adjust the maximum allowed regular expression string length through the parameter maxRegexStringLen, which is a client configuration parameter and requires restarting the client to take effect.

## Logical Operators

| #   | **Operator** | **Supported Types** | **Description**                                                                 |
| --- | :----------: | ------------------- | ------------------------------------------------------------------------------- |
| 1   |     AND      | BOOL                | Logical AND, returns TRUE if both conditions are TRUE. Returns FALSE if any is FALSE |
| 2   |      OR      | BOOL                | Logical OR, returns TRUE if any condition is TRUE. Returns FALSE if both are FALSE |
| 3   |     NOT      | All types except `BLOB`, `MEDIUMBLOB`, `JSON` | Logical NOT: `NOT 0` returns 1, `NOT non-zero` returns 0, `NOT NULL` returns NULL. Arbitrary expression positions supported from `v3.4.5` |
| 4   |      !       | BOOL                | Symbolic form of `NOT`; `!expr` is `NOT expr` |
| 5   |     XOR      | BOOL / numeric      | Logical XOR, returns NULL if any operand is NULL; otherwise returns 1 for an odd number of nonzero operands and 0 for an even number |

`!` has the same precedence as unary `-` and is tighter than keyword `NOT`, so `!2 = 1` is evaluated as `(!2) = 1` while `NOT 2 = 1` is `NOT (2 = 1)`. `!!expr` applies `!` twice, and `!NULL` returns `NULL`. `!=` is a single "not equal" comparison operator and is not affected by `!`.

TDengine optimizes logical condition evaluation with short-circuiting, i.e., for AND, if the first condition is FALSE, it does not evaluate the second condition and directly returns FALSE; for OR, if the first condition is TRUE, it does not evaluate the second condition and directly returns TRUE. XOR does not short-circuit because every operand affects the result. Any nonzero, non-NULL operand is treated as TRUE. For example, `SELECT 1 XOR 1 XOR 1` returns `1`, and `SELECT 2 XOR 3` returns `0`.

`NOT expr` performs logical negation on any expression. The result type is BOOL and follows three-valued logic. String operands are parsed numerically before the truth test (same as `IS TRUE`): non-zero numeric strings such as `'1'`, `'2'`, `'-1'` are true, while `'0'`, `'abc'` and empty strings are false. NCHAR values are converted to the connection charset before parsing.

`NOT` has lower precedence than comparison and arithmetic operators, but higher than `AND` and `OR`, consistent with MySQL. For example, `NOT 1+1` is equivalent to `NOT (1+1)` and returns 0.

```sql
SELECT NOT 0;                 -- 1
SELECT NOT 10;                -- 0
SELECT NOT 'abc';             -- 1
SELECT NOT NOT c1 FROM t;     -- double negation
SELECT NOT c1 > 1 FROM t;     -- same as NOT (c1 > 1)
SELECT * FROM t WHERE NOT c1; -- arbitrary expression position
```

## Operator Precedence

The following table lists operators from the highest to the lowest precedence. Binary operators of the same precedence are left-associative.

| Precedence | Operator | Associativity |
| --- | --- | --- |
| 1 (highest) | `!`, `~`, unary `-`, unary `+` | Right-associative |
| 2 | `^` | Left-associative |
| 3 | `*`, `/`, `%` | Left-associative |
| 4 | `+`, `-` | Left-associative |
| 5 | `<<`, `>>` | Left-associative |
| 6 | `&` | Left-associative |
| 7 | `\|` | Left-associative |
| 8 | Comparison operators (`=`, `<>`, `<`, `<=`, `>`, `>=`, `LIKE`, `IN`, and so on) | - |
| 9 | `NOT` | - |
| 10 | `AND` | Left-associative |
| 11 | `XOR` | Left-associative |
| 12 (lowest) | `OR` | Left-associative |

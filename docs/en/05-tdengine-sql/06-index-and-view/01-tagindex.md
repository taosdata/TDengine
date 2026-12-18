---
sidebar_label: Tag Indices
title: Tag Indices
description: Create, drop, and view indexes on supertable tag columns
---

This section explains the indexing mechanism of TDengine. Prior to version 3.0.3.0 (exclusive), an index is created by default on the first column tag, but it does not support dynamically adding indexes to other columns. Starting from version 3.0.3.0, indexes can be dynamically added to other tag columns. The index automatically created on the first tag column is enabled by default in queries, and users cannot intervene in any way. Proper use of indexes can effectively improve query performance.

## Create Index

```sql
CREATE INDEX [IF NOT EXISTS] index_name ON tbl_name (tag_col_name);
```

- `index_name`: index name.
- `tbl_name`: supertable name.
- `tag_col_name`: name of the tag column to index; any tag column type is supported.

## Drop Index

```sql
DROP INDEX [IF EXISTS] [db_name.]index_name;
```

`index_name` is the name of an existing index, and `db_name` is the database that owns the index (the current database is used if omitted). If the index does not exist and `IF EXISTS` is not used, the command fails but does not affect other objects.

## View Indexes

Query existing indexes via the system table (you can add filter conditions to narrow the scope):

```sql
SELECT *
FROM information_schema.ins_indexes;
```

For column descriptions, see [INS_INDEXES](../09-system-info/01-meta.md#ins_indexes).

Or use `SHOW` to view indexes on a specified table:

```sql
SHOW INDEXES FROM tbl_name [FROM db_name];
SHOW INDEXES FROM [db_name.]tbl_name;
```

## Usage Instructions

1. Proper use of indexes can improve the efficiency of data filtering. Filtering operators that can be pushed down to a tag index currently include `=`, `>`, `>=`, `<`, `<=`, `IN`, `IS NULL`, and `IS NOT NULL`; comparison conditions support both `tag_col op constant` and the equivalent `constant op tag_col` form. Multiple indexable conditions combined with `AND` intersect their candidate child tables, so `BETWEEN` and paired range comparisons (such as `tag >= 2 AND tag <= 4`) can also use the index effectively; when some `AND` branches are not indexable, the remaining indexable branches still apply and the full tag condition performs the exact final filtering; `OR` uses the index only when every branch is indexable. Operators such as `!=`, `NOT IN`, `LIKE`, and `MATCH` do not use the tag index yet; query results are unchanged, but more child tables may be scanned.
2. Only one index can be created for a tag column, and an error will be reported if an index is created repeatedly.
3. Only one index can be created for a tag column at a time; it is not possible to create indexes for multiple tags simultaneously.
4. An index name must be unique within the database that owns the index (SMA indexes and tag indexes share the same namespace): even in the same database, the same index name cannot be used on different supertables, whereas different databases can have indexes with the same name. The full name of an index consists of the account, database, and index name (`account.db.index_name`), and this full name is unique throughout the system. In `information_schema.ins_indexes`, `index_name` shows the short index name and `db_name` shows the database that owns the index.
5. There is no limit to the number of indexes, but each additional index will increase the metadata in the system. Too many indexes can reduce the efficiency of metadata access and thus degrade the overall system performance. Therefore, please avoid adding unnecessary indexes.
6. Indexes cannot be created for ordinary and subtables.
7. It is not recommended to create an index for a tag column with few unique values, as the effect in such cases is minimal.
8. For a newly created supertable, an index name is automatically generated for the first column tag, following the rule: the name of that tag column + a 23-byte suffix. This can be viewed in the system table and can be dropped as needed, behaving the same as indexes on other column tags.

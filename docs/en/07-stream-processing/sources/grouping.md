---
title: "Trigger Groups and Hierarchical Rollups"
sidebar_position: 2
toc_max_heading_level: 4
---

One stream can calculate a separate result for every meter. `PARTITION BY` assigns readings to groups. Each group tracks its own progress, so one meter can have a completed report while another still waits for its next reading.

By default, each group writes to its own output subtable. If groups share a subtable, make sure that results at the same timestamp cannot overwrite each other. See [Result Tables and Output Subtables](../results/output-tables.md).

## Trigger Grouping

The following rules apply to local supertables. A regular table has a single input sequence.

| Trigger | Grouping options |
| --- | --- |
| `PERIOD`, standalone `SLIDING`, `INTERVAL`, `SESSION` | Group by subtable, tags, or a hierarchy. Omit grouping to evaluate all readings together. |
| `STATE_WINDOW`, `EVENT_WINDOW`, `COUNT_WINDOW` | Include `tbname` in `PARTITION BY` to keep each device's states, events, or counts separate. |
| Nested `WINDOW` | Apply [the rules for each layer](../triggers/nested.md). |

`PARTITION BY` accepts `tbname` and tags. You can list more than one. With `groupId, location`, readings belong to the same group only when both tag values match. You cannot group by ordinary data columns such as `current`.

```sql
[PARTITION BY group_expression [column_alias] [, ...]]
```

Grouping expressions can use tags, as in `PARTITION BY SUBSTR(location, 1, 2)`. Put an alias directly after the expression, as in `PARTITION BY groupId workshop`, without `AS`.

Use `ROLLUP BY` to aggregate along a path. It accepts one tag and cannot be combined with `PARTITION BY`.

```sql
[ROLLUP BY tag_name]
```

`ROLLUP BY` is intended for tag values that encode a hierarchy, for example `factory.workshop.line`. TDengine uses the fixed separator `.` to expand the string value of `tag_name` into all path prefixes from the root to the current node. Each prefix is an independent trigger group. For example, a tag value `A.B.C` is expanded into `A`, `A.B`, and `A.B.C`; data from that child table participates in all three groups. A parent rollup group includes data from child tables whose full path is the parent path itself or any descendant path.

Usage notes:

- `tag_name` must be a `VARCHAR` or `NCHAR` tag column on the trigger supertable or virtual supertable.
- `ROLLUP BY` supports `PERIOD`, `SLIDING`, `INTERVAL`, and `SESSION` triggers. It does not support state windows, event windows, or count windows.
- `FROM <table_name>` must be specified when using `ROLLUP BY`, even for `PERIOD` triggers.
- If the tag value is `NULL` or an empty string, no rollup group is generated and no trigger or computation occurs for that value.
- Tag values must not contain leading separators, trailing separators, repeated separators, empty path segments, control characters, or leading/trailing whitespace in a path segment. If an invalid path is detected, the stream enters the error state.
- The tag column referenced by `ROLLUP BY` cannot be modified, dropped, or renamed. Dropping a source child table does not drop output subtables that have already been generated.

## Average per meter or per workshop? {#meter-or-shop}

Suppose `groupId` identifies a workshop. Meters `d1` and `d2` both belong to workshop 1. During the 10:00 minute, `d1` reports 8 A and 12 A at seconds 10 and 40. Meter `d2` reports 40 A at second 20. Both then send a reading at 10:01:00.

| Report | Grouping | Result for the 10:00 minute |
| --- | --- | --- |
| Average current per machine | `PARTITION BY tbname` | Two rows. 10 A for `d1` and 40 A for `d2`. |
| Average across readings in each workshop | `PARTITION BY groupId` | One row for workshop 1. (8 + 12 + 40) ÷ 3 = 20 A. |
| Average across readings in the plant | Omit grouping | One row. This includes readings from any other workshops as well. |

For a workshop report, `%%1` is the current value of the first grouping item, `groupId`. Assume every meter has a workshop ID and the stream is running before these readings arrive. Filter by both workshop and time. A time filter alone would include other workshops.

```sql
CREATE STREAM shop_current_1m INTERVAL(1m)
  FROM meters PARTITION BY groupId INTO shop_report
  AS SELECT _twstart AS minute_start, AVG(current) AS avg_current
     FROM meters
     WHERE groupId = %%1 AND ts >= _twstart AND ts < _twend;
```

This average gives every reading the same weight. Averaging the two machine averages gives each machine equal weight and yields (10 + 40) ÷ 2 = 25 A. Check which average you need when machines report at different rates.

For a per-device report, `%%tbname` refers to one meter's subtable. A workshop group can contain many meters, so reading one subtable cannot give the workshop average.

Grouping also affects closing time. If only `d1` reports at 10:01:00, a per-meter stream keeps the 10:00 window for `d2` open. In a per-workshop stream, this reading advances event time for all of workshop 1.

<details>
<summary>Reproduce the 10 A, 40 A and 20 A results with two meters</summary>

Use an unused database name on a cluster with a running snode. The `meters` schema matches the quick start. This database keeps the example separate from any existing `test` data.

```sql
CREATE DATABASE stream_group_demo PRECISION 'ms' KEEP 3650;
USE stream_group_demo;

CREATE STABLE meters (ts TIMESTAMP, current FLOAT, voltage INT, phase FLOAT)
  TAGS (groupId INT, location BINARY(24));
CREATE TABLE d1 USING meters TAGS (1, 'A.Shop1.Line1');
CREATE TABLE d2 USING meters TAGS (1, 'A.Shop1.Line2');

CREATE STREAM device_current_1m INTERVAL(1m)
  FROM meters PARTITION BY tbname INTO device_report
  AS SELECT _twstart AS minute_start, AVG(current) AS avg_current
     FROM %%tbname
     WHERE ts >= _twstart AND ts < _twend;

CREATE STREAM shop_current_1m INTERVAL(1m)
  FROM meters PARTITION BY groupId INTO shop_report
  AS SELECT _twstart AS minute_start, AVG(current) AS avg_current
     FROM meters
     WHERE groupId = %%1 AND ts >= _twstart AND ts < _twend;

SELECT stream_name, status FROM information_schema.ins_streams
WHERE db_name = 'stream_group_demo';
```

Wait for both streams to show `Running`. Run these inserts once. Repeating a timestamp updates an existing sample.

```sql
INSERT INTO d1 VALUES ('2026-01-01 10:00:10', 8, 230, 0.4)
                      ('2026-01-01 10:00:40', 12, 235, 0.4);
INSERT INTO d2 VALUES ('2026-01-01 10:00:20', 40, 232, 0.4);
INSERT INTO d1 VALUES ('2026-01-01 10:01:00', 20, 240, 0.4);
INSERT INTO d2 VALUES ('2026-01-01 10:01:00', 22, 240, 0.4);
```

Query the two reports. If they are still empty, retry just the queries after the stream has delivered its results. The first table returns 10 A and 40 A per meter, and the second returns 20 A for the workshop.

```sql
SELECT tag_tbname, avg_current FROM device_report
WHERE minute_start = '2026-01-01 10:00:00' ORDER BY tag_tbname;

SELECT groupId, avg_current FROM shop_report
WHERE minute_start = '2026-01-01 10:00:00';
```

</details>

## Average current by location hierarchy

- The `location` tag of the `meters` supertable uses `.` to represent a location hierarchy. Compute the average current for each hierarchy node every hour. If a child table has `location = 'A.Shop1.Line1'`, its data participates in three groups: `A`, `A.Shop1`, and `A.Shop1.Line1`.

```sql
CREATE STREAM rollup_avg_current
  INTERVAL(1h)
  FROM meters
  ROLLUP BY location
  INTO rollup_avg
    OUTPUT_SUBTABLE(CONCAT(REPLACE(%%1, '.', '_'), '_avg'))
    TAGS (location VARCHAR(256) AS %%1, node_name VARCHAR(64) AS %%rollup_tag)
  AS
    SELECT
      _twstart AS hour_start,
      AVG(current) AS avg_current,
      _trollup_tbcount AS meter_count
    FROM %%trows;
```

Here `%%trows` contains the readings for this path and all its descendants. Filtering on `location = %%1` alone would miss the lines below a workshop.

For this separate hourly report, suppose the only readings in the hour are 8, 12 and 40 A. Meter `d1` is at `A.Shop1.Line1` and `d2` is at `A.Shop1.Line2`. Both report again at the next hour. The paths share the plant and workshop, giving four distinct groups.

![The first line reports 8 and 12 A and the second reports 40 A. The workshop and the plant each average all three readings to get 20 A.](../../assets/stream-rollup-groups.svg)

Use the full path to distinguish lines with the same name in different workshops.

```sql
SELECT tbname, location, node_name, meter_count, avg_current
FROM rollup_avg WHERE location = 'A.Shop1'
ORDER BY hour_start DESC LIMIT 1;
```

For this hour the workshop result goes to `A_Shop1_avg`. The full path `%%1` is `A.Shop1` and the last component `%%rollup_tag` is `Shop1`. The value of `meter_count` is 2 because two source tables contributed three readings.

Each path component in this example contains only letters and digits. `REPLACE` changes dots to underscores before forming the subtable name. If components can contain underscores, `A.B_C` and `A_B.C` produce the same name. In that case omit `OUTPUT_SUBTABLE` to generate names automatically and keep the `location` tag for queries.

[Full CREATE STREAM syntax](../reference/create-stream.md)

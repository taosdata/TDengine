---
slug: /data-ingest-and-delivery/data-ingestion/industrial/opc-change-reporting/
title: "OPC point change reporting"
description: "Configure per-point change reporting for OPC DA and OPC UA polling"
sidebar_label: Change reporting
pagination_label: Point change reporting
sidebar_position: 3
---

# OPC point change reporting {#opc-point-change-reporting}

taosX uses change reporting to reduce writes caused by repeated values or small fluctuations at OPC points. This feature applies to OPC DA polling and OPC UA Observe mode (`collect_mode=observe`), which reads variable values at a set interval.

UA Subscribe mode receives notifications from the server. In this mode, enabling change reporting for a variable point that is enabled for collection prevents the task from starting or causes an update that adds points to be rejected. Change reporting does not apply to alarms and events or object nodes.

## Key concepts {#understand-the-reporting-rules}

- **Collection and reporting**: Collection reads points at the interval configured for the task. Reporting sends selected samples downstream. Enabling change reporting does not change the polling interval.
- **Deadband and comparison baseline**: The deadband is the threshold for ordinary numeric changes. The baseline is the last reported value, not the previous reading.
- **Absolute and percentage deadbands**: An absolute deadband uses source units. A percentage deadband is a fraction of the engineering range width (upper limit minus lower limit), not of the last reported value.
- **Minimum reporting interval**: Limits how often ordinary numeric changes can trigger a report.
- **Maximum silent interval**: Lets a point report after a period of silence, even if the reading is unchanged.
- **Raw quality code and eligible samples**: The raw quality code is the status supplied by the source with a reading. A sample is eligible if it was read successfully and passes the task's existing collection checks, including quality filtering.

## Configure rules {#configure-rules}

Add the standalone columns below to the task's CSV point mapping as needed. Use the exact lowercase names without duplicates. The rule columns do not create TDengine columns or tags. For example, `tag::DOUBLE::exc_dev` remains a target tag and can coexist with the standalone `exc_dev` column.

The manual point entry form shows only the header fields of the first CSV in the task configuration. Adding points manually requires that CSV to be a writable file. If columns are missing, edit a copy of that point mapping, keeping the existing rows and adding a cell for each new column to every row. The new cells can be empty. Upload and save the edited copy as the task's first point mapping file before opening the form.

| Field | Value |
| --- | --- |
| `enable_change_reporting` | Set to `1` to enable. Set to `0`, leave empty, or omit to disable and ignore the other rule columns. The `enabled` column still controls whether the point is collected. |
| `span` | Engineering range width in source units. Use a positive, finite number. Required for percentage deadbands. |
| `exc_dev` | Nonnegative, finite absolute deadband. Do not set this together with `exc_dev_percent`. |
| `exc_dev_percent` | Percentage deadband. Enter a number from `0` to `100`. The threshold is `span × exc_dev_percent / 100`. |
| `exc_min` | Minimum reporting interval in seconds. Leave empty or set to `0` for no minimum. |
| `exc_max` | Maximum silent interval in seconds. Leave empty or set to `0` to disable. A nonzero value must be at least `exc_min`. |

taosX evaluates changes before `value_transform`. The deadband defaults to `0` when unspecified. Both intervals take integers from `0` to `9223372036`. Do not configure the same collected point as enabled on one row and disabled on another. If a point uses change reporting, only one row for that point may take part in collection across all input CSV files. For UA, equivalent NodeIds identify the same point.

For example, set `enable_change_reporting=1`, `span=50`, `exc_dev_percent=2`, `exc_min=5`, and `exc_max=600` on a pressure point. The resulting deadband is one source unit. See [OPC DA point mapping CSV](opc-da/01-point-mapping.md#point-change-reporting) and [OPC UA point mapping CSV](opc-ua/02-point-mapping.md#point-change-reporting) for complete examples.

## Which samples are reported {#which-samples-are-reported}

If a read returns no result for a point, taosX does not generate a sample or substitute a cached value. For results that are returned, only Good quality passes the quality filter with `contains_bad` off. With it on, Bad and Uncertain can also pass. All samples must still meet the task's other existing collection rules.

For points with change reporting enabled, apply the first matching rule below to each eligible sample. To check both intervals, measure the time between the completed reads of the last reported and current samples, not the difference in their source timestamps.

1. **First sample, recovery, or state change**: On the first eligible sample, the first eligible sample after reads recover, or a state change such as a change in raw quality code or Boolean value, report only the current sample. The deadband and minimum reporting interval do not apply.
2. **Ordinary numeric change**: Report the current sample if the value differs from the last reported value, the absolute difference meets or exceeds the deadband, and the minimum reporting interval has elapsed. The preceding sample may also be reported under the conditions below.
3. **Silent interval elapsed**: If the maximum silent interval is enabled and has elapsed by the time the current sample is read, report only that sample. Reaching the interval does not generate a sample on a timer.

**Reporting the preceding sample** happens only when an ordinary numeric change triggers a report. It sends an eligible numeric sample held from the immediately preceding poll before sending the current sample. The preceding sample must have been held after the minimum reporting interval elapsed, and the actual source timestamps of the last reported, preceding, and current samples must be strictly increasing at millisecond precision. If these conditions are not met, the collector does not look further back. The minimum reporting interval limits change triggers, not the spacing of the two samples sent together.

Samples that are never reported are neither stored nor passed to stream processing. If a task depends on every sample, sample counts, or small changes, adjust the deadband and intervals or leave change reporting off.

## Apply configuration changes {#apply-configuration-changes}

When editing an existing point's rule, keep its `tag_name` or `point_id`, save the CSV, and restart the task. When adding points with the `append` or `update` mode, each new point loads its own rule, and existing points keep their rules. The running updater periodically checks only the first CSV. Its first update can replace the combined startup point list with the list from that file.

In OPC UA `append` mode, changing a NodeId to an equivalent spelling adds an entry rather than replacing the old one. Even if the first CSV contains no duplicate, the update is rejected if the combined list contains multiple entries for the same point and any of them has change reporting enabled. The task continues with its existing points. Keep the existing IDs when adding other points. To change a NodeId's spelling, save the point list and restart the task.

If a connection interruption is confirmed while adding OPC UA points, each retained point with change reporting enabled may report one additional eligible sample after the update takes effect, even if its value is unchanged. This may happen after the first poll following reconnection.

Before enabling the feature, upgrade taosX, participating taosX-Agent instances, and the OPC plugin together. Before upgrading, resolve collection state conflicts in existing point lists, even if you do not plan to enable change reporting. If an existing CSV uses `enable_change_reporting` as a standalone custom column, rename it and update its references before upgrading. Before rolling back, remove the six standalone rule columns from the CSV and retain the original tags.

## Verify the reporting results {#verify-the-reporting-results}

Compare a point with change reporting enabled to a point with it disabled. Query their target tables and check the values, timestamps, and quality. Reports with the same timestamp primary key may overwrite existing rows without increasing the row count.

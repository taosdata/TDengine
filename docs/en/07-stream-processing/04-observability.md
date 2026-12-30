---
sidebar_label: Observability and Troubleshooting
title: Observability and Troubleshooting
description: Use system views to monitor stream latency, throughput, historical processing, and recalculation progress
unlisted: true
sidebar_class_name: hidden
---

Find the current page for each topic below, or browse the full [Stream Processing](index.md) chapter.

[Runtime Metrics](operations/metrics.md) · [Troubleshooting](operations/troubleshooting.md) · [Manual Recalculation](operations/manual-recalculation.md)

## View Overall Stream Status

[Runtime Metrics](operations/metrics.md#view-overall-stream-status)

## Drill Down into Tasks

[Runtime Metrics](operations/metrics.md#drill-down-into-tasks)

## Analyze Stream-Task Memory

[Runtime Metrics](operations/metrics.md#analyze-stream-task-memory)

## View Historical-Data Processing Progress

[Runtime Metrics](operations/metrics.md#view-historical-data-processing-progress)

## View Manual Recalculations

[Manual Recalculation](operations/manual-recalculation.md#view-manual-recalculations)

## Understand `NULL` and Zero Values

[Runtime Metrics](operations/metrics.md#understand-null-and-zero-values)

## Dropped Trigger Table

If `SHOW STREAMS` or `information_schema.ins_streams` shows `Failed` in `status` and `Stream trigger table was dropped` in `message`, compare the reported table name with the trigger table in the stream definition. If you drop the table while the stream is stopped, the stream stays `Stopped` without a new error. After `START STREAM`, check `status` and `message` again once the stream resumes reading and checks the original table.

A table recreated under the same name has a new UID. The original stream does not bind to it automatically. Save the definition with `SHOW CREATE STREAM`, verify the new schema, output table, and history backfill range, then use `DROP STREAM` to remove the old stream and recreate it from the saved definition.

## Recommended Troubleshooting Sequence

[Troubleshooting](operations/troubleshooting.md)

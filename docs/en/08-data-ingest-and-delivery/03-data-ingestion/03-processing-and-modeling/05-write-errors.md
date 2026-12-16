---
slug: /data-ingest-and-delivery/data-ingestion/processing-and-modeling/write-errors/
title: "Write errors and abnormal data"
description: "Write errors and abnormal data"
sidebar_label: Write errors
---

import WriteErrorOptions from '../../_partials/_write-error-options.mdx';

# Write errors and abnormal data {#write-errors-and-abnormal-data}

When ingested data cannot be processed normally, locate the parsing, mapping, or write error before choosing an error policy. This page explains error actions, cache and archive settings, verification, and reingestion.

Where to operate: data ingestion tasks supporting error handling configuration → Error Handling Policy. Check logs and archives on the task execution host and target queries on the target cluster.

:::warning

Error handling determines what happens to data outside requirements: preserve diagnostic samples, discard it, fail the task, or cache and retry in specific cases. A running task does not mean every record was written. Before configuration, the data owner must confirm acceptable data loss and change scope. Do not choose discarding merely to eliminate task errors.

:::

## 1. Distinguish four data categories first {#distinguish-four-data-categories-first}

| Name | Purpose | What it cannot replace |
| --- | --- | --- |
| Error archive | Saves error reasons and data samples for diagnosing parsing, mapping, or write issues. | Not a complete copy of all failed records or a database backup. |
| Target error cache | Retains data awaiting rewriting during supported target connection errors and rewrites it when recovery conditions are met. | Cannot recover data never read from the source or replace source retention. |
| Raw data retention | Original input retention provided by some connectors. | Not available for every source; does not imply task checkpoints or automatic reingestion. |
| Backup | Preserves recoverable data and related information through a backup mechanism. | Do not use the `taosx archive` inspection command to restore a database. |

Within one archive file, only samples from the first failed batch are retained for each failure reason. Estimate impact using task error statistics, source records, and target queries together. Archive row count is not total failed row count.

These policies handle only errors that actually reach the corresponding error handling stage. They do not automatically preserve every input producing no output. For example, some JSON syntax errors and [UDT evaluation failures](02-parsing.md#split-three-phase-voltage-into-rows) may be logged and skipped. Empty filter evaluation results may also suppress output. [Type conversion](04-modeling-and-mapping.md#check-time-and-types) may retain a record but produce nulls. Configured archiving does not mean these original messages were preserved. Locate whether the issue is parsing, filtering, or target writing first, then check actual logs, archives, and rereadable source ranges.

## 2. Choose write error policies by error {#choose-write-error-policies-by-error}

Inspect the policies actually provided by this connector in task configuration. Not every error supports every option.

<WriteErrorOptions sectionNumber={2} startNumber={0} />

:::warning

According to the [v3.4.4.2 release notes](../../../17-release-history/01-notes/3.4.4.2.md), when the target TDengine TSDB runs out of disk space during a write, the write task fails directly instead of archiving or discarding the data and continuing. Selecting archive or discard cannot keep the task running through this failure. Resolve the target disk-space issue first, then resume the original task and check the affected scope. For older versions, confirm whether the delivered version includes this change.

:::

## 3. Verify in a separate test task {#verify-in-a-separate-test-task}

1. First ingest one normal message following [Target table modeling and field mapping](04-modeling-and-mapping.md), and save the baseline.
2. Choose one authorized error type to test, such as a missing primary timestamp. Explicitly set it to archive, not to substitute the current time, and record archive configuration.
3. Send a message without a time field to the test source, then a normal message with recognizable time and value.
4. Inspect task logs and error archives to confirm that the cause is the time field. Query the target to confirm that the abnormal input was not written with an incorrect business time and the normal message follows the selected policy.
5. Correct input or mapping, then send a new test time to confirm writing has recovered.

Do not verify documentation examples by shutting down target services or filling disks. Such failure drills require a separate environment and change authorization.

## 4. Locate and inspect error archives {#locate-and-inspect-error-archives}

First run `SHOW XNODE TASKS;` and `SHOW XNODE JOBS;` in the taosExplorer Data Browser or taos CLI and record the task, subtasks, and execution nodes. Check configuration and logs on the actual taosX execution host. The default archive directory is `${data_dir}/tasks/<task ID>/<subtask ID>/archived/`, with target error cache in sibling `cache/`. If paths were customized, use the actual configuration.

For stable files or controlled copies, inspect summaries first, then a few samples:

```shell
taosx archive --limit 0 "<error archive file path>"
taosx archive --limit 5 "<error archive file path>"
```

`--limit` is the maximum sample rows printed to the terminal per input file, default 20. `0` disables sample printing only; it does not skip file reading. Use `-o` only to extract standard Parquet data fragments. It takes an output directory; paths after it are input files, not a second output directory.

:::warning

For Windows PowerShell and Linux Bash path examples, overwrite hazards, and multiple-file instructions, see [Logs and performance](../../08-operations/03-logs-and-performance.md). When reading caches, do not move or delete original files, or data awaiting rewriting may be damaged.

:::

## 5. Verify with logs, statistics, and target results together {#verify-with-logs-statistics-and-target-results-together}

Record the task ID, run start, and error time window. For metrics, follow [Logs and performance](../../08-operations/03-logs-and-performance.md) to confirm the monitoring cluster and database written by taosKeeper, then query the same task and interval through Grafana, the taosExplorer Data Browser, or taos CLI. Configured reporting does not establish usable metrics.

Assess impact using error changes, archive reasons, recognizable source samples, and target time windows together. Task counters may reset after restart, and cumulative writes do not represent unique target rows. Only correct expected target records, values, and tags confirm an effective fix.

## 6. Troubleshooting and reingestion {#troubleshooting-and-reingestion}

| Symptom | Next step |
| --- | --- |
| Logged errors without archives | Check whether archiving is selected for this error, whether it is sampled, and the execution node, directory, permissions, and space. |
| Far fewer archived rows than errors | Consider same-reason sampling first. Check impact against statistics and source/target records; do not conclude that only a little data was lost. |
| Backlog remains after connection recovery | Check that cache files remain, then rewriting errors and target permissions, then target time ranges. |
| Archive or cache writing fails | Check space, permissions, and their own failure policies. Do not simply delete directories or broaden permissions and retry. |

Save configuration and diagnostic state before stopping the task. After recovering the original task, verify new data and the range awaiting rewriting. Archived or discarded records are not guaranteed to recover automatically. Correct the root cause first, then plan bounded rereading or reingestion based on source retention. Reingestion may overlap written data; check primary keys and update semantics.

## 7. Limitations {#limitations}

Error archiving, target caching, and taosX-Agent store-and-forward are three different mechanisms. Do not apply message ingestion policies to all migration, publishing, or industrial collection tasks. Maintain archive capacity, retention, and failure policies as well. Zero retention or space settings use defaults; zero does not enable unlimited retention.

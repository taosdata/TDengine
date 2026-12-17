---
slug: /data-ingest-and-delivery/quick-start/no-data/
title: "No data on first ingestion"
description: "No data on first ingestion"
sidebar_label: No data on first ingestion
---

import Link from '@docusaurus/Link';

# No data on first ingestion {#no-data-on-first-ingestion}

If the target query does not return expected records after quick-start configuration, use one known record to locate the problem following this page. For managed tasks, start with the task list, task activities, and preview in taosExplorer. For independent CLI migration, start with the command exit code and execution output.

Run verification SQL in the target cluster's Data Browser or taos CLI. Check source data with the corresponding source system tools. Permissions to view tasks, logs, and target data are required. Ask the source system administrator to assist with source checks if needed.

:::warning

Do not recreate tasks or clean data directories before troubleshooting.

:::

## 1. Identify the expected data {#identify-the-expected-data}

Narrow verification to one message, one point, or a known existing historical range. Record the source identifier, timestamp, expected value, target database, and child table name. Without these, “not received” cannot be distinguished from “query conditions do not match.”

For managed tasks, first confirm that the Xnode is online and the task has started. Run the following SQL in the cluster managing the task and use the task identifier to check the corresponding records:

```sql
SHOW XNODES;
SHOW XNODE TASKS;
SHOW XNODE JOBS;
```

An independently executed `taosx run` does not use these lists as evidence of operation. Preserve its exit code and complete execution output, and check source and target addresses and the selected time range. Historical migration does not track new data after a normal exit.

These outputs and task configuration may contain sensitive information. View them only in an authorized environment and redact them before sharing as described in [Diagnostic packages and support tickets](../08-operations/09-diagnostics.md).

## 2. Perform a minimal recheck {#perform-a-minimal-recheck}

Check in order. Resolve the first stage that differs from expectations before continuing:

1. **Source**: confirm that the message reached the configured topic, the OPC UA test point has a readable value and source timestamp, or records exist in the historical range selected for PI or the CLI. A sample in the parsing box does not automatically become a source message.
2. **Execution location**: for managed tasks, confirm the actual Xnode and Agent; for the CLI, confirm the command host. Check network access, plugins, and dependencies on the actual reading host. Connectivity from the browser host is not a substitute.
3. **Reading**: check running state, the actual execution identity's source permissions, and consumer position, point filters, or historical range. Use this task's actual configuration for existing Kafka group positions, PI service identity, and the CLI source DSN.
4. **Processing**: where previews are available, use the same source record to check parsing, filtering, and mapping. Confirm that the record was not filtered out and that its timestamp type and target table name are correct. For PI, check the uploaded model. For the CLI, check the selected supertable and migration parameters.
5. **Writing and querying**: check write errors and the saved error handling policy. Then connect to the actual target cluster and query the corresponding database, child table, and time window. Check time precision, time zone, and retention. Do not overwrite the current task's policy with new-task defaults.

<Link id="3-检查影响验收的配置" />
<Link id="4-判断问题是否已解决" />
<Link id="5-五个常见症状的分流" />

## 3. Verify again after the fix {#verify-again-after-the-fix}

:::tip

After the fix, send a Kafka message with a new timestamp, change the authorized OPC UA test point again, or recheck the selected historical range for PI or the CLI. If necessary, choose another test interval with a source baseline. The target query must return the correct identifier, time, and value. For PI, also check status and record count; for the CLI, also check schema and range boundaries. Connectivity, a running task, an online Agent, or successful table creation alone cannot replace data verification.

:::

If the cause is still unknown, collect complete evidence for the same record following the [Stage-by-stage diagnostic steps](../08-operations/02-health-and-no-data.md#procedure-for-one-missing-data-investigation). For tasks that cannot recover after a stop, see [Restarts, checkpoints, and store-and-forward](../08-operations/04-restart-and-recovery.md).

For source-specific identities, reading start positions, and limitations, find the guide in the [Connector selection matrix](../03-data-ingestion/01-connector-matrix.md). For more troubleshooting, see [Troubleshooting by symptom](../08-operations/06-troubleshooting.md).

---
slug: /data-ingest-and-delivery/operations/
title: "Task operations and troubleshooting"
description: "Task operations and troubleshooting"
sidebar_label: Operations and troubleshooting
---

# Task operations and troubleshooting {#task-operations-and-troubleshooting}

:::info

This chapter covers daily task operations, health assessment, logs and performance, restart recovery, tuning, symptom-based troubleshooting, error codes, upgrade and rollback, and diagnostic handover. It is the entry point for on-call inspections and incident response. Start routine inspections on page 01, failures with the entry table on page 06, and support ticket preparation on page 09.

:::

Where to operate: taosExplorer, including task management and the Data Browser; taos CLI; logs and service management on execution nodes and agent hosts; the monitoring cluster and Grafana.

:::tip

Record objects, locations, and failure times first, then collect evidence along service → task → source reads → processing and writes → target data. A running task does not establish complete data. Do not make restarts, consumer group changes, or cache deletion default troubleshooting steps.

:::

- [Daily operations](01-daily-operations.md): inspection, start/stop, changes, and task import/export.
- [Health assessment and missing-data investigation](02-health-and-no-data.md): layered checks and identifiable sample verification.
- [Logs and performance](03-logs-and-performance.md): log paths, Grafana/SQL metrics, and error archives.
- [Restarts, checkpoints, and store-and-forward](04-restart-and-recovery.md): preserve progress, caches, and interruption windows.
- [Tuning and resource control](05-tuning-and-resources.md): baselines, parameter changes, resource budgets, and raw-data retention.
- [Troubleshooting by symptom](06-troubleshooting.md): ordered checks starting from observable symptoms.
- [Error codes and log keywords](07-errors-and-keywords.md): locate logs, choose investigation directions, and verify fixes.
- [Upgrade, rollback, and verification](08-upgrade-and-rollback.md): preparation, version checks, and data verification.
- [Diagnostic packages and support tickets](09-diagnostics.md): manual collection, redaction, packaging, and pre-delivery checks.

For initial deployment, see [Deployment and security](../07-deployment-and-security/index.md). For database recovery, see [Backup and restore](../06-backup-and-restore/index.md). For syntax and metric definitions, see [Technical reference](../09-reference/index.md).

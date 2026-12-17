---
slug: /data-ingest-and-delivery/data-ingestion/scenarios/
title: "Combined Scenarios"
description: "Combined Scenarios"
sidebar_label: Combined Scenarios
---

# Combined Scenarios {#combined-scenarios}

:::note

This section provides two implementation paths: PI historical continuity and InfluxDB business cutover. Both start with single-link verification and complete cutover within defined business boundaries. Source, collection, and application owners must jointly confirm the model, handoff window, and rollback conditions for either path. A task showing completion does not mean verification has passed.

:::

Combined scenarios coordinate multiple tasks, devices, or applications; they are not new connectors.

- [PI Historical Backfill and WinCC Real-Time Ingestion](01-pi-wincc.md): Keep table, time, quality, and point semantics consistent between historical and new data.
- [InfluxDB 1.x Business Cutover](02-influxdb-cutover.md): Protect incremental data, backfill history, and verify data and queries before cutover.

:::warning

Migration verification must at least check data correctness, whether failure windows can be explained, whether application queries pass, and whether rollback conditions are clear. Do not stop the old system before verification passes.

:::

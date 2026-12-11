---
slug: /data-ingest-and-delivery/data-ingestion/processing-and-modeling/
title: "Data processing and modeling"
description: "Data processing and modeling"
sidebar_label: Processing and modeling
---

# Data processing and modeling {#data-processing-and-modeling}

:::info

This section explains message ingestion processing in the order of sample previews, parsing, field processing, target mapping, and write errors. Each page requires verification with small samples first.

:::

For migration between TDengine instances, see [Migration and synchronization](../../04-migration-and-sync/index.md).

Where to operate: configuration pages for data ingestion tasks supporting Payload parsing. Prepare target tables and verify ingestion in the taosExplorer Data Browser or taos CLI.

| Page | Task |
| --- | --- |
| [Samples and previews](01-samples-and-preview.md) | Prepare normal and abnormal samples, and distinguish successful preview from actual ingestion. |
| [Parsing (JSON, Regex, UDT)](02-parsing.md) | Choose a parser for the message format and check output fields and types. |
| [Extraction, splitting, filtering, and transformation](03-extract-filter-transform.md) | Process fields step by step and verify records that should be retained or excluded. |
| [Target table modeling and field mapping](04-modeling-and-mapping.md) | Define times, values, tags, and child tables, and check target schemas. |
| [Write errors and abnormal data](05-write-errors.md) | Choose an error policy, inspect diagnostic samples, and plan reingestion. |

For a first task, establish the path using [Write your first record from Kafka](../../02-quick-start/01-kafka.md), then add rules one at a time following this section.

For logs, metrics, and archives of running tasks, see [Logs and performance](../../08-operations/03-logs-and-performance.md).

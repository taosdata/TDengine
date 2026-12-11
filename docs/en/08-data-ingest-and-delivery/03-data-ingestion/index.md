---
slug: /data-ingest-and-delivery/data-ingestion/
title: "Data ingestion"
description: "Data ingestion"
sidebar_label: Data ingestion
---
# Data ingestion {#data-ingestion}

This chapter describes ingesting external system data into TDengine TSDB through taosX: the common ingestion workflow, data processing and modeling, and operating guides for message queues, databases, industrial systems, and file import.

:::tip

For a first ingestion task, start with Connector selection matrix and Common ingestion workflow, then read Data processing and modeling if parsing or modeling is needed.

:::

Find the specific guide by data source. For first ingestion, verify just one topic, point, query window, or small file. Each connector page provides minimal operating steps, key configuration, result checks, and boundaries. Read as needed; there is no need to read every source guide.

:::info

taosX data ingestion connectors connect to message queues, databases, and industrial gateways. They are not TDengine TSDB language connectors (C/C++, Java, and others). Do not confuse the two concepts.

:::

- [Connector selection matrix](01-connector-matrix.md)
- [Common ingestion workflow](02-common-workflow.md)
- [Data processing and modeling](03-processing-and-modeling/index.md): sample previews, message parsing, field processing, target mapping, and write errors.
- [Message queues](04-messages/index.md): Kafka, Pulsar, MQTT, Sparkplug B.
- [Databases](05-databases/index.md): relational databases, MongoDB, InfluxDB, OpenTSDB, and DM8 version boundaries.
- [Industrial data collection](06-industrial/index.md): OPC, PI, industrial historians, and gateway integrations explaining taosX's scope.
- [File import](07-files/index.md): CSV, ORC, Parquet.
- [Combined scenarios](08-scenarios/index.md): historical and real-time continuation and business cutover.

For no data, lag, or write errors in ingestion tasks, see [Daily operations](../08-operations/01-daily-operations.md).

:::note

Publishing to external systems, synchronizing from TDengine, export, and backup and restore are outside this chapter's ingestion scope.

:::

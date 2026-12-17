---
slug: /data-ingest-and-delivery/quick-start/
title: "Quick start"
description: "Quick start"
sidebar_label: Quick start
---

# Quick start {#quick-start}

This chapter uses small test data sets to complete an ingestion or migration and checks results with target queries. Choose one example for an available data source; there is no need to complete them all in order. After the first verification passes, expand the scope using the corresponding full guide.

- [Write your first record from Kafka](01-kafka.md): send two temperature messages, configure JSON parsing and table mapping, and verify the initial write and continuous consumption.
- [Collect your first OPC UA point](02-opc-ua.md): poll one numeric point, then change its value and check the target value and source timestamp.
- [Backfill a historical range from PI](03-pi-backfill.md): read one minute of a Point's archive and check time, values, status, and record count.
- [Migrate a time range with the CLI](04-cli-migration.md): prepare two test databases, migrate one minute of history, and verify start and end boundaries.
- [No data on first ingestion](05-no-data.md): if example records are missing, locate the issue in source, execution location, reading, processing, writing, and querying, in that order.

Before starting, confirm permission to operate on source test objects and the target test database. If an example name is already in use, choose a new name and update configuration and queries together. Each example identifies the actual execution host, required permissions, and verification criteria. Browser connectivity checks and previews do not replace target queries.

For MQTT or CSV data, go directly to [MQTT](../03-data-ingestion/04-messages/03-mqtt.md) or [CSV](../03-data-ingestion/07-files/01-csv.md). For other sources, use the [Connector selection matrix](../03-data-ingestion/01-connector-matrix.md).

---
slug: /data-ingest-and-delivery/data-ingestion/databases/
title: "Databases"
description: "Databases"
sidebar_label: Databases
---

# Databases {#databases}

This group contains connection guides for eight database sources. The table below lists what to confirm first for each.

Entry point: taosExplorer → Data In, then select the corresponding database connector.

:::info

Database ingestion reads selected objects and query ranges; it does not replicate the entire source system. Start with a small window that can be queried independently at the source, then verify the target model and data.

:::

| Source | Guide | Confirm first |
| --- | --- | --- |
| MySQL | [MySQL](02-mysql.md) | SQL template, character set, session SQL modes, and time column. |
| Oracle | [Oracle](03-oracle.md) | Service identifier, client dependencies, date expressions, and execution schedule. |
| DM8 | [Dameng DM8](04-dm8.md) | Confirm matching delivery first, then configure and verify using the conditional steps. |
| PostgreSQL | [PostgreSQL](05-postgresql.md) | Schema, time types, time zone, and SSL. |
| SQL Server | [SQL Server](06-sql-server.md) | Time types, instance address, and certificate verification. |
| MongoDB | [MongoDB](07-mongodb.md) | Authentication database, collections, BSON time types, and query templates. |
| InfluxDB | [InfluxDB](08-influxdb.md) | Source version, authentication, Bucket/Measurement, and nanosecond precision. |
| OpenTSDB | [OpenTSDB](09-opentsdb.md) | Metric, time range, and millisecond precision. |

:::note

For MySQL, Oracle, PostgreSQL, and SQL Server window queries, read [Common Relational Database Rules](01-relational-rules.md) first. MongoDB does not use SQL templates. InfluxDB and OpenTSDB also have different source objects and modeling; do not mechanically apply relational database tutorials to them.

:::

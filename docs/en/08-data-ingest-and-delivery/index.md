---
slug: /data-ingest-and-delivery/
title: "Data ingestion and publishing"
description: "Data ingestion and publishing"
sidebar_label: Data Ingestion and Delivery
---

# Data ingestion and publishing {#data-ingestion-and-publishing}

taosX is the data integration component of TDengine TSDB Enterprise. It transfers data between external systems, TDengine TSDB clusters, and files in different formats. During ingestion, taosX performs parsing, transformation, and target table mapping. taosd stores and queries the data. taosX handles only data transfer, not database storage.

By task type, taosX is used to ingest external data sources, migrate and synchronize between TDengine TSDB clusters, publish data to external systems or export it to files, and perform logical backup and restore of databases and tables.

:::info

Continuously running tasks execute in the taosX background service and are configured and managed in taosExplorer. Independent, one-time tasks run through the taosX command line.

:::

For a first deployment, read Product overview, then use a Quick start example to verify ingestion.

If the data source is already known, find its guide in the Connector selection matrix. For parsing and target table configuration, see Section 8.3.3; for migration/synchronization and publishing/export, see Sections 8.4 and 8.5; for backup/restore and deployment security, see Sections 8.6 and 8.7. For routine inspections and troubleshooting, see Section 8.8. For commands, configuration, metrics, and compatibility, see Section 8.9.

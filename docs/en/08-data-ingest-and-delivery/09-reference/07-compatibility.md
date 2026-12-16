---
slug: /data-ingest-and-delivery/reference/compatibility/
title: "Compatibility Matrix"
description: "Compatibility Matrix"
sidebar_label: Compatibility Scope
---

# Compatibility Matrix {#compatibility-matrix}

The taosX compatibility matrix provides dependency and source-version checks by runtime mode, platform prerequisites, and data direction for selection and delivery review. It is not a list of verified third-party combinations. Interpret `+`, ranges, and individual examples together with product release notes and delivery packages.

Where to operate: target package and plugin inventory, source system version information, connector guides, and actual deployment verification.

:::note

This page distinguishes runtime modes, platform prerequisites, and version conditions. An existing connector does not mean every source version, operating system, and architecture is supported. For the formal operating system distribution and architecture scope, use [Supported Platforms](../../12-operations-and-tooling/05-supported-platforms.md) and the delivery package.

:::

## 1. Components and Runtime Modes {#components-and-runtime-modes}

| Object | Scope | Production prerequisites |
| --- | --- | --- |
| taosX service | Enterprise data task service; Windows/Linux according to the package | Xnode registration, plugins and dependencies, source/target permissions, and data verification |
| taosX CLI | Separate purposes for `run`, `serve`, `privileges`, and `archive` | Use help for the target version. A service connector does not imply support for all CLI combinations |
| taosX-Agent | Windows/Linux according to the package; connectors may have further restrictions | Same version as the connected taosX; plugins, source dependencies, and service identity ready |
| Xnode DSN protection | Linux; not supported on Windows | Aligned component versions, shared keys, and coordinated maintenance restarts |
| OpenAPI JSON | taosX `/api-doc/openapi.json` | A readable JSON definition does not make every route a stable external contract; Swagger UI depends on build conditions |
| Resource budgets | Independent budgets for taosX and taosX-Agent | Linux features such as cgroup and nice do not extend to Windows; soft budgets are not hard resource isolation |

## 2. Choose Guides by Data Direction {#choose-guides-by-data-direction}

First determine where data comes from and where it goes. Use [Find Parameters by Connector and Direction](03-dsn-and-parameters.md#find-parameters-by-connector-and-direction) to open the relevant procedure guide, then check platforms, dependencies, and source versions here. When a product can be both a source and a target, configure read and publishing parameters, permissions, and recovery methods separately. One working direction does not mean source and target can be swapped arbitrarily.

Relational database publishing supports MySQL v5.6, v5.7, v8.0+, PostgreSQL v12+, and SQL Server 2016+ as targets; do not apply the read-source version ranges below. Use an Enterprise taosX release that supports this capability. Execution through taosX-Agent or `VIA` is unsupported. See [MySQL Publishing](../05-publishing-and-export/06-mysql-publishing.md), [PostgreSQL Publishing](../05-publishing-and-export/07-postgresql-publishing.md), and [SQL Server Publishing](../05-publishing-and-export/08-sql-server-publishing.md).

For backup and restore, first use [Backup and Restore](../06-backup-and-restore/index.md) to distinguish incremental backups, query-based table backups, and other tools, then open the corresponding operations tutorial. Directories residing on the execution host or using `local:` do not necessarily share material formats, restore scopes, or time options.

These indexes locate guides; they are not cross-platform certification tables. Confirm each item in the table below and the corresponding guide for the specified package, platform, taosX-Agent, and authentication conditions. Verify data results and recovery boundaries separately for each direction.

## 3. Check Platforms and Dependencies by Source {#check-platforms-and-dependencies-by-source}

| Source or feature | Platform and execution conditions | Guide |
| --- | --- | --- |
| Kafka | Matching package, Broker networking and authentication; Kerberos requires its own runtime environment and keytab | [Kafka](../03-data-ingestion/04-messages/01-kafka.md) |
| Pulsar and Tuya, MQTT, Sparkplug B | Their respective protocols, security, and task configuration; parameters are not interchangeable | [Message Queues](../03-data-ingestion/04-messages/index.md) |
| OPC UA | Matching OPC plugin on the actual collection host; check certificates, points, and security modes. Check alarms and events independently | [OPC UA](../03-data-ingestion/06-industrial/opc-ua/index.md), [OPC UA Alarms and Events](../03-data-ingestion/06-industrial/opc-ua/06-alarms-and-events.md) |
| OPC DA | Windows collection host, COM/DCOM, and source permissions | [OPC DA](../03-data-ingestion/06-industrial/opc-da/index.md) |
| PI | Windows collection host, PI AF Client 2018+, .NET Framework 4.8+; configure historical and real-time modes separately | [PI](../03-data-ingestion/06-industrial/03-pi/index.md) |
| AVEVA, KingHistorian, pSpace | Corresponding plugins, source interfaces, and runtime limits; a PI environment is not a substitute | [Industrial Data Collection](../03-data-ingestion/06-industrial/index.md) |
| MySQL, Oracle, PostgreSQL, SQL Server, MongoDB | Check source version, driver/client, field types, and read method; also check native dependencies for Oracle and other applicable sources | [Databases](../03-data-ingestion/05-databases/index.md) |
| DM8 | Confirm matching delivery and actual entry points; provide configuration and verification under the applicable conditions, not as the main quick path | [Dameng DM8](../03-data-ingestion/05-databases/04-dm8.md) |
| InfluxDB, OpenTSDB | Check actual source version, query interface, time, and field restrictions | [InfluxDB](../03-data-ingestion/05-databases/08-influxdb.md), [OpenTSDB](../03-data-ingestion/05-databases/09-opentsdb.md) |
| CSV, ORC, Parquet | Check read formats, types, paths, and `taosx run`/graphical entry points separately. Export is not a general guarantee of an inverse import process | [File Import](../03-data-ingestion/07-files/index.md), [Publishing and Export](../05-publishing-and-export/index.md) |
| Kepware, Neuron | Kepware can connect over OPC UA. The corresponding Neuron link goes through eKuiper to taosAdapter and is not a taosX connector | [Industrial Gateways](../03-data-ingestion/06-industrial/07-gateways.md) |

This matrix is not a list of verified third-party version combinations. For source combinations without published version evidence, confirm delivery support first, then verify a scoped sample. A successful example connection does not prove every type in the entire major version works.

## 4. Source Versions and Verification Boundaries {#source-versions-and-verification-boundaries}

:::warning

The table below preserves source versions from existing website compatibility statements for selection and delivery review. Do not expand them into certification of all platform, driver, authentication, and data-type combinations. Use `+`, ranges, or individual examples with actual product release notes and delivery packages. A single-link verification in this manual does not automatically expand or narrow formal support.

:::

| Source | Versions in existing statements | Checks before use |
| --- | --- | --- |
| PI System | PI AF Server v2.10.9.593 or later | Confirm AF Server version, collection-side AF Client/SDK, runtime identity, and historical/real-time modes separately. The server version does not replace client dependencies |
| AVEVA Historian | AVEVA Historian 2020 RS SP1 | Actual source build, query interface, and selected History/Live mode. For TLS identity, Live tags, and historical time-zone boundaries, see [AVEVA Historian](../03-data-ingestion/06-industrial/04-aveva.md) |
| OPC DA | Matrikon OPC v1.7.2.7433 | A listed server version, not a Matrikon-only restriction. Verify COM/DCOM, bitness, and point types for other vendors |
| OPC UA | Kepware KEPServerEx v6.5 | A listed server combination; does not imply identical security policies, vendor extensions, or event types |
| MQTT | EMQX v3.0.0–v5.7.1; HiveMQ v4.0.0–v4.31.0; Mosquitto v1.4.4–v2.0.18 | Distinguish Broker product versions from MQTT protocol versions. Verify sessions, shared subscriptions, TLS, and QoS separately |
| Kafka | Originally stated as `2.11 ~ 3.8.0`; the lower bound requires clarification | Do not reinterpret the ambiguous `2.11` as a minimum Kafka version or Scala version. Confirm the exact Broker version before selection. The isolated v3.9.1 quick-start exercise does not automatically extend formal support |
| InfluxDB | v1.7, v1.8, v2.0–v2.7 | Authentication and DBRP differ between the two major versions. Do not infer InfluxDB v3 support |
| OpenTSDB | v2.4.1 | HTTP query interface, backend data, and time precision |
| MySQL | v5.6, v5.7, v8.0+ | Driver, character set, SQL mode, and TLS. Other databases compatible with the MySQL protocol are not the same support combination |
| Oracle | 11g, 12c, 19c | OCI client and bitness, service identifier, source fields, and scheduled delivery entry point. Verify scheduled and continuous modes separately |
| PostgreSQL | v15.0+ | Actual service major version, SSL, time columns, and special types. `+` does not replace future-version certification |
| SQL Server | 2012, 2022 | Actual instance, authentication, TLS, and date types. Does not automatically cover every release between them |
| MongoDB | v3.6+ | Service version, authentication, collection types, and Date/Timestamp. This connector uses query windows, not Change Streams |
| Sparkplug B | Sparkplug B v3.0 | Protocol specification, not a Broker product version. Check Birth, alias, DATA types, and device implementation separately. For missing-type limitations, see [Sparkplug B](../03-data-ingestion/04-messages/04-sparkplug-b.md) |
| KingHistorian, Pulsar, Pulsar-Tuya, pSpace | No exact source versions in the original statement | Obtain actual versions from source administrators and confirm against plugins and delivery support; not support for arbitrary versions |
| CSV | Not distinguished by service version | Encoding, format, field types, paths, and execution method |
| TDengine query | Original statement lists v2.4+, v3.0+ | Confirm the specific source/target version combination, legacy client libraries, schema, and time boundaries. Not universal interoperability among all later versions |
| TDengine TMQ | Original statement lists v3.0+ | Check source subscription capabilities, snapshots, deletes, and target versions separately; not a cross-version support matrix. Disabling the delete option does not guarantee protection from target deletions; see [Delete propagation limits](../04-migration-and-sync/02-tmq-sync.md#tmq-delete-boundary) |
| Dameng DM8 | Feature entry points and evaluation materials retained; delivery for the target version still requires confirmation | Do not treat it as the same support conclusion as confirmed sources. See [Dameng DM8](../03-data-ingestion/05-databases/04-dm8.md) |

Source product version ranges, collection platforms, package delivery, and actual verification are four different dimensions. After obtaining support confirmation, record a complete combination using the method below. If version wording is ambiguous, clarify it first. Do not use guessed numbers for production selection.

## 5. TDengine Versions and Recovery {#tdengine-versions-and-recovery}

| Scenario | Version boundaries and checks |
| --- | --- |
| Query migration | Distinguish legacy sources from v3 sources and check fields, precision, tags, and time boundaries. Do not directly copy incompatible database directories |
| Ordinary TMQ synchronization | Choose according to subscription capabilities and source/target version requirements. Do not merge cross-major-version query migration and TMQ compatibility scopes |
| Dedicated dual-active | Source and target must meet at least v3.4.0.0 and corresponding licensing conditions. A minimum version does not mean arbitrary mixed versions have been verified |
| v3.4 metadata upgrade | New task metadata uses TSDB; old tasks are not migrated automatically. Export, import, and verify according to [Upgrade, Rollback, and Verification](../08-operations/08-upgrade-and-rollback.md) |
| Agent protocol | taosX and every connected taosX-Agent must use the same version; matching database versions do not prove matching proxy protocols |
| Backup chain | Check creation and restore versions, file format, and layout. Do not let old programs that cannot recognize a new layout append to the same chain. Automatic S3 offloading is not a complete off-site backup. For materials, security boundaries, and some restore error handling, see [Data Backup and Restoration](../../12-operations-and-tooling/02-operations/10-backup.md) in the operations guide |

## 6. Verify a Specific Combination {#verify-a-specific-combination}

Record “taosX and taosX-Agent versions → collection platform and architecture → plugin/driver → source service version → target version → actual runtime mode.” Verify one known record first, then representative types, time precision, authentication, run windows, and recovery boundaries. Keep records of passed checks and uncovered areas. Do not expand a small sample check on one platform into certification of all production platforms.

After changing a source version, operating system, plugin, or authentication method, reverify affected paths. If published compatibility statements conflict with the actual package, contact support first. Do not change formal support scope merely because a combination happens to run on the current machine.

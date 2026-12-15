---
slug: /data-ingest-and-delivery/data-ingestion/connector-matrix/
title: "Connector selection matrix"
description: "Connector selection matrix"
sidebar_label: Connector selection
---

# Connector selection matrix {#connector-selection-matrix}

:::info

The matrix lists reading methods, execution locations, dependencies, and operating guides by source to help select the connector and host environment.

:::

Where to operate: choose a guide from the tables below. Create graphical tasks on the taosExplorer Data Ingestion page. For formats marked `taosx run`, execute `taosx run` on the command-line host.

:::note

All tables describe ingestion in the source → TDengine direction. OPC DA, PI, and KingHistorian require a Windows collection environment. Other sources also require installation packages, plugins, and third-party dependencies matching the selected platform.

:::

## 1. Message queues {#message-queues}

| Connector | Reading method | Execution location and dependencies | Proxy selection | Guide |
| --- | --- | --- | --- | --- |
| Kafka | Topic consumption | taosX/Agent host; SASL/TLS as configured at the source; GSSAPI also requires a Kerberos environment. | Required when the taosX host cannot connect directly to the source. | [Kafka](04-messages/01-kafka.md) |
| Apache Pulsar | Topic subscription | taosX/Agent host; corresponding authentication and certificates. | Based on the network. | [Pulsar](04-messages/02-pulsar.md) |
| Tuya Pulsar | Platform message subscription | taosX/Agent host; Access Id, Access Key, and execution environment. | Based on the network. | [Tuya ingestion](04-messages/02-pulsar.md#tuya-ingestion) |
| MQTT | Topic subscription | taosX/Agent host; protocol, session, and TLS. | Based on the network. | [MQTT](04-messages/03-mqtt.md) |
| Sparkplug B | Industrial messages over MQTT | taosX/Agent host; Group, node/device, Birth, and alias. | Based on the network. | [Sparkplug B](04-messages/04-sparkplug-b.md) |

## 2. Databases {#databases}

| Connector | Reading method | Execution location and dependencies | Proxy selection | Guide |
| --- | --- | --- | --- | --- |
| MySQL | SQL time windows | taosX/Agent host; character set, SQL mode, and TLS. | Based on the network. | [MySQL](05-databases/02-mysql.md) |
| Oracle | SQL time windows and schedules | taosX/Agent host; matching Oracle client runtime dependencies. | Based on the network. | [Oracle](05-databases/03-oracle.md) |
| PostgreSQL | SQL time windows | taosX/Agent host; schema, time types, and SSL. | Based on the network. | [PostgreSQL](05-databases/05-postgresql.md) |
| SQL Server | SQL time windows | taosX/Agent host; TLS and time types; instance discovery has platform requirements. | Based on the network. | [SQL Server](05-databases/06-sql-server.md) |
| MongoDB | JSON query windows | taosX/Agent host; authentication database and BSON time types. | Based on the network. | [MongoDB](05-databases/07-mongodb.md) |
| InfluxDB | Time-range reading | taosX/Agent host; corresponding plugin, source-version authentication, and DBRP requirements. | Based on the network. | [InfluxDB](05-databases/08-influxdb.md) |
| OpenTSDB | Metric time ranges | taosX/Agent host; source query service and access requirements. | Based on the network. | [OpenTSDB](05-databases/09-opentsdb.md) |

Before using DM8, confirm the accompanying delivery, then configure it. See [DM8](05-databases/04-dm8.md).

## 3. Industrial collection {#industrial-collection}

| Connector | Reading method | Execution location and dependencies | Proxy selection | Guide |
| --- | --- | --- | --- | --- |
| OPC UA | Point-value polling/subscription, event subscription | taosX/Agent host; matching OPC plugin, endpoint policies, and certificates. | Based on source reachability. | [OPC UA](06-industrial/opc-ua/index.md), [OPC UA alarms and events](06-industrial/opc-ua/06-alarms-and-events.md) |
| OPC DA | Current point-value collection | Windows; OPC plugin, COM/DCOM, and service identity. | Linux taosX requires a Windows Agent. | [OPC DA](06-industrial/opc-da/index.md) |
| PI | Real-time collection or historical backfill | Windows; PI plugin, AF Client/SDK, .NET, and PI permissions. | Linux taosX requires a Windows Agent. | [PI](06-industrial/03-pi/index.md) |
| AVEVA Historian | Historical/History/Live queries | taosX/Agent host; source query interface and account permissions. | Based on network and source dependencies. | [AVEVA Historian](06-industrial/04-aveva.md) |
| KingHistorian | Historical reading/real-time collection | Windows; accompanying client/SDK. | Linux taosX requires a Windows Agent. | [KingHistorian](06-industrial/05-kinghistorian.md) |
| pSpace | Historical, subscription, and query synchronization | taosX/Agent host; pSpace plugin and Java environment. | Based on network and plugin deployment. | [pSpace](06-industrial/06-pspace.md) |

## 4. File import {#file-import}

| Object | Reading method and interface | Execution location/dependencies | Guide |
| --- | --- | --- | --- |
| CSV | Graphical upload or directory watching | Server-side file after upload or directory on the taosX host; read permissions and parsing configuration. | [CSV](07-files/01-csv.md) |
| ORC | Explicit file path with `taosx run` | Host running `taosx run`; complete files and mapping. | [ORC command-line import](07-files/02-orc.md) |
| Parquet | Explicit file path with `taosx run` | Host running `taosx run`; standard Parquet and mapping. | [Parquet command-line import](07-files/03-parquet.md) |

## 5. Gateway integrations {#gateway-integrations}

The following are ecosystem integrations, not native taosX connectors. Gateway installation and device configuration are outside taosX's scope.

| Gateway | Integration path | taosX involvement | Guide |
| --- | --- | --- | --- |
| Kepware | Kepware OPC UA → taosX → TDengine. | Performs OPC UA collection; check gateway and collection host separately. | [Kepware](06-industrial/07-gateways.md#kepware) |
| Neuron | Neuron → eKuiper → taosAdapter → TDengine. | Not involved in this direct integration; no taosX collection task is needed. | [Neuron](06-industrial/07-gateways.md#neuron) |

## 6. How to choose {#how-to-choose}

Find the connector for the data source, check the collection host, dependencies, and account, then try one small object following its guide.

When multiple tasks must be connected, see [Combined scenarios](08-scenarios/index.md). For parsing and modeling, read the [Common ingestion workflow](02-common-workflow.md). Follow each connector guide for specific operations.

---
slug: /data-ingest-and-delivery/reference/dsn-and-parameters/
title: "DSN and Connector Parameters"
description: "DSN and Connector Parameters"
sidebar_label: Connection Parameters
---

import Link from '@docusaurus/Link';

<!-- markdownlint-configure-file {"MD051": {"ignored_pattern": "^(dsn-结构|query-source-options|query-source-compat-options|query-target-options)$"}} -->

import KafkaSourceParameters from '../_partials/_kafka-source-parameters.mdx';
import MqttSourceParameters from '../_partials/_mqtt-source-parameters.mdx';
import SparkplugbSourceParameters from '../_partials/_sparkplugb-source-parameters.mdx';
import HistorianSourceParameters from '../_partials/_historian-source-parameters.mdx';
import KinghistorianSourceParameters from '../_partials/_kinghistorian-source-parameters.mdx';
import PspaceSourceParameters from '../_partials/_pspace-source-parameters.mdx';
import OpcuaConnectionParameters from '../_partials/_opcua-connection-parameters.mdx';
import OpcdaConnectionParameters from '../_partials/_opcda-connection-parameters.mdx';
import PiRuntimeParameters from '../_partials/_pi-runtime-parameters.mdx';
import PiModelParameters from '../_partials/_pi-model-parameters.mdx';
import OpcRuntimeParameters from '../_partials/_opc-runtime-parameters.mdx';
import QueryWindowParameters from '../_partials/_query-window-parameters.mdx';
import QueryTransferParameters from '../_partials/_query-transfer-parameters.mdx';
import TmqSyncParameters from '../_partials/_tmq-sync-parameters.mdx';
import BackupRestoreParameters from '../_partials/_backup-restore-parameters.mdx';
import SharedAdvancedParameters from '../_partials/_shared-advanced-parameters.mdx';
import PulsarSourceParameters from '../_partials/_pulsar-source-parameters.mdx';
import OpentsdbSourceParameters from '../_partials/_opentsdb-source-parameters.mdx';
import InfluxdbSourceParameters from '../_partials/_influxdb-source-parameters.mdx';
import MongodbSourceParameters from '../_partials/_mongodb-source-parameters.mdx';
import CsvSourceParameters from '../_partials/_csv-source-parameters.mdx';
import MqttSinkParameters from '../_partials/_mqtt-sink-parameters.mdx';
import OrcSourceParameters from '../_partials/_orc-source-parameters.mdx';
import ParquetSourceParameters from '../_partials/_parquet-source-parameters.mdx';
import ParquetSinkParameters from '../_partials/_parquet-sink-parameters.mdx';
import KafkaSinkParameters from '../_partials/_kafka-sink-parameters.mdx';
import MysqlSourceParameters from '../_partials/_mysql-source-parameters.mdx';
import PostgresSourceParameters from '../_partials/_postgres-source-parameters.mdx';
import MssqlSourceParameters from '../_partials/_mssql-source-parameters.mdx';
import OracleSourceParameters from '../_partials/_oracle-source-parameters.mdx';
import RelationalQueryParameters from '../_partials/_relational-query-parameters.mdx';

# DSN and Connector Parameters {#dsn-and-connector-parameters}

DSN structures and parameters are organized by connector and direction. Source reads, target writes, query migration, and file reads/writes use different entry points. A parameter placed in the wrong direction is harder to detect than an incorrect value.

Where to operate: taosExplorer task configuration; `taosx run --from` and `--to`; each connector's actual configuration entry point.

:::info

A DSN is a data source name describing the protocol, connection address, objects, and options for that direction. Sources and targets may use identical keys with different meanings. For example, source object selection and target table renaming are not interchangeable. This page documents verified configuration locations and distinguishes entry points. Do not treat a partial parameter list as a complete reference for all connectors.

:::

## 1. DSN Structure {#dsn-structure}

```text
driver[+protocol]://USER:PASSWORD@host:port/database?key=value&other=value
local:/absolute/path?watch=false
```

The structure depends on the connector. Do not infer that every driver has a database, username, or all parameters. `taos+ws://` connects through taosAdapter over WebSocket; `taos+wss://` uses its TLS endpoint. Native connections with `taos://` require the corresponding client environment. `local:` is a file directory on the execution host.

| Layer | Examples | Configuration location |
| --- | --- | --- |
| taosx CLI options | `--from`, `--to`, `--config` | Command arguments; see [CLI](01-cli.md) |
| Source DSN query keys | Kafka `topics`, `group`; query migration `start`, `end` | Inside `--from`; there is no general `taosx --topics` |
| Target DSN query keys | Write or file options supported by that target | Inside `--to`; consult the target direction |
| Process configuration | `data_dir`, `monitor.fqdn`, `resource.maxMemoryMB` | Process TOML, explicitly mapped environment variables, and CLI options; not in every source DSN |
| UI fields | Topics, authentication, starting position, parsing, mapping, and others | Task forms; may become DSNs or separate task definitions. Do not assume an English label is a DSN key |

Quote the entire DSN in PowerShell or Bash so the shell does not interpret `&`. Encode reserved characters in passwords, paths, and SQL according to DSN/URL rules. Shell quoting protects only shell parsing; it neither replaces URL encoding nor encrypts credentials.

### 1.1 Passwords with Reserved Characters {#passwords-with-reserved-characters}

Suppose a test account's original password is `p@ss:word/1?`. The characters `@`, `:`, `/`, and `?` have structural meanings in a DSN, so do not insert the original password directly into the user information section. Encode them as `%40`, `%3A`, `%2F`, and `%3F` respectively:

```text
taos+ws://USER:p%40ss%3Aword%2F1%3F@target-host:6041/demo
```

In Bash or PowerShell, also enclose the entire DSN in single quotes. Quotes only prevent the shell from interpreting characters such as `&`; they do not automatically convert the original password into the form above. Encode `%` in the original password as `%25` and spaces as `%20`. Do not use `+` for spaces in the user information section.

The DSN above is already encoded. Do not encode it again, or `%40` becomes `%2540` and the password passed to the service changes. When using a separate password field in the UI, enter the original password, not the encoded string from the DSN. If a connection fails, first check encoding count and the actual entry point rather than repeatedly changing the password. Treat real DSNs, command history, and diagnostic screenshots as sensitive information.

## 2. Find Parameters by Connector and Direction {#find-parameters-by-connector-and-direction}

| Category | Read-direction guides | Other directions |
| --- | --- | --- |
| Message queues | [Kafka](../03-data-ingestion/04-messages/01-kafka.md), [Pulsar](../03-data-ingestion/04-messages/02-pulsar.md), [MQTT](../03-data-ingestion/04-messages/03-mqtt.md), [Sparkplug B](../03-data-ingestion/04-messages/04-sparkplug-b.md) | [Publish to Kafka](../05-publishing-and-export/02-kafka-publishing.md), [Publish to MQTT](../05-publishing-and-export/01-mqtt-publishing.md); do not reuse the read parameter tables |
| Databases | [MySQL](../03-data-ingestion/05-databases/02-mysql.md), [Oracle](../03-data-ingestion/05-databases/03-oracle.md), [PostgreSQL](../03-data-ingestion/05-databases/05-postgresql.md), [SQL Server](../03-data-ingestion/05-databases/06-sql-server.md), [MongoDB](../03-data-ingestion/05-databases/07-mongodb.md), [InfluxDB](../03-data-ingestion/05-databases/08-influxdb.md), [OpenTSDB](../03-data-ingestion/05-databases/09-opentsdb.md) | [Publish to MySQL](../05-publishing-and-export/06-mysql-publishing.md), [PostgreSQL](../05-publishing-and-export/07-postgresql-publishing.md), and [SQL Server](../05-publishing-and-export/08-sql-server-publishing.md) use separate target parameters; other read sources do not thereby support output. [Dameng DM8](../03-data-ingestion/05-databases/04-dm8.md) retains its support limits |
| Industrial sources | [OPC UA](../03-data-ingestion/06-industrial/opc-ua/index.md), [OPC UA Alarms and Events](../03-data-ingestion/06-industrial/opc-ua/06-alarms-and-events.md), [OPC DA](../03-data-ingestion/06-industrial/opc-da/index.md), [PI](../03-data-ingestion/06-industrial/03-pi/index.md), [AVEVA Historian](../03-data-ingestion/06-industrial/04-aveva.md), [KingHistorian](../03-data-ingestion/06-industrial/05-kinghistorian.md), [pSpace](../03-data-ingestion/06-industrial/06-pspace.md) | Consult the respective entry points for point files, security settings, and plugin definitions; do not generalize them into universal DSN keys |
| Files | [CSV](../03-data-ingestion/07-files/01-csv.md), [ORC CLI Import](../03-data-ingestion/07-files/02-orc.md), [Parquet CLI Import](../03-data-ingestion/07-files/03-parquet.md) | [Export CSV](../05-publishing-and-export/04-csv-export.md), [Export Parquet](../05-publishing-and-export/03-parquet-export.md); reading and writing follow different rules |
| TDengine | [TDengine Query Migration](../04-migration-and-sync/01-query-migration.md), [Continuous TMQ Synchronization](../04-migration-and-sync/02-tmq-sync.md), [Object Selection and Renaming](../04-migration-and-sync/03-object-selection-and-renaming.md) | [Backup and Restore](../06-backup-and-restore/index.md) and [Disaster Recovery and Dual-Active](../04-migration-and-sync/06-disaster-recovery-and-dual-active.md) have their own conditions. Ordinary TMQ parameters are not a complete dual-active configuration |

Industrial gateways are not an additional unified taosX driver. For the link boundaries of Kepware and Neuron, see [Industrial Gateways](../03-data-ingestion/06-industrial/07-gateways.md).

## 3. Rules for Interpreting Important Parameters {#rules-for-interpreting-important-parameters}

1. Determine required fields by direction, authentication method, and entry point. Do not mark every conditional UI field as required.
2. “Unset” does not mean zero. Times may be strings with units; byte counts and batch counts are not interchangeable. Do not arbitrarily describe an unconfigured underlying client value as a fixed taosX default.
3. Kafka's DSN `fallback_offset` and existing consumer group offsets jointly determine the starting position. An example explicitly using Earliest does not mean the UI and direct DSN defaults match.
4. For Kafka GSSAPI, check `sasl_kerberos_service_name`, `sasl_kerberos_principal`, `sasl_kerberos_kinit_cmd`, and `sasl_kerberos_keytab` individually. Specifying only “GSSAPI” does not complete configuration. See the Kafka guide for usage and file locations.
5. `@file` works only in fields that explicitly support it. Check path resolution per field; it is not global secret-file interpolation syntax.
6. An accepted key does not necessarily apply to the current runtime path or affect behavior. Verify logs, tasks, and business results after changing parameters.

## 4. Parameter Reference Coverage {#parameter-reference-coverage}

The backup and restore reference is grouped into incremental backup, incremental restore, and query-based backup. Retry, object-selection, and S3 parameters with the same names have different effects. Query-based backups also accept settings that do not perform automatic retries or uploads. Parameter acceptance is not a restore guarantee. First verify as described in [Data Backup and Restoration](../../12-operations-and-tooling/02-operations/10-backup.md) in the operations guide. For definitions, see [Backup and restore reference](#backup-restore-options).

:::note

Minimum configurations in connector guides are not full parameter tables. This index does not mean all underlying client extension keys are formally supported either. If a parameter's type, default, or conditions cannot be found, do not infer them from a same-named option in another connector. First confirm the version, direction, and entry point.

:::

This page lists named connection, authentication, consumption, and verified read batching parameters for Kafka, Pulsar, and Tuya, plus connection, subscription, decoding, queue, and retention parameters for MQTT reads. It also includes OpenTSDB read scope, naming, and recovery-state keys and aliases; InfluxDB connection authentication, read scope, naming, and recovery-state keys; MongoDB connection, TLS, collection query, and window parameters; and CSV parsing, read batch, file watching, and retention parameters and aliases. All are distinguished by direction, but this page is not a complete dictionary for every connector. To use advanced or extension parameters absent from the guides, provide support with the version, connector, direction, runtime mode, and expected effect, and confirm the parameter definition for that entry point before configuring it. Do not add parameters based on similar names.

MQTT publishing parameters have a separate reference covering publishing routes, sessions, connection counts, and certificate fields that can be parsed but cannot be used to enable publishing TLS. A parsing entry point does not mean a feature is available. Consult target MQTT parameters, source TMQ options, and MQTT collection parameters separately.

Sparkplug B has 10 named read-direction keys. Six connection parameters reuse the MQTT definitions, while four subscription/control parameters are described separately. Use this entry point to determine fixed clean-session behavior, QoS, node/device topics, and REBIRTH behavior. Do not apply ordinary MQTT topic, session, or retention settings; server sampling may also send control messages.

MySQL, Oracle, PostgreSQL, and SQL Server list 16, 13, 14, and 13 named query keys respectively. Seven common query keys share one maintained definition. Consult source-specific connection, TLS, SQL, scheduling, and real-time options separately. Types and behavior of shared advanced fields are referenced below and are not included in those source-specific counts. UI initial values do not replace direct DSN defaults. Oracle and SQL Server do not have the configurable minimum real-time window query key available in the other two sources. Oracle single-round window mode does not mean a trigger schedule is configured, and its connection pool “connection timeout” is not an SQL timeout. Bare integers for query durations mean seconds, not the milliseconds used in other directions.

Target parameters for relational database publishing are maintained in the [MySQL](../05-publishing-and-export/06-mysql-publishing.md#dsn-example), [PostgreSQL](../05-publishing-and-export/07-postgresql-publishing.md#dsn-example), and [SQL Server](../05-publishing-and-export/08-sql-server-publishing.md#dsn-example) guides. Source `query` holds the subscription SQL; target `table`, `primary_key`, batch, and retry parameters apply to writing. Do not reuse relational database read parameters.

Kafka publishing separately lists target routing, batch, and automatic topic creation parameters and reuses the single Kafka connection authentication definition. Check read offsets, consumption batches, environment variables, and Producer extension entry points separately; do not copy between them. `batch_timeout` has different types and defaults for reading and publishing. Confirm the direction first.

ORC reading, Parquet reading, and Parquet export list parameters separately. The two read directions use different numeric numbering for `projection`. Export `row_group_size` is not read `batch_size`. Choose the format and direction before setting parameters.

pSpace lists 31 names, including enumeration, collection, mapping, eight shared advanced keys, and download control. Acceptance of shared keys does not mean all of them control source queries. Batch size is used for plugin output, while concurrency, batch delay, and retention days each have different limits. Do not directly apply same-named parameters from other sources. Also check CSV type mappings, source types obtained by the plugin, and actual target values separately.

OPC UA and OPC DA connection references cover 11 and 8 names respectively, including backup endpoint settings with different conditions for the two sources. Another 34 names cover shared collection, filtering, reporting, caching, retention, and event configuration, distinguishing protocols and entry points individually. This is not a complete list of point table templates, discovery, or advanced parameters. User identity, source node batches, reconnection, and DA timeout fields are explained separately; do not mix defaults. Older versions displayed DA timeout fields without sending them; newer versions apply them. Before upgrading, review timeout settings in existing tasks against the connection reference below.

A point table CSV is not another set of DSN query parameters. For source identifiers, target columns, time transformations, and tag headers, see [OPC UA point table columns](../03-data-ingestion/06-industrial/opc-ua/02-point-mapping.md#point-csv-columns). For DA `tag_name`, `quality_mode`, `value_map`, and PI continuation conditions, see [OPC DA point table columns](../03-data-ingestion/06-industrial/opc-da/01-point-mapping.md#point-csv-columns). Complete definitions and examples are on the corresponding procedure pages.

PI lists 26 connection/runtime names and 19 model, filter, and file names, including only the aliases and prefixes actually listed; do not infer additional combinations. Pipe instance counts, batch loops, restart compensation, explicit backfill times, maintenance, and persistence are explained separately. Check model scan defaults, empty-filter behavior, and file aliases used in production collection. Parseable automatic boundary flags are not resume guarantees, and template filter results are not fixed element lists. Complete discovery and environment settings remain outside these two groups.

TDengine query migration lists continuous-window and connection-pool names in two separate groups, distinguishing startup backfill, continuous advancement, and source connection-pool entry points that have no effect. These are not external relational database query or TMQ parameters, nor all query migration source, target, and client parameters.

Source and target task parameters list 24 and 17 names respectively, including one source-side alias. They describe object lists, schema phases, windows, scheduling, target writes, failure files, and field mapping. The five continuous-window names remain in a separate parameter group and are not counted again among those 24 names. Check client extensions, TMQ, and backup/restore separately; these two groups do not cover every migration parameter.

TMQ writes to TDengine separately list 25 names explicitly checked by topic preparation and synchronization entry points, including two aliases. Default idle waiting, concurrency and commits, delete requests, and their effective limits follow this entry point. Complete defaults and accepted sets for client pass-through options such as `client.id` are outside this page's scope; do not infer all TMQ, publishing, or backup parameters from it.

### 4.1 Select Query Migration Parameters by Scenario {#select-query-migration-parameters-by-scenario}

Append the following source and target parameter fragments after `?` in the source and target database DSNs respectively. For complete connections, follow [DSN structure](#dsn-structure). Run first against a separate target with a small window, then compare source and target using the same objects, time, and time zone.

1. **Migrate a fixed historical window from a list.** For many objects, write table names one per line to `/data/migration/tables.txt` on the execution host. Use on the source:

   ```text
   tables=@/data/migration/tables.txt&mode=history&start=2026-01-01T00:00:00Z&end=2026-01-02T00:00:00Z&unit=1h
   ```

   Each file line is an object name, with no header or comments. `unit=1h` splits the explicit historical window into one-hour read units; the window still includes the lower bound and excludes the upper bound. An empty file may fall back to enumerating the entire database, not “migrate nothing this time.” Before startup, verify that the file is nonempty and check the actual object list and boundaries.

2. **Synchronize only the schema of selected supertables.** Use on the source:

   ```text
   stables=meters&schema=only
   ```

   The task returns after synchronizing schema without entering the data-reading phase. It does not migrate data even if historical or real-time mode is also configured. After completion, verify the target with `DESCRIBE` and the actual child table list. A same-named `schema=only` in the target DSN cannot replace this source setting.

3. **Read low-frequency child tables sparsely by supertable.** When explicitly restricting the scope to `meters`, use on the source:

   ```text
   stables=meters&sparse=true&mode=history&start=2026-01-01T00:00:00Z&end=2026-01-02T00:00:00Z
   ```

   Sparse mode reads multiple low-frequency child tables by supertable and time window. It is not a speed switch for all migrations. Do not also provide an effective `tables` list or leave `stables` empty and assume the scope is empty. First compare the child table set and row counts in the source window with the target results.

4. **Reduce regular write frequency and synchronize tag differences for existing child tables.** Append on the target:

   ```text
   interval=500ms&update-tags=true&fails-to=/data/migration/errors.log
   ```

   `interval` is a wait after the corresponding write or schema operation, not a strict task-wide rate limit. `update-tags` handles only tags on child tables actually synchronized; it does not change historical data values. Create the parent directory for `fails-to` in advance and allow the execution account to write to it. After the task, inspect the error file, target tags, and data individually. “Errors recorded” does not mean “data gaps filled.”

These fragments show parameter combinations only. For complete types, defaults, and direction limits, see [Query source parameters](#query-source-options), [Query source compatibility parameters](#query-source-compat-options), and [Query target parameters](#query-target-options). For procedures, see [TDengine Query Migration](../04-migration-and-sync/01-query-migration.md). Although keys such as `write-concurrency` and `fails-to` can be placed in `--from`, they still affect target writes or target error recording, not source reads.

<Link id="tmq-sync-options" />

<TmqSyncParameters />

<Link id="backup-restore-options" />

<BackupRestoreParameters />

<Link id="query-transfer-options" />

<QueryTransferParameters />

<Link id="shared-advanced-options" />

<SharedAdvancedParameters />

<Link id="query-window-options" />

<QueryWindowParameters />

<Link id="kafka-read-options" />

<KafkaSourceParameters />

<Link id="pulsar-read-options" />

<PulsarSourceParameters />

<Link id="mqtt-read-options" />

<MqttSourceParameters />

<Link id="sparkplugb-read-options" />

<SparkplugbSourceParameters />

<Link id="historian-read-options" />

<HistorianSourceParameters />

<Link id="kinghistorian-read-options" />

<KinghistorianSourceParameters />

<Link id="pspace-read-options" />

<PspaceSourceParameters />

<Link id="opcua-connection-options" />

<OpcuaConnectionParameters />

<Link id="opcda-connection-options" />

<OpcdaConnectionParameters />

<Link id="opentsdb-read-options" />

<OpentsdbSourceParameters />

<Link id="influxdb-read-options" />

<InfluxdbSourceParameters />

<Link id="mongodb-read-options" />

<MongodbSourceParameters />

<Link id="csv-read-options" />

<CsvSourceParameters />

<Link id="mqtt-publish-options" />

<MqttSinkParameters />

<Link id="orc-read-options" />

<OrcSourceParameters />

<Link id="parquet-read-options" />

<ParquetSourceParameters />

<Link id="parquet-export-options" />

<ParquetSinkParameters />

<Link id="kafka-publish-options" />

<KafkaSinkParameters />

<Link id="mysql-read-options" />

<MysqlSourceParameters />

<Link id="oracle-read-options" />

<OracleSourceParameters />

<Link id="postgres-read-options" />

<PostgresSourceParameters />

<Link id="mssql-read-options" />

<MssqlSourceParameters />

<Link id="relational-query-options" />

<RelationalQueryParameters />

<Link id="pi-runtime-options" />

<PiRuntimeParameters />

<Link id="pi-model-options" />

<PiModelParameters />

<Link id="opc-runtime-options" />

<OpcRuntimeParameters />

---
title: taosX Reference
sidebar_label: taosX
toc_max_heading_level: 4
---

import { Enterprise } from '../resources/_resources.mdx';

<Enterprise/>

taosX is a core component of TDengine Enterprise, providing the capability of zero-code data access. taosX supports two modes of operation: service mode and command line mode. This section discusses how to use taosX in these two ways. To use taosX, you must first install the TDengine Enterprise package.

## Command Line Mode

### Command Line Format

The command line argument format for taosX is as follows:

```shell
taosx -f <from-DSN> -t <to-DSN> <other parameters>
```

The command line arguments for taosX are divided into three main parts:

- `-f` specifies the data source, i.e., Source DSN
- `-t` specifies the write target, i.e., Sink DSN
- Other parameters

The following parameter descriptions and examples use `<content>` as a placeholder format, which should be replaced with actual parameters when used.

### DSN (Data Source Name)

In command line mode, taosX uses DSN to represent a data source (source or destination), a typical DSN is as follows:

```shell
# url-like
<driver>[+<protocol>]://[[<username>:<password>@]<host>:<port>][/<object>][?<p1>=<v1>[&<p2>=<v2>]]
|------|------------|---|-----------|-----------|------|------|----------|-----------------------|
|driver|   protocol |   | username  | password  | host | port |  object  |  params               |

// url example
tmq+ws://root:taosdata@localhost:6030/db1?timeout=never
```

Data in [] is optional.

1. Different drivers have different parameters. The driver includes the following options:

- taos: Use the query interface to get data from TDengine
- tmq: Enable data subscription to get data from TDengine
- local: Data backup or recovery
- pi: Enable pi-connector to get data from pi database
- opc: Enable opc-connector to get data from opc-server
- mqtt: Enable mqtt-connector to get data from mqtt-broker
- kafka: Enable Kafka connector to subscribe to messages from Kafka Topics
- influxdb: Enable influxdb connector to get data from InfluxDB
- csv: Parse data from CSV files
- parquet: Read data from Parquet files

1. +protocol includes the following options:

- +ws: Used when the driver is taos or tmq, indicating that data is obtained using rest. If +ws is not used, it indicates that data is obtained using a native connection, in which case taosx must be installed on the server.
- +ua: Used when the driver is opc, indicating that the data's opc-server is opc-ua
- +da: Used when the driver is opc, indicating that the data's opc-server is opc-da

1. host:port represents the address and port of the data source.
1. object represents the specific data source, which can be a TDengine database, supertable, table, or a local backup file path, or a database in the corresponding data source server.
1. username and password represent the username and password of that data source.
1. params represent the parameters of the dsn.

### Other Parameters

1. --jobs `<number>` specifies the number of concurrent tasks, only supports tmq tasks
1. -v is used to specify the log level of taosx, -v enables info level logs, -vv corresponds to debug, -vvv corresponds to trace

### Usage Examples

#### Import and Export of User and Permission Information

Export username, password, permissions, and whitelist information from Cluster A to Cluster B:

```shell
taosx privileges -f "taos://root:taosdata@hostA:6030" \
  -t "taos+ws://root:password@hostB:6041"
```

Export username, password, permissions, and whitelist information from Cluster A to a JSON file:

```shell
taosx privileges -f "taos+ws://root:taosdata@localhost:6041" \
  -o ./user-pass-privileges-backup.json
```

Restore from the exported JSON file to the local machine:

```shell
taosx privileges -i ./user-pass-privileges-backup.json -t "taos:///"
```

List of available parameters:

| Parameter | Description                             |
| --------- | --------------------------------------- |
| -u        | Includes user basic information (password, whether enabled, etc.) |
| -p        | Includes permission information         |
| -w        | Includes whitelist information          |

When the `-u`/`-p` parameters are applied, only the specified information will be included. Without parameters, it means all information (username, password, permissions, and whitelist).

The `-w` parameter cannot be used alone; it is only effective when used together with `-u` (using `-u` alone will not include the whitelist).

#### Migrating Data from Older Versions

1. Synchronize historical data

Synchronize the entire database:

```shell
taosx run -f 'taos://root:taosdata@localhost:6030/db1' -t 'taos:///db2' -v
```

Synchronize specified supertables:

```shell
taosx run \
  -f 'taos://root:taosdata@localhost:6030/db1?stables=meters' \
  -t 'taos:///db2' -v
```

Synchronize subtables or regular tables, support specifying subtables of supertables with `{stable}.{table}`, or directly specify the table name `{table}`

```shell
taosx run \
  -f 'taos://root:taosdata@localhost:6030/db1?tables=meters.d0,d1,table1' \
  -t 'taos:///db2' -v
```

1. Synchronize data for a specified time interval (using RFC3339 time format, note the timezone):

```shell
taosx run -f 'taos:///db1?start=2022-10-10T00:00:00Z' -t 'taos:///db2' -v
```

1. Continuous synchronization, `restro` specifies syncing data from the last 5 minutes and syncing new data, in the example it checks every 1s, `excursion` allows for 500ms of delay or out-of-order data

```shell
taosx run \
  -f 'taos:///db1?mode=realtime&restro=5m&interval=1s&excursion=500ms' \
  -t 'taos:///db2' -v
```

1. Synchronize historical data + real-time data:

```shell
taosx run -f 'taos:///db1?mode=all' -t 'taos:///db2' -v
```

1. Configure data synchronization through `--transform` or `-T` (only supports synchronization between 2.6 to 3.0 and within 3.0) for operations on table names and table fields during the process. You can also configure supported taosExplorer Data In tasks with [Transform Actions](../../08-data-ingest-and-delivery/04-migration-and-sync/03-object-selection-and-renaming.md#choose-transformation-rules). The command-line configuration is as follows:

  ```shell
  1.AddTag, add tag to a table. Setting example: -T add-tag:<tag1>=<value1>.
  2.Table renaming:
      2.1 Renaming scope
          2.1.1 RenameTable: Rename all tables that meet the conditions.
          2.1.2 RenameChildTable: Rename all child tables that meet the conditions.
          2.1.3 RenameSuperTable: Rename all supertables that meet the conditions.
      2.2 Renaming method
          2.2.1 Prefix: Add a prefix.
          2.2.2 Suffix: Add a suffix.
          2.2.3 Template: Template method.
          2.2.4 ReplaceWithRegex: Regular expression replacement. New in taosx 1.1.0.
  Renaming configuration method:
      <Table scope>:<Renaming method>:<Renaming value>
  Usage example:
      1.Add a prefix <prefix> to all tables
      --transform rename-table:prefix:<prefix>
      2.Replace the prefix for tables that meet the conditions: replace prefix1 with prefix2, in the following example <> is no longer a placeholder in regular expressions.
      -T rename-child-table:replace_with_regex:^prefix1(?<old>)::prefix2_$old
  ```

Example explanation: `^prefix1(?<old>)` is a regular expression that matches table names starting with `prefix1` and records the suffix as `old`. `prefix2$old` will then replace it using `prefix2` and `old`. Note: The two parts are separated by the key character `::`, so ensure that the regular expression does not contain this character.
For more complex replacement needs, please refer to: [https://docs.rs/regex/latest/regex/#example-replacement-with-named-capture-groups](https://docs.rs/regex/latest/regex/#example-replacement-with-named-capture-groups) or consult taosx developers.

1. Using a CSV mapping file to rename tables: The following example uses the `map.csv` file to rename tables

`-T rename-child-table:map:@./map.csv`

The format of the CSV file `./map.csv` is as follows:

```csv
name1,newname1
name2,newname2
```

It is important to note: When migrating between versions that are not the same, and using a native connection, you need to specify `libraryPath` in the DSN, such as: `taos:///db1?libraryPath=./libtaos.so`

#### Importing CSV File Data

Basic usage is as follows:

```shell
taosx run -f csv:./meters/meters.csv.gz \
  --parser '@./meters/meters.json' \
  -t taos:///csv1 -qq
```

Taking electricity meter data as an example, the CSV file is as follows:

```csv
tbname,ts,current,voltage,phase,groupid,location
d4,2017-07-14T10:40:00+08:00,-2.598076,16,-0.866025,7,California.LosAngles
d4,2017-07-14T10:40:00.001+08:00,-2.623859,6,-0.87462,7,California.LosAngles
d4,2017-07-14T10:40:00.002+08:00,-2.648843,2,-0.862948,7,California.LosAngles
d4,2017-07-14T10:40:00.003+08:00,-2.673019,16,-0.891006,7,California.LosAngles
d4,2017-07-14T10:40:00.004+08:00,-2.696382,10,-0.898794,7,California.LosAngles
d4,2017-07-14T10:40:00.005+08:00,-2.718924,6,-0.886308,7,California.LosAngles
d4,2017-07-14T10:40:00.006+08:00,-2.740636,10,-0.893545,7,California.LosAngles
```

`--parser` is used to set the import parameters, as shown below:

```json
{
  "parse": {
    "ts": { "as": "TIMESTAMP(ms)" },
    "current": { "as": "FLOAT" },
    "voltage": { "as": "INT" },
    "phase": { "as": "FLOAT" },
    "groupid": { "as": "INT" },
    "location": { "as": "VARCHAR(24)" }
  },
  "model": {
    "name": "${tbname}",
    "using": "meters",
    "tags": ["groupid", "location"],
    "columns": ["ts", "current", "voltage", "phase"]
  }
}
```

It will import data from `./meters/meters.csv.gz` (a gzip-compressed CSV file) into the supertable `meters`, inserting each row into the specified table name - `${tbname}` using the `tbname` column from the CSV content as the table name (i.e., in the JSON parser's `.model.name`).

#### Importing Parquet File Data

Basic usage is as follows:

```shell
taosx run -f parquet:/data/sensors.parquet -t taos:///iot_db -v
```

DSN Parameter Description:

Parquet data source uses the following DSN format:

```text
parquet:<file_path1>[,<file_path2>...]?[batch_size=<size>][&projection=<columns>][&unprocessed_batches=<count>]
```

Supported parameters:

| Parameter | Type | Required | Default | Description |
| --- | --- | --- | --- | --- |
| file_path | string | Yes | - | Parquet file path, multiple files can be separated by commas |
| batch_size | integer | No | 1000 | Number of rows to read per batch |
| projection | string | No | all | Column projection, can be column names or indices (starting from 0) |
| unprocessed_batches | integer | No | 64 | Maximum number of unprocessed batches for backpressure control |

Usage Examples:

1. Read a single Parquet file:

```shell
taosx run -f parquet:/data/sensors.parquet -t taos:///iot_db -v
```

2. Read multiple Parquet files:

```shell
taosx run -f 'parquet:/data/sensors_2024_01.parquet,/data/sensors_2024_02.parquet' \
  -t taos:///iot_db -v
```

3. Use column projection (by column name):

```shell
taosx run -f 'parquet:/data/sensors.parquet?projection=ts,temperature,humidity' \
  -t taos:///iot_db -v
```

4. Use column projection (by index):

```shell
taosx run -f 'parquet:/data/sensors.parquet?projection=0,2,5' \
  -t taos:///iot_db -v
```

5. Custom batch size:

```shell
taosx run -f 'parquet:/data/large_file.parquet?batch_size=5000' \
  -t taos:///iot_db -v
```

6. Complete configuration example:

```shell
taosx run -f 'parquet:/data/sensors.parquet?batch_size=2000&projection=ts,device_id,temperature&unprocessed_batches=100' \
  -t taos:///iot_db -v
```

Data Type Mapping:

Parquet data types are automatically mapped to TDengine data types:

| Parquet Type | TDengine Type |
| --- | --- |
| BOOLEAN | BOOL |
| INT32 | INT |
| INT64 | BIGINT |
| FLOAT | FLOAT |
| DOUBLE | DOUBLE |
| BYTE_ARRAY (UTF8) | NCHAR |
| BYTE_ARRAY (Binary) | BINARY |
| INT96 (Timestamp) | TIMESTAMP |

#### Exporting SQL Query Results to Parquet Files

taosx supports exporting SQL query results from TDengine database to Parquet file format, facilitating data analysis and integration with other systems.

Basic usage is as follows:

```shell
taosx run -f "taos:///test?query=select tbname,* from test.meters" -t "parquet:./test.parquet"
```

Parameter Description:

- `-f` specifies the data source as TDengine database, with SQL query statement specified via the `query` parameter
- `-t` specifies the export target as Parquet file, including the file path

Usage Examples:

1. Export complete query results:

```shell
taosx run -f "taos:///test?query=select tbname,* from test.meters" \
  -t "parquet:./test.parquet"
```

2. Export query results with time range:

```shell
taosx run -f "taos:///db1?query=select * from meters where ts >= '2024-01-01 00:00:00' and ts < '2024-02-01 00:00:00'" \
  -t "parquet:./meters_202401.parquet"
```

3. Export aggregated query results:

```shell
taosx run -f "taos:///test?query=select tbname, avg(voltage) as avg_voltage, max(current) as max_current from test.meters group by tbname" \
  -t "parquet:./meters_stats.parquet"
```

4. Export using WebSocket connection:

```shell
taosx run -f "taos+ws://root:taosdata@localhost:6041/test?query=select * from test.meters" \
  -t "parquet:./test.parquet"
```

Notes:

- SQL query statements need to be URL encoded, especially when containing special characters
- Ensure the query result set size is moderate to avoid memory overflow
- TDengine data types will be automatically mapped to corresponding Parquet data types
- The exported Parquet files can be read by various data analysis tools, such as Apache Spark, Pandas, etc.

## Service Mode

This section discusses how to deploy `taosX` in service mode. When running taosX in service mode, its functions need to be used through the graphical interface on taosExplorer.

:::tip

1. Starting from version 3.4.0.0, taosX uses TSDB as the metadata storage medium and no longer uses SQLite to store metadata. It is not compatible with earlier versions.
2. Starting from version 3.4.0.0, taosX requires creating an XNODE before creating tasks. Refer to [Creating XNODE](../../05-tdengine-sql/08-cluster-management/02-xnode.md#create-xnode).

:::

### Optional Build Features

To reduce the default binary size, source builds of `taosX` do not include Swagger UI or OpenTelemetry by default. The default HTTP service continues to provide the OpenAPI document at `/api-doc/openapi.json`.

Build with `--features swagger-ui` to provide Swagger UI at `/swagger-ui/`. Build with `--features otel` and start `taosX` with `--otel` or `ENABLE_OTEL=true` to enable OpenTelemetry exporting.

### Configuration

`taosX` supports configuration through a configuration file. On Linux, the default configuration file path is `/etc/taos/taosx.toml`, and on Windows, it is `C:\\TDengine\\cfg\\taosx.toml`, which includes the following configuration items:

- `plugins_home`: Directory where external data source connectors are located.
- `data_dir`: Directory where data files are stored.
- `instanceId`: Instance ID of the current taosX service. If multiple taosX instances are started on the same machine, it is necessary to ensure that the instance IDs of each instance are unique.
- `logs_home`: Directory where log files are stored, the prefix for `taosX` log files is `taosx.log`, external data sources have their own log file name prefixes. Deprecated, please use `log.path` instead.
- `log_level`: Log level, available levels include `error`, `warn`, `info`, `debug`, `trace`, default value is `info`. Deprecated, please use `log.level` instead.
- `log_keep_days`: Maximum storage days for logs, `taosX` logs will be divided into different files by day. Deprecated, please use `log.keepDays` instead.
- `jobs`: Program default runtime worker threads, default value is `current server cores*2`.
- `serve.listen`: `taosX` REST API listening address, default value is `0.0.0.0:6050`. Supports IPv6 and multiple comma-separated addresses with the same port.
- `serve.ssl_cert`: SSL/TLS certificate file.
- `serve.ssl_key`: SSL/TLS server's private key.
- `serve.ssl_ca`: SSL/TLS certificate authority (CA) certificates.
- `serve.request_timeout`: Global interface API timeout.
- `serve.grpc`:`taosX` gRPC listening address, default value is `0.0.0.0:6055`. Supports IPv6 and multiple comma-separated addresses with the same port.
- `serve.xnode_dsn_private_key_file`: Local path of the shared RSA-2048 private key file (PKCS#8 PEM) used to decrypt XNODE DSN runtime envelopes delivered from `xnoded`. Default is empty, meaning no private key is configured; restart the service after modification. See [Security Hardening](../../11-security-guide/08-security-hardening.md#xnode-dsn-protection).
- `rest_api_threads`: Runtime worker threads for rest api service, default value is `current server cores*2`.
- `grpc_threads`: Runtime worker threads for grpc service, default value is `current server cores*2`.
- `scheduler_threads`: Runtime worker threads for scheduler service, default value is `current server cores*2`.
- `resource.enabled`: Whether to enable the resource governor. The governor is disabled when `[resource]` is absent and enabled by default when the section exists. Set to `false` to disable it completely.
- `resource.maxWriteMBps`: Data-plane egress limit in MB/s (1 MB = 1024 * 1024 bytes); `0` disables the limit. A token bucket allows a 1-second burst. Control-plane traffic (DDL, metadata, IPC ack/control, heartbeats, xnode/agent management) is not charged.
- `resource.maxMemoryMB`: Soft RSS budget in MiB for the taosX process plus registered connector children. At or above the budget, source reads pause while in-flight batches continue through the write path. `0` derives the budget from the process cgroup memory limit (cgroup v2 prefers `memory.high`, then `memory.max`; v1 uses `memory.limit_in_bytes`); without a cgroup limit the brake is disabled. A configured value above the cgroup limit is clamped with a warning.
- `resource.maxPauseSecs`: Maximum time any brake may stay paused, in seconds. When reached, taosX resumes with a warning and increments `resource_brake_max_pause_total`. `0` uses the default of 10 seconds. This prevents a live working set or fragmentation from stalling a task forever.
- `resource.maxCpuPercent`: CPU high watermark as a percentage of all cores for the taosX process plus children. Crossing it pauses data-plane writes. `0` disables the limit.
- `resource.cpuResumePercent`: CPU resume watermark; must be lower than `maxCpuPercent`. `0` uses `maxCpuPercent * 0.8`.
- `resource.maxCpuCores`: Maximum worker threads per runtime pool; `0` means unlimited. This sizes tokio worker pools only and is not a CPU usage cap; use `maxCpuPercent` to limit CPU usage.
- `resource.cgroupPath`: Optional cgroup directory. By default the process cgroup is resolved from `/proc/self/cgroup`.
- `resource.cpuPriority`: Optional Linux nice value from `1` to `19`; ignored with a warning on other platforms.
- `monitor.fqdn`: FQDN of the `taosKeeper` service, no default value, leave blank to disable monitoring.
- `monitor.port`: Port of the `taosKeeper` service, default `6043`.
- `monitor.interval`: Frequency of sending metrics to `taosKeeper`, default is every 10 seconds, only values between 1 and 10 are valid.
- `log.path`: Directory where log files are stored.
- `log.level`: Log level, available values are "error", "warn", "info", "debug", "trace".
- `log.compress`: Whether to compress log files after rolling.
- `log.rotationCount`: Maximum number of files to retain in the log file directory, older files exceeding this number are deleted.
- `log.rotationSize`: File size that triggers log file rolling (in bytes), when log files exceed this size a new file is generated, and new logs are written to the new file.
- `log.reservedDiskSize`: Threshold for stopping log writing on the disk where logs are stored (in bytes), when the remaining disk space reaches this size, log writing is stopped.
- `log.keepDays`: Number of days to keep log files, old log files exceeding this number of days are deleted.
- `log.watching`: Whether to monitor changes in the `log.loggers` configuration content in the log files and attempt to reload.
- `log.loggers`: Specifies the log output level of modules, format is `"modname" = "level"`, also compatible with tracing library syntax, can be specified as `modname[span{field=value}]=level`, where `level` is the log level.

As shown below:

```toml
# data dir
#data_dir = "/var/lib/taos/taosx" # on linux/macOS
#data_dir = "C:\\TDengine\\data\\taosx" # on windows

# Resource limits: see the [resource] section below.
# [resource] is independent of [serve] and applies to both serve and run modes.

# number of threads used for tokio workers, default to 0 (means cores * 2)
#jobs = 0

# enable OpenTelemetry tracing and metrics exporter
#otel = false

# server instance id
#
# The instanceId of each instance is unique on the host
# instanceId = 16

[serve]
# listen to ip:port address
#listen = "0.0.0.0:6050"

# TLS/SSL certificate
#ssl_cert = "/path/to/tls/server.pem"
# TLS/SSL certificate key
#ssl_key = "/path/to/tls/server.key"
# TLS/SSL CA certificate
#ssl_ca = "/path/to/tls/ca.pem"

# default global request timeout which unit is second. This parameter takes effect for certain interfaces that require a timeout setting
#request_timeout = 30

# GRPC listen address; use ip:port like `0.0.0.0:6055`.
#
# When use this in explorer, please set explorer grpc configuration to **Public** IP or
# FQDN with correct port, which might be changed exposing to Public network.
#
# - Example 1: "http://192.168.111.111:6055" 
# - Example 2: "http://node1.company.domain:6055" 
#
# Please also make sure the above address is not blocked if firewall is enabled.
#
#grpc = "0.0.0.0:6055"

# number of threads used for rest api service, default to 0 (means cores * 2)
#rest_api_threads = 0

# number of threads used for grpc service, default to 0 (means cores * 2)
#grpc_threads = 0

# number of threads used for scheduler service, default to 0 (means cores * 2)
#scheduler_threads = 0

# Local path of the shared RSA-2048 private key file (PKCS#8 PEM)
# used to decrypt XNODE DSN runtime envelopes delivered from xnoded.
# Empty (default) means no private key configured; only plaintext DSN values
# produced while protection is disabled can be processed in that case.
# Not re-loadable at runtime; restart taosX after changing this value or
# replacing the key file.
#xnode_dsn_private_key_file = "/etc/taos/xnode-dsn-private.pem"

# Data-plane resource limits. All values default to disabled (0).
[resource]
# Egress limit for data-plane writes, MB/s (1 MB = 1024 * 1024 bytes).
# Token bucket with 1s burst; control-plane traffic is not charged.
#maxWriteMBps = 0

# Soft RSS budget for this process plus registered connector children, MiB.
# 0 = use the process cgroup memory limit; no cgroup limit = disabled.
# Exceeding the budget pauses source reads; writes keep draining.
#maxMemoryMB = 0

# Maximum time a memory or CPU brake may stay paused before resuming anyway.
# 0 = default 10 seconds.
#maxPauseSecs = 10

# High CPU watermark as a percentage of all cores; 0 = disabled.
#maxCpuPercent = 0

# CPU resume watermark; 0 = maxCpuPercent * 0.8. Must be < maxCpuPercent.
#cpuResumePercent = 0

# Optional cgroup directory; default: resolve /proc/self/cgroup.
#cgroupPath = "/sys/fs/cgroup"

# Linux only: nice value 1..=19; ignored with a warning elsewhere.
#cpuPriority = 0

[monitor]
# FQDN of taosKeeper service, no default value
#fqdn = "localhost"

# Port of taosKeeper service, default 6043
#port = 6043

# How often to send metrics to taosKeeper, default every 10 seconds. Only value from 1 to 10 is valid.
#interval = 10


# log configuration
[log]
# All log files are stored in this directory
#
#path = "/var/log/taos" # on linux/macOS
#path = "C:\\TDengine\\log" # on windows

# log filter level
#
#level = "info"

# Compress archived log files or not
#
#compress = false

# The number of log files retained by the current explorer server instance in the `path` directory
#
#rotationCount = 30

# Rotate when the log file reaches this size
#
#rotationSize = "1GB"

# Log downgrade when the remaining disk space reaches this size, only logging `ERROR` level logs
#
#reservedDiskSize = "1GB"

# The number of days log files are retained
#
#keepDays = 30

# Watching the configuration file for log.loggers changes, default to true.
#
#watching = true

# Customize the log output level of modules, and changes will be applied after modifying the file when log.watching is enabled
#
# ## Examples:
#
# crate = "error"
# crate::mod1::mod2 = "info"
# crate::span[field=value] = "warn"
#
[log.loggers]
#"actix_server::accept" = "warn"
#"taos::query" = "warn"
```

### Resource Limits

The `[resource]` section limits data-plane resource usage for the taosX process and its registered connector children. It is useful for Kafka backlog consumption, large CSV imports, migrations, and other workloads that can cause memory, CPU, or network peaks. The governor is fully disabled when `[resource]` is absent; when the section exists, `maxMemoryMB=0` reads the cgroup budget. Set `resource.enabled = false` to keep the section but disable the governor.

- **Bandwidth**: `maxWriteMBps` limits the payload/Arrow bytes handed to the sink with a token bucket whose capacity is one second of traffic, allowing short bursts. Native TDengine writes, IPC, Kafka/MQTT sinks, local backups, and Parquet exports are covered. DDL, metadata, IPC ack/control, heartbeats, and xnode/agent management traffic are not charged.
- **Memory**: `maxMemoryMB` is a soft budget, not a hard RSS ceiling. Reaching it pauses data-plane **reads** while in-flight batches continue to drain through the write path. If the live working set stays above the budget, taosX pauses and resumes in `maxPauseSecs` cycles with warnings and `resource_brake_max_pause_total` increments. Use cgroup or container memory limits when a hard cap is required.
- **CPU**: `maxCpuPercent` is duty-cycle feedback control. Crossing the high watermark pauses data-plane writes; writes resume below `cpuResumePercent`. Pauses are bounded by `maxPauseSecs`. `maxCpuCores` only sizes tokio worker pools and does not replace `maxCpuPercent`.
- **Scope**: limits apply independently to each process. `taosx serve`, `taosx run`, and `taosx-agent` read their own configuration files. Restart the process after changing `[resource]` or cgroup limits.

For recommended settings, metrics, and limitations, see [Resource Usage Control](../../08-data-ingest-and-delivery/08-operations/05-tuning-and-resources.md). The same configuration for taosX-Agent is documented in [taosX-Agent Configuration Reference](07-taosx-agent/01-configuration.md#resource-limits).

### Start

On Linux systems, `taosX` can be started using the Systemd command:

```shell
systemctl start taosx
```

On Windows systems, find the `taosX` service through the system management tool "Services" and start it, or execute the following command in the command line tool (cmd.exe or PowerShell) to start:

```shell
sc.exe start taosx
```

### Troubleshooting

1. Modify `taosX` log level

The default log level of `taosX` is `info`. To specify a different level, please modify the configuration file, or use the following command line parameters:

- `error`: `taosx serve -qq`
- `debug`: `taosx serve -q`
- `info`: `taosx serve -v`
- `debug`: `taosx serve -vv`
- `trace`: `taosx serve -vvv`

To specify command line parameters when `taosX` is running as a service, please refer to the configuration.

1. View `taosX` logs

You can view the log files or use the `journalctl` command to view the logs of `taosX`.

The command to view logs under Linux using `journalctl` is as follows:

```shell
journalctl -u taosx [-f]
```

1. View archive and cache files

In a data ingestion task, invalid data whose handling strategy is "Archive" is written to archive files; when the target database connection fails and the strategy is "Cache", data is written to cache files and re-ingested after the target recovers. Both kinds of files are located under `${data_dir}/tasks/<id>/` by default. Use the `taosx archive` subcommand to inspect these files directly, without external tools such as DuckDB or pandas:

```shell
taosx archive [OPTIONS] <FILES>...
```

- `<FILES>...`: archive or cache files to inspect; multiple files are supported.
- `-o, --output <DIR>`: extract every frame payload into the specified directory as standard Parquet files. With multiple input files, each file gets its own subdirectory. Use this option when you need SQL aggregation with external tools.
- `--limit <N>`: print at most N sample rows per file; defaults to 20. `0` prints only the summary.

By default the command prints a summary for each file: the format version, frame count, total row count, number of schemas, the top 20 rows-per-failure-reason statistics aggregated by the `_taosx_error_` column (skipped for cache files, which do not have this column), and the first N sample rows (grouped by schema when the file contains multiple schemas).

Examples:

```shell
# Print the summary and the first 20 sample rows of an archive file
taosx archive /var/lib/taos/taosx/tasks/123/archive/xxx

# Print only the summary
taosx archive --limit 0 /path/to/archive-file

# Extract frames as standard Parquet files for external analysis
taosx archive -o /tmp/frames /path/to/archive-file
```

Notes:

- Archive and cache files currently use a versioned frame container format (v1); files generated by older versions use the legacy format. Both formats are readable.
- If a file is corrupted, the command automatically salvages the readable parts and prints a warning. If no complete data can be salvaged, the command fails with a non-zero exit code. If any input file fails, the process exits with a non-zero exit code.
- Archive files are deduplicated: only the first batch is kept for each failure reason in each file, so an archive file does not contain every invalid row. Refer to the task monitoring metrics for the total number of invalid rows.

1. Inspect data parsing plugins

To check the file fingerprint, ELF format, or exported plugin name, version, and ABI version of installed custom data parsing plugins without starting the taosX service or initializing log directories, use the `taosx plugins info` subcommand. For the command syntax, options, and examples, see [Inspecting Plugin Information](#inspecting-plugin-information).

### Migrate Tasks When Upgrading from a Version Before v3.4 to v3.4.x

Versions of taosX before v3.4 store tasks in SQLite, while v3.4.x stores them in mnode. The upgrade does not migrate existing tasks automatically. Without exporting them before the upgrade, the tasks will not appear in taosExplorer afterward. Follow these steps in order:

1. **Export before upgrading:** In taosExplorer, open **Data In** > **Data In Task**, select all tasks to migrate, and click **Export Task**. Save the exported JSON file and keep it available for the import.

   ![Select tasks on the Data In Task page and click Export Task](../../assets/taosx-task-migration-export-en.webp)

2. **Import after upgrading:** On the same page in v3.4.x, click **Import Task** and upload the JSON file exported before the upgrade. In the dialog, select the tasks to import and click **Confirm**.

   ![Select tasks from the uploaded JSON file and confirm the import](../../assets/taosx-task-migration-import-en.webp)

3. **Start the tasks that should run:** Imported tasks have the **Created** status. Select a task and click **Start Task** in the toolbar. You can start tasks one at a time or select all tasks that should run and start them in bulk.

   ![A task with Created status and the Start Task button in the toolbar](../../assets/taosx-task-migration-start-en.webp)

## taosX Monitoring Metrics

taosX reports monitoring metrics to taosKeeper, which are written into the monitoring database by taosKeeper, defaulting to the `log` database, which can be modified in the taoskeeper configuration file. Here is a detailed introduction to these monitoring metrics.

### taosX Service

| Field                       | Description                                                                   |
| -------------------------- | ----------------------------------------------------------------------------- |
| sys_cpu_cores              | Number of system CPU cores                                                    |
| sys_total_memory           | Total system memory, in bytes                                                 |
| sys_used_memory            | System memory used, in bytes                                                  |
| sys_available_memory       | System memory available, in bytes                                             |
| process_uptime             | taosX runtime, in seconds                                                     |
| process_id                 | taosX process ID                                                              |
| running_tasks              | Number of current tasks being executed by taosX                               |
| completed_tasks            | Number of tasks completed by taosX in a monitoring period (e.g., 10s)         |
| failed_tasks               | Number of tasks failed by taosX in a monitoring period (e.g., 10s)            |
| process_cpu_percent        | CPU percentage used by the taosX process, in %                                |
| process_memory_percent     | Memory percentage used by the taosX process, in %                             |
| process_disk_read_bytes    | Average number of bytes read from disk by the taosX process in a monitoring period (e.g., 10s), in bytes/s |
| process_disk_written_bytes | Average number of bytes written to disk by the taosX process in a monitoring period (e.g., 10s), in bytes/s |

### Resource Governor

When `[resource]` is configured, taosX also reports resource-governor metrics with `stable=taosx_resource`; taosKeeper writes them to a subtable keyed by `taosx_id`. With `[monitor]` enabled, these metrics are exported together with other taosX metrics.

| Field | Description |
| --- | --- |
| resource_rss_bytes | Total RSS of the process and registered children, in bytes |
| resource_cpu_percent | CPU usage of the process and children, as a percentage of all cores |
| resource_egress_bytes_total | Cumulative data-plane bytes charged by the egress bucket |
| resource_bucket_wait_ms_total | Cumulative token-bucket wait time, in milliseconds |
| resource_brake_paused | Whether a resource brake is currently pausing the data plane (1/0) |
| resource_brake_total | Number of times a brake has engaged |
| resource_brake_max_pause_total | Number of times the memory brake hit `maxPauseSecs` and resumed |
| resource_cpu_brake_max_pause_total | Number of times the CPU brake hit `maxPauseSecs` and resumed |

### Agent

| Field                        | Description                                                                 |
| ---------------------------- | --------------------------------------------------------------------------- |
| sys_cpu_cores                | Number of system CPU cores                                                  |
| sys_total_memory             | Total system memory, in bytes                                               |
| sys_used_memory              | System memory used, in bytes                                                |
| sys_available_memory         | System memory available, in bytes                                           |
| process_uptime               | Agent runtime, in seconds                                                   |
| process_id                   | Agent process id                                                            |
| process_cpu_percent          | CPU percentage used by the agent process                                    |
| process_memory_percent       | Memory percentage used by the agent process                                 |
| process_uptime               | Process uptime, in seconds                                                  |
| process_disk_read_bytes      | Average number of bytes read from disk by the agent process in a monitoring period (e.g., 10s), in bytes/s |
| process_disk_written_bytes   | Average number of bytes written to disk by the agent process in a monitoring period (e.g., 10s), in bytes/s |

### Connector

| Field                        | Description                                                                              |
| ---------------------------- | ---------------------------------------------------------------------------------------- |
| process_id                   | Connector process id                                                                     |
| process_uptime               | Process uptime, in seconds                                                               |
| process_cpu_percent          | CPU percentage used by the process, in %                                                 |
| process_memory_percent       | Memory percentage used by the process, in %                                              |
| process_disk_read_bytes      | Average number of bytes read from disk by the connector process in a monitoring period (e.g., 10s), in bytes/s |
| process_disk_written_bytes   | Average number of bytes written to disk by the connector process in a monitoring period (e.g., 10s), in bytes/s |

### taosX General Data Source Task

| Field                | Description                                                         |
| -------------------- | ------------------------------------------------------------------- |
| total_execute_time   | Total cumulative runtime of the task, in milliseconds               |
| total_written_rowsls | Total number of rows successfully written to TDengine (including duplicates) |
| total_written_points | Total number of successful write points (equal to the number of rows in the data block multiplied by the number of columns in the data block) |
| start_time           | Task start time (reset each time the task is restarted)             |
| written_rows         | Total number of rows successfully written to TDengine in this run (including duplicates) |
| written_points       | Number of successful write points in this run (equal to the number of rows in the data block multiplied by the number of columns in the data block) |
| execute_time         | Runtime of the task in this instance, in seconds                    |

### taosX TDengine V2 Task

| Field                 | Description                                                          |
| --------------------- | -------------------------------------------------------------------- |
| read_concurrency      | Number of data worker threads reading concurrently from the data source, also equals the number of worker threads writing concurrently to TDengine |
| total_stables         | Number of supertables to be migrated                                |
| total_updated_tags    | Total number of tags updated                                         |
| total_created_tables  | Total number of subtables created                                    |
| total_tables          | Number of subtables to be migrated                                   |
| total_finished_tables | Number of subtables that have completed data migration (may be greater than actual value if the task is interrupted and restarted) |
| total_success_blocks  | Total number of successful data blocks written                       |
| finished_tables       | Number of subtables that have completed migration in this run        |
| success_blocks        | Number of successful data blocks written in this run                 |
| created_tables        | Number of subtables created in this run                              |
| updated_tags          | Number of tags updated in this run                                   |

### taosX TDengine V3 Task

| Field                   | Description                                                    |
| ---------------------- | -------------------------------------------------------------- |
| total_messages         | Total number of messages received through TMQ                  |
| total_messages_of_meta | Total number of Meta type messages received through TMQ        |
| total_messages_of_data | Total number of Data and MetaData type messages received through TMQ |
| total_write_raw_fails  | Total number of failures in writing raw meta                    |
| total_success_blocks   | Total number of successful data blocks written                  |
| topics                 | Number of topics subscribed through TMQ                         |
| consumers              | Number of TMQ consumers                                         |
| messages               | Total number of messages received through TMQ in this run       |
| messages_of_meta       | Number of Meta type messages received through TMQ in this run   |
| messages_of_data       | Number of Data and MetaData type messages received through TMQ in this run |
| write_raw_fails        | Number of failures in writing raw meta in this run              |
| success_blocks         | Number of successful data blocks written in this run            |

### taosX Other Data Sources Task

These data sources include: InfluxDB, OpenTSDB, OPC UA, OPC DA, PI, CSV, MQTT, AVEVA Historian, and Kafka.

| Field                    | Description                                                  |
| ----------------------- | ----------------------------------------------------------- |
| total_received_batches  | Total number of data batches received through IPC Stream    |
| total_processed_batches | Number of batches processed                                  |
| total_processed_rows    | Total number of rows processed (equals the sum of rows in each batch) |
| total_inserted_sqls     | Total number of INSERT SQLs executed                         |
| total_failed_sqls       | Total number of failed INSERT SQLs                           |
| total_created_stables   | Total number of supertables created (may be greater than actual) |
| total_created_tables    | Total number of child tables attempted to create (may be greater than actual) |
| total_failed_rows       | Total number of rows failed to write                         |
| total_failed_point      | Total number of points failed to write                       |
| total_written_blocks    | Total number of raw blocks successfully written              |
| total_failed_blocks     | Total number of raw blocks failed to write                   |
| received_batches        | Total number of data batches received through IPC Stream in this task run |
| processed_batches       | Number of batches processed in this task run                 |
| processed_rows          | Total number of rows processed in this task run (equals the sum of rows in data-containing batches) |
| received_records        | Total number of data rows received through IPC Stream in this task run |
| inserted_sqls           | Total number of INSERT SQLs executed in this task run        |
| failed_sqls             | Total number of failed INSERT SQLs in this task run          |
| created_stables         | Number of supertables attempted to create in this task run (may be greater than actual) |
| created_tables          | Number of child tables attempted to create in this task run (may be greater than actual) |
| failed_rows             | Number of rows failed to write in this task run              |
| failed_points           | Number of points failed to write in this task run            |
| written_blocks          | Number of raw blocks successfully written in this task run   |
| failed_blocks           | Number of raw blocks failed to write in this task run        |

### Kafka Data Source Metrics

| Field                          | Description                         |
| ----------------------------- | ---------------------------- |
| kafka_consumers               | Number of Kafka consumers in this run  |
| kafka_total_partitions        | Total number of Kafka topic partitions           |
| kafka_consuming_partitions    | Number of partitions being consumed in this run |
| kafka_consumed_messages       | Number of messages consumed in this run |
| total_kafka_consumed_messages | Total number of messages consumed           |

## taosX Data Parsing Plugin

When integrating with kafka/mqtt message middleware, it is necessary to parse the original data. If json/regex and other pattern parsers cannot meet the parsing requirements, and UDT (custom parsing script) also cannot meet the performance requirements, you can customize a data parsing plugin.

### Plugin Overview

The taosX Parser plugin is a dynamic library compatible with the C ABI, developed in C/Rust language. This dynamic library must implement the agreed API and be compiled into a dynamic library that can run correctly in the taosX operating environment. It is then copied to the specified location to be loaded by taosX at runtime and called during the data Parsing phase.

### Plugin Deployment

After the plugin development is completed, the compilation environment needs to be compatible with the target operating environment. Copy the compiled plugin dynamic library to the plugin directory. After taosX starts, the system initializes and loads the plugin the first time it is used. You can check whether it is loaded successfully on the kafka or mqtt data access configuration page in explorer.

The plugin directory reuses the plugins configuration in the `taosx.toml` configuration file, appending `/parsers` as the plugin installation path. The default value in UNIX environment is `/usr/local/taos/plugins/parsers`, and in Windows it is `C:\TDengine\plugins\parsers`.

### Inspecting Plugin Information

Use the `taosx plugins info` subcommand to inspect the cryptographic hash, ELF binary metadata, and exported plugin name, version, and ABI version of Linux `.so` parser plugins:

```shell
taosx plugins info [--json] [PATH]...
```

**Arguments and Options**

- `[PATH]...`: Optional. One or more plugin files or directories to inspect. When omitted, the command scans `${plugins_home}/parsers` (configured via `--plugins-home <PLUGINS_HOME>`, the `PLUGINS_HOME` environment variable, or `plugins_home` in the file specified by `-c, --config <CONFIG>`; defaults to `/usr/local/taos/plugins/parsers` on Linux), ignoring subdirectories and dot-prefixed hidden files.
- `--json`: Print the inspection report as JSON for scripting and automated verification.

**Behavior and Notes**

- On a compatible Linux host, the command loads matching Linux ELF shared libraries and reads `parser_name`, `parser_version`, and `parser_abi_version`. When a file is not a shared library, is a plain file, or targets another architecture or OS (for example, inspecting a Linux `.so` on macOS), dynamic loading is safely skipped and reported as `probe: skipped (...)` while still returning the format and SHA-256 fingerprint.
- If loading a compatible Linux shared library or reading its ABI symbols fails, that entry reports `probe: failed (...)` (`"probe-failed"` in JSON output).
- Passing an explicit `PATH` that does not exist exits with a non-zero status. When `[PATH]...` is omitted and the default `${plugins_home}/parsers` directory is absent or empty, the command outputs `No plugins found.` and exits with status `0`.
- The command executes synchronously after argument and configuration parsing, without starting the service runtime or requiring a writable log directory.
- Because inspecting compatible Linux shared libraries loads them into the current process, only inspect trusted plugin files.

**Examples**

1. Scan the configured parser directory and inspect plugin metadata on Linux:

```shell
# Specify a configuration file via -c or override via PLUGINS_HOME
taosx -c /etc/taos/taosx.toml plugins info
```

Sample output:

```text
plugins_dir: /usr/local/taos/plugins/parsers
file:    /usr/local/taos/plugins/parsers/libhebeipower.so
plugin:  hebeipower
version: 0.1.0 (abi-2)
format:  ELF64 (x86_64)
sha256:  f067eeff50882c0882a0b2a56e41bdf1cebfbf17942f07dfca8f41230d0b80e8
```

2. Inspect a specific plugin file directly:

```shell
taosx plugins info /usr/local/taos/plugins/parsers/libhebeipower.so
```

Sample output:

```text
file:    /usr/local/taos/plugins/parsers/libhebeipower.so
plugin:  hebeipower
version: 0.1.0 (abi-2)
format:  ELF64 (x86_64)
sha256:  f067eeff50882c0882a0b2a56e41bdf1cebfbf17942f07dfca8f41230d0b80e8
```

3. Print the inspection report in JSON format:

```shell
taosx plugins info --json /usr/local/taos/plugins/parsers/libhebeipower.so
```

Sample output:

```json
{
  "plugins_dir": null,
  "plugins": [
    {
      "file": "/usr/local/taos/plugins/parsers/libhebeipower.so",
      "format": {
        "kind": "ELF64",
        "os": "linux",
        "arch": "x86_64",
        "endian": "little",
        "is_shared_lib": true
      },
      "sha256": "f067eeff50882c0882a0b2a56e41bdf1cebfbf17942f07dfca8f41230d0b80e8",
      "probe": {
        "status": "probed",
        "name": "hebeipower",
        "version": "0.1.0",
        "abi_version": 2
      }
    }
  ]
}
```

### Plugin API Description

:::warning

The current plugin ABI contract described in this section is supported starting from version 3.4.1.15 and does not support older taos-explorer and taosX versions. To develop or maintain plugins for those versions, use the ABI contract in the [TDengine 3.4.0 taosX data parsing plugin documentation](#legacy-parser-abi).

:::

#### 1. Get Plugin Name

Get the plugin name for display on the frontend.

**Function Signature**: const char* parser_name()

**Return Value**: A null-terminated static string pointer. The string lifetime must cover the whole plugin lifetime. The plugin must not allocate this return value on the heap and require taosX to release it.

#### 2. Get Plugin Version

Plugin version, useful for troubleshooting.

**Function Signature**: const char* parser_version()

**Return Value**: A null-terminated static string pointer. The string lifetime must cover the whole plugin lifetime. The plugin must not allocate this return value on the heap and require taosX to release it.

#### 3. Configure Parser

Parse a string argument into a configuration object, for internal use only.

**Function Signature**: parser_resp_t parser_new(char* ctx, uint32_t len);

char* ctx: User-defined configuration string.

uint32_t len: The binary length of this string (excluding `\0`).

**Return Value**:

```c
struct parser_resp_t {
  int e;    // 0 if success.
  void* p;  // Success if contains.
}
```

When object creation fails, e is not 0.

When creation is successful, e = 0, p is the parser object.

#### 4. Parse Data

**Function Signature**:

Parse the input payload and return the result in JSON format [u8]. The returned JSON will be fully decoded using the default JSON parser (expanding the root array and all objects).

```c
typedef enum ParserMutateStatus {
  PARSER_MUTATE_OK = 0,
  PARSER_MUTATE_BUFFER_TOO_SMALL = 1,
  PARSER_MUTATE_ERROR = 2,
} ParserMutateStatus;

uint32_t parser_abi_version(void);

ParserMutateStatus parser_mutate(
  void* parser,
  const uint8_t* in_ptr, uint32_t in_len,
  uint8_t* out_ptr, uint32_t out_cap,
  uint32_t* out_len, uint32_t* required_cap
);
```

`uint32_t parser_abi_version(void)`: Returns the parser plugin ABI version. taosX currently supports only parser plugins that return `2`.

`ParserMutateStatus`: The return status of `parser_mutate`.

- `PARSER_MUTATE_OK`: Parsing succeeded, and the output has been written to `out_ptr`.
- `PARSER_MUTATE_BUFFER_TOO_SMALL`: The output buffer is too small. The caller should resize the buffer to at least `required_cap` and retry.
- `PARSER_MUTATE_ERROR`: Parsing failed or the arguments are invalid.

`void* parser`: Object pointer generated by parser_new;

`const uint8_t* in_ptr`: Pointer to the input Payload;

`uint32_t in_len`: Byte length of the input Payload (excluding `\0`);

`uint8_t* out_ptr`: Pointer to the output buffer allocated and owned by taosX. The plugin may only write the result into this buffer, and must not return, cache, or free output memory allocated by the plugin.

`uint32_t out_cap`: Maximum number of bytes that can be written to `out_ptr`.

`uint32_t* out_len`: Actual length of the JSON bytes written to `out_ptr`.

`uint32_t* required_cap`: When returning `PARSER_MUTATE_BUFFER_TOO_SMALL`, the plugin must write the minimum capacity required for the complete output. taosX will use this value to resize the buffer and retry.

**Memory Ownership**:

- Output memory is always owned and released by taosX.
- The plugin is only responsible for writing the complete JSON bytes into the buffer pointed to by `out_ptr`.
- The plugin must not return output memory allocated by the plugin, and must not require taosX to call an extra release function for parser output.
- The old `parser_free_output` API has been removed. ABI v2 no longer supports that ownership model.

**Return Value Constraints**:

- Return `PARSER_MUTATE_OK` on success, and guarantee `out_len <= out_cap`.
- Return `PARSER_MUTATE_BUFFER_TOO_SMALL` when the output buffer is too small, and write `required_cap`.
- Return `PARSER_MUTATE_ERROR` for other errors.

#### 5. Release the Parser

Release the memory of the parser object.

**Function Signature**: void parser_free(void* parser);

void* parser: Pointer to the object generated by parser_new.

### Legacy Parser ABI Archive {#legacy-parser-abi}

:::warning

The following API description is archived from the TDengine v3.4.0 documentation for maintaining plugins used by taosX/taosExplorer versions earlier than v3.4.1.15. It does not describe the current ABI above. New plugins must use the current ABI.

:::

#### 1. Get Plugin Name {#legacy-parser-api-1}

Get the plugin name for display on the frontend.

**Function Signature**: const char* parser_name()

**Return Value**: String.

#### 2. Get Plugin Version {#legacy-parser-api-2}

Plugin version, useful for troubleshooting.

**Function Signature**: const char* parser_version()

**Return Value**: String.

#### 3. Configure Parser {#legacy-parser-api-3}

Parse a string argument into a configuration object, for internal use only.

**Function Signature**: parser_resp_t parser_new(char* ctx, uint32_t len);

char* ctx: User-defined configuration string.

uint32_t len: The binary length of this string (excluding `\0`).

**Return Value**:

```c
struct parser_resp_t {
  int e;    // 0 if success.
  void* p;  // Success if contains.
}
```

When object creation fails, e is not 0.

When creation is successful, e = 0, p is the parser object.

#### 4. Parse Data {#legacy-parser-api-4}

**Function Signature**:

Parse the input payload and return the result in JSON format [u8]. The returned JSON will be fully decoded using the default JSON parser (expanding the root array and all objects).

```c
const char* parser_mutate(
  void* parser,
  const uint8_t* in_ptr, uint32_t in_len,
  uint8_t** out_ptr, uint32_t* out_len
);
```

`void* parser`: Object pointer generated by parser_new;

`const uint8_t* in_ptr`: Pointer to the input Payload;

`uint32_t in_len`: Byte length of the input Payload (excluding `\0`);

`uint8_t** out_ptr`: Receives the address of the output JSON data. The caller passes the address of a pointer variable, and the plugin writes the data address through `*out_ptr`. A NULL value of `*out_ptr` indicates no output.

`uint32_t * out_len`: Output length of the JSON string.

**Return Value**: When the call is successful, the return value is NULL.

#### 5. Release the Parser {#legacy-parser-api-5}

Release the memory of the parser object.

**Function Signature**: void parser_free(void* parser);

void* parser: Pointer to the object generated by parser_new.

---
title: taosd Reference
sidebar_label: taosd
---

taosd is the core service of the TDengine database engine, and its configuration file is by default located at `/etc/taos/taos.cfg`, but you can also specify a configuration file in a different path. This section provides a detailed introduction to the command-line parameters of taosd and the configuration parameters in the configuration file.

## Command Line Parameters

The command line parameters for taosd are as follows:

- -a `<json file>`: Specifies a JSON file containing various configuration parameters for service startup, formatted like `{"fqdn":"td1"}`. For details on configuration parameters, please refer to the next section.
- -c `<directory>`: Specifies the directory where the configuration file is located.
- -s: Exports mnode metadata (SDB) to `sdb.json` in the current working directory. See [Exporting and Importing Metadata](#exporting-and-importing-metadata).
- -mSdb `<json file>`: Imports an edited `sdb.json` and writes it back to the mnode metadata file. See [Exporting and Importing Metadata](#exporting-and-importing-metadata).
- -fMnode: Writes mnode metadata to disk offline and truncates the mnode WAL. See [Exporting and Importing Metadata](#exporting-and-importing-metadata).
- -dTxn: Deletes every transaction record in the mnode offline. See [Exporting and Importing Metadata](#exporting-and-importing-metadata).
- -C: Prints configuration information.
- -e: Specifies environment variables, formatted like `-e 'TAOS_FQDN=td1'`.
- -r: Starts repair mode. Two modes are supported: `--mode force` (in-place local repair) and `--mode copy` (copy vnode data from a healthy source node).
- -k: Retrieves the machine code.
- -dm: Enables memory scheduling.
- -V: Prints version information.

## Repair Mode

Use `taosd -r` to start repair mode. Two modes are supported:

- **Force mode**: In-place repair of local vnodes with specified repair targets.
- **Copy mode**: When the volume of corrupted data is too large for regular repair mode to handle within acceptable time, copy vnode files directly from a healthy source node to the target node.

### Force Mode Syntax

```bash
taosd -r --mode force --node-type vnode [--backup-path <path>] \
  --repair-target <target> [--repair-target <target>]...
```

### Repair Target Grammar

Each `--repair-target` value uses the following grammar:

```text
<file-type>:<key>=<value>[:<key>=<value>]...
```

Rules:

- `<file-type>` must be the first segment.
- Supported file types are `meta`, `tsdb`, and `wal`.
- Key order is not significant, but examples in this document use a consistent order.
- Repeating the same key in one target is invalid.
- Repeating the same repair object across multiple targets is invalid.
- For `tsdb`, `fileid=*` means all file sets in the target vnode, and it cannot be mixed with explicit `fileid=<n>` targets in the same vnode.

### Supported Targets

| File Type | Required Keys | Optional Keys | Default Strategy | Supported Strategies |
| --- | --- | --- | --- | --- |
| `meta` | `vnode` | `strategy` | `from_uid` | `from_uid`, `from_redo` |
| `tsdb` | `vnode`, `fileid` | `strategy` | `drop_invalid_only` | `drop_invalid_only`, `head_only_rebuild`, `full_rebuild` |
| `wal` | `vnode` | none | none | none |

Additional notes:

- `fileid` is only valid for `tsdb`, and it is required in the current phase. Use `fileid=<n>` to repair one file set, or `fileid=*` to repair all file sets in one vnode.
- `fileid=*` and explicit `fileid=<n>` targets are mutually exclusive within the same vnode.
- `strategy` is not currently supported for `wal`.
- `--backup-path` is global for the whole repair startup, not per target.
- TSDB repair strategies behave as follows:
  - `drop_invalid_only`: only remove obviously bad missing-file cases before any deep scan. It does not inspect size-mismatch corruption against `current.json`.
  - `head_only_rebuild`: deep-scan valid core blocks and rebuild `.head` only; keep `.data` unchanged and drop `.sma` if SMA metadata is unusable.
  - `full_rebuild`: deep-scan valid core blocks and rebuild the full core payload with the existing writer path.
  - Use `head_only_rebuild` or `full_rebuild` when you need recovery behavior for size-mismatch corruption.

### Force Mode Limitations

- Only `--node-type vnode` is supported.
- `taosd -r --mode force` without `--node-type` or `--repair-target` is invalid.
- `--backup-path` and `--repair-target` cannot be used with `--mode copy`.
- The older repair parameters `--file-type`, `--vnode-id`, and `--replica-node` have been removed from this interface.

### Force Mode Examples

Repair meta on one vnode and use the default strategy:

```bash
taosd -r --mode force --node-type vnode \
  --repair-target meta:vnode=3
```

Repair one TSDB file set and use an explicit strategy:

```bash
taosd -r --mode force --node-type vnode \
  --repair-target tsdb:vnode=5:fileid=1809:strategy=head_only_rebuild
```

Repair one TSDB file set and force a full core rebuild:

```bash
taosd -r --mode force --node-type vnode \
  --repair-target tsdb:vnode=5:fileid=1809:strategy=full_rebuild
```

Repair all TSDB file sets in one vnode with one target:

```bash
taosd -r --mode force --node-type vnode \
  --repair-target 'tsdb:vnode=5:fileid=*'
```

Repair multiple targets in one startup:

```bash
taosd -r --mode force --node-type vnode --backup-path /tmp/repair-bak \
  --repair-target meta:vnode=3 \
  --repair-target tsdb:vnode=5:fileid=1809 \
  --repair-target wal:vnode=6
```

### Copy Mode

Copy mode copies files for specified vnodes directly from a healthy source node to the current (target) node. This is intended for scenarios where the volume of corrupted data is too large for regular repair mode to handle within acceptable time.

#### Copy Mode Syntax

```bash
taosd -r --mode copy --node-type vnode --source-cfg <path> \
  [--source-host <host>] --vnode <id>[,<id>|<id>-<id>]...
```

#### Copy Mode Options

| Option | Required | Description |
| --- | --- | --- |
| `--source-cfg` | Yes | Path to the source node's `taos.cfg` configuration file, or the directory containing it |
| `--source-host` | No | SSH host of the source node; omit for local source |
| `--vnode` | Yes | Comma-separated list of vnode IDs to copy; ranges with `-` are supported (e.g., `3,5-8,10`) |

#### Copy Mode Limitations

- Only `--node-type vnode` is supported.
- Windows is not currently supported for copy mode.
- `--backup-path` and `--repair-target` cannot be used with `--mode copy`.
- Remote mode requires passwordless SSH access (BatchMode).

#### Copy Mode Examples

Copy a single vnode from a local source node:

```bash
taosd -r --mode copy --node-type vnode \
  --source-cfg /data/source-cluster/taos.cfg \
  --vnode 3
```

Copy multiple vnodes from a local source node (specifying config directory):

```bash
taosd -r --mode copy --node-type vnode \
  --source-cfg /etc/taos/ \
  --vnode 3,5,8
```

Copy vnodes from a remote source node:

```bash
taosd -r --mode copy --node-type vnode \
  --source-cfg /etc/taos/taos.cfg \
  --source-host 192.168.1.100 \
  --vnode 3,5
```

## Exporting and Importing Metadata

mnode metadata (SDB, including dnodes, vgroups, databases, users, and global configuration) is stored in binary form in `<dataDir>/mnode/data/sdb.data`. When a cluster failure or incorrect metadata cannot be repaired with SQL, you can export it to a JSON file, edit it, and import it back. This is supported starting from `v3.4.2.8`. For the procedure, see [Editing mnode Metadata Offline](../02-operations/04-maintenance.md#editing-mnode-metadata-offline).

:::warning

Editing metadata offline is a high-risk operation. An incorrect change can make cluster metadata inconsistent or prevent the cluster from starting. Back up the `<dataDir>/mnode` directory first, and use this only when you understand the effect of the change.

:::

### Related Commands

| Command | When to run | Description |
| --- | --- | --- |
| `FLUSH MNODE;` | The cluster is running | SQL statement. Writes the in-memory metadata of the mnode leader to `sdb.data` and truncates the WAL. taosd keeps running. See [Flush Management Node](../../05-tdengine-sql/08-cluster-management/01-node.md#flush-management-node). |
| `taosd -fMnode` | taosd on this node is stopped. For a multi-replica mnode, every mnode is stopped | Reads `sdb.data`, replays the WAL after it, writes `sdb.data` again, truncates the WAL, and exits |
| `taosd -s` | taosd on this node is stopped, and `FLUSH MNODE` or `taosd -fMnode` has already been run | Exports metadata to `sdb.json` in the current working directory and exits |
| `taosd -mSdb <json file>` | Same as above | Rebuilds all metadata from the JSON file, writes it to `sdb.data`, and exits |
| `taosd -dTxn` | Same as above | Rewrites `sdb.data` without transaction records, which deletes every unfinished transaction in the mnode, and exits |

Notes:

- These commands locate the data directory from `dataDir` in the configuration file. If the configuration file is not in the default path, add `-c`, for example `taosd -c /etc/taos -fMnode`.
- `taosd -s`, `taosd -mSdb`, and `taosd -dTxn` read `sdb.data` only and do not replay the WAL. If you skip `FLUSH MNODE` or `taosd -fMnode`, the export can miss recent changes. After import, changes still in the WAL are replayed on the next start and overwrite the manual edits.
- If a transaction was running when taosd stopped, `taosd -fMnode` neither continues nor rolls back that transaction. It keeps the transaction as it was. The next normal mnode start continues it.

### sdb.json Format

`taosd -s` writes a file with the following structure (content shortened):

```json
{
  "sver": "1",
  "applyIndex": "12345",
  "applyTerm": "1",
  "applyConfig": "1",
  "maxIds": { "cluster": "0", "dnode": "3", "vgroup": "10" },
  "tableVers": { "cluster": "1", "dnode": "5", "vgroup": "20" },
  "records": [
    {
      "type": "dnode",
      "status": "4",
      "sver": "2",
      "fields": {
        "id": "1",
        "createdTime": "1700000000000",
        "updateTime": "1700000001000",
        "port": "6030",
        "fqdn": "node1.example.com"
      },
      "rawData": "AQIDBA=="
    }
  ]
}
```

Top-level fields:

- `applyIndex`, `applyTerm`, and `applyConfig`: the Raft apply position of the metadata.
- `maxIds`: the largest ID already allocated for each metadata type.
- `tableVers`: the version of each metadata type.
- `records`: the metadata records. Each record contains:
  - `type`: the record type, such as `dnode`, `vgroup`, `db`, `config`, `arb_group`, or `trans`.
  - `status` and `sver`: the record status and record format version. Do not change them.
  - `fields`: a readable view of the record. For some types, some of these fields take effect on import, as described below. The other fields are for inspection only.
  - `rawData`: the base64 encoding of the original binary record. Import restores the record from this value. Do not edit it by hand.

:::note

Every value in `sdb.json`, including numbers, is a quoted string. Keep that form when editing, for example `"port": "6031"`. If you write an unquoted number, such as `"port": 6031`, the field is stored as 0.

:::

### Import Rules

`taosd -mSdb` imports a file with these rules:

1. **Full replacement**: Existing metadata is cleared, then every record in `records` is imported. A record removed from `records` is not written back to `sdb.data`. Omitting a record deletes it.
2. **`rawData` is authoritative**: Each record is restored from `rawData`. For the types in the table below, a field that appears in `fields` then overwrites the restored value. A field that does not appear keeps the restored value.
3. **Top-level fields take effect**: `applyIndex`, `applyTerm`, `applyConfig`, `maxIds`, and `tableVers` are written back from the JSON file.
4. **No consistency check**: Import does not check consistency across records, for example whether a database referenced by a vgroup exists. You must keep the file consistent.

Record types and fields that can be changed through `fields`:

| `type` | Editable fields | Description |
| --- | --- | --- |
| `dnode` | `fqdn`, `port` | Correct the node address after a node is moved |
| `vgroup` | `replica`, `replicas[].dnodeId` | Correct the dnode that holds a vgroup replica |
| `db` | `replications`, `buffer`, `walLevel` | |
| `cluster` | `name` | |
| `config` | `value` | Applies only when `dtype` is Boolean, integer, or floating point. A string configuration cannot be changed through `fields`. After the change, also increase `tsmmConfigVersion`. See below. |
| `compact` | `compactId`, `startTime`, `dbname` | The nested `compactDetail` array is for inspection only |
| `arb_group` | See [Arbitration Group Fields](#arbitration-group-fields) | Supported starting from `v3.4.3.12` |

For every other type, including `mnode`, `user`, and `trans`, `fields` is for inspection only. On import you can keep the record unchanged or delete the whole record.

**Increase `tsmmConfigVersion` after changing global configuration**

The record whose `type` is `config` and whose `fields.name` is `tsmmConfigVersion` is the version of the global configuration. A dnode or client fetches the configuration again only after it sees a new version. After you change `value` on any `config` record, set `value` on the `tsmmConfigVersion` record to a larger number in the same import. Adding 1 is recommended. Otherwise the change does not take effect.

#### Arbitration Group Fields

An `arb_group` record is the arbitration group of a two-replica database. You can view it online with [`SHOW ARBGROUPS`](../../05-tdengine-sql/09-system-info/03-show.md#show-arbgroups). The exported `fields` are:

| Field | Editable | Description |
| --- | --- | --- |
| `vgId` | No | vgroup ID of the arbitration group. This is the record key and is for inspection only |
| `dbUid` | Yes | UID of the database |
| `member0.dnodeId`, `member1.dnodeId` | Yes | dnode ID of each replica |
| `member0.token`, `member1.token` | Yes | Token of each replica, at most 31 characters |
| `isSync` | Yes | Whether the two replicas are synchronized. The value is 0 or 1 |
| `code` | Yes | The most recent error code of the arbitration group |
| `updateTimeMs` | Yes | Time when the arbitration group state was updated |
| `assignedLeader.assignedDnodeId` | Yes | dnode ID assigned as leader |
| `assignedLeader.token` | Yes | Token of the assigned leader, at most 31 characters |
| `assignedLeader.assignAcked` | Yes | Whether the leader assignment has been acknowledged. The value is 0 or 1 |
| `version` | Yes | Arbitration group version |

`isSync` and `assignedLeader.assignAcked` must be 0 or 1. If a token is longer than 31 characters, or a 0/1 field has another value, that field change is ignored and an error is written to the log.

## Configuration Parameters

Configuration parameters are divided into two categories:

|Parameter Type      |  Description                     |  Scope    | Modification Method              | View Parameter Command            |
|:------------|:-------------------------|:-----------|:---------------------|:---------------------|
| Global Configuration Parameters  | Parameters shared by all nodes in the cluster     |  Entire Cluster   | 1. Modify via SQL.   | show variables; |
| Local Configuration Parameters  | Parameters configured individually for each cluster node  |  Single Node    | 1. Modify via SQL; 2. Modify via taos.cfg configuration file. | show dnode `<dnode_id>` variables;|

Additional Notes:

1. Method to modify global configuration parameters via SQL: `alter all dnodes 'parameter_name' 'parameter_value';`, Whether the modifications take effect immediately, please refer to the "Dynamic Modification" description for each parameter.
2. Method to modify local configuration parameters via SQL: `alter dnode <dnode_id> 'parameter_name' 'parameter_value';`, Whether the modifications take effect immediately, please refer to the "Dynamic Modification" description for each parameter.
3. For a parameter marked "Modifiable via SQL, takes effect after restart", `show variables` / `show local variables` / `show dnode <dnode_id> variables` show the new value immediately after the modification, but the value is not actually in effect in the running process until that node restarts. Use the `reboot` column in the result to check this: `true` means the value was altered but a restart is still pending; `false` means no restart is needed (or the item was never altered at runtime). The flag is cleared automatically when the process restarts.
4. From 3.4.0.0, to prevent configuration file tampering, the `forceReadConfig` parameter has been removed. Except for the first startup, configuration items will not be loaded from the configuration file. If you need to modify configuration parameters, use the `ALTER` command and modify them via SQL.
5. For dynamic modification methods of configuration parameters, please refer to [Node Management](../../05-tdengine-sql/08-cluster-management/01-node.md).
6. Some parameters exist in both the client (taosc) and server (taosd), with different scopes and meanings in different contexts. For details, please refer to [TDengine Configuration Parameter Scope Comparison](10-config-scope.md).

### Connection Related

| Parameter Name         | Supported Version       | Dynamic Modification                                         | Description                                                  |
| ---------------------- | ----------------------- | ------------------------------------------------------------ | ------------------------------------------------------------ |
| firstEp                |                         | Not supported                                                | Endpoint of the first dnode in the cluster that taosd actively connects to at startup, default value localhost:6030 |
| secondEp               |                         | Not supported                                                | Endpoint of the second dnode in the cluster that taosd tries to connect to if the firstEp is unreachable, no default value |
| fqdn                   |                         | Not supported                                                | The service address that taosd listens on, default is the first hostname configured on the server |
| serverPort             |                         | Not supported                                                | The port that taosd listens on, default value 6030           |
| compressMsgSize        |                         | Supported, effective after restart                           | Whether to compress RPC messages; -1: do not compress any messages; 0: compress all messages; N (N>0): only compress messages larger than N bytes; default value -1 |
| rpcCrcEnable           | v3.4.2.4                 | Supported, effective after restart                           | Whether to verify CRC32C on RPC messages; must be consistent across all nodes and clients (a side with crc enabled rejects messages from a side with crc disabled); default value 1 |
| shellActivityTimer     |                         | Supported, effective immediately                             | Duration in seconds for the client to send heartbeat to mnode, range 1-120, default value 3 |
| numOfRpcSessions       |                         | Supported, effective after restart                           | Maximum number of connections supported by RPC, range 1-100000, default value 30000 |
| numOfRpcThreads        |                         | Supported, effective after restart                           | Number of threads for receiving and sending RPC data, range 1-1024, default value is half of the CPU cores (limited to [2, 100] on Linux and [2, 4] on Windows)|
| numOfTaskQueueThreads  |                         | Supported, effective after restart                           | Number of threads for client to process RPC messages, range 4-1024, default value is twice the CPU cores (not less than 16) |
| rpcQueueMemoryAllowed  |                         | Supported, effective immediately                             | Maximum memory allowed for received RPC messages in dnode, in bytes, range 104857600-INT64_MAX, default value is 1/10 of server memory |
| resolveFQDNRetryTime   | Cancelled after 3.x     | Not supported                                                | Number of retries when FQDN resolution fails                 |
| timeToGetAvailableConn | Cancelled after 3.3.4.x | Maximum waiting time to get an available connection, range 10-50000000, in milliseconds, default value 500000 |                                                              |
| maxShellConns          | Cancelled after 3.x     | Supported, effective after restart                           | Maximum number of connections allowed                        |
| maxRetryWaitTime       |                         | Supported, effective after restart                           | Maximum timeout for reconnection,calculated from the time of retry,range is 3000-86400000,in milliseconds, default value 20000 |
| `maxRetryTimes` | | Supported, effective after restart | Base retry count for query scheduling tasks. Integer, range 1-1000, default 12. The scheduler multiplies this value by a fixed factor of 3, then takes the greater of that result and either the count derived from `maxRetryWaitTime` or the number of candidate nodes, depending on the task type. This value is not a total query timeout |
| shareConnLimit         | Added in 3.3.4.0        | Supported, effective after restart                           | Number of requests a connection can share, range 1-512, default value 16 |
| readTimeout            | Added in 3.3.4.0        | Supported, effective after restart                           | Minimum timeout for a single request, range 64-604800, in seconds, default value 900 |
| mqttPort               | After 3.3.6.23          | Not supported                                                | MQTT service listening port, range 1-65056, default value 6057 |
| enableTLS              | After 3.3.8.4           | Supported, effective immediately                             | Whether to enable TLS connection; 0: disable, 1: enable; default value 0 |
| enableSasl             | After 3.4.0.0           | Supported, effective immediately                             | Whether to enable SASL authentication; 0: disable, 1: enable; default value 0 |
| rpcRecvLogThreshold    | After 3.3.8.4           | Supported, effective immediately                             | RPC receive log threshold, RPC requests exceeding this time will be logged, range 1-1048576, in seconds, default value 3 |

### Monitoring Related

| Parameter Name     | Supported Version | Dynamic Modification               | Description                                                  |
| ------------------ | ----------------- | ---------------------------------- | ------------------------------------------------------------ |
| monitor            |                   | Supported, effective immediately   | Whether to collect and report monitoring data, 0: off; 1: on; default value 1 |
| monitorFqdn        |                   | Supported, effective after restart | The FQDN of the server where the taosKeeper service is located, default value none |
| monitorPort        |                   | Supported, effective after restart | The port number listened to by the taosKeeper service, default value 6043 |
| monitorInterval    |                   | Supported, effective immediately   | The time interval for recording system parameters (CPU/memory) in the monitoring database, in seconds, range 1-86400, default value 30 |
| monitorMaxLogs     |                   | Supported, effective immediately   | Number of cached logs pending report                         |
| monitorComp        |                   | Supported, effective after restart | Whether to use compression when reporting monitoring logs    |
| monitorLogProtocol |                   | Supported, effective immediately   | Whether to print monitoring logs                             |
| monitorForceV2     |                   | Supported, effective immediately   | Whether to use V2 protocol for reporting                     |
| telemetryReporting |                   | Supported, effective immediately   | Whether to upload telemetry, 0: do not upload, 1: upload, default value 1 |
| telemetryServer    |                   | Not supported                      | Telemetry server address                                     |
| telemetryPort      |                   | Not supported                      | Telemetry server port number                                 |
| telemetryInterval  |                   | Supported, effective immediately   | Telemetry upload interval, in seconds, default 86400         |
| crashReporting     |                   | Supported, effective immediately   | Whether to upload crash information; 0: do not upload, 1: upload; default value 1 |
| enableMetrics      | After 3.7.0.0     | Supported, effective immediately   | Whether to enable write diagnostic tool to collect and upload write metrics; 0: disable, 1: enable; default value 0 |
| metricsInterval    | After 3.7.0.0     | Supported, effective immediately   | Interval for write diagnostic tool to upload write metrics, in seconds, range 1-3600, default value 30 |
| metricsLevel       | After 3.7.0.0     | Supported, effective immediately   | Level of write metrics collected by diagnostic tool; 0: collect only important metrics, 1: collect all metrics; default value 0 |

### Query Related

| Parameter Name           | Supported Version | Dynamic Modification               | Description                                                  |
| ------------------------ | ----------------- | ---------------------------------- | ------------------------------------------------------------ |
| countAlwaysReturnValue   |                   | Supported, effective immediately   | Whether count/hyperloglog/bit_and/bit_or/bit_xor functions return a value when input data is empty or NULL; 0: return empty row, 1: return; default value 1; When this parameter is set to 1, if the query contains an INTERVAL clause or the query uses TSMA, and the corresponding group or window has empty or NULL data, the corresponding group or window will not return a query result; Note that this parameter should be consistent between client and server |
| tagFilterCache           |                   | Supported, effective immediately   | Whether to cache tag filter results                          |
| stableTagFilterCache     | since 3.3.8.6     | Supported, effective immediately   | In stream computing, whether to cache filter results of equal condition of tags. It will not become invalid due to adding or deleting child tables or updating the tag values or modifying super table tags. |
| streamVcColsCache        | since v3.4.3.12   | Supported, effective immediately   | Whether to cache the full `ins_virtual_child_columns` scan result used by virtual super table stream calculations; 0: disable, 1: enable; default value 1 |
| streamVcColsCacheSize    | since v3.4.3.12   | Supported, effective immediately   | Process-wide memory limit per dnode for cached `ins_virtual_child_columns` scan results used by virtual super table stream calculations, in bytes; range 0-9223372036854775807, default value 2147483648; 0 disables the cache and releases cached blocks |
| streamVtResolveShare     | since v3.4.4.2    | Supported, effective immediately   | Whether to share virtual super table stream readers' resolved vtable column/tag maps (colMap/tagMap) within a vnode; 0: disable, 1: enable; default value 1. Trades CPU for memory; does not reduce resolve RPCs or metadata scans, and streams with different tag filters do not share while still paying the hashing/comparison cost |
| streamVtResolveShareSize | since v3.4.4.2    | Supported, effective immediately   | Process-wide memory limit per dnode for shared vtable resolve results used by virtual super table stream calculations, in bytes; range 0-9223372036854775807, default value 536870912; 0 disables sharing |
| metaEntryCacheSize       | since  3.3.6.35   | Supported, effective immediately   | The reserved memory size to cache meta tags                  |
| queryRspPolicy           |                   | Supported, effective immediately   | Query response strategy                                      |
| queryUseMemoryPool       |                   | Supported, effective after restart | Whether query will use memory pool to manage memory, default value: 1 (on); 0: off, 1: on |
| minReservedMemorySize    |                   | Supported, effective immediately   | The minimum reserved system available memory size, all memory except reserved can be used for queries, unit: MB, default value: 0 (when set to 0, the system will automatically calculate the reserved memory size), value range 1024-1000000000 |
| singleQueryMaxMemorySize |                   | Not supported                      | The memory limit that a single query can use on a single node (dnode), exceeding this limit will return an error, unit: MB, default value: 0 (no limit), value range 0-1000000000 |
| filterScalarMode         |                   | Supported, effective after restart | Force scalar filter mode, 0: off; 1: on, default value 0     |
| queryRsmaTolerance       |                   | Not supported                      | Internal parameter, tolerance time for determining which level of rsma data to query, in milliseconds |
| pqSortMemThreshold       |                   | Not supported                      | Internal parameter, memory threshold (MB) for sorting and DISTINCT aggregation spill-to-disk |
| updateCacheBatch         | After 3.3.4.11    | Not supported                      | Whether to batch update cache; default value true |
| sessionControl           | After 3.4.0.0     | Supported, effective after restart | Whether to enable session control function; default value true |
| sessionPerUser           | After 3.4.0.0     | Supported, effective immediately   | Maximum number of sessions allowed per user, -1 means no limit, range -1-INT32_MAX, default value -1 |
| sessionConnTime          | After 3.4.0.0     | Supported, effective immediately   | Session connection time limit, -1 means no limit, range -1-INT32_MAX, in seconds, default value -1 |
| sessionConnIdleTime      | After 3.4.0.0     | Supported, effective immediately   | Session idle time limit, -1 means no limit, range -1-INT32_MAX, in seconds, default value -1 |
| sessionMaxConcurrency    | After 3.4.0.0     | Supported, effective immediately   | Maximum concurrency per session, -1 means no limit, range -1-INT32_MAX, default value -1 |
| sessionMaxCallVnodeNum   | After 3.4.0.0     | Supported, effective immediately   | Maximum number of vnode calls per session, -1 means no limit, range -1-INT32_MAX, default value -1 |
| timestampDeltaLimit      | After 3.4.0.0     | Not supported                      | Timestamp deviation limit, in seconds, default 900 seconds (15 minutes) |
| enableQueryHb            | After 3.1.0.0     | Supported, effective immediately   | Whether to send query heartbeat messages; Internal parameter; 0: disable, 1: enable; default value 1 |
| queryUseNodeAllocator    | After 3.1.0.0     | Supported, effective immediately   | Query plan allocation method; Internal parameter; 0: disable, 1: enable; default value 1 |
| queryMaxConcurrentTables | After 3.1.0.0     | Not supported                      | Query plan allocation method; Internal parameter; default value 200, range INT64_MIN-INT64_MAX |
| queryNodeChunkSize       | After 3.1.0.0     | Supported, effective immediately   | Query plan chunk size; Internal parameter; in bytes, default value 32*1024, range 1024-128*1024 |
| queryNoFetchTimeoutSec   | After 3.1.0.0     | Supported, effective immediately   | Timeout for queries when application does not fetch data for a long time, counted from last response; Internal parameter; 0: disable, 1: enable; default value 18000, range 60-1000000000; Enterprise parameter |
| queryPlannerTrace        | After 3.1.0.0     | Supported, effective immediately   | Whether query planner outputs detailed logs; Internal parameter; 0: disable, 1: enable; default value 0 |

### Federated Query Related

The following parameters control server-side federated query behavior. Parameters supported on both client and server should be kept consistent. For usage details, see [Federated Query](../../05-tdengine-sql/04-data-query/06-federated-query.md).

| Parameter Name                       | Supported Version | Dynamic Modification             | Description                                                  |
| ------------------------------------ | ----------------- | -------------------------------- | ------------------------------------------------------------ |
| federatedQueryEnable                 | After 3.4.2.0     | Supported, effective immediately | Whether to enable federated query; `false`: disabled, `true`: enabled; default value `false` |
| federatedQueryConnectTimeoutMs       | After 3.4.2.0     | Supported, effective immediately | Timeout for establishing a connection to an external data source, in milliseconds; range 100-600000, default value 5000 |
| federatedQueryQueryTimeoutMs         | After 3.4.2.0     | Supported, effective immediately | Timeout for executing an external query, in milliseconds; range 100-1000000000; default value 1000000000 (no time limit when set to the maximum) |
| federatedQueryMaxPoolSizePerSource   | After 3.4.2.0     | Supported, effective immediately | Maximum connection pool size allowed per external data source; range 1-1024, default value 64 |
| federatedQueryIdleConnTtlSec         | After 3.4.2.0     | Supported, effective immediately | Time-to-live for idle external connections before automatic reclaim, in seconds; range 1-86400, default value 600 |
| federatedQueryProbeTimeoutMs         | After 3.4.2.0     | Supported, effective immediately | Timeout for probing external data source liveness, in milliseconds; range 100-600000, default value 5000; not implemented yet |

### Region Related

| Parameter Name | Supported Version | Dynamic Modification | Description                                                  |
| -------------- | ----------------- | -------------------- | ------------------------------------------------------------ |
| timezone       |                   | since 3.1.0.0        | Time zone; defaults to dynamically obtaining the current time zone setting from the system |
| locale         |                   | since 3.1.0.0        | System locale information and encoding format, defaults to obtaining from the system |
| charset        |                   | since 3.1.0.0        | Character set encoding, defaults to obtaining from the system |
| charsetCacheSize | `v3.5.0.0` | Supported | Target number of character sets to keep cached for conversion in each taosd server process. Accepts integers from -2147483648 to 1024. Zero or a negative value keeps converter pools resident without a limit on their number. Default: 32. |

A taosd server process can use more than 10 distinct character sets, subject to system support. For example, with `charsetCacheSize` set to 1, you can alternate between UTF-8 and GBK without restarting the process. With a positive limit, a smaller cache can save memory. A larger cache can improve the hit rate when switching frequently between character sets. To change the setting at runtime, use a statement such as `ALTER ALL DNODES 'charsetCacheSize' '64'`.

:::info

#### Explanation of Regional Related Parameters

1. To address the issue of data writing and querying across multiple time zones, TDengine uses Unix Timestamps to record and store timestamps. The nature of Unix Timestamps ensures that the timestamps generated are consistent at any given moment across any time zone. It is important to note that the conversion to Unix Timestamps is done on the client side. To ensure that other forms of time on the client are correctly converted to Unix Timestamps, it is necessary to set the correct time zone.

The client reads the system timezone at initialization when no timezone is configured. New connections capture the client default. Windows supports IANA names and historical / DST rules from `v3.5.0`. You can also configure the timezone explicitly, for example:

```text
timezone UTC-8
timezone Asia/Shanghai
```

Both are valid settings for the east-8 (Beijing) time zone. Note that under the POSIX sign convention, `UTC-8` means 8 hours east of UTC — the sign is counterintuitive. When in doubt, use an IANA name such as `Asia/Shanghai` to avoid confusion. For the full list of accepted timezone formats, see [Supported Timezone Formats](../../05-tdengine-sql/10-time/01-timezone.md#supported-timezone-formats).

The connection timezone affects parsing of strings without an explicit offset and local calendar boundaries. It does not change the absolute timestamp returned by `NOW()`. For example:

```sql
SELECT COUNT(*)
FROM table_name
WHERE TS < '2019-04-11 12:01:08';
```

In GMT+8, the SQL statement is equivalent to:

```sql
SELECT COUNT(*)
FROM table_name
WHERE TS < 1554955268000;
```

In the UTC time zone, the SQL statement is equivalent to:

```sql
SELECT COUNT(*)
FROM table_name
WHERE TS < 1554984068000;
```

To avoid the uncertainties brought by using string time formats, you can also directly use Unix Timestamps. Additionally, you can use timestamp strings with time zones in SQL statements, such as RFC3339 formatted timestamp strings, 2013-04-12T15:52:01.123+08:00 or ISO-8601 formatted timestamp strings 2013-04-12T15:52:01.123+0800. The conversion of these two strings to Unix Timestamps is not affected by the system's local time zone.

1. TDengine provides a special field type, nchar, for storing wide characters in non-ASCII encodings such as Chinese, Japanese, and Korean. Data written to the nchar field is uniformly encoded in UCS4-LE format and sent to the server. It is important to note that the correctness of the encoding is ensured by the client. Therefore, if users want to properly use the nchar field to store non-ASCII characters such as Chinese, Japanese, and Korean, they need to correctly set the client's encoding format.

The characters input by the client use the current default encoding format of the operating system, which is often UTF-8 on Linux/macOS systems, but may be GB18030 or GBK on some Chinese systems. The default encoding in a Docker environment is POSIX. In Chinese version Windows systems, the encoding is CP936. The client needs to ensure the correct setting of the character set they are using, i.e., the current encoding character set of the operating system on which the client is running, to ensure that the data in nchar is correctly converted to UCS4-LE encoding format.

In Linux/macOS, the naming rule for locale is: \<language>_\<region>.\<character set encoding> such as: zh_CN.UTF-8, where zh represents Chinese, CN represents mainland China, and UTF-8 represents the character set. The character set encoding provides instructions for the client to correctly parse local strings. Linux/macOS can set the system's character encoding by setting the locale, but since Windows uses a locale format that is not POSIX standard, another configuration parameter charset is used to specify the character encoding in Windows. Charset can also be used in Linux/macOS to specify the character encoding.

1. If charset is not set in the configuration file, in Linux/macOS, taos automatically reads the current locale information of the system at startup, and extracts the charset encoding format from the locale information. If it fails to automatically read the locale information, it attempts to read the charset configuration, and if reading the charset configuration also fails, it interrupts the startup process.

In Linux/macOS, the locale information includes character encoding information, so after correctly setting the locale in Linux/macOS, there is no need to set charset separately. For example:

```text
locale zh_CN.UTF-8
```

In Windows systems, it is not possible to obtain the current encoding from the locale. If it is not possible to read the string encoding information from the configuration file, taos defaults to setting the character encoding to CP936. This is equivalent to adding the following configuration in the configuration file:

```text
charset CP936
```

If you need to adjust the character encoding, please consult the encoding used by the current operating system and set it correctly in the configuration file.

In Linux/macOS, if the user sets both locale and charset encoding, and if the locale and charset are inconsistent, the latter setting will override the earlier one.

```text
locale zh_CN.UTF-8
charset GBK
```

Then the effective value of charset is GBK.

```text
charset GBK
locale zh_CN.UTF-8
```

The effective value of charset is UTF-8.

1. The encoding settings above apply not only to writing but also govern charset-sensitive query conversions. Even when the client and server charsets differ, comparisons, functions, and CAST between NCHAR and string constants or VARCHAR are converted on the server under the client charset, so the client charset should match the data encoding.

:::

### Storage Related

| Parameter Name           | Supported Version | Dynamic Modification               | Description                                                  |
| ------------------------ | ----------------- | ---------------------------------- | ------------------------------------------------------------ |
| dataDir                  |                   | Not supported                      | Directory for data files, all data files are written to this directory, default value /var/lib/taos. The absolute path length must not exceed 66 bytes, otherwise taosd fails to start |
| tempDir                  |                   | Not supported                      | Specifies the directory for generating temporary files during system operation, default value /tmp |
| minimalDataDirGB         |                   | Not supported                      | Minimum space to be reserved in the time-series data storage directory specified by dataDir, in GB, default value 2 |
| minimalTmpDirGB          |                   | Not supported                      | Minimum space to be reserved in the temporary file directory specified by tempDir, in GB, default value 1 |
| minDiskFreeSize          | After 3.1.1.0     | Supported, effective immediately   | When the available space on a disk is less than or equal to this threshold, the disk will no longer be selected for generating new data files, unit is bytes, range 52428800-2199023255552, default value 52428800; Enterprise parameter |
| ssAutoMigrateIntervalSec | After 3.3.7.0     | Supported, effective immediately   | Trigger cycle for automatic upload of local data files to shared storage, in seconds. Minimum: 600; Maximum: 100000. Default value 3600; Enterprise parameter |
| ssEnabled                | After 3.3.7.0     | Supported, effective after restart | Whether to enable shared storage, default value is 0, which means disabled, 1 means only enable manual shared storage migration, 2 means enable auto shared storage migration |
| ssAccessString           | After 3.3.7.0     | Supported, effective after restart | A string which contains various options for accessing the shared storage, the format is `<device-type>:<option-name>=<option-value>;<option-name>=<option-value>;...`, the possible options vary from shared storage providers, please refer related document for details |
| ssPageCacheSize          | After 3.3.7.0     | Supported, effective after restart | Number of shared storage page cache pages, range 4-1048576, unit is pages, default value 4096; Enterprise parameter |
| ssUploadDelaySec         | After 3.3.7.0     | Supported, effective immediately   | How long a data file remains unchanged before being uploaded to S3, range 1-2592000 (30 days), in seconds, default value 60; Enterprise parameter |
| diskIDCheckEnabled       | After 3.3.5.0     | Not supported                      | Check if the disk ID where dataDir is located has changed when restarting dnode; 0: perform check, 1: do not perform check; default value 1 |

### Cache Related

When `CACHEMODEL` is not `none`, in addition to the in-memory LRU cache, each `vnode` also opens a dedicated RocksDB instance as a persistent last-cache engine, which serves `last`/`last_row` queries when the in-memory cache misses or after a restart. The following dnode-level parameters tune this engine's behavior. Except for the block-cache capacity, which is controlled by `CACHESIZE` (see [CACHESIZE](../../05-tdengine-sql/02-ddl/01-database.md#cachesize) and takes effect immediately), the parameters below are bound once into RocksDB's `Options` when the `vnode` is opened, so changes require restarting the `dnode` (or reopening the affected `vnode`s) to take effect. This engine's runtime state can be observed per `vgroup` through the [`INS_LAST_CACHE_STATS`](../../05-tdengine-sql/09-system-info/01-meta.md#ins_last_cache_stats) system table.

| Parameter Name                   | Supported Version | Dynamic Modification               | Description                                                  |
| --------------------------------- | ----------------- | ---------------------------------- | ------------------------------------------------------------ |
| sLastCacheWriteBufferSize         | After 3.4.2.11     | Supported, effective after restart | Write-buffer size per memtable for the last-cache engine (RocksDB-based), in MB, range 1-1048576, default value 8 |
| sLastCacheMaxWriteBufferNumber    | After 3.4.2.11     | Supported, effective after restart | Maximum number of memtables that can coexist for the last-cache engine (RocksDB-based), range 1-64, default value 2 |
| sLastCacheBackgroundThreads       | After 3.4.2.11     | Supported, effective after restart | Number of flush/compaction background threads for the last-cache engine (RocksDB-based); each `vnode` owns its own thread pool of this size, range 1-256, default value 2 |
| sLastCacheBloomFilterBits         | After 3.4.2.11     | Supported, effective after restart | Bloom-filter bits per key for the last-cache engine (RocksDB-based), reducing unnecessary SST file reads on point lookups; range 0-32, 0 disables it, default value 10 |
| sLastCacheMaxOpenFiles            | After 3.4.2.11     | Supported, effective after restart | Maximum number of open file descriptors for the last-cache engine (RocksDB-based), range -1-1048576, -1 means unlimited, default value -1 |
| sLastCacheCompressionType         | After 3.4.2.11     | Supported, effective after restart | Compression algorithm used by the last-cache engine (RocksDB-based); available values depend on the compression libraries linked at build time, default value none |
| sLastCacheOptionsOverride         | After 3.4.2.11     | Supported, effective after restart | Raw RocksDB options string (format `key1=value1;key2=value2;...`, parsed via RocksDB's `GetOptionsFromString`) overriding the parameters above for the last-cache engine, lowest priority, intended for advanced use, default value empty. Options that overlap with an explicit `sLastCacheXxx` parameter (e.g. `write_buffer_size`, `max_write_buffer_number`, `max_background_jobs`, `filter_policy`, `max_open_files`, `compression`, `block_cache`) are overwritten by that parameter and have no effect — use the corresponding `sLastCacheXxx` parameter instead. For example, to tune the L0 file-count write-stall thresholds, which are not otherwise exposed, use: `level0_slowdown_writes_trigger=32;level0_stop_writes_trigger=48` |

### Cluster Related

| Parameter Name             | Supported Version | Dynamic Modification               | Description                                                                                                                                                                                                                                                                    |
| -------------------------- | ----------------- | ---------------------------------- |--------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------|
| supportVnodes              |                   | Supported, effective immediately   | Maximum number of vnodes supported by a dnode, range 0-1024, default value is twice the number of CPU cores + 5                                                                                                                                                                |
| numOfCommitThreads         |                   | Supported, effective after restart | Maximum number of commit threads, range 1-1024, default value 4                                                                                                                                                                                                                |
| numOfCompactThreads        |                   | Supported, effective after restart | Maximum number of commit threads, range 1-16, default value 2                                                                                                                                                                                                                  |
| numOfMnodeReadThreads      |                   | Supported, effective after restart | Number of Read threads for mnode, range 1-1024, default value is one eighth of the CPU cores (not exceeding 4)                                                                                                                                                                |
| numOfVnodeQueryThreads     |                   | Supported, effective after restart | Number of Query threads for vnode, range 1-1024, default value is twice the number of CPU cores (not exceeding 16)                                                                                                                                                             |
| numOfVnodeFetchThreads     |                   | Supported, effective after restart | Number of Fetch threads for vnode, range 4-1024, default value is one quarter of the CPU cores (not exceeding 4)                                                                                                                                                               |
| numOfVnodeRsmaThreads      |                   | Supported, effective after restart | Number of Rsma threads for vnode, range 1-1024, default value is one quarter of the CPU cores (not exceeding 4)                                                                                                                                                                |
| numOfQnodeQueryThreads     |                   | Supported, effective after restart | Number of Query threads for qnode, range 1-1024, default value is twice the number of CPU cores (not exceeding 16)                                                                                                                                                             |
| ttlUnit                    |                   | Not supported                      | Unit for ttl parameter, range 1-31572500, in seconds, default value 86400                                                                                                                                                                                                      |
| ttlPushInterval            |                   | Supported, effective immediately   | Frequency of ttl timeout checks, range 1-100000, in seconds, default value 10                                                                                                                                                                                                  |
| ttlChangeOnWrite           |                   | Supported, effective immediately   | Whether ttl expiration time changes with table modification; 0: no change, 1: change; default value 0                                                                                                                                                                          |
| ttlBatchDropNum            |                   | Supported, effective immediately   | Number of subtables deleted in a batch for ttl, minimum value 0, default value 10000                                                                                                                                                                                           |
| retentionSpeedLimitMB      |                   | Supported, effective immediately   | Speed limit for data migration across different levels of disks, range 0-1024, in MB, default value 0, which means no limit                                                                                                                                                    |
| compactSpeedLimitMB        |                   | Supported, effective immediately   | Speed limit for compact write, to avoid excessive disk I/O impacting other functions, range 0-1024, in MB, default value 0, which means no limit                                                                                                               |
| maxTsmaNum                 |                   | Supported, effective immediately   | Maximum number of TSMAs that can be created in the cluster; range 0-10; default value 10                                                                                                                                                                                       |
| maxTsmaCalcDelay           | After 3.4.0.0     | Supported, effective immediately   | Maximum TSMA calculation delay, in seconds, range 600-86400, default value 600                                                                                                                                                                                                 |
| tsmaDataDeleteMark         | After 3.4.0.0     | Supported, effective immediately   | TSMA data deletion mark time, in milliseconds, range 3600000-INT64_MAX, default value 86400000 (1 day)                                                                                                                                                                         |
| tmqWriteRefDB             |    After 3.4.1.0     | Not supported   | When writing meta messages via the tmq_write_raw interface, the database name in the virtual table ref information will be replaced with this parameter value. If empty, no replacement is performed. default value empty                                                                                                                                                                            |
| tmqWriteCheckRef          |     After 3.4.1.0    | Not supported   | Whether to validate the virtual table ref information when writing to another cluster via the tmq_write_raw interface. default value false                                                                                                                                                                             |
| tmqMaxTopicNum             |                   | Supported, effective immediately   | Maximum number of topics that can be established for subscription; range 1-10000; default value 20                                                                                                                                                                             |
| audit                      |                   | Supported, effective immediately   | Audit feature switch; Enterprise parameter                                                                                                                                                                                                                                     |
| auditInterval              |                   | Supported, effective immediately   | Time interval for reporting audit data; Enterprise parameter                                                                                                                                                                                                                   |
| auditLevel                 | After 3.4.0.0     | Supported, effective immediately   | Audit level for reporting audit data; Enterprise parameter; range 1 - 5, default value 0, 0 means audit disabled, 1 means system level, 2 means cluster level, 3 means database level, 4 means child table level, 5 means data level.                                                                                                         |
| auditHttps                 | After 3.4.0.0     | Supported, effective immediately   | Whether to use https to report audit data; Enterprise parameter; range 0 - 1, default value 0 (1: use https, 0: do not use).                                                                                                         |
| auditUseToken              | After 3.4.0.0     | Supported, effective immediately   | Whether to use token to report audit data; Enterprise parameter; range 0 - 1, default value 1 (1: use token, 0: do not use).                                                                                                         |
| auditCreateTable           |                   | Supported, effective immediately   | Whether to enable audit feature for creating subtables; Enterprise parameter                                                                                                                                                                                                   |
| auditSaveInSelf            | After 3.4.1.0     | Supported, effective immediately   | Whether to save audit information locally instead of sending it to taoskeeper. Range: 0-1, default: 0 (1: enabled, 0: disabled).                                                                                                                                                                                                    |
| <a id="encryptalgorithm"></a>encryptAlgorithm           |                   | Not supported                      | Data encryption algorithm; Enterprise parameter                                                                                                                                                                                                                                |
| <a id="encryptscope"></a>encryptScope               |                   | Not supported                      | Encryption scope; Enterprise parameter. A comma-separated combination of: `tsdb` (TSDB data files), `vnode_wal` (vnode WAL files), `sdb` (mnode SDB files), `mnode_wal` (mnode WAL files), `query_spill` (temp files spilled to disk during query execution, since v3.4.2.0), `all` (all of the above)                            |
| <a id="encryptextdir"></a>encryptExtDir              | v3.4.0.0           | Not supported                      | User-defined encryption algorithms extensions path; Enterprise parameter                                                                                                                                                                                                                                         |
| <a id="encryptpassalgorithm"></a>encryptPassAlgorithm       |v3.3.7.0           |Supported, effective immediately    | Switch for saving user password as encrypted string                                                                                                                                                                                                                            |
| <a id="keysyncbackupkeep"></a>keySyncBackupKeep          | v3.5.0.0          | Not supported                      | Number of key-file backups kept before the startup key sync overwrites the local keys. Backups are written as `master.bin.bak.<yyyyMMddHHmmss>` and `derived.bin.bak.<yyyyMMddHHmmss>` under `<dataDir>/dnode/config/`; the oldest ones beyond this count are removed. Local setting, range 1-100, default 5. Enterprise parameter. See [Cluster Key Sync at Startup](../../11-security-guide/06-data-security.md#key-sync-at-startup). |
| <a id="keysyncstartuptimeout"></a>keySyncStartupTimeout    | v3.5.0.0          | Not supported                      | Longest time, in seconds, the startup key sync waits for the cluster key authority (dnode 1, the node of `firstEp`). It applies only when this node has no confirmed marker and the authority is unreachable; after the timeout `taosd` exits with `TSDB_CODE_DNODE_KEY_SYNC_TIMEOUT`. 0 means fail immediately without waiting. Local setting, range 0-3600, default 120. Enterprise parameter. See [Cluster Key Sync at Startup](../../11-security-guide/06-data-security.md#key-sync-at-startup). |
| enableWhiteList            |                   | Supported, effective immediately   | Switch for whitelist feature; Enterprise parameter                                                                                                                                                                                                                             |
| authServer                 | After 3.4.0.0     | Supported, effective immediately   | Whether to enable authentication server; Enterprise parameter; default value false |
| authReq                    | After 3.4.0.0     | Supported, effective immediately   | Whether to enable authentication request; Enterprise parameter; default value false |
| authReqInterval            | After 3.4.0.0     | Supported, effective immediately   | Authentication request interval; Enterprise parameter; range 1-2592000, in seconds, default value 2592000 (30 days) |
| authReqUrl                 | After 3.4.0.0     | Supported, effective immediately   | Authentication request URL; Enterprise parameter; default value empty |
| syncLogBufferMemoryAllowed |                   | Supported, effective immediately   | Maximum memory allowed for sync log cache messages for a dnode, in bytes, range 104857600-INT64_MAX, default value is 1/10 of server memory, effective from versions 3.1.3.2/3.3.2.13                                                                                          |
| syncApplyQueueSize         |                   | supported, effective immediately   | Size of apply queue for sync log, range 32-2048, default is 512                                                                                                                                                                                                                |
| syncNegotiationWin         | After 3.4.2.0     | supported, effective immediately   | Size of the negotiation window for sync, used to control the negotiation buffer during log synchronization, range 128-10240, default is 512                                                                                                                                    |
| statusIntervalMs           |                   | supported, effective immediately   | Internal parameter, for debugging synchronization module                                                                                                                                                                                                                       |
| statusSRTimeoutMs          |                   | supported, effective immediately   | Internal parameter, for debugging synchronization module                                                                                                                                                                                                                       |
| statusTimeoutMs            |                   | supported, effective immediately   | Internal parameter, for debugging synchronization module                                                                                                                                                                                                                       |
| syncElectInterval          |                   | Not supported                      | Internal parameter, for debugging synchronization module                                                                                                                                                                                                                       |
| syncHeartbeatInterval      |                   | Not supported                      | Internal parameter, for debugging synchronization module                                                                                                                                                                                                                       |
| syncVnodeElectIntervalMs   |                   | Supported, effective immediately   | Internal parameter, for debugging synchronization module                                                                                                                                                                                                                       |
| syncVnodeHeartbeatIntervalMs|                  | Supported, effective immediately   | Internal parameter, for debugging synchronization module                                                                                                                                                                                                                       |
| syncMnodeElectIntervalMs   |                   | Supported, effective immediately   | Internal parameter, for debugging synchronization module                                                                                                                                                                                                                       |
| syncMnodeHeartbeatIntervalMs|                  | Supported, effective immediately   | Internal parameter, for debugging synchronization module                                                                                                                                                                                                                       |
| syncHeartbeatTimeout       |                   | Not supported                      | Internal parameter, for debugging synchronization module                                                                                                                                                                                                                       |
| syncSnapReplMaxWaitN       |                   | Supported, effective immediately   | Internal parameter, for debugging synchronization module                                                                                                                                                                                                                       |
| snapshotRateLimit          | After 3.4.2.0     | Supported, effective immediately   | Controls the total snapshot sending bandwidth per dnode (MB/s). When multiple vgroups perform snapshot replication concurrently, this parameter limits the sending rate to avoid IO bottlenecks on follower nodes. 0 means no rate limit. Range: 0-10240, default: 0             |
| snapshotMediumOnLag        | After 3.4.3.0     | Supported, effective immediately   | Controls the replication mode used by snapshot synchronization when a replica (follower) that has been stopped for a long time restarts while it already owns data but lags behind the other replicas of the same vgroup. 0 means the row-by-row (normal) mode, 1 means the file-level delta (medium) mode so that only the files that differ from the leader are transferred, which reduces the transferred volume and shortens the catch-up time. It only takes effect for replicas that own committed data (`lastApplyIndex >= 0`); a new empty replica still uses the full (raw) mode, and a replica whose FSM is incomplete is controlled by `snapshotMediumOnIncomplete`. Range: 0-1, default: 0. Example: `ALTER ALL DNODES 'snapshotMediumOnLag' '1';` / `SHOW DNODE VARIABLES LIKE 'snapshotMediumOnLag';` |
| snapshotMediumOnIncomplete |                   | Supported, effective immediately   | Controls snapshot replication when a replica's FSM is incomplete. 1 selects file-level delta (medium) mode and 0 selects row-by-row (normal) mode. If the file list required for medium mode is empty, the negotiated format is used. Range: 0-1, default: 1. Changes apply to subsequent snapshots. Example: `ALTER ALL DNODES 'snapshotMediumOnIncomplete' '0';` |
| snapshotMediumDiskStrategy |                   | Supported, effective immediately   | Selects the disk allocation policy for medium snapshot files on the receiving node. 0 uses round-robin; 1 selects the lowest used capacity ratio from the most recently refreshed disk statistics, using round-robin for ties. If multiple files are created before the statistics are refreshed, they may be written to the same disk, so an even distribution is not guaranteed. Disabled disks and disks with insufficient free space are skipped. Allocation starts at the original tier and proceeds to lower tiers. Local setting, range: 0-1, default: 0. |
| arbHeartBeatIntervalSec    |                   | Supported, effective immediately   | Internal parameter, for debugging synchronization module                                                                                                                                                                                                                       |
| arbCheckSyncIntervalSec    |                   | Supported, effective immediately   | Internal parameter, for debugging synchronization module                                                                                                                                                                                                                       |
| arbSetAssignedTimeoutSec   |                   | Supported, effective immediately   | Internal parameter, for debugging synchronization module                                                                                                                                                                                                                       |
| arbHeartBeatIntervalMs     |                   | Supported, effective immediately   | Internal parameter, for debugging synchronization module                                                                                                                                                                                                                       |
| arbCheckSyncIntervalMs     |                   | Supported, effective immediately   | Internal parameter, for debugging synchronization module                                                                                                                                                                                                                       |
| arbSetAssignedTimeoutMs    |                   | Supported, effective immediately   | Internal parameter, for debugging synchronization module                                                                                                                                                                                                                       |
| syncTimeout                |                   | Supported, effective immediately   | Internal parameter, for debugging synchronization module                                                                                                                                                                                                                       |
| syncAssignedCheckAppliedGap| After 3.4.1.0     | Supported, effective immediately   | Threshold for the gap between peer's applied index and commit index before an assigned leader steps down in dual-replica mode. The assigned leader only steps down when the gap is within this value, preventing the peer from entering restoring state. 0 means no gap check (immediate step down). Range: 0-10000, default: 20. Internal parameter, for debugging synchronization module |
| mndSdbWriteDelta           |                   | Supported, effective immediately   | Internal parameter, for debugging mnode module                                                                                                                                                                                                                                 |
| mndLogRetention            |                   | Supported, effective immediately   | Internal parameter, for debugging mnode module                                                                                                                                                                                                                                 |
| skipGrant                  |                   | Supported, effective after restart | Internal parameter, for authorization checks                                                                                                                                                                                                                                   |
| trimVDbIntervalSec         |                   | Supported, effective immediately   | Internal parameter, for deleting expired data                                                                                                                                                                                                                                  |
| ttlFlushThreshold          |                   | Supported, effective immediately   | Internal parameter, frequency of ttl timer                                                                                                                                                                                                                                     |
| compactPullupInterval      |                   | Supported, effective immediately   | Internal parameter, frequency of data reorganization timer                                                                                                                                                                                                                     |
| walFsyncDataSizeLimit      |                   | Supported, effective immediately   | Internal parameter, threshold for WAL to perform FSYNC                                                                                                                                                                                                                         |
| walForceRepair             |                   | Not supported                      | Internal parameter, repair WAL file forcibly, range 0-1; default value 0, 0 means not repair, 1 means repair                           |
| walDeleteOnCorruption      |                   | Supported, effective after restart | Backup and delete corrupted WAL directory when node starts; range 0-1; default value 1, 0 means do not delete, 1 means backup and delete. With a single replica, enabling this may cause some data loss; with 3 replicas, data loss is usually avoided because the node can catch up from peers. |
| walCorruptionBackupDir     |                   | Supported, effective after restart | Directory for backing up corrupted WAL files before deletion; if empty, a timestamped subdirectory under the WAL path is used; default value is empty string |
| walMultiMountEnable        | After v3.4.2.7 or v3.3.6.58     | Supported, effective immediately   | Whether to allow WAL segment files (level-0 storage only) to be written across multiple mount points in round-robin fashion; range 0-1; default value 1. When enabled, new WAL segments choose a disk among the level-0 mount points configured for the vnode; when disabled, new segments are written only to the vnode's primary directory, while historical segments already placed on non-primary disks before disabling remain unaffected and stay readable |
| transPullupInterval        |                   | Supported, effective immediately   | Internal parameter, retry interval for mnode to execute transactions                                                                    |
| forceKillTrans             | After 3.3.7.0     | Supported, effective immediately   | Internal parameter, for debugging mnode transaction module                                                                              |
| mqRebalanceInterval        |                   | Supported, effective immediately   | Internal parameter, interval for consumer rebalancing                                                                                                                                                                                                                          |
| uptimeInterval             |                   | Supported, effective immediately   | Internal parameter, for recording system uptime                                                                                                                                                                                                                                |
| timeseriesThreshold        |                   | Supported, effective immediately   | Internal parameter, for usage statistics                                                                                                                                                                                                                                       |
| udf                        |                   | Supported, effective after restart | Whether to start UDF service; 0: do not start, 1: start; default value 1 |
| udfdResFuncs               |                   | Supported, effective after restart | Internal parameter, for setting UDF result sets|
| udfdLdLibPath              |                   | Supported, effective after restart | Internal parameter, indicates the library path for loading UDF |
| streamBatchRequestWaitMs   |                   | Supported, effective after restart | Stream computing batch request wait time, range 0-1800000, in milliseconds, default value 5000 |
| numOfMnodeStreamMgmtThreads|                   | Supported, effective after restart | Mnode stream management thread count, range 2-5, default value is one quarter of CPU cores (not less than 2, not exceeding 5) |
| numOfStreamMgmtThreads     |                   | Supported, effective after restart | Vnode stream management thread count, range 2-5, default value is one eighth of CPU cores (not less than 2, not exceeding 5) |
| numOfVnodeStreamReaderThreads|                 | Not supported                      | Vnode stream reader thread count, range 2-INT32_MAX, default value is half of CPU cores (not less than 2) |
| numOfStreamTriggerThreads  |                   | Supported, effective after restart | Stream trigger thread count, range 4-INT32_MAX, default value is CPU cores (not less than 4) |
| numOfStreamRunnerThreads   |                   | Supported, effective after restart | Stream executor thread count, range 4-INT32_MAX, default value is CPU cores (not less than 4) |
|enableIpv6                  | 3.3.7.0           |not Supported                       | force nodes to communicate directly via IPv6 only, default value is 0, notes: 1. `firstep`, `sencodep`, and `FQDN` must all resolve to IPv6 addresses. 2. Mixed IPv4/IPv6 deployment is not supported                                                                          |
|statusInterval              | 3.3.0.0           | Supported, effective immediately   | Controls the interval time for dnode to send status reports to mnode                                                                                                                                                                                                           |

### Security Related

| Parameter Name          | Supported Version | Dynamic Modification               | Description                                                  |
| ----------------------- | ----------------- | ---------------------------------- | ------------------------------------------------------------ |
| enableStrongPassword    | After 3.3.6.0     | Supported, effective after restart | The password include at least three types of characters from the following: uppercase letters, lowercase letters, numbers, and special characters, special characters include `! @ # $ % ^ & * ( ) - _ + = [ ] { } : ; > < ? \| ~ , .`; 0: disable, 1: enable; default value 1 |
| enableAdvancedSecurity  | After 3.4.0.10    | Supported, effective immediately   | Whether advanced security features are enabled by default, used to control whether security policies such as password expiration and password rotation are enabled by default for newly created users (but the default behavior can be changed by explicitly specifying relevant parameters when creating a user); 0: disable, 1: enable; the default value varies by version. |
| enableGrantLegacySyntax | After 3.4.0.11    | Supported, effective immediately   | Whether to enable compatibility with the `grant`/`revoke` syntax of version 3.3.x.y. When enabled (1), if no privilege object is specified, the authorization syntax adaptively expands privileges to `database`, `table`, `view`, `index`, `tsma`, `rsma`, `topic`, and `stream` based on the privilege type and `priv_level`. When disabled (0), it only expands privileges to `table` and `view`. 0: disable, 1: enable; default value 0 |
| <a id="secureerasemode"></a>secureEraseMode         |                   | Supported, effective after restart | Fill mode for physical overwrite during secure delete. Takes effect only when database `SECURE_DELETE` is enabled. `0`: zero-fill; `1`: random bytes for fully overwritable blocks. Partially overlapping blocks are always zero-filled for in-place write-back. See [Secure Delete](../../11-security-guide/06-data-security.md#secure-delete). Default 0. |
| `xnodeDsnProtection`      | `v3.4.3.0` and later | Supported, effective after restart | Master switch for XNODE DSN protection (enterprise parameter). `0`: disabled, `SHOW XNODE TASKS` and `SHOW XNODE JOBS` return plaintext DSNs; `1`: enabled, sensitive DSN values in the `SHOW` output are masked as `******`. `0`: disable, `1`: enable; default value `0`. See [Security Hardening](../../11-security-guide/08-security-hardening.md#xnode-dsn-protection) |
| `xnodeDsnPublicKeyFile`   | `v3.4.3.0` and later | Supported, effective after restart | Local path of the shared public key file (X.509 SubjectPublicKeyInfo PEM, RSA-2048) (enterprise parameter). Loaded and verified by `mnode` only when `xnodeDsnProtection` is `1` to encrypt DSNs in `SHOW` output; if the file is missing, unreadable, or invalid while protection is enabled, `taosd` fails to start; not read when protection is disabled. Default value is empty |
| `xnodedDsnPrivateKeyFile` | `v3.4.3.0` and later | Supported, effective after restart | Local path of the shared private key file (PKCS#8 PEM, RSA-2048) (enterprise parameter), handed over by `taosd` to the `xnoded` child process it starts; `taosd` only passes the path through and never reads the key content. Default value is empty |

### Stream Computing Parameters

| Parameter Name          | Supported Version | Dynamic Modification               | Description                                                  |
| ----------------------- | ----------------- | ---------------------------------- | ------------------------------------------------------------ |
| disableStream           |                   | Supported, effective after restart | Switch to enable or disable stream computing                 |
| streamBufferSize        |                   | Supported, effective immediately   | Controls the size of the window state cache in memory, default value is 128MB |
| streamAggCnt            |                   | Not supported                      | Internal parameter, number of concurrent aggregation computations |
| checkpointInterval      |                   | Supported, effective after restart | Internal parameter, checkpoint synchronization interval      |
| concurrentCheckpoint    |                   | Supported, effective immediately   | Internal parameter, whether to check checkpoints concurrently |
| maxStreamBackendCache   |                   | Supported, effective immediately   | Internal parameter, maximum cache used by stream computing   |
| streamSinkDataRate      |                   | Supported, effective after restart | Internal parameter, used to control the write speed of stream computing results |
| streamNotifyMessageSize | After 3.3.6.0     | Supported, effective after restart | Internal parameter, controls the message size for event notifications, default value is 8192 |
| streamNotifyFrameSize   | After 3.3.6.0     | Supported, effective after restart | Internal parameter, controls WebSocket send chunk size and async worker batch flush threshold (`pendingBytes` ≥ frameSize × 1024), default 256 (KB) |
| streamNotifyWorkerNum   | After 3.4.2.0     | Supported, effective after restart | Number of async event notification worker threads per snode; workers compete on a global FIFO queue list, range 1-16, default 4 (auto-set to TRANGE(CPU cores, 1, 8) on first startup if not configured) |
| streamNotifyBatchIntervalMs | After 3.4.2.0 | Supported, effective after restart | Maximum wait time before flushing an async notification batch; high-frequency writes within this window are merged into one JSON with a combined events[] array, range 0-60000 ms, default 5 |
| streamNotifyParamPoolSize | After 3.4.2.0 | Supported, effective after restart | Total capacity of the async notification pending-item object pool shared by all streams (KB); when full, oldest pending notifications may be reclaimed or overwritten with WARN logs, range 1-262144 KB, default 10240 (10 MB); internal variable `tsStreamNotifyParamPoolSize` |
| streamTriggerMaxPendingParams | After 3.4.3.0 | Supported, effective immediately | Soft upper bound (count, not bytes) of pending calculation parameters a stream trigger can accumulate; when reached, the trigger normally pauses accumulating new parameters so that realtime/history calculation requests do not pile up and consume excessive memory. A `TIME_ALIGN` `MAX_DELAY` due round is admitted atomically: all of its due windows may be queued before later WAL input, temporarily exceeding the limit. The watermark applies again after the admitted work drains. Default value is 1048576 |
| `streamTimeAlignCalcMaxWindows` | Since v3.4.4.8 | Supported, effective immediately | Applies to non-`PERIOD` calculation requests whose trigger plan uses `TIME_ALIGN`, including nested-window trigger plans. Maximum number of windows carried by one request. The effective value is capped by the protocol limit `STREAM_CALC_REQ_MAX_WIN_NUM` (40960); default value is 512 |
| `streamTimeAlignBatchExec` | Since v3.5.0.0 | Supported for new reuse segments | Reuses bounded source scans, alignment cursors, and PREV state across eligible consecutive windows in one Runner request when both Trigger and target Runner enable it. Every window is still calculated, written, and notified independently. Ineligible or older peers use the legacy per-window path; default value is 1, set to 0 to disable reuse |
| `streamRestartReplaySeconds` | Since v3.5.0.0 | Supported, effective on next stream task start | Can be modified through SQL and persisted to `local.json`. Each stream task reads and fixes a configuration snapshot when it starts; a running task keeps its current activation snapshot, while the next activation after `STOP STREAM` and `START STREAM`, redeployment, or a `taosd` restart uses the latest value. Old and new values are never mixed within one activation. WAL replay lookback window in seconds when restarting stream tasks. Applies only to streams with a WAL checkpoint and no history fill required or with history fill completed; streams with unfinished `FILL_HISTORY` or `FILL_HISTORY_FIRST` keep using `startVer` even when this parameter is `0`. `-1` disables the WAL ingest-time lookup and keeps legacy recovery behavior, `0` uses `savedVer` as the candidate replay start, and a positive value finds the first WAL version in `[startVer, savedVer)` whose WAL-record ingest time is not earlier than the stream task's recovery start time minus this value, or uses `savedVer` when none qualifies, without skipping unprocessed WAL after `savedVer`. Fast history recovery, including skipping legacy state validation and repair, is enabled only if at least one Reader resolves `replayStartVer` greater than `startVer`; if every Reader resolves to `startVer`, recovery results, validation, and repair behavior match `-1`. `STOP STREAM` followed by `START STREAM` uses the same recovery logic as a `taosd` restart. The timestamp is the WAL append time, not source business time. Once a WAL prefix is actually skipped, window results or group state are not guaranteed to match across restarts. During a mixed-version rolling upgrade, new Trigger nodes send extension fields that older VNodes reject; keep the new Trigger nodes at `-1` until every recovery-participating VNode is upgraded, then switch to a non-negative value and restart. Range -1 to 2147483647, default value 86400 (1 day) |
| `streamPerfLogEnabled` | Since v3.5.0.0 | Supported, effective immediately | Controls structured TIME_ALIGN samples: `time_align_request` for completed top-level, single-group, non-notify-only, non-external-window Runner requests, and `time_align_admission` for Trigger admission or retry completion by round. Calculation-only use of TIME_ALIGN does not guarantee a request sample when these Runner conditions are not met; default value is 0 |
| adapterFqdn             | After 3.3.6.0     | Not supported                      | Internal parameter, The address of the taosadapter services, default value is localhost |
| adapterPort             | After 3.3.6.0     | Not supported                      | Internal parameter, The port of the taosadapter services, default value is 6041 |
| adapterToken            | After 3.3.6.0     | Not supported                      | Internal parameter, The string obtained by Base64-encoding `{username}:{password}`, default value is `cm9vdDp0YW9zZGF0YQ==` |

### Log Related

| Parameter Name   | Supported Version | Dynamic Modification             | Description                                                  |
| ---------------- | ----------------- | -------------------------------- | ------------------------------------------------------------ |
| logDir           |                   | Not supported                    | Log file directory, operational logs will be written to this directory, default value /var/log/taos |
| minimalLogDirGB  |                   | Not supported                    | Stops writing logs when the available space on the disk where the log folder is located is less than this value, unit GB, default value 1 |
| numOfLogLines    |                   | Supported, effective immediately | Maximum number of lines allowed in a single log file, default value 10,000,000 |
| asyncLog         |                   | Supported, effective immediately | Log writing mode, 0: synchronous, 1: asynchronous, default value 1 |
| logKeepDays      |                   | Supported, effective immediately | Maximum retention time for log files, unit: days, default value 0, which means unlimited retention, log files will not be renamed, nor will new log files be rolled out, but the content of the log files may continue to roll depending on the log file size setting; when set to a value greater than 0, when the log file size reaches the set limit, it will be renamed to taosdlog.yyy, where yyy is the timestamp of the last modification of the log file, and a new log file will be rolled out, and log files whose creation time exceeds logKeepDays will be removed; Considering the usage habits of users of TDengine 2.0, starting from TDengine 3.3.6.6, when the value is set to less than 0, except that log files whose creation time exceeds -logKeepDays will be removed, other behaviors are the same as those when the value is greater than 0(For TDengine versions between 3.0.0.0 and 3.3.6.5, it is not recommended to set the value to less than 0) |
| slowLogThreshold | 3.3.3.0 onwards   | Supported, effective immediately | Slow query threshold, queries taking longer than or equal to this threshold are considered slow, unit seconds, default value 10 |
| slowLogMaxLen    | 3.3.3.0 onwards   | Supported, effective immediately | Maximum length of slow query logs, range 1-16384, default value 4096 |
| slowLogScope     | 3.3.3.0 onwards   | Supported, effective immediately | Type of slow query records, range ALL/QUERY/INSERT/OTHERS/NONE, default value QUERY |
| slowLogExceptDb  | 3.3.3.0 onwards   | Supported, effective immediately | Specifies the database that does not report slow queries, only supports configuring one database, default value empty |
| debugFlag        |                   | Supported, effective immediately | Log switch for running logs, 131 (outputs error and warning logs), 135 (outputs error, warning, and debug logs), 143 (outputs error, warning, debug, and trace logs); default value 131 or 135 (depending on the module) |
| tmrDebugFlag     |                   | Supported, effective immediately | Log switch for the timer module, range as above              |
| uDebugFlag       |                   | Supported, effective immediately | Log switch for the utility module, range as above            |
| rpcDebugFlag     |                   | Supported, effective immediately | Log switch for the rpc module, range as above                |
| qDebugFlag       |                   | Supported, effective immediately | Log switch for the query module, range as above              |
| dDebugFlag       |                   | Supported, effective immediately | Log switch for the dnode module, range as above              |
| vDebugFlag       |                   | Supported, effective immediately | Log switch for the vnode module, range as above              |
| mDebugFlag       |                   | Supported, effective immediately | Log switch for the mnode module, range as above              |
| azDebugFlag      | 3.3.4.3 onwards   | Supported, effective immediately | Log switch for the S3 module, range as above                 |
| sDebugFlag       |                   | Supported, effective immediately | Log switch for the sync module, range as above               |
| tsdbDebugFlag    |                   | Supported, effective immediately | Log switch for the tsdb module, range as above               |
| tqDebugFlag      |                   | Supported, effective immediately | Log switch for the tq module, range as above                 |
| fsDebugFlag      |                   | Supported, effective immediately | Log switch for the fs module, range as above                 |
| udfDebugFlag     |                   | Supported, effective immediately | Log switch for the udf module, range as above                |
| smaDebugFlag     |                   | Supported, effective immediately | Log switch for the sma module, range as above                |
| idxDebugFlag     |                   | Supported, effective immediately | Log switch for the index module, range as above              |
| tdbDebugFlag     |                   | Supported, effective immediately | Log switch for the tdb module, range as above                |
| metaDebugFlag    |                   | Supported, effective immediately | Log switch for the meta module, range as above               |
| stDebugFlag      |                   | Supported, effective immediately | Log switch for the stream module, range as above             |
| sndDebugFlag     |                   | Supported, effective immediately | Log switch for the snode module, range as above              |
| xndDebugFlag     | 3.4.0.1 onwards   | Supported, effective immediately | Log switch for the xnode module, range as above              |

### Debugging Related

| Parameter Name       | Supported Version | Dynamic Modification             | Description                                                  |
| -------------------- | ----------------- | -------------------------------- | ------------------------------------------------------------ |
| enableCoreFile       |                   | Supported, effective immediately | Whether to generate a core file when crashing, 0: do not generate, 1: generate; default value is 1 |
| configDir            |                   | Not supported                    | Directory where the configuration files are located          |
| forceReadConfig        | After 3.3.5.0, Before 3.4.0.0      | Not supported                                                | Whether to use persisted local configuration parameters: modifying configuration parameters via the configuration file has been deprecated since v3.4.0.0. For v3.4.0.0 and later, please modify configuration parameters via SQL. |
| scriptDir            |                   | Not supported                    | Directory for internal test tool scripts                     |
| assert               |                   | Not supported                    | Assertion control switch, default value is 0                 |
| randErrorChance      |                   | Supported, effective immediately | Internal parameter, used for random failure testing          |
| randErrorDivisor     |                   | Supported, effective immediately | Internal parameter, used for random failure testing          |
| randErrorScope       |                   | Supported, effective immediately | Internal parameter, used for random failure testing          |
| safetyCheckLevel     |                   | Supported, effective immediately | Internal parameter, used for random failure testing          |
| experimental         |                   | Supported, effective immediately | Internal parameter, used for some experimental features      |
| simdEnable           | After 3.3.4.3     | Supported, effective after restart| Internal parameter, used for testing SIMD acceleration       |
| AVX512Enable         | After 3.3.4.3     | Not supported                    | Internal parameter, used for testing AVX512 acceleration     |
| rsyncPort            |                   | Not supported                    | Internal parameter, used for debugging stream computing      |
| snodeAddress         |                   | Supported, effective immediately | Internal parameter, used for debugging stream computing      |
| checkpointBackupDir  |                   | Supported, effective immediately | Internal parameter, used for restoring snode data            |
| enableAuditDelete    |                   | Not supported                    | Internal parameter, used for testing audit functions         |
| enableAuditSelect    |                   | Not supported                    | Internal parameter, used for testing audit functions         |
| enableAuditInsert    |                   | Not supported                    | Internal parameter, used for testing audit functions         |
| slowLogThresholdTest |                   | Not supported                    | Internal parameter, used for testing slow logs               |
| bypassFlag           | After 3.3.4.5     | Supported, effective immediately | Internal parameter, used for short-circuit testing. Only used for debugging write-performance issues only; it short-circuits a write request so it returns early at a chosen stage of the write path, letting you locate the bottleneck stage by stage. `0` normal write; `1` return before the taos client sends the RPC message; `2` return after taosd receives the RPC message; `4` return before taosd writes the memory cache; `8` return before taosd persists data to disk. Default `0`. **Warning: any nonzero value makes the write return success before the data is actually persisted, so the skipped data is silently and unrecoverably dropped without the client noticing. Use it only temporarily in a test environment, never in production; reset it to `0` when done.** |

### CPU Affinity

| Parameter Name       | Supported Version | Dynamic Modification             | Description                                                  |
| -------------------- | ----------------- | -------------------------------- | ------------------------------------------------------------ |
| enableCpuAffinity    | After 3.4.2.0     | Not supported                    | Master switch for CPU affinity binding. When enabled (1), taosd threads are pinned to specific CPU cores by category (management, write, read). When disabled (0, default), all threads run freely on all available cores. Requires restart to take effect. Systems with fewer than 3 CPU cores will auto-disable affinity with a warning. |
| managementCpuCores   | After 3.4.2.0     | Not supported                    | Number of CPU cores dedicated to management threads (cluster coordination, networking, system-level tasks). Cores are assigned sequentially starting from core 0. Range: 1-256; default value is 1. Only effective when enableCpuAffinity is 1. |
| readCpuCores         | After 3.4.2.0     | Not supported                    | Number of CPU cores dedicated to read (query) threads. Cores are assigned sequentially after management and write cores. Range: 1-256; default value is dynamically computed as half of remaining cores (totalCores - managementCpuCores) / 2. Only effective when enableCpuAffinity is 1. |
| otherCpuCores        | After 3.4.2.0     | Not supported                    | Number of CPU cores dedicated to write threads. Cores are assigned sequentially after management cores. Range: 1-256; default value is dynamically computed as the other half of remaining cores. Only effective when enableCpuAffinity is 1. The sum managementCpuCores + readCpuCores + otherCpuCores must not exceed total available CPU cores. |

### Compression Parameters

| Parameter Name | Supported Version | Dynamic Modification               | Description                                                  |
| -------------- | ----------------- | ---------------------------------- | ------------------------------------------------------------ |
| fPrecision     |                   | Supported, effective immediately   | Sets the compression precision for float type floating numbers, range 0.1 ~ 0.00000001, default value 0.00000001, floating numbers smaller than this value will have their mantissa truncated |
| dPrecision     |                   | Supported, effective immediately   | Sets the compression precision for double type floating numbers, range 0.1 ~ 0.0000000000000001, default value 0.0000000000000001, floating numbers smaller than this value will have their mantissa truncated |
| lossyColumn    | Before 3.3.0.0    | Not supported                      | Enables TSZ lossy compression for float and/or double types; range float/double/none; default value none, indicating lossless compression is off |
| ifAdtFse       |                   | Supported, effective after restart | When TSZ lossy compression is enabled, use the FSE algorithm instead of the HUFFMAN algorithm, FSE algorithm is faster in compression but slightly slower in decompression, choose this for faster compression speed; 0: off, 1: on; default value is 0 |
| maxRange       |                   | Supported, effective after restart | Internal parameter, used for setting lossy compression       |
| curRange       |                   | Supported, effective after restart | Internal parameter, used for setting lossy compression       |
| compressor     |                   | Supported, effective after restart | Internal parameter, used for setting lossy compression       |
| compareAsStrInGreatest | After 3.4.0.0  | Supported, effective immediately   | Whether to compare values as strings in GREATEST function; default value true |
| ignoreNullInGreatest   | After 3.4.2.0  | Supported, effective immediately   | Whether GREATEST and LEAST skip NULL arguments; 0 (default): MySQL-compatible, any NULL makes the result NULL; 1: skip NULL arguments and compare only non-NULL values |
| showFullCreateTableColumn |  After 3.4.0.0 | Supported, effective immediately   | Whether SHOW CREATE TABLE displays full column information; 0: only table name and database name, 1: full create statement; default value 0 |
| multiResultFunctionStarReturnTags | After 3.4.0.0 | Supported, effective immediately   | Whether multi-result functions return tag columns when using *; default value false |

## taosd Monitoring Metrics

taosd reports monitoring metrics to taosKeeper, which are written into the monitoring database by taosKeeper, default is `log` database, which can be modified in the taoskeeper configuration file. Below is a detailed introduction to these monitoring metrics.

### taosd_cluster_basic Table

`taosd_cluster_basic` table records basic cluster information.

| field                | type      | is\_tag | comment                         |
| :------------------- | :-------- | :------ | :------------------------------ |
| ts                   | TIMESTAMP |         | timestamp                       |
| first\_ep            | VARCHAR   |         | cluster first ep                |
| first\_ep\_dnode\_id | INT       |         | dnode id of cluster first ep    |
| cluster_version      | VARCHAR   |         | tdengine version. e.g.: 3.0.4.0 |
| cluster\_id          | VARCHAR   | tag     | cluster id                      |

### taosd\_cluster\_info table

`taosd_cluster_info` table records cluster information.

| field                    | type      | is\_tag | comment                                                      |
| :----------------------- | :-------- | :------ | :----------------------------------------------------------- |
| \_ts                     | TIMESTAMP |         | timestamp                                                    |
| cluster_uptime           | DOUBLE    |         | uptime of the current master node. Unit: seconds             |
| dbs\_total               | DOUBLE    |         | total number of databases                                    |
| tbs\_total               | DOUBLE    |         | total number of tables in the current cluster                |
| stbs\_total              | DOUBLE    |         | total number of stables in the current cluster               |
| dnodes\_total            | DOUBLE    |         | total number of dnodes in the current cluster                |
| dnodes\_alive            | DOUBLE    |         | total number of alive dnodes in the current cluster          |
| mnodes\_total            | DOUBLE    |         | total number of mnodes in the current cluster                |
| mnodes\_alive            | DOUBLE    |         | total number of alive mnodes in the current cluster          |
| vgroups\_total           | DOUBLE    |         | total number of vgroups in the current cluster               |
| vgroups\_alive           | DOUBLE    |         | total number of alive vgroups in the current cluster         |
| vnodes\_total            | DOUBLE    |         | total number of vnodes in the current cluster                |
| vnodes\_alive            | DOUBLE    |         | total number of alive vnodes in the current cluster          |
| connections\_total       | DOUBLE    |         | total number of connections in the current cluster           |
| topics\_total            | DOUBLE    |         | total number of topics in the current cluster                |
| streams\_total           | DOUBLE    |         | total number of streams in the current cluster               |
| grants_expire\_time      | DOUBLE    |         | authentication expiration time, valid in TSDB-Enterprise, maximum DOUBLE value in TSDB-OSS |
| grants_timeseries\_used  | DOUBLE    |         | number of used timeseries                                    |
| grants_timeseries\_total | DOUBLE    |         | total number of timeseries, maximum DOUBLE value in open source version |
| cluster\_id              | VARCHAR   | tag     | cluster id                                                   |

### taosd\_vgroups\_info Table

`taosd_vgroups_info` table records virtual node group information.

| field          | type      | is\_tag | comment                                       |
| :------------- | :-------- | :------ | :-------------------------------------------- |
| \_ts           | TIMESTAMP |         | timestamp                                     |
| tables\_num    | DOUBLE    |         | Number of tables in vgroup                    |
| status         | DOUBLE    |         | vgroup status, range: unsynced = 0, ready = 1 |
| vgroup\_id     | VARCHAR   | tag     | vgroup id                                     |
| database\_name | VARCHAR   | tag     | Name of the database the vgroup belongs to    |
| cluster\_id    | VARCHAR   | tag     | cluster id                                    |

### taosd\_dnodes\_info Table

`taosd_dnodes_info` records dnode information.

| field             | type      | is\_tag | comment                                                      |
| :---------------- | :-------- | :------ | :----------------------------------------------------------- |
| \_ts              | TIMESTAMP |         | timestamp                                                    |
| uptime            | DOUBLE    |         | dnode uptime, unit: seconds                                  |
| cpu\_engine       | DOUBLE    |         | taosd CPU usage, read from `/proc/<taosd_pid>/stat`          |
| cpu\_system       | DOUBLE    |         | Server CPU usage, read from `/proc/stat`                     |
| cpu\_cores        | DOUBLE    |         | Number of server CPU cores                                   |
| mem\_engine       | DOUBLE    |         | taosd memory usage, read from `/proc/<taosd_pid>/status`     |
| mem\_free         | DOUBLE    |         | Server free memory, unit: KB                                 |
| mem\_total        | DOUBLE    |         | Total server memory, unit: KB                                |
| disk\_used        | DOUBLE    |         | Disk usage of data dir mount, unit: bytes                    |
| disk\_total       | DOUBLE    |         | Total disk capacity of data dir mount, unit: bytes           |
| system\_net\_in   | DOUBLE    |         | Network throughput, received bytes read from `/proc/net/dev`. Unit: byte/s |
| system\_net\_out  | DOUBLE    |         | Network throughput, transmit bytes read from `/proc/net/dev`. Unit: byte/s |
| io\_read          | DOUBLE    |         | IO throughput, speed calculated from `rchar` read from `/proc/<taosd_pid>/io` since last value. Unit: byte/s |
| io\_write         | DOUBLE    |         | IO throughput, speed calculated from `wchar` read from `/proc/<taosd_pid>/io` since last value. Unit: byte/s |
| io\_read\_disk    | DOUBLE    |         | Disk IO throughput, read_bytes read from `/proc/<taosd_pid>/io`. Unit: byte/s |
| io\_write\_disk   | DOUBLE    |         | Disk IO throughput, write_bytes read from `/proc/<taosd_pid>/io`. Unit: byte/s |
| vnodes\_num       | DOUBLE    |         | Number of vnodes on dnode                                    |
| masters           | DOUBLE    |         | Number of master nodes on dnode                              |
| has\_mnode        | DOUBLE    |         | Whether dnode contains mnode, range: contains=1, does not contain=0 |
| has\_qnode        | DOUBLE    |         | Whether dnode contains qnode, range: contains=1, does not contain=0 |
| has\_snode        | DOUBLE    |         | Whether dnode contains snode, range: contains=1, does not contain=0 |
| has\_bnode        | DOUBLE    |         | Whether dnode contains bnode, range: contains=1, does not contain=0 |
| error\_log\_count | DOUBLE    |         | Total number of error logs                                   |
| info\_log\_count  | DOUBLE    |         | Total number of info logs                                    |
| debug\_log\_count | DOUBLE    |         | Total number of debug logs                                   |
| trace\_log\_count | DOUBLE    |         | Total number of trace logs                                   |
| dnode\_id         | VARCHAR   | tag     | dnode id                                                     |
| dnode\_ep         | VARCHAR   | tag     | dnode endpoint                                               |
| cluster\_id       | VARCHAR   | tag     | cluster id                                                   |

### taosd\_dnodes\_status table

The `taosd_dnodes_status` table records dnode status information.

| field       | type      | is\_tag | comment                                      |
| :---------- | :-------- | :------ | :------------------------------------------- |
| \_ts        | TIMESTAMP |         | timestamp                                    |
| status      | DOUBLE    |         | dnode status, value range ready=1, offline=0 |
| dnode\_id   | VARCHAR   | tag     | dnode id                                     |
| dnode\_ep   | VARCHAR   | tag     | dnode endpoint                               |
| cluster\_id | VARCHAR   | tag     | cluster id                                   |

### taosd\_dnodes\_log\_dir table

The `taosd_dnodes_log_dir` table records log directory information.

| field       | type      | is\_tag | comment                                      |
| :---------- | :-------- | :------ | :------------------------------------------- |
| \_ts        | TIMESTAMP |         | timestamp                                    |
| avail       | DOUBLE    |         | available space in log directory. Unit: byte |
| used        | DOUBLE    |         | used space in log directory. Unit: byte      |
| total       | DOUBLE    |         | space in log directory. Unit: byte           |
| name        | VARCHAR   | tag     | log directory name, usually `/var/log/taos/` |
| dnode\_id   | VARCHAR   | tag     | dnode id                                     |
| dnode\_ep   | VARCHAR   | tag     | dnode endpoint                               |
| cluster\_id | VARCHAR   | tag     | cluster id                                   |

### taosd\_dnodes\_data\_dir table

The `taosd_dnodes_data_dir` table records data directory information.

| field       | type      | is\_tag | comment                                       |
| :---------- | :-------- | :------ | :-------------------------------------------- |
| \_ts        | TIMESTAMP |         | timestamp                                     |
| avail       | DOUBLE    |         | available space in data directory. Unit: byte |
| used        | DOUBLE    |         | used space in data directory. Unit: byte      |
| total       | DOUBLE    |         | space in data directory. Unit: byte           |
| level       | VARCHAR   | tag     | multi-level storage levels 0, 1, 2            |
| name        | VARCHAR   | tag     | data directory, usually `/var/lib/taos`       |
| dnode\_id   | VARCHAR   | tag     | dnode id                                      |
| dnode\_ep   | VARCHAR   | tag     | dnode endpoint                                |
| cluster\_id | VARCHAR   | tag     | cluster id                                    |

### taosd\_mnodes\_info table

The `taosd_mnodes_info` table records mnode role information.

| field       | type      | is\_tag | comment                                                      |
| :---------- | :-------- | :------ | :----------------------------------------------------------- |
| \_ts        | TIMESTAMP |         | timestamp                                                    |
| role        | DOUBLE    |         | mnode role, value range offline = 0, follower = 100, candidate = 101, leader = 102, error = 103, learner = 104 |
| mnode\_id   | VARCHAR   | tag     | master node id                                               |
| mnode\_ep   | VARCHAR   | tag     | master node endpoint                                         |
| cluster\_id | VARCHAR   | tag     | cluster id                                                   |

### taosd\_vnodes\_role table

The `taosd_vnodes_role` table records virtual node role information.

| field          | type      | is\_tag | comment                                                      |
| :------------- | :-------- | :------ | :----------------------------------------------------------- |
| \_ts           | TIMESTAMP |         | timestamp                                                    |
| vnode\_role    | DOUBLE    |         | vnode role, value range offline = 0, follower = 100, candidate = 101, leader = 102, error = 103, learner = 104 |
| vgroup\_id     | VARCHAR   | tag     | dnode id                                                     |
| dnode\_id      | VARCHAR   | tag     | dnode id                                                     |
| database\_name | VARCHAR   | tag     | vgroup's belonging database name                             |
| cluster\_id    | VARCHAR   | tag     | cluster id                                                   |

### taosd_sql_req Table

`taosd_sql_req` records server-side SQL request information.

| field      | type      | is_tag | comment                                             |
| :--------- | :-------- | :----- | :-------------------------------------------------- |
| _ts        | TIMESTAMP |        | timestamp                                           |
| count      | DOUBLE    |        | number of SQL queries                               |
| result     | VARCHAR   | tag    | SQL execution result, values range: Success, Failed |
| username   | VARCHAR   | tag    | user name executing the SQL                         |
| sql_type   | VARCHAR   | tag    | SQL type, value range: inserted_rows                |
| dnode_id   | VARCHAR   | tag    | dnode id                                            |
| dnode_ep   | VARCHAR   | tag    | dnode endpoint                                      |
| vgroup_id  | VARCHAR   | tag    | dnode id                                            |
| cluster_id | VARCHAR   | tag    | cluster id                                          |

### taos_sql_req Table

`taos_sql_req` records client-side SQL request information.

| field      | type      | is_tag | comment                                             |
| :--------- | :-------- | :----- | :-------------------------------------------------- |
| _ts        | TIMESTAMP |        | timestamp                                           |
| count      | DOUBLE    |        | number of SQL queries                               |
| result     | VARCHAR   | tag    | SQL execution result, values range: Success, Failed |
| username   | VARCHAR   | tag    | user name executing the SQL                         |
| sql_type   | VARCHAR   | tag    | SQL type, value range: select, insert, delete       |
| cluster_id | VARCHAR   | tag    | cluster id                                          |

### taos_slow_sql Table

`taos_slow_sql` records client-side slow query information.

| field      | type      | is_tag | comment                                                      |
| :--------- | :-------- | :----- | :----------------------------------------------------------- |
| _ts        | TIMESTAMP |        | timestamp                                                    |
| count      | DOUBLE    |        | number of SQL queries                                        |
| result     | VARCHAR   | tag    | SQL execution result, values range: Success, Failed          |
| username   | VARCHAR   | tag    | user name executing the SQL                                  |
| duration   | VARCHAR   | tag    | SQL execution duration, value range: 3-10s, 10-100s, 100-1000s, 1000s- |
| cluster_id | VARCHAR   | tag    | cluster id                                                   |

### taos\_slow\_sql\_detail Table

`taos_slow_sql_detail` records slow query detail information.The rule of the table name is `{user}_{db}_{ip}_clusterId_{cluster_id}`

| field         | type      | is\_tag | comment                                        |
| :------------ | :-------- | :------ | :--------------------------------------------- |
| start\_ts     | TIMESTAMP |         | sql start exec time in client, ms, primary key |
| request\_id   | UINT64_T  |         | sql request id, random hash                    |
| query\_time   | INT32_T   |         | sql exec time, ms                              |
| code          | INT32_T   |         | sql return code, 0 success                     |
| error\_info   | VARCHAR   |         | error info if sql exec failed                  |
| type          | INT8_T    |         | sql type (1-query, 2-insert, 4-others)        |
| rows\_num     | INT64_T   |         | query: rows fetched by the client; insert/delete: affected rows |
| sql           | VARCHAR   |         | sql sting                                      |
| process\_name | VARCHAR   |         | process name                                   |
| process\_id   | VARCHAR   |         | process id                                     |
| db            | VARCHAR   | TAG     | which db the sql belong to                     |
| user          | VARCHAR   | TAG     | the user that exec this sql                    |
| ip            | VARCHAR   | TAG     | the client ip that exec this sql               |
| cluster\_id   | VARCHAR   | TAG     | cluster id                                     |

:::note

`rows_num` varies by statement type:

- For queries, it is the accumulated number of rows returned by all fetch batches, not the total number of rows in the query result (only rows fetched before the request ends are counted);
- For insert/delete, it is the affected rows reported by the server;
- For DDL-like statements that produce no rows, it is 0.

Because slow queries are reported when the request ends, the value for queries may be 0 or smaller if the query ends partway through or the application does not fetch the result.

:::

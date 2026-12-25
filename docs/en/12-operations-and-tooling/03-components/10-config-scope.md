---
title: "TDengine Configuration Parameter Scope Comparison"
sidebar_label: "Configuration Parameter Scope"
---

This document compares the configuration parameters of taosd (server-side) and taosc (client-side) in TDengine TSDB, clearly identifying the scope of each parameter.

## Configuration Parameter Scope Comparison Table

| Parameter Name | Scope | Description |
|---------------|-------|-------------|
| **Connection Related** | | |
| firstEp | both | Endpoint of the first dnode in the cluster that taosd actively connects to at startup |
| secondEp | both | Endpoint of the second dnode in the cluster that taosd tries to connect to if the firstEp is unreachable |
| fqdn | taosd | The service address that taosd listens on |
| serverPort | both | The port that taosd listens on |
| compressMsgSize | both | Whether to compress RPC messages |
| rpcCrcEnable | both | Whether to verify CRC32C on RPC messages (alterable via ALTER, effective after restart; must match across cluster) |
| shellActivityTimer | both | Duration in seconds for the client to send heartbeat to mnode |
| numOfRpcSessions | both | Maximum number of connections supported by RPC |
| numOfRpcThreads | both | Number of threads for receiving and sending RPC data |
| numOfTaskQueueThreads | both | Number of threads for processing RPC messages |
| rpcQueueMemoryAllowed | taosd | Maximum memory allowed for received RPC messages in dnode |
| resolveFQDNRetryTime | taosd | Number of retries when FQDN resolution fails |
| timeToGetAvailableConn | taosc | Maximum waiting time to get an available connection |
| maxShellConns | taosd | Maximum number of connections allowed |
| maxRetryWaitTime | both | Maximum timeout for reconnection, calculated from the time of retry |
| shareConnLimit | both | Number of requests a connection can share |
| readTimeout | both | Minimum timeout for a single request |
| useAdapter | taosc | Whether to use taosadapter, affects CSV file import |
| **Monitoring Related** | | |
| monitor | taosd | Whether to collect and report monitoring data |
| monitorFqdn | taosd | The FQDN of the server where the taosKeeper service is located |
| monitorPort | taosd | The port number listened to by the taosKeeper service |
| monitorInterval | taosd | The time interval for recording system parameters (CPU/memory) in the monitoring database |
| monitorMaxLogs | taosd | Number of cached logs pending report |
| monitorComp | taosd | Whether to use compression when reporting monitoring logs |
| monitorLogProtocol | taosd | Whether to print monitoring logs |
| monitorForceV2 | taosd | Whether to use V2 protocol for reporting |
| telemetryReporting | taosd | Whether to upload telemetry |
| telemetryServer | taosd | Telemetry server address |
| telemetryPort | taosd | Telemetry server port number |
| telemetryInterval | taosd | Telemetry upload interval |
| crashReporting | both | Whether to upload crash information |
| enableMetrics | taosd | Whether to open write diagnostic tools, collect and upload write metrics |
| metricsInterval | taosd | Interval for write diagnostic tools to upload write metrics |
| metricsLevel | taosd | Level of write metrics uploaded by write diagnostic tools |
| **Query Related** | | |
| countAlwaysReturnValue | both | Whether count/hyperloglog/bit_and/bit_or/bit_xor functions return a value when input data is empty or NULL |
| tagFilterCache | taosd | Whether to cache tag filter results |
| stableTagFilterCache | taosd | Whether to cache tag equal condition filter results.  It will not become invalid due to adding or deleting child tables or updating the tag values or modifying super table tags. |
| streamVcColsCache | taosd | Whether to cache the column-reference scan result used by virtual super table stream calculations |
| streamVcColsCacheSize | taosd | Memory limit for cached column-reference scan results used by virtual super table stream calculations |
| streamVtResolveShare | taosd | Whether to share resolved vtable column/tag maps across virtual super table stream readers within a vnode |
| streamVtResolveShareSize | taosd | Memory limit for shared vtable resolve results used by virtual super table stream calculations |
| queryRspPolicy | taosd | Query response strategy |
| queryUseMemoryPool | taosd | Whether query will use memory pool to manage memory |
| minReservedMemorySize | taosd | The minimum reserved system available memory size |
| singleQueryMaxMemorySize | taosd | The memory limit that a single query can use on a single node (dnode) |
| filterScalarMode | taosd | Force scalar filter mode |
| queryNoFetchTimeoutSec | taosd | Timeout when application does not FETCH data for a long time during query |
| queryPlannerTrace | both | Whether the query plan outputs detailed logs |
| queryNodeChunkSize | both | Chunk size of the query plan |
| queryUseNodeAllocator | both | Allocation method of the query plan |
| queryMaxConcurrentTables | both | Allocation method of the query plan |
| queryRsmaTolerance | taosd | Allocation method of the query plan |
| enableQueryHb | both | Whether to send query heartbeat messages |
| pqSortMemThreshold | taosd | Memory threshold for sorting |
| keepColumnName | taosc | Automatically sets the alias to the column name when querying with Last, First, LastRow functions |
| multiResultFunctionStarReturnTags | taosc | Whether last(*)/last_row(*)/first(*) returns tag columns when querying a supertable |
| metaCacheMaxSize | taosc | Specifies the maximum size of metadata cache for a single client |
| maxTsmaCalcDelay | taosc | The allowable delay for tsma calculation by the client during query |
| tsmaDataDeleteMark | taosc | The retention time for intermediate results of historical data calculated by TSMA |
| queryPolicy | taosc | Execution strategy for query statements |
| queryTableNotExistAsEmpty | taosc | Whether to return an empty result set when the queried table does not exist |
| querySmaOptimize | taosc | Optimization strategy for sma index |
| queryMaxConcurrentTables | taosc | Concurrency number of the query plan |
| minSlidingTime | taosc | Minimum allowable value for sliding |
| minIntervalTime | taosc | Minimum allowable value for interval |
| compareAsStrInGreatest | taosc | Comparison type conversion rules for greatest and least functions |
| ignoreNullInGreatest | taosc | Whether greatest and least functions skip NULL arguments |
| showFullCreateTableColumn | taosc | Whether show create table returns column compression information |
| queryParaMaxTaskCount | taosc | Maximum number of parallel requests for a single query |
| queryParaAutoEnable | taosc | Whether to enable automatic parallel query execution |
| rpcRecvLogThreshold| taosd| The threshold for warning logs in the RPC module |
| **Region Related** | | |
| timezone | both | Time zone |
| locale | both | System locale information and encoding format |
| charset | both | Character set encoding |
| charsetCacheSize | both | Number of character sets cached independently by each taosd server process and each application process using the taosc client library |
| **Storage Related** | | |
| dataDir | taosd | Directory for data files, all data files are written to this directory |
| diskIDCheckEnabled | taosd | Whether to check if the disk id of dataDir has changed when restarting dnode |
| tempDir | both | Specifies the directory for generating temporary files during system operation |
| minimalDataDirGB | taosd | Minimum space to be reserved in the time-series data storage directory specified by dataDir |
| minimalTmpDirGB | both | Minimum space to be reserved in the temporary file directory specified by tempDir |
| minDiskFreeSize | taosd | When the available space on a disk is less than or equal to this threshold, the disk will no longer be selected |
| ssAutoMigrateIntervalSec | taosd | Trigger cycle for automatic upload of local data files to shared storage |
| ssEnabled | taosd | Whether to enable shared storage |
| ssAccessString | taosd | A string which contains various options for accessing the shared storage |
| ssPageCacheSize | taosd | Number of shared storage page cache pages |
| ssUploadDelaySec | taosd | How long a data file remains unchanged before being uploaded to shared storage |
| **Cache Related** | | |
| sLastCacheWriteBufferSize | taosd | Write-buffer (memtable) size per memtable for the RocksDB engine backing the last cache, in MB |
| sLastCacheMaxWriteBufferNumber | taosd | Maximum number of memtables (write buffers) that can coexist in the RocksDB engine backing the last cache |
| sLastCacheBackgroundThreads | taosd | Number of background threads used for flush and compaction by the RocksDB engine backing the last cache; each vnode owns its own thread pool of this size |
| sLastCacheBloomFilterBits | taosd | Number of bloom-filter bits per key in the RocksDB engine backing the last cache, used to reduce unnecessary SST file reads on `last`/`last_row` point lookups; 0 disables it |
| sLastCacheMaxOpenFiles | taosd | Maximum number of open file descriptors allowed by the RocksDB engine backing the last cache; -1 means unlimited |
| sLastCacheCompressionType | taosd | Compression algorithm used by the RocksDB engine backing the last cache |
| sLastCacheOptionsOverride | taosd | Overrides last-cache engine parameters using a raw RocksDB options string; lower priority than the dedicated parameters above, intended for advanced use |
| **Cluster Related** | | |
| supportVnodes | taosd | Maximum number of vnodes supported by a dnode |
| numOfCommitThreads | taosd | Maximum number of commit threads |
| numOfCompactThreads | taosd | Maximum number of compact threads |
| numOfMnodeReadThreads | taosd | Number of Read threads for mnode |
| numOfVnodeQueryThreads | taosd | Number of Query threads for vnode |
| numOfVnodeFetchThreads | taosd | Number of Fetch threads for vnode |
| numOfVnodeRsmaThreads | taosd | Number of Rsma threads for vnode |
| numOfQnodeQueryThreads | taosd | Number of Query threads for qnode |
| ttlUnit | taosd | Unit for ttl parameter |
| ttlPushInterval | taosd | Frequency of ttl timeout checks |
| ttlChangeOnWrite | taosd | Whether ttl expiration time changes with table modification |
| ttlBatchDropNum | taosd | Number of subtables deleted in a batch for ttl |
| retentionSpeedLimitMB | taosd | Speed limit for data migration across different levels of disks |
| compactSpeedLimitMB | taosd | Speed limit for compact write |
| maxTsmaNum | taosd | Maximum number of TSMAs that can be created in the cluster |
| tmqMaxTopicNum | taosd | Maximum number of topics that can be established for subscription |
| audit | taosd | Audit feature switch |
| auditInterval | taosd | Time interval for reporting audit data |
| auditCreateTable | taosd | Whether to enable audit feature for creating subtables |
| encryptAlgorithm | taosd | Data encryption algorithm |
| encryptScope | taosd | Encryption scope |
| encryptPassAlgorithm | taosd | Switch for saving user password as encrypted string |
| enableWhiteList | taosd | Switch for whitelist feature |
| anodeAllowInternalUrl | taosd | Allow CREATE ANODE with URLs that resolve to private/internal network addresses (loopback, link-local, RFC-1918). Default true. Set to false to block internal addresses. Hot-reloadable via ALTER ALL DNODES. |
| syncLogBufferMemoryAllowed | taosd | Maximum memory allowed for sync log cache messages for a dnode |
| syncApplyQueueSize | taosd | Size of apply queue for sync log |
| syncNegotiationWin | taosd | Size of the negotiation window for sync, used to control the negotiation buffer during log synchronization |
| syncElectInterval | taosd | Internal parameter, for debugging synchronization module |
| syncHeartbeatInterval | taosd | Internal parameter, for debugging synchronization module |
| syncHeartbeatTimeout | taosd | Internal parameter, for debugging synchronization module |
| syncSnapReplMaxWaitN | taosd | Internal parameter, for debugging synchronization module |
| snapshotRateLimit | taosd | Controls the total snapshot sending bandwidth per dnode (MB/s), 0 means no limit |
| snapshotMediumOnLag | taosd | Whether a replica that owns data but lags behind uses file-level delta (medium) snap replication, 0 means the row-by-row mode |
| snapshotMediumOnIncomplete | taosd | Whether an incomplete FSM uses file-level delta (medium) snapshot replication; 0 means row-by-row mode, default 1 |
| arbHeartBeatIntervalSec | taosd | Internal parameter, for debugging synchronization module |
| arbCheckSyncIntervalSec | taosd | Internal parameter, for debugging synchronization module |
| arbSetAssignedTimeoutSec | taosd | Internal parameter, for debugging synchronization module |
| mndLogRetention | taosd | Internal parameter, for debugging mnode module |
| skipGrant | taosd | Internal parameter, for authorization checks |
| trimVDbIntervalSec | taosd | Internal parameter, for deleting expired data |
| ttlFlushThreshold | taosd | Internal parameter, frequency of ttl timer |
| compactPullupInterval | taosd | Internal parameter, frequency of data reorganization timer |
| walFsyncDataSizeLimit | taosd | Internal parameter, threshold for WAL to perform FSYNC |
| walForceRepair | taosd | Internal parameter, repair WAL file forcibly |
| transPullupInterval | taosd | Internal parameter, retry interval for mnode to execute transactions |
| forceKillTrans | taosd | Internal parameter, for debugging mnode transaction module |
| mqRebalanceInterval | taosd | Internal parameter, interval for consumer rebalancing |
| uptimeInterval | taosd | Internal parameter, for recording system uptime |
| timeseriesThreshold | taosd | Internal parameter, for usage statistics |
| udf | taosd | Whether to start UDF service |
| udfdResFuncs | taosd | Internal parameter, for setting UDF result sets |
| udfdLdLibPath | taosd | Internal parameter, indicates the library path for loading UDF |
| enableStrongPassword | taosd | Password requirements for strong password validation |
| `xnodeDsnProtection` | `taosd` | Master switch for XNODE DSN protection; when enabled, sensitive DSN values in `SHOW XNODE TASKS` and `SHOW XNODE JOBS` output are masked as `******` |
| `xnodeDsnPublicKeyFile` | `taosd` | Local path of the shared public key file loaded by `mnode`, read and verified only when `xnodeDsnProtection` is `1` |
| `xnodedDsnPrivateKeyFile` | `taosd` | Local path of the shared private key file handed over by `taosd` to the `xnoded` child process; `taosd` only passes the path through and never reads the key content |
| **Stream Computing Parameters** | | |
| numOfMnodeStreamMgmtThreads | taosd | Number of mnode stream computing management threads |
| numOfStreamMgmtThreads | taosd | Number of snode stream computing management threads |
| numOfVnodeStreamReaderThreads | taosd | Number of vnode stream computing read threads |
| numOfStreamTriggerThreads | taosd | Number of stream computing trigger threads |
| numOfStreamRunnerThreads | taosd | Number of stream computing execution threads |
| streamBufferSize | taosd | Maximum cache size that stream computing can use |
| streamNotifyMessageSize | taosd | Controls the message size for event notifications |
| streamNotifyFrameSize | taosd | Controls the underlying frame size when sending event notification messages |
| streamNotifyWorkerNum | taosd | Number of async event notification worker threads per snode |
| streamNotifyBatchIntervalMs | taosd | Maximum wait time before flushing an async notification batch |
| streamNotifyParamPoolSize | taosd | Total capacity of the async notification pending-item object pool shared by all streams |
| streamTriggerMaxPendingParams | taosd | Soft upper bound (count) of pending calculation parameters; atomic admission of a `TIME_ALIGN` `MAX_DELAY` due round may temporarily exceed it |
| `streamTimeAlignCalcMaxWindows` | taosd | For non-`PERIOD` calculation requests whose trigger plan uses `TIME_ALIGN`, including nested-window trigger plans, maximum windows in one request; the effective value is capped by the protocol limit 40960, default 512 |
| `streamTimeAlignBatchExec` | taosd | Controls request-local reuse of scans and PREV state for eligible consecutive windows when both Trigger and target Runner enable it; default 1, set to 0 to disable; applies only when a new reuse segment is selected |
| `streamPerfLogEnabled` | taosd | Controls TIME_ALIGN samples: `time_align_request` for completed top-level, single-group, non-notify-only, non-external-window Runner requests and `time_align_admission` for Trigger admission or retry completion by round; calculation-only TIME_ALIGN use does not guarantee a request sample when these conditions are not met; default 0 |
| **Log Related** | | |
| logDir | both | Log file directory, operational logs will be written to this directory |
| minimalLogDirGB | both | Stops writing logs when the available space on the disk where the log folder is located is less than this value |
| numOfLogLines | both | Maximum number of lines allowed in a single log file |
| asyncLog | both | Log writing mode |
| logKeepDays | both | Maximum retention time for log files |
| slowLogThreshold | taosd | Slow query threshold, queries taking longer than or equal to this threshold are considered slow |
| slowLogMaxLen | taosd | Maximum length of slow query logs |
| slowLogScope | taosd | Type of slow query records |
| slowLogExceptDb | taosd | Specifies the database that does not report slow queries |
| debugFlag | both | Log switch for running logs |
| tmrDebugFlag | both | Log switch for the timer module |
| uDebugFlag | both | Log switch for the utility module |
| rpcDebugFlag | both | Log switch for the rpc module |
| qDebugFlag | both | Log switch for the query module |
| dDebugFlag | taosd | Log switch for the dnode module |
| vDebugFlag | taosd | Log switch for the vnode module |
| mDebugFlag | taosd | Log switch for the mnode module |
| azDebugFlag | taosd | Log switch for the S3 module |
| sDebugFlag | taosd | Log switch for the sync module |
| tsdbDebugFlag | taosd | Log switch for the tsdb module |
| tqDebugFlag | taosd | Log switch for the tq module |
| fsDebugFlag | taosd | Log switch for the fs module |
| udfDebugFlag | taosd | Log switch for the udf module |
| smaDebugFlag | taosd | Log switch for the sma module |
| idxDebugFlag | taosd | Log switch for the index module |
| tdbDebugFlag | taosd | Log switch for the tdb module |
| metaDebugFlag | taosd | Log switch for the meta module |
| stDebugFlag | taosd | Log switch for the stream module |
| sndDebugFlag | taosd | Log switch for the snode module |
| jniDebugFlag | taosc | Log switch for the jni module |
| cDebugFlag | taosc | Log switch for the client module |
| simDebugFlag | taosc | Internal parameter, log switch for the test tool |
| tqClientDebugFlag | taosc | Log switch for the client module |
| **Debugging Related** | | |
| enableCoreFile | both | Whether to generate a core file when crashing |
| configDir | both | Directory where the configuration files are located |
| scriptDir | both | Directory for internal test tool scripts |
| assert | both | Assertion control switch |
| randErrorChance | both | Internal parameter, used for random failure testing |
| randErrorDivisor | both | Internal parameter, used for random failure testing |
| randErrorScope | both | Internal parameter, used for random failure testing |
| safetyCheckLevel | both | Internal parameter, used for random failure testing |
| experimental | taosd | Internal parameter, used for some experimental features |
| simdEnable | both | Internal parameter, used for testing SIMD acceleration |
| AVX512Enable | both | Internal parameter, used for testing AVX512 acceleration |
| rsyncPort | taosd | Internal parameter, used for debugging stream computing |
| snodeAddress | taosd | Internal parameter, used for debugging stream computing |
| checkpointBackupDir | taosd | Internal parameter, used for restoring snode data |
| enableAuditDelete | taosd | Internal parameter, used for testing audit functions |
| slowLogThresholdTest | taosd | Internal parameter, used for testing slow logs |
| bypassFlag | both | Internal parameter, used for short-circuit testing. Only used for debugging write-performance issues only; skipped data is silently dropped, so never use it in production |
| **CPU Affinity** | | |
| enableCpuAffinity | taosd | Master switch for CPU affinity binding, 0: disabled (default), 1: enabled |
| managementCpuCores | taosd | Number of CPU cores dedicated to management threads, default 1 |
| readCpuCores | taosd | Number of CPU cores dedicated to read threads (1-256), default dynamically computed |
| otherCpuCores | taosd | Number of CPU cores dedicated to write threads (1-256), default dynamically computed |
| **Compression Parameters** | | |
| fPrecision | taosd | Sets the compression precision for float type floating numbers |
| dPrecision | taosd | Sets the compression precision for double type floating numbers |
| lossyColumn | taosd | Enables TSZ lossy compression for float and/or double types |
| ifAdtFse | taosd | When TSZ lossy compression is enabled, use the FSE algorithm instead of the HUFFMAN algorithm |
| enableIpv6 | taosd | Force nodes to communicate directly via IPv6 only |
| maxRange | taosd | Internal parameter, used for setting lossy compression |
| curRange | taosd | Internal parameter, used for setting lossy compression |
| compressor | taosd | Internal parameter, used for setting lossy compression |
| **Writing Related** | | |
| smlChildTableName | taosc | Key for custom child table name in schemaless |
| smlAutoChildTableNameDelimiter | taosc | Delimiter between schemaless tags, concatenated as the child table name |
| smlTagName | taosc | Default tag name when schemaless tag is empty |
| smlTsDefaultName | taosc | Configuration for setting the time column name in schemaless auto table creation |
| smlDot2Underline | taosc | Converts dots in supertable names to underscores in schemaless |
| maxInsertBatchRows | taosc | Maximum number of rows per batch insert |
| tmqWriteRefDB | taosc | When writing meta messages via the tmq_write_raw interface, the database name in the virtual table ref information will be replaced with this parameter value. If empty, no replacement is performed |
| tmqWriteCheckRef | taosc | Whether to validate the virtual table ref information when writing to another cluster via the tmq_write_raw interface |
| **SHELL Related** | | |
| enableScience | taosc | Whether to enable scientific notation for displaying floating numbers |
| **WebSocket Related** | | |
| serverPort | taosc | The port that taosAdapter listens on |
| timezone | taosc | Time zone |
| logDir | taosc | Log file directory, operational logs will be written to this directory |
| logKeepDays | taosc | Maximum retention period for log files in days |
| rotationCount | taosc | Number of log file rotations before deletion |
| rotationSize | taosc | Maximum size of a single log file |
| compression | taosc | Enable WebSocket message compression |
| adapterList | taosc | List of taosAdapter addresses for load balancing and failover |
| connRetries | taosc | Maximum number of retries upon connection failure |
| retryBackoffMs | taosc | Initial wait time in milliseconds after connection failure |
| retryBackoffMaxMs | taosc | Maximum wait time in milliseconds when connection fails |

## Description

- **taosd**: Configuration parameters that only take effect on the server side
- **taosc**: Configuration parameters that only take effect on the client side  
- **both**: Configuration parameters that take effect on both server and client sides

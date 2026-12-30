---
sidebar_label: Operations and Limits
title: Operations and Limits
description: High availability, permissions, recomputation, and limitations for stream processing
---

## Other Features and Notes

### High Availability

Stream processing in TDengine is architected with a separation of compute and storage, which requires that at least one snode be deployed in the system. Except for data reads, all stream processing functions run exclusively on snodes.

- snode: The node responsible for executing stream processing tasks. A cluster can have one or more snodes (at least one is required). Each dnode can host at most one snode, and each snode has multiple execution threads.
- An snode can be deployed on the same dnode as other node types (vnode/mnode). However, for better resource isolation, it is strongly recommended to deploy snodes on dedicated dnodes. This ensures resource separation so that stream processing does not interfere significantly with writes, queries, or other operations.
- To ensure high availability for stream processing, it is recommended to deploy multiple snodes across different physical nodes in the cluster:
  - Stream tasks are load-balanced across multiple snodes.
  - Each pair of snodes acts as replicas, storing stream state and progress information.
  - If only a single snode is deployed in the cluster, the system cannot guarantee high availability.

### Deploy an Snode

Before creating a stream processing task, an snode must be deployed. The syntax is as follows:

```sql
CREATE SNODE ON DNODE dnode_id;
```

### View Snodes

You can view information about snodes with the following command:

```sql
SHOW SNODES;
```

For more detailed information, use:

```sql
SELECT *
FROM information_schema.`ins_snodes`;
```

### Delete an Snode

When you delete an snode, both the snode and its replica must be online to synchronize stream state information. If either the snode or its replica is offline, the deletion will fail.

```sql
DROP SNODE ON DNODE dnode_id;
```

### Permission Control

Permission control for stream processing is tied only to database-level permissions. Since each stream may be associated with multiple databases, the requirements are as follows:

| Associated Database                  | Count     | Auth Action                                       | Required Permission |
| ------------------------------------ | --------- | ------------------------------------------------- | ------------------- |
| Database where the stream is defined | 1         | Create, delete, stop, start, manual recomputation | Write               |
| Database of the trigger table        | 1         | Create                                            | Read                |
| Database of the output table         | 1         | Create                                            | Write               |
| Databases of the computation sources | 1 or more | Create                                            | Read                |

### Recomputation

Most TDengine TSDB window types are associated with primary key columns. For example, event windows rely on data ordered by primary key to determine when to open and close a window. When using window-based triggers, it is important that trigger table data be written in an orderly fashion, as this ensures the highest efficiency in stream processing. If out-of-order data is written, it may affect the correctness of results for windows that have already been triggered. Similarly, updates and deletions can also compromise result correctness.

TDengine supports the use of WATERMARK to mitigate issues caused by out-of-order data, updates, and deletions. A WATERMARK is a user-defined duration based on event time that represents the system’s progress in stream processing, reflecting the user’s tolerance for out-of-order data. The current watermark is defined as `latest processed event time – WATERMARK interval`. Only data with event times earlier than the current watermark are eligible for trigger evaluation. Likewise, only windows or other trigger conditions whose time boundaries are earlier than the current watermark will be triggered. Note: WATERMARK does not apply to PERIOD (scheduled) triggers. In PERIOD mode, no recalculation is performed.

For out-of-order, update, or delete scenarios that exceed the WATERMARK, recalculation is used to ensure the correctness of results. Recalculation means re-triggering and re-executing computations for the data range affected by out-of-order, updated, or deleted records. The results already written to the output table are not deleted; instead, new results are written again. To make this approach effective, users must ensure that their computation statements and source tables are independent of processing time—that is, the same trigger should produce valid results even if executed multiple times.

Recalculation can be either automatic or manual. If automatic recalculation is not needed, it can be disabled via configuration options.

#### Manual Recalculation

Manual recalculation must be explicitly initiated by the user and can be started with an SQL command when needed.

```sql
RECALCULATE STREAM [db_name.]stream_name FROM start_time [TO end_time]
  [NOTIFY_OPTIONS(NOTIFY_HISTORY)];
```

Append `NOTIFY_OPTIONS(NOTIFY_HISTORY)` to enable historical notifications for this recalculation. The recalculation uses the stream’s existing WebSocket addresses, event types, and filters. The stream must already have a notification address when the option is specified. Omit the option to inherit the stream’s `NOTIFY_HISTORY` setting.

Notes:

- You can specify a time range (based on event time) for which the stream should be recalculated. If no end time (end_time) is specified, the recalculation range extends from the given start time (start_time) up to the stream’s current processing progress at the moment the manual recalculation is initiated.
- Manual recalculation is not supported for scheduled triggers (PERIOD) but is supported for all other trigger types.
- For count window triggers, both the start time and end time must be specified. Recalculation applies only to intervals that the stream has already processed. If the specified range includes intervals that the stream has not yet begun processing, those portions are automatically ignored. During recalculation, trigger windows are re-partitioned within the specified interval. This may cause misalignment between the new windows and those computed previously. As a result, users may need to manually delete the existing results for that interval from the output table to avoid duplicate results. Similarly, if no end time is specified, the recalculation request will be ignored. For scenarios that require recalculation from a certain start time with no defined end, the recommended approach is to drop the stream, recreate it, and specify FILL_HISTORY_FIRST.
- A successful SQL response means that the recalculation request was accepted; it does not mean that recalculation has finished. Use `recalc_id` and `information_schema.ins_stream_recalculates` to monitor the request.
- Recalculation runs in the background. If the service or stream task restarts or is redeployed before the request reaches a terminal state, the unfinished request is restored and continues processing.
- Transient execution failures are retried automatically. Do not resubmit the same request only because it is still `Pending` or `Running`; inspect `status`, `progress`, and `message` first.

### Atypical Data Ingestion Scenarios

#### Out-of-Order Data

Out-of-order data refers to records written to the trigger table in a non-sequential order. While the computation itself does not depend on whether the source table is ordered, users must ensure—based on business requirements—that the source table’s data is fully written before a trigger occurs. The impact of out-of-order data and how it is handled vary depending on the trigger type.

| Trigger Type                                                 | Impact and Handling                                          |
| ------------------------------------------------------------ | ------------------------------------------------------------ |
| Periodic trigger<br/>Sliding trigger<br/>Count window trigger whose sliding step is not 1 | Ignored; no processing performed.                            |
| Count window trigger whose sliding step is 1, such as `COUNT_WINDOW(1)` or `COUNT_WINDOW(n, 1)` | Default: Handled through recalculation.<br/>Optional: Ignored with `STREAM_OPTIONS(IGNORE_DISORDER)`. |
| Other window triggers                                        | Default: Handled through recalculation.<br/>Optional: Ignored; no processing performed. |

#### Archive Writes {#archive-writes}

When `INSERT ... ARCHIVE SELECT` writes into a single existing subtable, the real-time increment of stream processing ignores this write. The write is not treated as real-time data that triggers computation, and it is not treated as out-of-order data that triggers recalculation. Later writes to the same subtable without `ARCHIVE` still trigger stream processing. For syntax and limits, see [Archive Query Insert](../05-tdengine-sql/03-data-write/01-insert.md#archive-query-insert).

After a successful archive write, the data is stored and can be read immediately by a normal query. Subscriptions still receive these rows by default. If the stream enables `FILL_HISTORY` or `FILL_HISTORY_FIRST`, or if recovery or manual recalculation occurs, computation may still read archive rows that have already been stored. An archive write does not undo real-time computation results that have already been triggered.

#### Data Updates

Data updates refer to multiple writes of records with the same timestamp, where other column values may or may not change. Update operations affect only the trigger table and the triggering behavior—they do not directly affect the computation process itself. The impact of data updates and how they are handled vary depending on the trigger type.

| Trigger Type                                                 | Impact and Handling                                          |
| ------------------------------------------------------------ | ------------------------------------------------------------ |
| Periodic trigger<br/>Sliding trigger<br/>Count window trigger whose sliding step is not 1 | Ignored; no processing performed.                            |
| Count window trigger whose sliding step is 1, such as `COUNT_WINDOW(1)` or `COUNT_WINDOW(n, 1)` | Default: Treated as out-of-order data and handled through recalculation.<br/>Optional: Ignored with `STREAM_OPTIONS(IGNORE_DISORDER)`. |
| Other window triggers                                        | Treated as out-of-order data and handled through recalculation. |

#### Data Deletions

Data deletions affect only the trigger table and the triggering behavior—they do not directly impact the computation process itself. The impact of data deletions and how they are handled vary depending on the trigger type.

| Trigger Type                                                 | Impact and Handling                                          |
| ------------------------------------------------------------ | ------------------------------------------------------------ |
| Periodic trigger<br/>Sliding trigger<br/>Count window trigger whose sliding step is not 1 | Ignored; no processing performed.                            |
| Count window trigger whose sliding step is 1, such as `COUNT_WINDOW(1)` or `COUNT_WINDOW(n, 1)` | Default: Ignored; no processing performed.<br/>Optional: Treated as out-of-order data and handled through recalculation with `STREAM_OPTIONS(DELETE_RECALC)`. |
| Other window triggers                                        | Default: Ignored; no processing performed.<br/>Optional: Treated as out-of-order data and handled through recalculation. |

#### Expired Data

The expired_time setting defines a data expiration interval. For each group generated by a stream trigger, the system determines whether new data is expired by comparing the event time of the latest data against the expiration threshold. The threshold is calculated as:`latest event time – expired_time`. All data earlier than this threshold is treated as expired.

- Expired data applies only to real-time data in the trigger table. Historical data and data from other tables do not have the concept of expiration. Expiration is evaluated at the time of stream triggering, and whether data is expired depends on when it is written. Data written in event-time order will never be expired; only out-of-order data may be considered expired.
- Expired data does not automatically trigger new computation or recalculation. This means that under all trigger types, expired data is ignored (not computed or recalculated). If no time ranges need to be excluded from computation or recalculation, you do not need to specify expired_time. If expired data is defined but you still want to compute or recalculate over part of it, you can use manual recalculation.
- Expired data affects only whether automatic triggers occur. It does not affect the computation range itself. Therefore, if a trigger’s computation range includes expired data in the trigger table, that data will still be used in the calculation.

### Database and Table Operations

After a stream is created, users may perform operations on the databases and tables associated with the stream. The effects of these operations on the stream and how the stream handles them are summarized as follows:

| Operation                                                    | Operation Impact and Stream Handling                         |
| ------------------------------------------------------------ | ------------------------------------------------------------ |
| User creates a new child table under a trigger supertable (non-virtual) and writes data | The new child table is automatically included in the current stream processing, either joining an existing group or creating a new one. |
| User creates a new child table under a virtual trigger supertable and writes data | Ignored; no additional handling.                             |
| User deletes a child table of the trigger supertable         | Default: Ignored.<br/>Optional: Certain trigger types can be configured to automatically recalculate, or to delete the corresponding result table (only applies to streams grouped by child table).<br/>For `ROLLUP BY` streams, output subtables that have already been generated are retained. |
| User drops the local table directly bound to a stream | The running stream enters `Failed` when it confirms that the original table was dropped. Dropping a child table affects streams bound directly to that child. Streams bound to its supertable do not fail as a result. |
| User adds a column to the trigger table                      | Ignored; no additional handling.                             |
| User deletes a column from the trigger table                 | Ignored; no additional handling.                             |
| User modifies the tag value of a child table under the trigger supertable | If the tag column is used by the stream as a grouping key, the operation is not allowed and results in an error.<br/>Otherwise, the change is allowed. The stream does not recalculate existing results and does not trigger because of the change. Later calculations read the new value. See [Update a Calculation Threshold at Runtime](#update-threshold). |
| User modifies the schema of the trigger table columns        | Ignored; no additional handling. (An error will be raised when a schema mismatch is detected at read time.) |
| User modifies or deletes a source table                      | Ignored; no additional handling.                             |
| User modifies or deletes an output table                     | Ignored; no additional handling. (If a schema mismatch is detected at write time, an error is raised. If the table does not exist, it will be recreated.) |
| User splits a vnode                                          | Not allowed if the database containing the vnode is a source database or trigger table database.<br/>Not allowed if virtual tables are used for triggers or computations.<br/>The user may force execution after confirming no impact with SPLIT VGROUP N FORCE. |
| User deletes a database                                      | Not allowed if the deleted database is a source database of a stream, or a trigger table database that is not the same as the stream’s own database.<br/>Not allowed if the stream involves triggers or computations on virtual tables from non-target databases.<br/>The user may force execution after confirming no impact with `DROP DATABASE name FORCE`. |

Apart from the operations explicitly restricted or specially handled in the table above, all other operations—as well as those marked as ignored; no additional handling—are unrestricted. However, if such operations may affect stream computation, it is the user’s responsibility to decide how to proceed: either ignore the impact or perform a manual recalculation to restore correctness.

#### Update a Calculation Threshold at Runtime {#update-threshold}

Thresholds such as alarm limits and process standard values can be stored in tags and referenced in the calculation query, for example `LAST(vol) > LAST(hi)`. The tag value can be changed while the stream is running, without recreating the stream:

- The tag must not be a grouping column of `PARTITION BY` or `ROLLUP BY`. Otherwise, `ALTER TABLE ... SET TAG` fails with `Col/Tag referenced by stream`.
- After the change, the next triggered calculation uses the new value. Results already written to the output table do not change. To recompute historical windows with the new threshold, run a manual recalculation.
- Changing the tag does not itself trigger a calculation. The new value takes effect on the next trigger produced by a write or a schedule.

The threshold can be stored in either of two ways:

- **The threshold is a tag of the trigger child table.** Change that child table's tag directly, for example `ALTER TABLE d1 SET TAG hi = 100.0`.
- **Thresholds are kept together in a configuration table.** The virtual table uses a [tag reference](../05-tdengine-sql/02-ddl/04-virtualtable.md#virtual-table-reference-capabilities) (tag-ref) to a tag on the configuration table, and the stream uses the virtual supertable as the trigger table. After the configuration-table tag changes, the next calculation reads the new value. The threshold value is stored in the configuration table, so the statement does not modify a grouping column of the stream.

For an example, see [Use a Tag as a Runtime-Modifiable Threshold](./03-best-practices.md#dynamic-threshold).

### Configuration Parameters

Stream processing-related configuration parameters are listed below. For full details, see [taosd](../12-operations-and-tooling/03-components/01-taosd.md).

- numOfMnodeStreamMgmtThreads: Number of stream management threads on mnodes.
- numOfStreamMgmtThreads: Number of stream management threads on vnodes/snodes.
- numOfVnodeStreamReaderThreads: Number of stream reader threads on vnodes.
- numOfStreamTriggerThreads: Number of stream trigger threads.
- numOfStreamRunnerThreads: Number of stream execution threads
- streamBufferSize: Maximum buffer size available for stream processing, used only for caching results of %%trows (unit: MB).
- streamNotifyMessageSize: Controls the size of event notification messages.
- streamNotifyFrameSize: Controls the underlying frame size used when sending event notification messages.

### Rules and Limitations

The following rules and limitations apply to stream processing:

- Before creating a stream, the cluster must have at least one snode deployed, and there must be an available (running) snode at the time of creation.
- Each stream belongs to a specific database. Therefore, the database must already exist before creating a stream, and streams within the same database cannot share the same name.
- The trigger table and the source table for a stream may be the same or different, and they can belong to different databases.
- The output table of a stream can be in a different database from the stream, trigger table, or source table, but it cannot be the same as the trigger table or the source table.
- Output tables (whether supertables or regular tables) are created automatically when the stream is created. If you want to write to an existing table, its schema must match exactly.
- Output child tables for each group do not need to be created in advance; they are created automatically when results are written during computation.
- The computation results of each trigger group are written to the same child table. If no trigger group is specified, all results are written to a single regular table.
- If different groups are configured to generate child tables with the same name, their results will be written into the same child table. Users must confirm this is the intended behavior; otherwise, ensure each group generates a uniquely named child table.
- In addition to specifying child table names, users can also define the tag columns of the output supertable and the tag values for each child table.
- Stream processing supports nesting, meaning a new stream can be created based on the output table of an existing stream.
- For count window triggers whose sliding step is not 1, out-of-order data, updates, and deletions are ignored. When the sliding step is 1 (for example, `COUNT_WINDOW(1)` or `COUNT_WINDOW(n, 1)`), out-of-order data and updates trigger recalculation by default and can be ignored with `IGNORE_DISORDER`; deletions are ignored by default and can trigger recalculation with `DELETE_RECALC`. In non-`FILL_HISTORY_FIRST` mode, historical and real-time windows may not align.
- For supertable window triggers, only interval and session windows support grouping by tag, by rollup tag, by child table, or no grouping. Other window types only support grouping by child table.
- `ROLLUP BY` is mutually exclusive with `PARTITION BY` and `DELETE_OUTPUT_TABLE`.
- Pseudo-columns qstart, qend, and qduration are not supported in queries.

#### Temporary Restrictions

- Grouping by regular data columns is not yet supported.
- The Geometry data type is not yet supported.
- The ON_FAILURE_PAUSE option in NOTIFY_OPTIONS is not yet supported.

### Notification Persistence

`NOTIFY_PERSIST` persists event notifications to a notification database. Rules and limitations:

- The target database must already exist. The notification table stores timestamps in the database's `ms`, `us`, or `ns` precision. Stream creation creates the shared `stream_notifications` supertable and the stream's notification child table as needed.
- Before enabling notification persistence, upgrade every node in the cluster to a version that supports the feature.
- Object ownership: notification child tables are owned by stream ID and are deleted with UID-conditional checks; tables with unknown identity or same-name replacements are never reused. The notification database, the `stream_notifications` super table, and each stream's child table are never created or rebuilt at runtime. After a manual drop or replacement, the old stream keeps reporting target invalid instead of writing to a same-name new object; recreate the affected stream manually.
- `DROP STREAM` keeps the notification child table and its history. Dropping the stream's database removes the notification tables in that database. Notification history in other databases remains queryable. Recreating a stream with the same name creates a new child table.
- A nested-window trigger can stage up to 1 MiB per batch for persistence. If adding an event would exceed this limit, its persisted copy is discarded and cannot be recovered by querying the notification table. The event can still be pushed when a notification URL is configured.
- Failure boundary: a persistence failure does not pause the stream or change the push result. Notification commits, result-table writes, and source writes can succeed or fail independently. Crashes, storage failures, retention cleanup, and deletion of notification tables can make notifications unrecoverable. Logs aid diagnosis only. There is no notification-loss counter or reliable audit ledger.

### Compatibility Notes

Compared with `v3.3.6.0`, stream processing has been completely redesigned. Before upgrading from the old version, the following steps must be performed, after which streams should be recreated under the new stream processing version:

- Delete all existing stream processing tasks.
- Delete all TSMA.
- Delete all snodes.
- Remove snode-related directories:
  - The snode directory under the dataDir configuration path (default: /var/lib/taos/snode).
  - The directory specified by the former checkpointBackupDir configuration option (default: /var/lib/taos/backup/checkpoint/).
- Delete all result tables.

Note: If the above steps are not performed, taosd will fail to start.

### Initialization and recalculation for TIME_ALIGN

Even without `FILL_HISTORY`, the first trigger row can use an earlier non-NULL value. The lookup itself emits no window. With history enabled, the start time selects the first eligible trigger row. An earlier reading can still supply its predecessor. The stream looks up the last eligible value before the scan starts, then updates it as it reads rows across windows. Both reads follow the same visibility rules as other streams. The calculation query takes its own snapshot.

`DELETE_RECALC`, `IGNORE_DISORDER`, `EXPIRED_TIME` and the window type determine which changes qualify for automatic recalculation. When deletion recalculation is off, an ordinary deletion leaves counts already consumed by an open window in place. When a change qualifies, one source reading can affect several later heartbeats and windows. Recalculation can overwrite a row with the same output key. A previously written row can remain if its old window produces no replacement.

A new historical scan or recalculation reads the available source history. If a source sample has been overwritten, deleted, or expired, a new scan can produce a different predecessor. `DELETE_RECALC` controls whether a deletion triggers recalculation.

If an accepted correction still needs later input to close a nested window, the stream saves the recalculation progress for that group. After a restart, new input can finish the correction. A correction that had already expired before the restart stays ignored.

When a late write overlaps input that a still-open nested window has already consumed, a checkpoint can preserve the window’s start, row count, and parent. With the same source binding, the window can then continue after a restart even if the source now contains a replacement value. Checkpoints written by older versions can recover only the window information they saved.

On rebinding, the next calculation uses the new reference. A calculation already in progress keeps its snapshot. On recovery, the stream rebuilds its predecessors from the history currently visible to it. Edits and retention can therefore change the first value after recovery. Budget for predecessor lookups when source data is sparse and for one candidate per required source column per active virtual child. Use participating nodes that support aligned stream triggers.

Every source column visible to the trigger must still reference local data after a virtual table changes. This includes columns omitted from the trigger expression. During a rolling upgrade, each participating Reader must support metadata validation for aligned `PERIOD` triggers and the new physical width when a binding widens.

Before creating an aligned stream, upgrade every management node that can become leader. Upgrade every participating Reader and every node that can host the Trigger, including a dedicated Trigger node. For non-`PERIOD` aligned streams, also upgrade every node eligible to run the top-level Runner after deployment, migration or failover. Non-`PERIOD` bindings require Readers that can preserve physical WAL timestamps when source and virtual table precisions differ. Older nodes reject these aligned tasks during deployment.

For non-`PERIOD` aligned streams, upgrade every replica that can become leader of a result vgroup before the first result write. Include vgroups in a separate result database. An older result leader rejects the conditional submit at write time, even if deployment succeeded. An upgraded result leader checks the result with the Trigger before queuing the write.

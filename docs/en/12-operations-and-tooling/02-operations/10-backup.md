---
sidebar_label: Backup and Restore
title: Data Backup and Restoration
toc_max_heading_level: 4
---

To prevent data loss and accidental deletion, TDengine provides data backup, restoration, fault tolerance, real-time off-site data synchronization, and other capabilities to protect stored data. This section covers backup and restoration. Enterprise incremental backup is based on [Data Subscription](../../06-data-subscription/index.md); for the logical backup tool, see [taosdump](../04-tools/03-taosdump.md).

## Choose a Backup and Restore Method

Different mechanisms generate different file formats and have different restore prerequisites and operational risks. Do not mix them. Before creating a backup, identify the objects to restore and the required materials using the table below.

| Restore target | Backup method | Main conditions and limits |
| --- | --- | --- |
| Physical restoration of an entire cluster | Full and incremental cluster backup and restoration | Enterprise feature. Restoration is offline, and the target must have the same number of dnodes as the original cluster. A taosX `local:` directory cannot restore these files. |
| Logical export of a database or specified time range | taosdump | Use a matching version of this standalone tool and check schema, time, and compatibility conditions. Not a physical image of the entire cluster or a taosX subcommand. |
| Periodically save changes to a database or one supertable | Subscription-based incremental backup | The source must support subscriptions, and the WAL retention window must cover backup intervals, interruptions, and catch-up. Restoration requires the complete chain from the initial backup point through the target point, not just the last file. Not a snapshot generated for an arbitrary business timestamp. |
| Save selected child tables or regular tables | Table backups with taosX | Specify plain table names with `tables`. Restore according to the table list and time window selected during backup. Preserve schema files, data files, and failure lists. Not a periodic incremental plan; task-level incremental directory layouts do not apply. |

Task export files save only task definitions. Agent persistent queues, target pending-write caches, and error archives do not guarantee coverage of all historical data and metadata. Migration, subscription synchronization, and dual-active operation may also propagate accidental source operations. None of these materials or capabilities replaces an independent backup. Backups still require independent retention, access control, and restore drills. Even with dual-active or off-site synchronization, design a backup plan for accidental deletion, modification, and long-term retention requirements.

Before creating backups, the business owner and an authorized TDengine administrator must jointly confirm:

1. Objects: cluster, database, supertable, or table-name list, and whether users, privileges, configuration, and external dependencies also need restoration.
2. Time: the permitted data loss window (RPO) and recovery time limit (RTO). These are business requirements, not default tool guarantees.
3. Location: the host, disk, or S3 destination where backups are actually written, plus target cluster version and capacity.
4. Responsibility: who checks backup points, holds keys and credentials, approves restoration, and verifies business results.
5. Verification: the tables, time ranges, boundary samples, and tags used to prove restoration works. Complete a restore drill in an isolated environment before first production use.

<a id="集群全量备份和恢复"></a>

## Full and Incremental Cluster Backup and Restoration

TDengine TSDB Enterprise supports full and incremental backup and restoration at the cluster level. Backups are online, while restoration is offline. Restore the entire cluster to the original cluster or another cluster with the same number of dnodes.

### Create a Full Backup

Use the SQL command `CREATE FULL BACKUP` to create a full backup. The syntax is:

```sql
CREATE FULL BACKUP ON DNODE <dnode_id> TO <backup_path> [WITH PASSWORD <password>] [PARALLEL <n>];
```

`dnode_id` specifies the dnode executing the backup task, and `backup_path` specifies the backup directory. To encrypt backup data, use `WITH PASSWORD` and provide `password`.

`PARALLEL <n>` specifies how many vgroups to back up concurrently. The default is `1` (serial backup), and the value must be at least `1`. With many vgroups, an appropriate increase can significantly shorten backup time. Excessive concurrency increases disk I/O pressure; choose a value based on storage media and system load.

**Notes:**

1. Time-series data remains readable and writable during backup. Because backup reads and writes large amounts of data, use a period of low system activity.
2. Metadata remains readable during backup, but do not add, delete, or modify metadata.
3. Encryption significantly affects backup and restore performance. Choose carefully for the actual situation. Keep the password secure; lost passwords make restoration impossible.
4. Only one backup task may be running at a time.

For example, create a full backup on dnode 1, save the data under `/backup`, and encrypt it with password `Abcd1234`:

```sql
CREATE FULL BACKUP ON DNODE 1 TO '/backup' WITH PASSWORD 'Abcd1234';
```

The following command creates a full backup on dnode 1 and backs up vgroups with 4 concurrent tasks:

```sql
CREATE FULL BACKUP ON DNODE 1 TO '/backup' PARALLEL 4;
```

After a successful backup, a subdirectory based on backup time is created under the backup directory as the backup chain directory, for example `/backup/20260824094003`. Specify this chain directory as the data location during restoration.

### Create an Incremental Backup

Each backup chain starts with a full backup. An incremental backup uses the previous successful full or incremental backup in the same chain as its baseline and backs up data changes since that baseline.

```sql
CREATE INCREMENTAL BACKUP ON DNODE <dnode_id> TO <backup_path> [<backup_chain_id>] [WITH PASSWORD <password>] [PARALLEL <n>];
```

`backup_path` is the parent of the backup chain directory and is usually the same `backup_path` used for the full backup. `backup_chain_id` specifies the target chain. If omitted, the chain with the largest ID under `backup_path` is used. If the full backup used a password, subsequent incremental backups must use the same password. If the full backup was unencrypted, subsequent incremental backups cannot be encrypted either.

For example, add an encrypted incremental backup to chain `20260824094003`:

```sql
CREATE INCREMENTAL BACKUP ON DNODE 1 TO '/backup' 20260824094003 WITH PASSWORD 'Abcd1234' PARALLEL 4;
```

Before creating an incremental backup, the system checks the previous backup's cluster ID, dnode set, vgroups, and the dnode sets hosting their replicas. If any changed, incremental backup cannot proceed. Create a new full backup in that case.

### View Backup Status

Use `SHOW BACKUPS` to view backup tasks and historical backup records:

```sql
SHOW BACKUPS;
```

For example:

```sql
taos> SHOW backups;
       id       |  status   |     chain      | database | full | encrypted |    size    | vgroups |       start_time        |       update_time       |
=======================================================================================================================================================
 20260824094003 | succeeded | 20260824094003 | *        |    1 |         1 |  136760311 |   4/4   | 2026-08-24 09:40:03.324 | 2026-08-24 09:42:50.061 |
 20260819153410 | succeeded | 20260819153410 | *        |    1 |         0 |      11592 |   0/0   | 2026-08-19 15:34:10.340 | 2026-08-19 15:34:20.007 |
 20260819153420 | cancelled | 20260819153420 | *        |    1 |         0 |          0 |   0/0   | 2026-08-19 15:34:20.498 | 2026-08-19 15:34:20.498 |
Query OK, 3 row(s) in set
```

Column meanings:

| Column | Description |
| --- | --- |
| `id` | Backup ID. |
| `status` | Backup status: `running`, `succeeded`, `failed`, or `cancelled`. |
| `chain` | Backup chain ID. |
| `database` | Backed-up database name; `*` means the entire cluster. |
| `full` | Whether this is a full backup; `1` means full backup. |
| `encrypted` | Whether the backup is encrypted; `1` means encrypted. |
| `size` | Total backup file size in bytes. |
| `vgroups` | Completed vgroups and total vgroups requiring backup, in the format `<completed>/<total>`. |
| `start_time` | Backup start time. |
| `update_time` | Last update time of the backup record. |

Only backups with status `succeeded` can be used for restoration.

### Cancel a Backup

Use `KILL BACKUP` to cancel a running backup:

```sql
KILL BACKUP <backup_id>;
```

After cancellation succeeds, the backup record remains with status `cancelled`.

For example:

```sql
KILL BACKUP 20260824094003
```

### Restore Data

Run data restoration in an operating system terminal. The syntax is:

```shell
taosd --restore <backup_chain_path> [--last-backup <backup_id>] [--password <password>] [--verify=0|1|2] [--parallel <n>] [--verbose]
```

Here:

- `backup_chain_path` is the backup chain directory created during backup. Its path may differ between backup and restoration because storage devices may have different mount paths.
- `last-backup` specifies the backup ID to restore through. If omitted, restoration proceeds through the last backup in the chain. The specified backup must exist. Restoration applies the full backup and every incremental backup through that ID in order.
- `password` is the backup data password, required only for encrypted backups.
- `verify` specifies whether to check backup integrity before restoration. The default `1` enables verification. If backup data is known to be complete, use `0` to skip verification and save time. `2` checks integrity without restoring.
- `parallel` specifies concurrent vnodes during restoration. The default is `1` (serial restoration), and the value must be at least `1`. With many vnodes, an appropriate increase can significantly shorten verification and restore time.
- Because restoration involves user interaction, only closely related restore logs are printed by default. On errors, rerun restoration with `verbose` for more diagnostic information.

**Notes:**

1. Restoration is offline. Prevent other applications from accessing the cluster throughout the process.
2. Run restoration once on each dnode in the target cluster.
3. The target cluster must have the same number of dnodes as the original cluster.
4. Failed integrity verification skips restoration without modifying existing data. Once restoration begins, however, existing data on the dnode is cleared and cannot be rolled back, even if restoration fails.
5. Restoration restores only mnode, vnode, and snode data. anode, bnode, qnode, and xnode are stateless and can be handled manually afterward.

For example, decrypt and restore data from backup chain `/backup/20260824094003`:

```shell
taosd --restore /backup/20260824094003 --password Abcd1234
```

Use this command to restore through a specified incremental backup point:

```shell
taosd --restore /backup/20260824094003 --last-backup 20260825120000 --password Abcd1234
```

Follow these restoration steps:

- **Step 1:** Prepare software and hardware for all target dnodes. The target cluster must have the same number of dnodes as the original cluster.
- **Step 2:** Start all dnodes and add them to the cluster with `create dnode`.
- **Step 3:** Stop all dnodes.
- **Step 4:** Perform restoration separately on every dnode. Run this step concurrently on multiple dnodes to reduce total time.

  - **Step 4.1:** Start restoration with appropriate parameters from the command described above.
  - **Step 4.2:** taosd verifies backup integrity according to `verify`. If verification fails, the remaining steps are skipped and restoration fails immediately.
  - **Step 4.3:** taosd checks version compatibility. Using the same taosd version as the backup is recommended. If versions differ, taosd asks whether to continue. Enter `YES` in **all uppercase** to proceed; any other input exits restoration.
  - **Step 4.4:** taosd warns that existing dnode data will be deleted and cannot be rolled back. Enter `YES` in **all uppercase** to proceed; any other input exits restoration.
  - **Step 4.5:** taosd restores data and prints progress. This may take a long time depending on data volume; wait for completion.
  - **Step 4.6:** When restoration completes, taosd prints “restore completed successfully.”

- **Step 5:** Start all dnodes and check cluster status and data.
- **Step 6:** Manually restore anode, bnode, qnode, and xnode as needed.
- **Step 7:** After cluster restoration completes, connect other applications and resume normal use.

## Data Backup and Restoration with taosdump

taosdump is an open-source tool for backing up data from a running TDengine cluster and restoring it to the same or another running TDengine cluster. It can back up databases as logical units or records within a specified time range. Specify a backup directory path when using taosdump. If omitted, data is backed up to the current directory.

The following example backs up data with taosdump:

```shell
taosdump -h localhost -P 6030 -D dbname -o /file/path
```

This command connects to the TDengine cluster at localhost:6030, queries all data in database dbname, and backs it up under /file/path.

If the specified storage path already contains data files, taosdump prompts and immediately exits to avoid overwriting. A storage path can therefore be used for only one backup. Handle such prompts carefully to avoid accidental data loss.

To restore files from a specified local path to a running TDengine cluster, run taosdump with command-line parameters and the data file path. For example:

```shell
taosdump -i /file/path -h localhost -P 6030
```

This command connects to the TDengine cluster at localhost:6030 and restores the data files under /file/path to that cluster.

## Subscription-Based Data Backup and Restoration

### Overview

TDengine TSDB Enterprise implements incremental backup and restoration using TDengine data subscription. Use taosExplorer to back up and restore a TDengine
cluster.

TDengine TSDB Enterprise backup and restore includes these concepts:

1. Incremental data backup: records all changes to the **backup object**, including additions, modifications, deletions, and metadata changes, using TDengine data subscription, and generates backup files.
2. Data restoration: uses incremental backup files to restore the **backup object** to a specified point in time.
3. Backup object: the object being backed up, either a **database** or a **supertable**.
4. Backup plan: a periodic backup task for an object. The plan starts at a specified time and runs tasks at the **backup cycle** interval. Each task generates a **backup point**.
5. Backup point: each backup task generates a set of files corresponding to a time called a **backup point**. The first is the **initial backup point**.
6. Restore task: created by selecting a backup point in a plan. Starting at the **initial backup point**, the task replays changes in **backup files** one by one through the specified backup point.

![backup-zh-00.webp](../../assets/backup-00-concept.webp "Data Backup and Restoration")

In the example above:

1. A user creates a **backup plan** starting at 2024-08-27 00:00:00, running a **backup task** every 1 day.
2. The first task runs at 2024-08-27 00:00:00 and generates an **initial backup point**.
3. A backup task runs every 1 day afterward, generating multiple **backup points**.
4. The user can select a **backup point** to create a **restore task**.
5. The restore task starts at the initial point, applies each backup point in order, and restores through the specified point.

### Prepare for Backup

1. Confirm the backup object, subscription read permissions, enterprise license, and that the backup Xnode is online. Start with a test object of controlled scope, not all production data.
2. Run `SHOW CREATE DATABASE backup_source;` in taosExplorer **Data Browser** or the taos CLI, replacing `backup_source` with the actual database. Record `WAL_RETENTION_PERIOD` in seconds. Zero prevents subscription backup with this method.
3. If `WAL_RETENTION_PERIOD` is positive, the backup cycle must be shorter and leave room for interruptions, error retries, and historical catch-up. `WAL_RETENTION_PERIOD=-1` means no time-based cleanup; do not compare it as negative one second. Still assess disk and other retention constraints. A finite retention period only slightly longer than the cycle does not guarantee all changes remain readable after an interruption. Use the database change process for parameter changes, not copied example values.
4. Prepare a directory on the taosX host actually performing backups, grant the service account required read/write permissions, and check disk space. Example paths are `D:/taosx-backup` on Windows and `/data/taosx-backup` on Linux, not download directories on the browser host. User-specified backup roots are not created automatically by default.
5. Save source schema, table inventory, and a few known records for comparison in the first restore. Estimate backup and change volume from business load, not compressed file size as a proxy for record count.

### Back Up Data

Open taosExplorer in a browser, usually on port 6060 of the TDengine cluster IP, for example `http://localhost:6060`. In
taosExplorer, open **Management - Backup**, then click **Create New Backup** under **Backup Plan** and enter the plan information.

Provide:

1. Database: name of the database to back up. One plan backs up only one database/supertable.
2. Supertable: name of the supertable to back up. Leave empty to back up the entire database.
3. Next execution time: date and time of the first task. Check the UI time zone and host clock, and verify the displayed value after saving.
4. Backup Cycle: interval between backup points. The cycle must be less than the database WAL_RETENTION_PERIOD. Convert units and reserve interruption margin as described in preparation.
5. Retry times: number of retries for errors that can be resolved by retrying. This does not mean every backup failure recovers automatically; retries cannot recover lost WAL.
6. Retry interval: interval between attempts.
7. Directory: backup root on the taosX host actually performing the backup. Record the actual node and final generated directory after saving.
8. Backup file max size: single-file rotation limit, not total chain capacity. A new file is created when the limit is reached.
9. Compression level: fastest, best compression ratio, or balanced speed and ratio. Compression ratio does not replace integrity checks.

The new form initially uses a backup cycle of `1` day, `3` retry attempts, a retry interval of `5` seconds, file size `1` GB, and “fastest” compression. These are starting values, not recommendations for every workload. For example, if source WAL is retained for only one day, do not deploy a one-day backup cycle unchanged.

Enable S3 offloading to upload backup files to S3 storage. Provide:

1. S3 Endpoint: address of the S3 endpoint.
2. S3 URI Style: choose `path` or `virtualhost` as required by the service. MinIO/IP endpoints usually use path style; services such as OSS use virtual-host style according to their requirements. A common S3 interface does not mean all address settings are interchangeable.
3. Access Key ID: access key ID.
4. Secret Access Key: secret access key.
5. Bucket: bucket name.
6. Region: bucket region.
7. Object Prefix: backup object prefix, similar to an S3 directory.
8. Local backup retention period: selects `.z` files older than `current time - backup_retention_period`.
9. Local backup retention count: selects older remaining `.z` files exceeding `backup_retention_size`.

**Notes:**

1. Enter the service endpoint in Endpoint and the bucket separately. With virtual-host style, do not include the bucket name in Endpoint again; also check DNS and certificate names.
2. Use a separate identity approved for the backup prefix, not a browser login password. Confirm permissions for creation, viewing, and restoration separately. Do not put real keys in screenshots, tickets, or public examples.
3. Set Region as required by the storage service. Object Prefix is an object scope inside the bucket, not a taosX-host directory. Retrieve files from the same scope for off-site restoration.
4. Local retention duration and count select `.z` files for offloading: first select expired files by backup-point time in filenames, then select older files exceeding the count from those remaining. Only selected files are uploaded and then deleted locally after successful upload. This does not upload every file before retaining local copies.
5. The new form initially uses `1` day and `10` files for local retention. Counts refer to `.z` files, not backup points. In direct DSNs, count `0` means unset. If both policies are unset, no files are selected; `0` cannot request upload of every file. Duration `0s` differs from omission. These settings are not remote bucket lifecycle rules and do not guarantee complete chains.
6. Automatic offloading scans only `.z` files in the original directory, excluding `.mz` schema snapshots and layout markers. It does not bypass retention rules to upload all remaining files at completion. Local and remote storage may each hold partial materials; “S3 enabled” is not a complete off-site backup. With target `move.to`, files moved away are not guaranteed to be uploaded by the original directory's S3 scan.
7. S3 connections accept invalid server certificates. Successful HTTPS therefore does not prove trusted server identity verification. If production requires certificate identity checks, first confirm the version or design meets security requirements. Connectivity checks do not replace security verification.
8. Check endpoints and credentials against an approved test target. A passed check does not mean all plan files are uploaded or a restore drill has been completed.

Before using automatic offloading for production off-site recovery, confirm how the complete chain is preserved and retrieved. An administrator with bucket read permission must use existing object storage management tools to check required objects, sizes, and latest update times by bucket and prefix, then verify read permission and the complete chain in the restore environment. Local backup points do not prove remote upload is complete; bucket listing does not prove restore read permission. Before deleting local or remote files, confirm whether retained backup points still depend on them.

After creation, the plan runs with its configured parameters. View created plans in the **Backup Plan** list.

Backup plans support:

1. View: show plan details.
2. Modify: change configuration. The current backup task stops first and then reruns with the new configuration.
3. Clone: create a plan from the selected template. All configuration is copied except database and supertable, which must be selected.
4. Delete: delete the plan, optionally deleting associated backup files.
5. Metrics: view plan statistics.
6. View backup points: view all points associated with the plan.

After saving, return to the list and check objects, first execution time, cycle, and directory. Wait for the first execution, open **View backup points**, confirm the initial point exists, and check that later points appear on schedule. Initial run duration depends on object size and processing capacity; the plan cycle is not a completion-time guarantee.

### Check Backup Validity

Keep four kinds of evidence during every inspection: plans, backup points, files, and restoration results.

1. Plan: correct objects and execution node, without persistent failures or retries.
2. Backup points: the latest usable point meets business RPO, the initial point is obtainable, and intermediate points are not missing.
3. Files: corresponding files exist in the actual directory without persistent write errors; the directory is readable and has enough free space.
4. Data: periodically restore to an independent target and verify objects, schema, time range, values, and tags. File existence alone is not successful backup verification.

For progress analysis, inspect plan metrics, monitoring data, and actual node logs. If a metric is missing, first confirm task type and reporting conditions. No samples does not mean zero errors.

**Notes:**

1. If no initial point exists at the scheduled time, check time and time zone, node online state, task errors, source subscription, and target directory permissions in order.
2. If WAL retention is zero or data has expired, record the complete error and gap and have a database administrator confirm the readable range. Confirm whether the original chain can continue, or obtain approval for a new initial chain. Successful retry does not prove gaps were filled.
3. For unwritable directories or insufficient space, check the actual execution host, service account, path, and disk, and preserve existing files.
4. Modifying a plan stops the current task before running the new configuration. Record the last usable point and file path before changes.
5. Deleting a plan can also delete associated files. Do not select file deletion before confirming retention and restoration requirements. Stopping a plan does not extend source WAL retention; reassess the interruption window before resuming.

### Backup Files

View backup file details in the **Backup File** list.

### Restore Data

Select a backup point in the **Backup File** list to create a restore task and restore the database to the specified time. First prepare an independent target cluster or an approved empty target database. If same-named tables or records exist, determine conflict handling first; rerunning restoration is not free of side effects.

1. Prepare the target database, confirm it is empty or conflict handling is approved, and record database name, cluster, and precision. Do not default to the active business database.
2. Record the source object, initial point, target point, and page time zone, and verify the required file chain from start to target. The target point is the cutoff for replaying backup changes, not a filter on business records' primary timestamps.
3. Open **Management > Backup > Backup File**, select the corresponding plan, locate the target point, and click the restore button in **Operation**.
4. In the confirmation dialog, expand the drop-down on the left of the restore range and explicitly select the starting point. It lists points in the current plan no later than the target. Initially, the start equals the selected target; this does not mean the entire chain was selected automatically. For a complete restore from the initial point, select that initial point. For continuation, choose the start based on the verified position to avoid replaying an already applied chain.
5. Check the endpoint on the right and the page time zone. The endpoint is fixed to the point just selected; another time cannot be entered in this dialog. For a different cutoff, cancel and select the corresponding point in the list.
6. Explicitly select the prepared target in **Restore to database**. Complete selection if no database is selected; an empty value does not mean the original database.
7. For local plans, enable **Enable checkpoint recovery** if needed; it is off by default. Check plan, start, end, target database, and checkpoint setting, then click **Confirm** to create the task.
8. In **Restore Task**, inspect status, checkpoint setting, and failure information, or stop the task. On errors, record the current file and complete error. Do not repeatedly create identical restore tasks with unknown progress.

![Enable checkpoint recovery in the taosExplorer restore dialog](../../assets/backup-restore-checkpoint.webp)

If restoration with checkpoints enabled is interrupted, fix the failure and create a task with the same backup directory, range, and target database. The new task must use the same persistent taosX data directory to skip completed files and resume unfinished files from the last usable checkpoint. If a write result cannot be confirmed, check the target database and original backup against the error before proceeding. See [Enable Checkpoint Recovery](#enable-checkpoint-recovery).

**Notes:**

1. Task completion or successful exit does not guarantee all files and messages were restored or failed data was archived automatically. Keep a complete input copy, inspect errors, exhausted retries, and skipped records for the restore period, then verify target data per object. Stop business takeover if differences remain.
2. Restore tasks can be stopped, but written data is not automatically undone on stop, cancellation, or error. Before another restore, choose the original target or a new isolated target to avoid mixing results. With checkpoints, use the original target as described above; a new target cannot directly reuse the original target's checkpoints. Still query and verify after task completion.

### Off-Site Restoration with the taosx CLI

Besides creating tasks in taosExplorer, copy backup files to another cluster and restore them with `taosx` on the target cluster.

#### Backup Directory

New task-level backups are saved directly under the task ID:

```text
<backup root>/
└── <task_id>/
    ├── .taosx-backup-layout
    ├── <topic>-<timestamp>-<vgroup>-<index>.z
    ├── <topic>-<timestamp>-<vgroup>-<index>.mz
    └── ...
```

Newer `taosx` versions create hidden `.taosx-backup-layout` in the task ID directory when writing task-level backups. It declares whether files are in the task directory itself (`task_dir`) or the legacy `-1` subdirectory (`legacy_job_dir`). When present, `taosx` follows its recorded layout without probing the alternative directory. Preserve it; do not modify or recreate it manually.

The layout marker is not an HA lock. During upgrades, do not let old `taosx` versions that cannot recognize it and new versions write the same task concurrently. Stop the task and confirm the old process exited before switching versions. Once a `task_dir` marker exists, do not use an older version that does not recognize it to continue the same task and root, even after the new process exits. Otherwise, new and old files will split across two directories. For rollback, use a new task ID or backup root; do not append to the original chain.

Only actually split jobs use `<task_id>/<job_id>` subdirectories. Task-level backups need neither job directories nor a job ID in restore commands. Restoration automatically supports task-level directories from older versions.

For backups of actual jobs, copy the job directory containing `.z` and `.mz` and point `local:` directly to the copy. The following steps use a task-level backup.

#### Procedure

1. Confirm the required point exists and files are stable. Stop the backup task in an approved window if needed. Record the plan, task ID, initial point, cutoff point, file inventory, and total size.
2. Use a separate restore directory and copy the complete task directory to cluster B without overwriting originals or allowing an active backup process to append to the restore copy. Preserve hierarchy and original filenames. For example:

   ```shell
   rsync -a /backup/10/ user@cluster-b:/tmp/10/
   ```

   Copy the complete directory, including hidden `.taosx-backup-layout`. `rsync -a` preserves hidden files; shell globs such as `/backup/10/*` omit them. Incremental restoration requires the complete chain from initial to target point. Include `.mz` files if present.
3. Recursively confirm the task directory on cluster B contains backup files:

   ```shell
   find /tmp/10 -type f \( -name '.taosx-backup-layout' -o -name '*.z' -o -name '*.mz' \) -print
   ```

   Compare relative paths, file counts, sizes, and SHA-256 between source and copy. If source files are changing, first obtain a stable copy. On Linux, run `sha256sum -- '<full path>'` for the same stable file at each end, then compare inventories by relative path. On a Windows restore host, list and hash files in PowerShell:

   ```powershell
   Get-ChildItem -LiteralPath 'D:\taosx-restore\10' -Force -File -Recurse |
     Select-Object FullName, Length
   Get-ChildItem -LiteralPath 'D:\taosx-restore\10' -Force -File -Recurse |
     Get-FileHash -Algorithm SHA256
   ```

   `-Force` includes hidden files; `-Recurse` includes subdirectories. Hash output alone does not prove equality; compare against source inventories by relative path.

4. An authorized administrator must first precreate an isolated empty database in taosExplorer **Data Browser** or the taos CLI, confirm required properties such as time precision match the source and restore requirements, and grant table creation and writing permissions. Task-level incremental restore does not create a database just because a new name appears in the target DSN. Do not delete a same-named database for a drill. After checking target version, permissions, disk, and complete file copies, put the copied task directory directly after `local:`. This restores task `10` backups to `db01` on cluster B:

   ```shell
   taosx run \
     -f 'local:/tmp/10?to=now&watch=false' \
     -t 'taos:///db01' \
     -vv
   ```

   For PowerShell on a Windows restore host, replace the following `USER`, `PASSWORD`, host, and database placeholders with the actual approved target:

   ```powershell
   & 'C:\TDengine\taosx.exe' run -f 'local:D:/taosx-restore/10?to=now&watch=false' -t 'taos://USER:PASSWORD@cluster-b:6030/db01' -vv
   ```

   `to=now` reads backup contents in this copy through the current time; it does not precisely select a registered backup point. For a specific point, confirm its time and complete file chain first. Do not infer business cutoff scope from file modification times.

   For legacy task-level directories without markers, specify the layout explicitly to skip legacy detection:

   ```shell
   # Backup files are directly under /tmp/10
   taosx run \
     -f 'local:/tmp/10?to=now&watch=false&layout=task_dir' \
     -t 'taos:///db01' \
     -vv

   # Backup files are under /tmp/10/-1
   taosx run \
     -f 'local:/tmp/10?to=now&watch=false&layout=legacy_job_dir' \
     -t 'taos:///db01' \
     -vv
   ```

   `layout` applies only to task-level backups. If a marker exists, explicit `layout` must match or the command fails. Read-only restoration does not create a marker.
5. Check actual processed file and row counts in `taosx` logs, then query the target cluster to verify results. Exit code 0 alone does not prove restoration.

After interruption, preserve the copy, processing position, and target data. Do not overwrite or clear the target directly. Determine duplicate replay, schema, and conflict risks before retrying, using another isolated target if needed. Some read, decode, and write errors may be logged and skipped; failed data is not guaranteed to be archived automatically.

If neither marker nor explicit `layout` exists, `taosx` performs legacy detection and logs `backup layout marker is missing; using legacy layout detection` as a warning. Only then, if files exist both directly under the task directory and in `-1`, restoration reports a layout conflict. Check both locations and assemble the complete chain in a separate restore directory. Do not overwrite same-named files with different contents.

#### Restore to an Explicit Backup Point

For task-level incremental chains only, replace `to=now` in the example `local:` DSN with the actual registered point's RFC3339 timestamp, preserving milliseconds and time zone. Use `watch=false` to finish this replay. For an actual registered point `2026-01-02T00:00:00.123Z`, use:

```text
local:/tmp/10?to=2026-01-02T00:00:00.123Z&watch=false
```

Replace the entire quoted DSN after `-f` in the complete command; do not execute this address alone. On Windows, replace the path with `D:/taosx-restore/10` and keep other parameters. The example time illustrates format only, not that the copy contains that point. `Z` means UTC; encode time-zone offsets containing `+` according to DSN rules.

**Notes:**

1. The cutoff is inclusive and selects files by backup-point time recorded in filenames, not business-time row filtering. Preserve the complete initial-to-target chain. Do not add `from` to skip initial files. `watch=false` stops waiting for later files; it cannot fill a missing chain.
2. These bounds select incremental `.z` files, not a uniform window for all replayed content. `.mz` schema snapshot selection is not uniformly limited by `to`. With `from` but no applicable snapshot, restoration may ignore the lower bound and replay earlier `.z`. For intermediate starts, missing paired files, or strict schema cutoffs, confirm materials and scope first; do not assemble a chain with gaps.
3. S3 downloads obtain remote files once at startup. `watch` does not continuously check for new remote objects.
4. `post_action` handles only `.z` files confirmed completely restored, without waiting for business verification of the entire point. Damaged files or files with unconfirmed write outcomes are retained for diagnosis. Do not configure `post_action` to delete or move inputs during drills; preserve replayable originals. See [Enable Checkpoint Recovery](#enable-checkpoint-recovery) for file handling and checkpoint retention requirements.

#### Enable Checkpoint Recovery

Add `checkpoint=true` to the `local:` source DSN in `-f` to save progress for local incremental `.z` data files:

```shell
taosx run \
  -f 'local:/tmp/10?watch=false&checkpoint=true' \
  -t 'taos:///db01' \
  -vv
```

- `checkpoint` defaults to `false`. When disabled, rerunning replays from the start of files still in range. Managed tasks retry automatically only when affected writes can be replayed safely.
- When enabled, checkpoints are stored under `local-restore-v1/` in the taosX data directory. After interruption, preserve that directory and original files, fix the failure, and rerun with the original backup directory, range, and target database. Standalone `.mz` snapshots, query-based backups, and backups downloaded from S3 do not use these checkpoints.
- Damaged files or files with unconfirmed write outcomes are retained for diagnosis. With `post_action=del` or `post_action=move`, taosX acts only on files confirmed fully restored. File handling may create `.taosx-restore-v1-*` directories under the backup directory; preserve their contents for restart checks.
- Publish complete backup files to the restore directory and use regular file paths. Before using a network file system, confirm it supports file identity checks, atomic moves without overwriting, and directory synchronization.
- If logs keep reporting waits for `.z.partial` or `.z.open.partial`, check the backup writer. Only after confirming the writer stopped, temporary files are abandoned, and originals can be republished, move partial remnants out of the restore directory and supply corresponding complete files before continuing.

## Back Up and Restore Specified Tables with taosX

Besides database- and supertable-level backup, use the taosX CLI to back up selected child tables or regular tables by **table-name list** and restore the files to other clusters. For general CLI and DSN information, see [taosX Reference](../03-components/06-taosx.md).

An authorized administrator must prepare accounts for source reads and target restoration. The native connections in the examples require matching client dependencies and network conditions. Detailed logs may contain sensitive information; store them under control. Precreate a separate backup directory on the actual `taosx` execution host and grant the execution identity write permission. This is not a remote browser path. Use different directories for different batches; do not write repeatedly into one directory.

### Back Up Specified Tables

Use `taosx run` with `tables` in the source DSN to specify tables:

```shell
taosx run \
  -f 'taos://root:taosdata@localhost:6030/db01?tables=d0,d1,table1' \
  -t 'local:/tmp/dump/' \
  -v
```

In PowerShell on Windows, use the actual `taosx.exe` path and Windows backup directory. Replace `USER` and `PASSWORD` placeholders before use:

```powershell
& 'C:\TDengine\taosx.exe' run -f 'taos://USER:PASSWORD@localhost:6030/db01?tables=d0,d1,table1' -t 'local:D:/taosx-backup/table-set' -v
```

`tables` is a comma-separated list of **child tables** or **regular tables**, not supertables. For supertables, use `stables`. Alongside inline names, use `@file_path` to read one name per line from a file; both forms can be mixed:

```shell
taosx run \
  -f 'taos://root:taosdata@localhost:6030/db01?tables=@/home/taos/tblist.txt,d0' \
  -t 'local:/tmp/dump/' \
  -v
```

**Notes**

1. For child tables, the backup automatically includes parent supertable creation statements. Restoration creates supertables before child tables. Other child tables of those parents are not backed up.
2. With `tables`, `stables`, and `select` together, precedence is `stables` > `tables` > `select`. Lower-priority parameters are ignored with a warning in `taosx` logs.
3. Use one table name per file line. Blank and whitespace-only lines are ignored, and duplicate names retain only their first occurrence (`taosx` logs report `duplicate_or_trim_empty_table_names`). Nonempty lines are not trimmed; ` t1 ` is queried literally with whitespace and fails. Lines beginning with `#` are table names, not comments, and fail. Use UTF-8 and clean file contents.
4. Relative paths in `@file_path` are based on the working directory where `taosx` runs. Absolute paths are recommended.
5. Combine `tables` with `start`, `end` (data time range only), `schema_only` (schema only), or `workers` (task concurrency, also aliased as `concurrency`). For example, back up only September 2, 2025 for specified tables:

   ```shell
   taosx run \
     -f 'taos://root:taosdata@localhost:6030/db01?tables=d0,d1&start=2025-09-02T00:00:00Z&end=2025-09-03T00:00:00Z' \
     -t 'local:/tmp/dump/' \
     -v
   ```

   The window applies to the fixed source column `ts`, including the lower bound and excluding the upper bound. It does not detect primary timestamp columns with other names. Check selected tables with `DESCRIBE` in taosExplorer **Data Browser** or the taos CLI. Do not directly use this example if the primary timestamp has another name or a different column named `ts` has another meaning.

6. Use plain table names for backup. `tables` exactly matches `information_schema.ins_tables.table_name` and does not support synchronization's `{stable}.{table}` syntax in [taosX Reference](../03-components/06-taosx.md). `meters.d0` is a literal name and produces a table-not-found error (`table 'meters.d0' not exists in database '<db>'`).

7. For strict scope, use a checked `tables` list. Alongside selected supertables and their children, `stables` mode also obtains every regular table in the source database. It is not a strict supertable allowlist. All object selections empty or omitted falls back to the whole database; empty values do not mean “back up no tables.”
8. Even if `stables` takes precedence, configuration may still read `tables=@file`. Unreadable lower-priority files may prevent startup; remove unrelated selection parameters.
9. Establish a same-load baseline with default concurrency, then set positive `concurrency` in the source DSN. Do not use `0` for automatic or unlimited; pending data may wait until cancellation. More concurrency does not guarantee faster file writing. Change one item at a time and compare memory, queries, disk, and results for the same objects and window.
10. Target file size is a rotation threshold checked at the end of one table's or query result's data segment. A large result may exceed it. Check free disk space; file count or compression ratio does not replace completeness verification.
11. `select` executes during both checking and production reading without appended `start` or `end`; put time conditions in SQL. The checking query runs before waiting for `upcoming` or handling `schema_only`, so neither prevents query load. Schema may still include all database tables, and `select_name` does not automatically create result tables matching arbitrary projections. Confirm returned fields, schema, and replay compatibility first.
12. `schema_only=true` skips subsequent data export, subject to the `select` preliminary-query exception above. A separate clean directory usually contains only `schema.meta`, without `.z`, and can still restore schema. Mixed `.z` files with a missing final schema file do not prove recognition or completeness.
13. Query backup `max_retry` and `retry_interval` do not guarantee automatic retry and completion. Accepted S3 configuration does not upload automatically. Handle failures using summaries and logs below, then obtain a complete backup in a separate directory. “Parameter accepted” does not mean retries or uploads happened.

Append source options inside the quoted `-f` DSN using `&` if `?` already exists. Append target options inside `-t local:...`. Do not use them as standalone `taosx --<option>` options.

#### Check Table Backup Results

After backup, the directory contains `schema.meta` metadata and `.z` data files. Check in this order:

1. Find `taos_to_local backup summary` in logs on the actual execution host. Confirm `input_tables`, `success_tables`, and `failed_tables` are intended input, successful, and failed table counts. Terminal output or exit code alone is insufficient.
2. These counts and failure lists apply to `tables` selection. Whole-database, `stables`, and `select` modes need not produce the same summary. Early pipeline termination may omit complete summaries or failure lists. No list does not mean zero failures; some final schema retrieval issues may only warn. Check all errors, warnings, cancellations, and actual artifacts during backup.
3. If `failed_tables-<millisecond timestamp>.txt` exists, preserve it and inspect failed names and errors. Some failed tables may coexist with `schema.meta.1`; two schema files plus some data do not prove completeness. Fix failures and obtain a checked backup in a separate directory; do not mix runs.
4. Preserve `schema.meta`, final `schema.meta.1` generated on normal completion, and all `.z` files. With `.z` but no `schema.meta.1`, restoration may not recognize a query backup. Do not copy, rename, or fabricate schema files yourself. Empty windows may produce no data files; compare source queries and logs to distinguish expected emptiness from failure.
5. Direct CLI table backups have no task-level `.taosx-backup-layout` or `.mz` incremental files. Do not fabricate them or generalize this directory convention to all entry points.

### Restore a Specified-Table Backup

Query-based table and task-level incremental restores both use `taosx run`, but inputs and parameter meanings differ. Table backup directories contain only `schema.meta` metadata and `.z` data files, without `.taosx-backup-layout` markers or `.mz` incremental files. Steps handling those two file types above are unnecessary.

Use an existing target database after confirming isolation or conflict-handling requirements and granting table creation and writing permissions. If absent, restoration attempts to create it from backup database metadata using the name in `-t`; the account needs database creation permission. If the target version rejects some metadata creation options, automatic creation fails with a syntax error. Precreate the target manually, then restore. Copy the complete backup directory to the restore execution host. `-f` must point to this actual copy, and `-t` specifies the target database:

```shell
taosx run \
  -f 'local:/tmp/dump?watch=false' \
  -t 'taos:///db01' \
  -v
```

In PowerShell on a Windows restore host, replace `USER` and `PASSWORD` placeholders before use:

```powershell
& 'C:\TDengine\taosx.exe' run -f 'local:D:/taosx-restore/table-set?watch=false' -t 'taos://USER:PASSWORD@localhost:6030/db01' -v
```

Once recognized as a query-based table backup, restoration reads all `.z` files in the directory in one pass and returns. Scope depends on the tables and query window selected during backup, not directory modification time. Do not add `from` or `to` to skip files or narrow time. These apply to task-level incremental chains and do not filter business data in the query restore branch. This branch also does not use task-level incremental retry counts or intervals; the two branches' parameter meanings are not interchangeable.

After restoration, compare `restore t2l data from file:` log entries with the copy inventory, confirm every `.z` was processed, and check skipped files, decoding, table creation, and write errors. Finally query the target cluster. Exit code `0` alone does not prove complete restoration.

Table backups do not fully back up accounts, privileges, or external system configuration. Successful data restoration does not mean the environment is ready to take over business traffic.

## Restore Drills and Verification

Use backup copies on an isolated target to check objects, schema, time range, values, and tags, and record actual restore duration. Matching row counts do not prove correct data, and successful restoration does not mean accounts and privileges are ready.

### Prepare for a Drill

Have the business owner approve objects, cutoff, target cluster, write scope, and cleanup responsibility. An authorized administrator must confirm target isolation, account privileges, and capacity. Preserve originals and use copies. Match the target to the backup mechanism; do not replace physical cluster restoration with taosX CLI replay.

Create a baseline inventory of table names and types, supertable/child relationships, field types and precision, tags, row counts, and boundary samples for the selected business window. For changing sources, use a recorded fixed window or controlled samples. Do not compare an old backup directly with database-wide totals already changed by drill completion.

Run the drill in this order:

1. Record drill start, backup mechanism, source version, backup point, target version, and tool version.
2. Check file chains and copy verification. Obtain missing files first; do not skip errors just to finish.
3. Run one scoped restore and save the command or task ID, logs, exit result, and actual processed file count.
4. Connect to the confirmed target and check schema before data. Resolve permission or compatibility failures before expanding writes.
5. Verify each baseline item and record duration, differences, and uncovered areas. Do not switch business reads or writes before completion.

#### Example Writes, Backup, and Restore

The following uses isolated source and target clusters to write, back up, and restore data, producing `restore_db.meters` and `restore_db.d0` for the next section's queries. If same-named objects exist, use separate names; do not delete them. `USER`, `PASSWORD`, `source-host`, `target-host`, and directories are placeholders. Replace source and target credentials separately.

1. On the source cluster, use taosExplorer **Data Browser** or the taos CLI to create the drill database, supertable, and child table and write three known records:

   ```sql
   CREATE DATABASE drill_source PRECISION 'ms';
   CREATE STABLE drill_source.meters (
     ts TIMESTAMP,
     current FLOAT,
     voltage INT
   ) TAGS (location VARCHAR(64), groupid INT);
   INSERT INTO drill_source.d0 USING drill_source.meters TAGS ('lab-a', 1) VALUES
     ('2026-01-01T00:00:00.000Z', 10.5, 220)
     ('2026-01-01T12:00:00.000Z', 11.5, 221)
     ('2026-01-02T00:00:00.000Z', 99.0, 999);
   ```

   The first two records are inside the drill window. The third is at the right boundary, verifying lower-inclusive, upper-exclusive filtering.
2. Prepare the separate writable `/data/taosx-backup/restore-drill` directory on the backup host, then back up `d0` for the drill window:

   ```shell
   taosx run \
     -f 'taos://USER:PASSWORD@source-host:6030/drill_source?tables=d0&start=2026-01-01T00:00:00Z&end=2026-01-02T00:00:00Z' \
     -t 'local:/data/taosx-backup/restore-drill' \
     -v
   ```

   Follow “Check Table Backup Results” to inspect logs and artifacts. Confirm input, successful, and failed table counts are `1`, `1`, and `0` respectively.
3. Create the target database, then read the step 2 backup and write to `restore_db`. Skip creation if it exists:

   ```sql
   CREATE DATABASE IF NOT EXISTS restore_db PRECISION 'ms';
   ```

   ```shell
   taosx run \
     -f 'local:/data/taosx-backup/restore-drill?watch=false' \
     -t 'taos://USER:PASSWORD@target-host:6030/restore_db' \
     -v
   ```

   Inspect logs after restoration, then run the following queries.

### Query Examples

Connect to the restore target and run the following SQL in taosExplorer **Data Browser** or the taos CLI to verify `restore_db.d0` backed up and restored above. If names or windows change in the actual drill, replace them consistently in every SQL statement and backup command. The example window is January 1, 2026 UTC, including the lower bound and excluding the upper bound.

```sql
SHOW restore_db.STABLES;
SHOW restore_db.TABLES;
DESCRIBE restore_db.meters;
SHOW CREATE TABLE restore_db.d0;
SELECT COUNT(*) FROM restore_db.d0;
SELECT COUNT(*) FROM restore_db.d0
WHERE ts >= '2026-01-01T00:00:00Z' AND ts < '2026-01-02T00:00:00Z';
SELECT COUNT(*) FROM restore_db.d0
WHERE ts = '2026-01-02T00:00:00Z';
SELECT ts, current, voltage, location, groupid FROM restore_db.d0
WHERE ts >= '2026-01-01T00:00:00Z' AND ts < '2026-01-02T00:00:00Z'
ORDER BY ts LIMIT 5;
SELECT ts, current, voltage, location, groupid FROM restore_db.d0
WHERE ts >= '2026-01-01T00:00:00Z' AND ts < '2026-01-02T00:00:00Z'
ORDER BY ts DESC LIMIT 5;
```

After restoring to an empty target, expect:

1. `SHOW restore_db.STABLES` includes `meters`; `SHOW restore_db.TABLES` includes `d0`.
2. `DESCRIBE restore_db.meters` shows fields `ts TIMESTAMP`, `current FLOAT`, `voltage INT` and tags `location VARCHAR(64)`, `groupid INT`. `SHOW CREATE TABLE restore_db.d0` returns the child table creation statement.
3. Both whole-table `COUNT(*)` without time conditions and the drill-window `COUNT(*)` equal `2`. The first detects incorrectly backed-up or restored out-of-window records; the second confirms in-window completeness. Combine both with value and boundary checks below, not counts alone.
4. The first ascending record represents UTC `2026-01-01T00:00:00.000Z`, with `10.5`, `220`. The first descending record represents UTC `2026-01-01T12:00:00.000Z`, with `11.5`, `221`. Both have tags `lab-a` and `1`.
5. The right-boundary equality `COUNT(*)` equals `0`: the `2026-01-02T00:00:00.000Z`, `99.0`, `999` record was not restored. Clients may display different time formats and zones; convert to UTC if needed. If any object, count, value, or boundary differs, stop verification and inspect backup summaries, copies, and restore logs.

**Note:** First/last queries check boundaries, not samples in the middle. Also verify known middle samples, updated values, and records that should exist or be deleted. Remove tag columns for regular tables without tags. Primary-key overwrites, filtering, deletion, and backup scope all affect counts; matching counts do not prove all data is correct.

### Verification and Completion

| Scope | Pass condition | On failure |
| --- | --- | --- |
| Objects and schema | All required tables present; fields, types, precision, and tags match the baseline. | Check selection, table creation errors, and existing target schema. |
| Time range | Business window and boundary samples match the selected backup scope. | Check time zone, source backup scope, cutoff, and file chain. |
| Values and changes | Fixed-window counts, known values, tags, and change results match the baseline. | Preserve specific primary keys and differences; avoid repeated overwrites. |
| Files and execution | Complete chain with no unexplained processing failures. | Check missing files, layout, corruption, or connection errors. |
| Business dependencies | Required accounts, privileges, application connections, and external configuration ready separately. | Do not equate data restoration with full environment restoration. |
| Recovery objectives | Actual usable cutoff and duration meet RPO and RTO. | Adjust cycle, retention, storage, or restore design and repeat the drill. |

For no restored data, check whether files were processed, whether the target is correct, whether table creation or writes failed, and whether queries cover correct objects and times, in that order. Preserve the state, complete logs, and inventory for unexplained gaps, file conflicts, or version incompatibility.

After verification, record backup/restore configuration, permissions, actual RPO/RTO, and uncovered items. Production cutover requires a separate approval process. Before cleaning drill targets and copies, confirm no further checks are needed. Do not delete original chains still within retention.

## Troubleshooting Common Errors

### Port Access Errors

If a task fails to start with:

```text
Error: tmq to td task exec error

Caused by:
    [0x000B] Unable to establish connection
```

The connection to the source port is abnormal. Check reachability of the source FQDN and access to port 6030.

### Connection Errors

If a WebSocket task fails to start with:

```text
Error: tmq to td task exec error

Caused by:
    0: WebSocket internal error: IO error: failed to lookup address information: Temporary failure in name resolution
    1: IO error: failed to lookup address information: Temporary failure in name resolution
    2: failed to lookup address information: Temporary failure in name resolution
```

WebSocket connections can produce several error types. Read details after “Caused by.” Possible errors include:

- "Temporary failure in name resolution": DNS resolution failure. Check IP or FQDN reachability.
- "IO error: Connection refused (os error 111)": port access failure. Check correct configuration, whether it is open, and reachability.
- "IO error: received corrupt message": message parsing failure, possibly because wss enabled SSL on an unsupported source port.
- "HTTP error: *": possibly an incorrect taosAdapter port or LSB/Nginx/Proxy configuration.
- "WebSocket protocol error: Handshake not finished": WebSocket connection error, usually an incorrect port.

### Task Startup Failure

If a task fails to start with:

```text
Error: tmq to td task exec error

Caused by:
    [0x038C] WAL retention period is zero
```

The source database WAL configuration prevents subscription.

Solution:
change the database WAL configuration:

```sql
ALTER DATABASE test wal_retention_period 3600;
```

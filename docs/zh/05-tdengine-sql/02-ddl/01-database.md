---
sidebar_label: 数据库
title: 数据库
description: 创建、删除数据库，查看、修改数据库参数
---

## 创建数据库

```sql
CREATE DATABASE [IF NOT EXISTS] db_name [database_options];

database_options:
    database_option ...

database_option: {
    VGROUPS value
  | PRECISION {'ms' | 'us' | 'ns'}
  | REPLICA value
  | REPLICAS value
  | BUFFER value
  | PAGES value
  | PAGESIZE  value
  | CACHEMODEL {'none' | 'last_row' | 'last_value' | 'both'}
  | CACHESIZE value
  | CACHESHARDBITS value
  | COMP {0 | 1 | 2}
  | DURATION value
  | MAXROWS value
  | MINROWS value
  | KEEP value
  | KEEP_TIME_OFFSET value
  | RETENTIONS retention_list
  | SCHEMALESS {0 | 1}
  | STT_TRIGGER value
  | SINGLE_STABLE {0 | 1}
  | TABLE_PREFIX value
  | TABLE_SUFFIX value
  | DNODES value
  | TSDB_PAGESIZE value
  | WAL_LEVEL {1 | 2}
  | WAL_FSYNC_PERIOD value
  | WAL_RETENTION_PERIOD value
  | WAL_RETENTION_SIZE value
  | WAL_ROLL_PERIOD value
  | WAL_SEGMENT_SIZE value
  | COMPACT_INTERVAL value
  | COMPACT_TIME_RANGE value
  | COMPACT_TIME_OFFSET value
  | SS_KEEPLOCAL value
  | SS_CHUNKPAGES value
  | SS_COMPACT value
  | ENCRYPT_ALGORITHM value
  | IS_AUDIT {0 | 1}
  | ALLOW_DROP {0 | 1}
  | SECURE_DELETE {0 | 1}
  | SECURITY_LEVEL value
}
```

### 选项说明

#### VGROUPS

数据库中初始 `vgroup` 的数目。

#### PRECISION

数据库的时间戳精度。

- `ms`：毫秒，默认值。
- `us`：微秒。
- `ns`：纳秒。

#### REPLICA

表示数据库副本数，取值为 `1`、`2` 或 `3`，默认为 `1`。`2` 仅在企业版支持。在集群中使用时，副本数必须小于或等于 `DNODE` 的数目。`REPLICAS` 是 `REPLICA` 的等价写法。

- 单副本数据库可变更为双副本数据库，但不支持从双副本变更为其他副本数，也不支持从三副本变更为双副本。

#### BUFFER

一个 `vnode` 写入内存池大小，单位为 MB，默认为 `256`，最小为 `3`，最大为 `16384`。

#### PAGES

一个 `vnode` 中元数据存储引擎的缓存页个数，默认为 `256`，最小为 `64`。一个 `vnode` 元数据存储占用 `PAGESIZE * PAGES`，默认情况下为 1 MB 内存。

#### PAGESIZE

一个 `vnode` 中元数据存储引擎的页大小，单位为 KB，默认为 4 KB。取值范围为 `[1, 16384]`，即 1 KB 到 16 MB。

#### CACHEMODEL

兼容旧版本的保留参数，仍可取 `none`、`last_row`、`last_value`、`both`，但不再控制内存缓存或 `last.db` 的维护行为。

当前版本中，每个 `vnode` 无论 `CACHEMODEL` 取何值，都会在 commit 时把子表最近一行和每列最近的非 NULL 值写入 `<vnode>/tsdb/last/last.db`，用于加速 `LAST` / `LAST_ROW` 查询。详见 [读缓存](../04-data-query/09-cache-query.md)。

#### CACHESIZE

兼容旧版本的保留参数，默认 `1`，取值范围为 `[1, 65536]`，单位为 MB，不再分配内存 LRU 缓存或 RocksDB block cache。

#### CACHESHARDBITS

兼容旧版本的保留参数，默认 `-1`，取值范围为 `[-1, 19]`，不再影响 `last.db` 或查询行为。修改该参数不会使已有缓存失效。

#### COMP

表示数据库文件压缩标志位，默认值为 `2`，取值范围为 `[0, 2]`。

- `0`：不压缩。
- `1`：一阶段压缩。
- `2`：两阶段压缩。

#### DURATION

数据文件存储数据的时间跨度。默认值为 `10d`，取值范围为 `[60m, 3650d]`。

- 可以使用带单位的写法，如 `DURATION 100h`、`DURATION 10d`，支持 `m`（分钟）、`h`（小时）和 `d`（天）。
- 不加时间单位时默认单位为天，如 `DURATION 50` 表示 50 天。

#### MAXROWS

文件块中记录的最大条数，默认为 `4096` 条。

#### MINROWS

文件块中记录的最小条数，默认为 `100` 条。

#### KEEP

表示数据文件保存的时长，默认值为 `3650` 天，取值范围为 `[1, 365000]`，且必须大于或等于 `DURATION` 参数值的 3 倍。

- 数据库会自动删除保存时间超过 `KEEP` 值的数据，从而释放存储空间。
- `KEEP` 可以使用带单位的写法，如 `KEEP 100h`、`KEEP 10d`，支持 `m`（分钟）、`h`（小时）和 `d`（天）。
- 也可以不写单位，如 `KEEP 50`，此时默认单位为天。
- 企业版支持 [多级存储](../../12-operations-and-tooling/02-operations/01-planning.md#多级存储)，可以设置多个保存时间。多个值以英文逗号分隔，最多 3 个，并满足 `keep0 <= keep1 <= keep2`，如 `KEEP 100h,100d,3650d`。
- 社区版不支持多级存储功能。即使配置多个保存时间，也不会生效，`KEEP` 会取最大的保存时间。

更多说明参见 [关于主键时间戳](../03-data-write/01-insert.md)。

#### KEEP_TIME_OFFSET

删除或迁移保存时间超过 `KEEP` 值的数据时的延迟执行时间，默认值为 `0h`。

- 在数据文件保存时间超过 KEEP 后，删除或迁移操作不会立即执行，而会额外等待本参数指定的时间间隔，以实现与业务高峰期错开的目的。

#### STT_TRIGGER

表示落盘文件触发文件合并的个数。

- 对于少表高频写入场景，此参数建议使用默认配置；
- 而对于多表低频写入场景，此参数建议配置较大的值。

#### SINGLE_STABLE

表示此数据库中是否只可以创建一个超级表，用于超级表列非常多的场景。

- `0`：可以创建多张超级表。
- `1`：只可以创建一张超级表。

#### RETENTIONS

指定数据库中数据的聚合周期和保存时长，用于保留多级聚合结果。该选项与降采样存储相关，更多说明请参见 [降采样存储](../05-materialized-agg/02-rsma.md)。

#### SCHEMALESS

指定数据库是否允许无模式写入（schemaless）。

- `0`：不允许。
- `1`：允许。

#### TABLE_PREFIX

分配数据表到某个 `vgroup` 时，用于忽略或仅使用表名前缀的长度值。

- 当其为正值时，决定表分配到哪个 `vgroup` 时会忽略表名中指定长度的前缀。
- 当其为负值时，决定表分配到哪个 `vgroup` 时只使用表名中指定长度的前缀。
- 例如，假定表名为 `v30001`，当 `TABLE_PREFIX = 2` 时，使用 `0001` 来决定分配到哪个 `vgroup`；当 `TABLE_PREFIX = -2` 时，使用 `v3` 来决定分配到哪个 `vgroup`。

#### TABLE_SUFFIX

分配数据表到某个 `vgroup` 时，用于忽略或仅使用表名后缀的长度值。

- 当其为正值时，决定表分配到哪个 `vgroup` 时会忽略表名中指定长度的后缀。
- 当其为负值时，决定表分配到哪个 `vgroup` 时只使用表名中指定长度的后缀。
- 例如，假定表名为 `v30001`，当 `TABLE_SUFFIX = 2` 时，使用 `v300` 来决定分配到哪个 `vgroup`；当 `TABLE_SUFFIX = -2` 时，使用 `01` 来决定分配到哪个 `vgroup`。

#### TSDB_PAGESIZE

一个 `vnode` 中时序数据存储引擎的页大小，单位为 KB，默认为 4 KB。取值范围为 `[1, 16384]`，即 1 KB 到 16 MB。

#### DNODES

指定 `vnode` 所在的 `DNODE` 列表，如 `'1,2,3'`，以逗号分隔且字符间不能有空格（仅企业版支持）。

#### WAL_LEVEL

`WAL` 级别，默认为 `1`。

- `1`：写 `WAL`，但不执行 `fsync`。
- `2`：写 `WAL`，并执行 `fsync`。

#### WAL_FSYNC_PERIOD

当 `WAL_LEVEL` 参数设置为 `2` 时，用于设置落盘周期。默认为 `3000`，单位为毫秒。最小为 `0`，表示每次写入立即落盘；最大为 `180000`，即 3 分钟。

#### WAL_RETENTION_PERIOD

为了数据订阅消费，设置 `WAL` 日志文件额外保留的最大时长。`WAL` 日志清理不受订阅客户端消费状态影响。单位为秒。默认为 `3600`，表示保留最近 3600 秒的数据。

#### WAL_RETENTION_SIZE

为了数据订阅消费，设置 `WAL` 日志文件额外保留的最大累计大小。单位为 KB。默认为 `0`，表示累计大小无上限。

#### WAL_ROLL_PERIOD

`WAL` 文件滚动周期。通常保持默认值即可。

#### WAL_SEGMENT_SIZE

单个 `WAL` 文件段大小。通常保持默认值即可。

#### COMPACT_INTERVAL

自动 `compact` 触发周期（从 `1970-01-01T00:00:00Z` 开始切分的时间周期，仅企业版支持）。

- 取值范围：`0` 或 `[10m, keep2]`，单位为 `m`（分钟）、`h`（小时）、`d`（天）。
- 不加时间单位时默认单位为天，默认值为 `0`，即不触发自动 `compact` 功能。
- 如果数据库中有未完成的 `compact` 任务，不会重复下发 `compact` 任务。

#### COMPACT_TIME_RANGE

自动 `compact` 任务触发的 `compact` 时间范围（仅企业版支持）。

- 取值范围：`[-keep2, -duration]`，单位为 `m`（分钟）、`h`（小时）、`d`（天）。
- 不加时间单位时默认单位为天，默认值为 `[0, 0]`。
- 取默认值 `[0, 0]` 时，如果 `COMPACT_INTERVAL` 大于 0，会按照 `[-keep2, -duration]` 下发自动 `compact`。
- 要关闭自动 `compact` 功能，需要将 `COMPACT_INTERVAL` 设置为 `0`。
- 例如，`-300,-200` 表示每次触发自动 `compact` 时，整理距今 300 天到 200 天之间的数据。
- 这些值必须为负数，表示待 `compact` 的时间范围位于过去。如果数据库的 `DURATION` 仍为默认值 `10d`，则 `-300,-5` 会报错，因为第二个值（距今 5 天）比 `-DURATION`（距今 10 天）更靠近当前时间。

#### COMPACT_TIME_OFFSET

自动 `compact` 任务触发的 `compact` 时间相对本地时间的偏移量（仅企业版支持）。取值范围为 `[0, 23]`，单位为 `h`（小时），默认值为 `0`。以 UTC 0 时区为例：

- 如果 `COMPACT_INTERVAL` 为 `1d`，当 `COMPACT_TIME_OFFSET` 为 `0` 时，在每天 0 点下发自动 `compact`。
- 如果 `COMPACT_TIME_OFFSET` 为 `2`，在每天 2 点下发自动 `compact`。

#### SS_KEEPLOCAL

使用共享存储时，数据在本地保留的时长，即数据文件在本地磁盘保留多长时间后可以上传到共享存储（仅企业版支持）。取值范围为 1 天到 36500 天，且必须大于或等于 `DURATION` 参数的 3 倍。默认为 365 天。

#### SS_CHUNKPAGES

使用共享存储时，上传对象大小的阈值（仅企业版支持）。小于此选项的数据文件不会上传，单位是 TSDB 页，默认每页 4 KB。

- 取值范围：[131072, 1048576]，默认值为 131072。
- 只能在创建数据库时指定，创建后不可修改。

#### SS_COMPACT

首次上传共享存储前，是否对文件组进行 `compact`（仅企业版支持）。`0` 表示首次迁移前不进行 `compact`，`1` 表示首次迁移前进行 `compact`。默认值为 `1`。

#### ENCRYPT_ALGORITHM

指定数据库加密算法。该选项与数据安全能力相关，详见 [数据安全](../../11-security-guide/06-data-security.md)。

#### IS_AUDIT

指定是否创建审计库。审计库有额外的参数约束，详见 [审计与合规](../../11-security-guide/07-audit-and-compliance.md)。

#### ALLOW_DROP

指定是否允许删除数据库。该选项主要用于审计库等安全场景。

#### SECURE_DELETE

指定是否启用安全删除。取值 `0`（默认）或 `1`。

- `0`：删除操作写入删除标记；磁盘上的数据块不会被立即物理覆写。
- `1`：在写入删除标记之外，对落盘 DATA / STT 文件中对应区间的数据块做物理覆写（secure erase），降低通过文件系统直接读取已删数据的风险。

可通过 `CREATE DATABASE` / `ALTER DATABASE` 设置；单次 `DELETE` 也可在语句末尾加 `SECURE_DELETE` 关键字。行为、局限与示例见 [数据安全 · 安全删除](../../11-security-guide/06-data-security.md#安全删除)。

#### SECURITY_LEVEL

指定数据库安全级别（MAC）。语法与规则详见 [权限管理](../07-user-and-privilege/02-grant.md#强制访问控制mac)。

### 创建示例

```sql
CREATE DATABASE IF NOT EXISTS db
  VGROUPS 10
  BUFFER 10;
```

以上示例创建了名为 `db` 的数据库，并设置初始 `vgroup` 数为 `10`，每个 `vnode` 分配 10 MB 写入缓存。

### 使用数据库

```sql
USE db_name;
```

使用或切换当前数据库（在 REST 连接方式下无效）。

## 删除数据库

```sql
DROP DATABASE [IF EXISTS] db_name;
```

删除数据库。指定数据库包含的全部数据表会被删除，该数据库的所有 `vgroup` 也会被销毁，请谨慎使用。

## 修改数据库

```sql
ALTER DATABASE db_name [alter_database_options]

alter_database_options:
    alter_database_option ...

alter_database_option: {
    CACHEMODEL {'none' | 'last_row' | 'last_value' | 'both'}
  | CACHESIZE value
  | CACHESHARDBITS value
  | BUFFER value
  | PAGES value
  | REPLICA value [PARALLEL value]
  | STT_TRIGGER value
  | WAL_LEVEL value
  | WAL_FSYNC_PERIOD value
  | KEEP value
  | WAL_RETENTION_PERIOD value
  | WAL_RETENTION_SIZE value
  | MINROWS value
  | MAXROWS value
  | COMPACT_INTERVAL value
  | COMPACT_TIME_RANGE value
  | COMPACT_TIME_OFFSET value
  | SS_KEEPLOCAL value
  | SS_COMPACT value
  | KEEP_TIME_OFFSET value
  | ENCRYPT_ALGORITHM value
  | ALLOW_DROP {0 | 1}
  | SECURE_DELETE {0 | 1}
}
```

### 修改副本数与并发控制

在修改数据库副本数时，可以通过 `PARALLEL` 参数控制副本变更操作的并发度：

```sql
ALTER DATABASE db_name REPLICA value [PARALLEL parallel_value];
```

- `value`：目标副本数，取值为 `1`、`2` 或 `3`。
- `parallel_value`：控制同时执行副本变更的 `vgroup` 数量，默认值为 `0`（无限制）。
  - `0`：无限制并发。所有 `vgroup` 同时执行副本变更。速度最快，但资源消耗较高。
  - `1`：串行执行。一次只有一个 `vgroup` 执行副本变更。速度最慢，但资源消耗最低。
  - `N`（`N > 1`）：有限并发。最多 `N` 个 `vgroup` 同时执行副本变更，在速度和资源消耗之间取得平衡。

:::note
`PARALLEL` 参数仅适用于修改 `REPLICA` 时使用，不能与其他 `ALTER DATABASE` 选项一起使用。
:::

示例：

```sql
-- 修改为 3 副本，无限制并发（默认）
ALTER DATABASE db_name REPLICA 3;

-- 修改为 3 副本，串行执行（一个 vgroup 一个 vgroup 地执行）
ALTER DATABASE db_name REPLICA 3 PARALLEL 1;

-- 修改为 3 副本，有限并发（最多 2 个 vgroup 同时执行）
ALTER DATABASE db_name REPLICA 3 PARALLEL 2;
```

### 修改 CACHESHARDBITS

```sql
ALTER DATABASE db_name CACHESHARDBITS value;
```

`value` 取值范围为 `[-1, 19]`，仅为兼容旧版本保留，不再影响 `last.db` 或查询行为。

### 修改 CACHESIZE

```sql
ALTER DATABASE db_name CACHESIZE value;
```

`value` 取值范围为 `[1, 65536]`，单位为 MB，仅为兼容旧版本保留，不再分配内存缓存。`last.db` 的维护和查询不受该参数影响。

:::note
其他参数暂不支持修改。

:::

## 查看数据库

### 查看系统中的所有数据库

```sql
SHOW DATABASES;
```

### 显示数据库的创建语句

```sql
SHOW CREATE DATABASE db_name \G;
```

常用于数据库迁移。对一个已经存在的数据库，返回其创建语句；在另一个集群中执行该语句，即可得到一个设置完全相同的数据库。

### 查看数据库参数

```sql
SELECT *
FROM INFORMATION_SCHEMA.INS_DATABASES
WHERE NAME = 'db_name' \G;
```

会列出指定数据库的配置参数，并且每行只显示一个参数。

## 运维操作

### 重建 last 缓存

```sql
REBUILD DATABASE db_name LAST CACHE;
```

为数据库内所有 vnode 生成完整的 `last.db`，用于旧版本升级后的缓存预热。若旧版本 `cache.rdb` 存在则优先只读迁移其中的缓存，缺失部分从原始数据补齐；不存在或无法读取时直接从原始数据计算。

重建异步执行，可通过 `SHOW REBUILDS`、`SHOW REBUILD <job_id>` 查看进度，通过 `KILL REBUILD <job_id>` 取消。执行重建需要数据库级 `PRIV_DB_COMPACT` 权限，查看任务需要 `PRIV_SHOW_COMPACTS` 权限。任务仅保存在 mnode 内存中，运行结束（done/failed/cancelled）后自动删除，mnode 重启后列表清空。取消或失败会删除临时文件，原 `last.db` 保持不变；取消后重新执行会从头开始。旧版本目录中的 `cache.rdb` 只读迁移，不会被修改或删除。

```sql
REBUILD DATABASE power LAST CACHE;
SHOW REBUILDS;
SHOW REBUILD 1;
KILL REBUILD 1;
```

详细说明见 [读缓存](../04-data-query/09-cache-query.md) 和 [SHOW REBUILDS](../09-system-info/03-show.md#show-rebuilds)。

### 删除过期数据

```sql
TRIM DATABASE db_name;
```

删除过期数据，并根据多级存储配置归整数据。

### 手动删除过期 WAL

```sql
TRIM DATABASE db_name WAL;
```

删除过期的 `WAL` 日志。使用 `TRIM DATABASE ... WAL` 删除过期 `WAL` 日志时，会忽略 `vgroup` 的 `keep_version` 限制。

### 落盘内存数据

```sql
FLUSH DATABASE db_name;
```

落盘内存中的数据。在关闭节点之前执行这条命令，可以避免重启后的预写数据日志回放，加速启动过程。

### 调整 VGROUP 中 VNODE 的分布

```sql
REDISTRIBUTE VGROUP vgroup_no DNODE dnode_id1 [DNODE dnode_id2] [DNODE dnode_id3];
```

按照给定的 `dnode` 列表，调整 `vgroup` 中的 `vnode` 分布。因为副本数目最大为 3，所以最多输入 3 个 `dnode`。

### 自动调整 VGROUP 中 VNODE 的分布

```sql
BALANCE VGROUP;
```

按各 `dnode` 上的 `vnode` 数量调整集群中全部 `vgroup` 的 `vnode` 分布，不考虑数据量和读写负载。命令返回后迁移仍在后台进行，可用 `SHOW TRANSACTIONS` 查看进度。

:::warning
该命令会在 `dnode` 之间迁移数据，作用于整个集群，执行后立即开始，数据量大时耗时很长。生产环境建议改用 `REDISTRIBUTE VGROUP` 逐个迁移。
:::

### 自动调整 VGROUP 中 LEADER 的分布

```sql
BALANCE VGROUP LEADER;

BALANCE VGROUP LEADER FORCE;

BALANCE VGROUP LEADER ON vgroup_id;

BALANCE VGROUP LEADER ON vgroup_id FORCE;

BALANCE VGROUP LEADER DATABASE db_name;

BALANCE VGROUP LEADER DATABASE db_name FORCE;
```

只重新选择 `vgroup` 的 `leader`，不迁移 `vnode`，也不拷贝数据。仅企业版支持。两种方式的差别、选举期间短暂不能读写，见 [虚拟组 Leader 再平衡](../../12-operations-and-tooling/02-operations/04-maintenance.md#虚拟组-leader-再平衡)。

### 查看数据库工作状态

```sql
SHOW db_name.ALIVE;
```

查询数据库 `db_name` 的可用状态。返回值说明如下：

- `0`：不可用。
- `1`：完全可用。
- `2`：部分可用，即数据库包含的 `VNODE` 部分节点可用、部分节点不可用。

### 查看数据库的磁盘空间占用

```sql
SELECT *
FROM INFORMATION_SCHEMA.INS_DISK_USAGE
WHERE db_name = 'db_name';
```

查看数据库各个模块占用的磁盘空间。

```sql
SHOW db_name.DISK_INFO;
```

查看数据库 `db_name` 的数据压缩率和数据在磁盘上占用的大小。

该命令本质上等同于：

```sql
SELECT
  SUM(data1 + data2 + data3) / SUM(raw_data),
  SUM(data1 + data2 + data3)
FROM information_schema.ins_disk_usage
WHERE db_name = 'db_name';
```

:::warning

1. `disk_info` 每次执行都会遍历磁盘目录并估算全部表，数据量较大（`vnode` 或表较多）时可持续数十秒甚至更久，不建议频繁执行或在业务高峰期执行。
2. 直接查询 `ins_disk_usage` 时，只要选出 `wal_size` 到 `raw_data` 中任意一列，也会触发上述目录遍历；若同时选出 `raw_data`，还会触发逐表估算。
3. 只需要总占用时，查询 `SUM(data1 + data2 + data3)` 可跳过逐表估算。
4. 如果启用了 S3 对象存储，受对象存储延迟影响，该命令通常超时；直接查询 `ins_disk_usage` 同理。

:::

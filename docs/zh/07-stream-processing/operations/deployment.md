---
title: "部署与权限"
sidebar_position: 1
toc_max_heading_level: 4
---

建流前，集群中至少要有一个可用的 snode。它负责判断触发条件和执行计算。已有可用 snode 时，可以直接检查[建流权限](#权限控制)，不必为每条流单独部署。

## 高可用

一个 dnode 最多部署一个 snode。单个 snode 可以运行流，但不能提供高可用保障。生产环境可在不同物理主机上部署多个 snode，分担任务并为流的状态和进度提供副本。

### 部署 snode

先查 dnode 和已有的 snode。

```sql
SHOW DNODES;
SHOW SNODES;
```

如果没有 snode，选择一个在线且尚未部署 snode 的 dnode。把下面的 `dnode_id` 换成 `SHOW DNODES` 返回的实际编号。

```sql
CREATE SNODE ON DNODE dnode_id;
```

### 查看 snode

用 [SHOW SNODES](../../05-tdengine-sql/09-system-info/03-show.md#show-snodes) 或 [ins_snodes](../../05-tdengine-sql/09-system-info/01-meta.md#ins_snodes) 查看部署结果。

```sql
SELECT id, endpoint, `replicaId`, `asReplicaOf`
FROM information_schema.ins_snodes;
```

将 `id` 和 `endpoint` 与 `SHOW DNODES` 对照，确认所在节点在线。`replicaId` 表示本节点的副本，`asReplicaOf` 表示它为哪些节点提供副本。单节点示例中，`replicaId` 为 0。

### 删除 snode

滚动升级期间，如果该 snode 承载了流，先升级全部 mnode，再执行 `DROP SNODE`。

删除前先检查副本和剩余计算容量。需要同步状态的 snode 及其副本必须在线，否则删除会失败。下面的命令用于移除节点，若只想暂停某条流，使用 [STOP STREAM](lifecycle.md)。

```sql
DROP SNODE ON DNODE dnode_id;
```

## 权限控制

以[电机电流报表](../index.md)为例。使用本地表建流时，应分别检查以下权限。若跨库读写，还要有各相关库的访问权限。

| 操作 | 需要核对的权限 |
| --- | --- |
| 在 `test` 中创建 `motor_current_1m` | 流所在库的 `CREATE STREAM` |
| 使用 `test.meters` 触发并读取电流 | 触发表和计算查询引用表的 `SELECT` |
| 通过 `INTO` 输出报表 | 输出库的 `CREATE TABLE` |
| 用 [NOTIFY_PERSIST](../results/notification-persistence.md) 保存通知 | 已有通知库的 `USE` |
| [重载原建流 SQL](reload.md) | 流所在库的 `CREATE STREAM` 及原定义所需的源表、目标库权限 |
| 对已有流执行启动、停止或重算 | 目标流的 `START`、`STOP` 或 `RECALCULATE`，按需授予 |

例如，已有 `test` 库访问权限的 `operator` 只需重新计算这条流，可以单独授权。

```sql
GRANT RECALCULATE ON STREAM test.motor_current_1m TO operator;
```

[流计算权限与授权范围](../../05-tdengine-sql/07-user-and-privilege/02-grant.md)

## 配置参数说明

| 需求 | 相关参数 | 作用 |
| --- | --- | --- |
| 流管理 | `numOfMnodeStreamMgmtThreads`、`numOfStreamMgmtThreads` | 分别控制 mnode 和 vnode/snode 的流管理线程数 |
| 读取、触发、计算 | `numOfVnodeStreamReaderThreads`、`numOfStreamTriggerThreads`、`numOfStreamRunnerThreads` | 分别控制读取、判断触发条件和执行计算的线程数 |
| 缓存触发行 | `streamBufferSize` | `%%trows` 的缓存上限，单位 MB。不能用它限制整个流的内存 |
| 发送通知 | `streamNotifyMessageSize`、`streamNotifyFrameSize` | 分别控制通知消息和发送帧的大小，单位 KB |
| 通知并发与等待 | `streamNotifyWorkerNum`、`streamNotifyBatchIntervalMs` | 每个 snode 的异步通知线程数和合并通知的最长等待毫秒数，默认等待 5 毫秒 |
| 暂存待发通知 | `streamNotifyParamPoolSize` | 各流共享的待发通知容量上限，单位 KB。容量耗尽时较早的待发通知可能被丢弃或覆盖 |

参数范围及修改后的生效时间见 [taosd 流计算参数](../../12-operations-and-tooling/03-components/01-taosd.md#流计算参数)。

## 部署方面

轻负载时 snode 可与 vnode、mnode 等共用 dnode。写入和查询负载高时，可为 snode 使用独立 dnode。确定需要多个 snode 时，宜在批量建流前完成部署，以便分配任务。

## 配置方面

先结合[运行指标](metrics.md)判断问题出在读数据、计算还是交付结果。若只有通知晚到，应先核对接收端和通知配置。若查询频繁读取无关数据，先[缩小计算范围](../performance.md#read-less)。增加线程会消耗更多 CPU，增加缓存也要为其他业务留出内存。

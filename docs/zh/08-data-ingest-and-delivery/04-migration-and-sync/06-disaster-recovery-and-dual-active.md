---
slug: /data-ingest-and-delivery/migration-and-sync/disaster-recovery-and-dual-active/
title: "灾备与双活"
description: "灾备与双活"
sidebar_label: 灾备与双活
---

# 灾备与双活 {#灾备与双活}

:::info

在另一个 TDengine 集群保留持续更新的副本，先确认复制方向、版本、许可和 WAL 留存。双活用专用 `WITH TYPE 'replica'` 任务，一个任务只复制一个方向、一个数据库；验收要分别看复制进度、目标数据和业务切换结果。

:::

双活任务使用 SQL 管理，旧版 `taosx replica` 命令已弃用。

操作入口：在管理集群的 taosExplorer“数据浏览器”或 taos CLI 中执行 Xnode 任务 SQL；订阅进度在源集群查询，业务切换按所用客户端的双活配置执行。

异地灾备通过持续复制在另一个集群保留副本；双活方案还需要适用客户端的切换和防循环复制机制。一个双活任务只复制一个方向、一个数据库。双向配置使用两条专用 `replica` 任务，不要用两条普通 TMQ 任务代替。

## 1. 选择机制并检查前提 {#选择机制并检查前提}

| 需求 | 选择和边界 |
| --- | --- |
| 单向数据副本 | 按业务目标使用单向同步或一个专用复制方向，另外制定启用备集群的流程。 |
| 双向专用复制与适用客户端切换 | 使用本页 `WITH TYPE 'replica'` 任务和客户端配置。 |
| 防误删、保留历史恢复点 | 使用独立备份；复制会传播数据变更，不能代替备份。 |
| 执行节点故障后任务接管 | 属于 Xnode 部署和任务维护，不代表数据库双活或客户端自动切换。 |

创建前由管理员确认：

- 管理集群、xnoded、taosX 都是支持本语法的版本；taosX 和 taosd 版本一致，并已核对所用交付的双活支持范围。源、目标的最低要求和跨版本组合按 [双活方案](../../12-operations-and-tooling/02-operations/12-ha/03-dual.md) 核对，不要只升级 taosX。
- 两端目标数据库已经存在且精度相同，源库 `wal_retention_period > 0`；实际留存要覆盖停机、修复和追平的总时间并留有余量。
- 两端满足双活许可要求，目标还满足相应的 TDengine 授权；管理集群已经注册可连接两端的 Xnode。
- 账号有创建和维护订阅资源、读取源、写入目标等所需权限；按所选部署的最小权限方案验收，不要直接照抄默认超级用户口令。
- 应用的数据库名、账户、权限和驱动切换方式已经对齐。复制任务不会自动创建新增的数据库，也不复制全部应用配置。

## 2. 创建一个复制方向 {#创建一个复制方向}

先用两端的独立测试库验收。以下假设集群 A 兼任管理集群，两端都准备好了 `aa_demo`，Xnode 可以在其执行主机上访问 A、B 的 taosAdapter。

在 A 的 taosExplorer“数据浏览器”或 taos CLI 中执行，替换占位符：

<!-- autocorrect-disable -->

```sql
CREATE XNODE TASK 'aa_demo_a_b'
FROM 'tmq+ws://<源用户>:<编码后的源密码>@<集群A>:6041/aa_demo?auto.offset.reset=earliest&experimental.snapshot.enable=true&msg.consume.start.ts=0'
TO 'taos+ws://<目标用户>:<编码后的目标密码>@<集群B>:6041/aa_demo'
WITH TYPE 'replica';
SHOW XNODE TASKS WHERE type = 'replica';
START XNODE TASK 'aa_demo_a_b';
```

<!-- autocorrect-enable -->

:::warning

创建后为停止状态，要显式启动，并确认结果 `type=replica`。

**滚动升级尚未完成时不要创建双活任务**，以免旧组件忽略类型选项，把它当成普通任务运行。

:::

| 配置 | 含义和维护限制 |
| --- | --- |
| DSN 路径 `aa_demo` | 这里是数据库，不是手工创建的主题名。 |
| `auto.offset.reset=earliest` | 没有已提交位点时从可用最早位置开始；已有位点优先。 |
| `experimental.snapshot.enable=true` | 先复制可读取的历史数据，再读取 WAL。 |
| `msg.consume.start.ts=0` | 非负 Unix 毫秒时间戳，按记录主时间戳过滤；0 不做这个时间过滤。 |
| 主题和消费组 | 系统为每个任务生成独占标识，不手工指定 `group.id`、`client.id` 或 `use.topic.name`。 |

### 2.1 双向双活配置示例 {#双向双活配置示例}

双向双活由两条方向相反的专用任务组成。先按上一节创建并验收 A→B，确认两端仍有独立测试库 `aa_demo`，再以 B 为管理集群，在 taosExplorer“数据浏览器”或 taos CLI 中创建 B→A；任务名不能与已有任务重复：

<!-- autocorrect-disable -->

```sql
CREATE XNODE TASK 'aa_demo_b_a'
FROM 'tmq+ws://<源用户>:<编码后的源密码>@<集群B>:6041/aa_demo?auto.offset.reset=earliest&experimental.snapshot.enable=true&msg.consume.start.ts=0'
TO 'taos+ws://<目标用户>:<编码后的目标密码>@<集群A>:6041/aa_demo'
WITH TYPE 'replica';
SHOW XNODE TASKS WHERE type = 'replica';
START XNODE TASK 'aa_demo_b_a';
```

<!-- autocorrect-enable -->

两条任务都必须显式使用 `WITH TYPE 'replica'`，每条只负责一个方向和一个数据库。先分别确认任务状态、订阅进度和新主键记录到达对端，再按第 4 节演练客户端切换；不要用同一主键在两端并发写不同值来验证冲突处理。旧资料中的 `taosx replica start` 不属于当前版本，不能代替上述 SQL。

## 3. 查看状态和每个分区进度 {#查看状态和每个分区进度}

在管理集群的 taosExplorer“数据浏览器”或 taos CLI 中执行：

```sql
SHOW XNODE TASKS WHERE type = 'replica';
SELECT id FROM information_schema.ins_cluster;
```

记录实际任务 ID 和管理集群 ID。`ins_cluster` 是特权表，需要相应的系统信息权限。然后连接源集群，替换下方的标识：

<!-- autocorrect-disable -->

```sql
SELECT topic_name, vgroup_id, consumer_id, `offset`, `rows`
FROM information_schema.ins_subscriptions
WHERE topic_name = '__replica__<管理集群ID>_<任务ID>'
  AND consumer_group = '__replica__<管理集群ID>_<任务ID>';
```

<!-- autocorrect-enable -->

`tsdb:` 表示快照阶段；`wal:<已消费版本>/<最新版本>` 表示 WAL 阶段，差值可辅助观察积压，不是秒数，也不是精确的缺失行数。位置由消费端上报，可能超前于已提交位点；`rows` 是当前消费者进程累计消费的行数，重启后重新计数，不代表目标成功写入的行数。`consumer_id` 为空时，检查任务是否停止或失败。

## 4. 验收数据和业务切换 {#验收数据和业务切换}

1. 在 A 的独立测试表写入一条新主键记录，记录时间、值和标签，在 B 查询对应记录。
2. 已经配置反向时，在 B 用另一个新主键记录写入，再到 A 查询；不要用同一主键并发写不同值来测试未定义的冲突处理。
3. 核对结构和历史窗口，并持续观察两个方向的进度和目标值，方法见 [核对与业务切换](05-validation-and-cutover.md)。
4. 需要客户端自动切换时，按 [双活方案](../../12-operations-and-tooling/02-operations/12-ha/03-dual.md) 配置，并在获准环境演练。公开方案的自动切换适用于 Java 连接器 WebSocket 模式，不能推广到所有驱动或订阅应用。

:::note

创建复制任务不代表应用已经支持自动切换，双向数据都出现也不证明故障恢复演练通过。

:::

## 5. 故障处理与维护 {#故障处理与维护}

| 症状 | 下一步 |
| --- | --- |
| 创建或启动失败 | 核对全部组件版本、数据库精度、许可、DSN 和 `SHOW XNODE TASKS` 的 `reason`。 |
| 任务状态为失败且期望停止 | 修正原因后显式启动，不要依赖重启服务自动恢复。 |
| 位点接近但目标缺记录 | 按表和时间查此前的 WAL 缺口、历史保留和已过滤范围，不要因为追平就直接放行。 |
| 长时间停机超过保留窗口 | 先确定最早缺失时间和源历史是否仍在；制定经过审批的重建或补录计划，不承诺自动补齐。 |
| 删除后仍有任务记录 | 区分 `deleting` 和 `delete_failed`，按错误修复后重试删除，不能立即重建同一映射。 |

在管理集群使用 `STOP XNODE TASK 'aa_demo_a_b';` 暂停，使用 `START XNODE TASK 'aa_demo_a_b';` 恢复。正常停止会提交已成功写入目标的位点，恢复从已提交位置继续；仍受 WAL 保留、故障确认和历史范围的限制。

订阅起点参数和连接目标创建后不能任意更改；凭据和允许修改的运行参数按 [Xnode SQL 管理](../../05-tdengine-sql/08-cluster-management/02-xnode.md) 调整，停止后再启动生效。专用任务不接受 `PARSER`、`VIA` 或对象重命名配置。

## 6. 重建与旧版迁移边界 {#重建与旧版迁移边界}

删除是异步清理主题、消费组和位点，返回成功不代表已经清理完毕。任务完全消失后才能重建相同的映射；新任务不继承旧进度。如果因为 WAL 缺口重建，要启用历史快照，并把开始时间设置为不晚于最早缺失记录的主时间戳，之后重新核对数据。

从 v3.3 升级的旧双活任务不会自动迁移，要在升级前记录进度、停止旧任务，再按 [旧双活任务的专用迁移](../08-operations/08-upgrade-and-rollback.md#旧双活任务的专用迁移) 重建。[v3.4.4.2 发布说明](../../17-release-history/01-notes/3.4.4.2.md#67-升级前操作) 记录的 `migrate_active_active.py` 针对 v3.3.6 旧配置，默认只生成文件；停删旧任务或创建、启动新任务均须显式指定。`VIA`、自定义 parser、并行任务和 `auto.offset.reset=latest` 需手工处理，不能据此推断任意旧版配置都能自动迁移。程序已经移除 `taosx replica`。降级到不识别任务类型的版本存在循环复制和类型丢失的风险，必须按正式降级方案处理，不能直接换二进制。

## 7. 限制 {#限制}

本方案不承诺任意冲突自动解决、任意故障零丢失或误删回滚。停机未超过 WAL 保留，也不保证追平一定赶得上；计划容量时必须同时考虑修复和复制的耗时。生产灾备要定期演练，并把数据副本、客户端切换和独立备份分别验收。

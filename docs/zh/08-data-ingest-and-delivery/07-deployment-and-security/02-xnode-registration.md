---
slug: /data-ingest-and-delivery/deployment-and-security/xnode-registration/
title: "Xnode 注册与维护"
description: "Xnode 注册与维护"
sidebar_label: 节点管理
---

# Xnode 注册与维护 {#xnode-注册与维护}

:::info

Xnode 注册把 taosX 执行节点交给 TDengine 集群管理。本页说明注册、计划维护、认证修改和注销的检查重点。注册只建立管理关系，不安装 taosX、不补齐连接器插件，也不验证目标数据。

:::

操作入口：taosExplorer 的节点与任务管理及“数据浏览器”；需要命令行时使用连接管理集群的 taos CLI。

Xnode 是集群管理的数据任务执行节点，注册地址指向 taosX 的 gRPC 端口。

## 1. 注册前确认 {#注册前确认}

由有权限的 TDengine TSDB 管理员执行管理 SQL。先确认 taosX 已按计划启动、版本和监听正确，管理集群能访问它的 gRPC 地址。远程部署使用可达主机名，不能照抄 `localhost:6055`；这里的 `localhost` 只指发起连接所在环境。

在 taosExplorer 的“数据浏览器”或 taos CLI 中执行：

```sql
SHOW XNODES;
```

已有同地址节点先核对归属和状态，不重复创建。一个 taosX 实例正常情况下归属一个管理集群；跨集群迁移先在原集群完成排空和注销，再由新集群注册。这项归属检查用于防止误操作，不能替代网络隔离和认证。

## 2. 创建并验收 {#创建并验收}

推荐使用经批准、供 Xnode 管理连接使用的身份。以下 TLS 示例要求 taosX 已启用 gRPC TLS，且管理守护进程已通过 `--rpc-ca-cert` 或 `XNODED_RPC_CA_CERT` 配置信任 CA；配置入口和验收见 [TLS、DSN 与敏感文件](06-tls-and-secrets.md#逐跳配置不只改浏览器地址)。无协议地址会使用 HTTP；仅写 `https://` 而未配置管理端 CA 时，当前实现不校验服务端证书。准备完成后，在管理集群的 taosExplorer“数据浏览器”或 taos CLI 中执行；以下 Token 是占位符，不是 Agent Token：

```sql
CREATE XNODE 'https://taosx-host:6055' TOKEN 'REPLACE_WITH_MANAGEMENT_TOKEN';
SHOW XNODES;
```

也可使用公开语法中的 `USER name PASS 'password'`，完整的认证方式及权限说明见 [Xnode SQL](../../05-tdengine-sql/08-cluster-management/02-xnode.md)。注册凭据用于管理进程连接 taosd，不是源端读取身份，也不自动授予目标库写权限。

Xnode 管理凭证由 `xnoded` 在集群内共享，不按节点 URL 分别保存。注册时注意：

- 集群尚无凭证时，`CREATE XNODE` 中的 `USER ... PASS ...` 或 `TOKEN ...` 才用于设置凭证；已有凭证时，省略认证参数会复用已保存的凭证。
- 已有凭证时，使用新 URL 并提供相同凭证可通过凭证一致性校验；相同 URL 仍返回节点已存在错误。
- 提供不同凭证，包括在用户名/密码与 Token 方式之间切换，会返回 `0x8000802C`，且不会创建节点。更新凭证须使用 `ALTER XNODE SET`。

记录返回的节点 ID、URL 和状态；确认预期节点在线后再创建一项小范围任务。使用 `SHOW XNODE TASKS;`、`SHOW XNODE JOBS;` 核对实际执行节点，再查询目标数据。节点在线但任务失败时，按任务错误检查源、插件和目标，而不是反复注销节点。

## 3. 计划维护 {#计划维护}

1. 记录节点 ID、任务及子任务清单、最后业务时间和源端恢复窗口。
2. 多节点先检查其他节点容量、网络、插件、证书、路径及代理端点；按 [多节点接管与维护](04-multi-node-maintenance.md) 执行排空和接管验收。
3. 单节点先批准中断窗口，确认有回读或缓存能力，再在 taosX 所在主机维护服务。
4. 维护后重查节点、任务和真实数据；未追平中断窗口的数据前，不结束维护。

`RESTART XNODE;` 需要 `NODE ALTER` 权限，重启的是当前管理守护进程 `xnoded`，不是远端 taosX 数据进程。它会短暂中断管理，不作为通用“修复无数据”命令。

## 4. 改认证与注销 {#改认证与注销}

`ALTER XNODE SET TOKEN '...'` 或 `ALTER XNODE SET USER ... PASS '...'` 修改集群共享的管理连接凭证并重启 `xnoded`，会短暂中断 Xnode 任务，不要短时间内反复执行。先批准维护窗口、保存原认证材料并确认新身份权限，再执行；不要误以为这只是改了某个连接器的源密码。数据库用户改密后，按 [修改密码的影响与操作](../../05-tdengine-sql/07-user-and-privilege/03-password-change-impact.md#3-更新-xnode-凭证) 更新管理凭证，并另行更新已保存的任务连接串。

`DROP XNODE` 只删除节点登记，不删除守护进程凭证记录；删除后重建也不会更新凭证。

:::warning

注销前先明确任务去向、保全本地状态，核对排空结果，然后按 SQL 手册执行 `DROP XNODE`。`FORCE` 不是常规清理选项，不能在不明任务归属时直接使用；删除注册不代表迁移节点上的缓存、文件或备份。

:::

## 5. 故障排查 {#故障排查}

| 现象 | 检查顺序 |
| --- | --- |
| 注册失败或节点离线 | 从管理侧查 gRPC 地址与端口，再查 taosX 服务、TLS 和管理认证日志 |
| 归属冲突 | 查原集群注册，按批准迁移流程处理；不要用重建实例的办法抢占 |
| `0x8000802C` 凭证不一致 | 比较注册参数与集群已有凭证；需更新时使用 `ALTER XNODE SET`，不要删除重建节点来改密 |
| 在线但任务不能执行 | 查任务原因、执行节点的插件、依赖、源目标网络及文件权限 |
| 维护后仍无数据 | 对照中断前后位置、源端保留期和目标窗口，按 [重启、断点与存储转发](../08-operations/04-restart-and-recovery.md) 核对 |

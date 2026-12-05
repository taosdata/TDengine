---
slug: /data-ingest-and-delivery/overview/architecture/
title: "架构与运行位置"
description: "架构与运行位置"
sidebar_label: 架构与位置
---

# 架构与运行位置 {#架构与运行位置}

:::info

taosX 的任务由管理端下发，在实际执行节点运行，浏览器只负责管理。直连、代理和多节点部署的区别在于由哪台主机读取数据、任务由哪个节点执行；文件、连接器插件、证书和源端身份要放在实际使用它们的主机上，任务改派到其他节点时，它们不会自动迁移。

:::

操作入口：taosExplorer 管理服务任务；节点和任务状态也可以在 taosExplorer 的“数据浏览器”或 taos CLI 中查询。

源端连通性要在采集主机上检查。新增 Xnode 后，还要准备该节点的连接器插件、证书和恢复数据。

![taosX 管理路径与数据路径](../assets/taosx-architecture.svg)

## 1. 组件职责 {#组件职责}

| 组件           | 运维人员需要了解的职责                                                            |
| ------------ | ---------------------------------------------------------------------- |
| taosExplorer | 提供任务配置和管理界面。关闭浏览器不会停止服务任务。                                             |
| `taosd`      | 保存集群的节点和任务管理信息，存储目标数据，支持 SQL 查询。                                       |
| `xnoded`     | 管理已注册的 taosX 执行节点，协调任务运行和恢复。它和 taosX 数据进程是两个不同的进程。                     |
| Xnode        | 集群中登记的执行节点，用 taosX 的 gRPC 地址注册。                                        |
| taosX        | 运行数据任务，执行采集、读取、解析、转换和写入。                                               |
| taosX-Agent  | 在靠近源端或装有所需平台依赖的主机执行采集，数据经 taosX 链路传输。                                  |
| taosAdapter  | 提供 WebSocket、RESTful 访问 TSDB 的入口。                                     |
| taosKeeper   | 接收并保存监控数据；展示和查询见 [日志与性能](../08-operations/03-logs-and-performance.md)。 |

图中虚线表示管理关系，实线表示数据方向。组件可以部署在不同主机上，每次传输不一定经过全部组件。独立运行的 `taosx run` 在运行命令的主机上执行，不经过服务任务调度。

## 2. 选择实际采集主机 {#选择实际采集主机}

如果 taosX 主机能访问源端，且平台和依赖满足连接器要求，可以直接接入。如果源端在隔离网段，或者连接器依赖 Windows 环境时，需使用该网段中装有依赖的 taosX-Agent。例如，Linux 上的 taosX 接入 OPC DA 或 PI，要使用部署 taosX-Agent 的 Windows 采集主机。

使用 taosX-Agent 代理时，分别检查 Agent 到源端、Agent 到 taosX 和 taosX 到目标端的网络。证书、映射文件、SDK 和源端身份要配置到实际使用它们的进程所在主机。浏览器上传的文件和手工填写的服务器路径，是两种不同的文件位置。

TDengine DSN 使用 `+ws` 时走 WebSocket，连接 taosAdapter；原生连接直达 `taosd`，需要对应的客户端依赖。不要把 taosAdapter 的端口（默认 6041）填成 taosX 的 gRPC 端口（默认 6055）。

## 3. 端口对应关系 {#端口对应关系}

以下是常见默认值，实际部署可以修改。先确认连接的方向和主机，再按所用功能放通端口，不要把全部端口暴露到外网。

| 端口 | 对应服务 | 检查目的 |
| --- | --- | --- |
| `6060` | taosExplorer | 浏览器访问管理界面。 |
| `6050` | taosX HTTP | taosX 的健康检查等 HTTP 服务。 |
| `6055` | taosX gRPC | Xnode 注册地址使用的端口，代理连接也从这个端口接入。 |
| `6041` | taosAdapter | WebSocket 等数据访问入口。 |
| `6030` | `taosd` | 数据库原生连接。 |
| `6043` | taosKeeper | 指标上报入口。 |

taosX-Agent 未设置 `client_port_range` 时，管理连接的客户端源端口由操作系统分配；启用范围配置时才按边界选择，省略的下界或上界分别补为 `49152`、`65535`。这个范围用于管理连接的客户端源端口，不用于 Agent 入站监听，也不覆盖全部源端数据连接；具体条件见 [Agent 配置](../09-reference/02-configuration.md#agent-专用配置)。

源数据库、消息服务和工业协议的端口，另按源端配置确认。

## 4. 多节点与高可用边界 {#多节点与高可用边界}

有多个可用 Xnode 时，任务可以重新调度；计划维护时可以使用节点排空，把任务移到其他节点。操作前先在 taosExplorer 的“数据浏览器”或 taos CLI 中执行：

```sql
SHOW XNODES;
SHOW XNODE TASKS;
SHOW XNODE JOBS;
```

记录节点状态、任务及其执行位置，确认候选节点有相同的连接器依赖、网络、权限和证书，再安排维护。排空和管理语法见 [Xnode SQL 管理](../../05-tdengine-sql/08-cluster-management/02-xnode.md)。不要在生产节点上验证排空、删除或强制停止。

:::warning

任务可以重新调度，但原主机的文件、证书、SDK 和缓存不会一起复制到新节点，中断期间的数据也不保证都能补回。Kafka 的源端保留和消费组、PI 历史可查询范围、当前值采集的停机缺口，都要分别考虑。恢复后除了检查节点在线状态，还要核对中断前后的数据。

:::

`RESTART XNODE` 只重启管理守护进程，不会重启远端 taosX 数据进程。具体维护和恢复步骤见 [日常操作](../08-operations/01-daily-operations.md) 和 [重启、断点与存储转发](../08-operations/04-restart-and-recovery.md)。

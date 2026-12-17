---
slug: /data-ingest-and-delivery/data-ingestion/industrial/pi/deployment/
title: "PI 采集方案"
description: "PI 采集方案"
sidebar_label: 部署选型
---

# PI 采集方案 {#pi-采集方案}

:::info

部署选型需要确定在哪台 Windows 主机读取 PI，以及数据如何到达中心 taosX。可选 Windows taosX 直连、Windows 代理采集和多工厂汇聚，三种方式使用相同的筛选、模型和采集流程。

:::

操作入口：部署规划和 taosExplorer 中的代理选择。创建任务前，按 [PI 前置条件](index.md#前置条件) 准备采集软件、身份和权限。

## 1. 三种拓扑 {#三种拓扑}

| 方案 | 数据路径 | 适用条件 | 主要检查 |
| --- | --- | --- | --- |
| Windows taosX 直连 | PI → Windows taosX → 目标 TDengine TSDB | taosX 主机可访问 PI 并写入目标集群 | SDK、插件、Windows 身份和 PI 权限都准备在 taosX 主机。 |
| Windows 代理采集 | PI → Windows taosX-Agent → Linux 或 Windows taosX → 目标集群 | taosX 无法直接访问 PI，或必须遵守 OT/IT 分区 | SDK 和源端权限准备在 Windows Agent；Agent 主动连接 taosX 的 gRPC 地址。 |
| 多工厂汇聚 | 各 PI → 各工厂 Windows Agent → 中心 taosX → 目标集群 | 多个独立源汇入同一集群 | 每台 Agent 独立准备依赖和身份；目标命名要避免跨源冲突。 |

PI Data Archive 默认端口为 TCP `5450`，AF Server 默认为 TCP `5457`；仅 Data Archive 接入不需要连接 AF Server。代理还要访问实际 taosX 的 gRPC 端点，默认 TCP `6055`。按 [安装与部署前检查](../../../07-deployment-and-security/01-preflight-and-installation.md) 核对端口方向，只开放所需连接。

![PI 直连代理采集与多工厂汇聚的三种部署方式](../../../assets/pi-deployment.svg)

箭头表示业务数据流，连接发起方向以端口矩阵为准。Agent 安装和上线见 [Agent 部署与维护](../../../07-deployment-and-security/03-agent-deployment.md)；代理模式不等于物理单向网闸传输。

## 2. 多源与冗余准备 {#多源与冗余准备}

:::warning

例如两个工厂都存在 `Meter_001_Voltage`，它们仍可能属于不同资产。汇聚前同时核对 PI 系统、Point 或元素 ID、工程单位和时间语义，再选择独立目标库或受控命名前缀，并在标签中保留来源。后续筛选和模型示例均以其中一个工厂的电表为对象。

:::

多个 Xnode 的通用登记和维护见 [多节点接管与维护](../../../07-deployment-and-security/04-multi-node-maintenance.md)。PI 接管还要求候选路径具备 Windows 依赖、采集身份和模型；第二个 Xnode 不会自动获得原节点的自动发现状态。恢复检查见 [PI 任务维护与恢复](05-maintenance.md)。

## 3. 部署验收 {#部署验收}

1. 标出浏览器、taosX、Windows 采集主机、Data Archive、可选 AF 和目标集群的位置。
2. 从实际采集主机测试源端网络，用实际身份读取 `Meter_001_Voltage` 及一段存档记录。
3. 使用代理时确认它连接预期 taosX，插件与版本匹配，再做任务连通性检查。
4. 运行小范围任务，按源时间、值和状态核对目标新记录。代理在线、TCP 可达和任务运行中都不能代替数据验收。

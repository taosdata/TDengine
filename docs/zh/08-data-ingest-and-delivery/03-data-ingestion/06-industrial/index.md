---
slug: /data-ingest-and-delivery/data-ingestion/industrial/
title: "工业数据采集"
description: "工业数据采集"
sidebar_label: 工业采集
---

# 工业数据采集 {#工业数据采集}

工业采集按来源组织：OPC UA、OPC DA、PI、AVEVA Historian、KingHistorian、pSpace 各有指南，工业网关单列一页。网关要先判断数据路径是否经过 taosX，再进入对应指南。

操作入口：taosExplorer → 数据写入，选择对应工业连接器。

即使点名相同，时间、质量和状态的含义也可能不同。

要按点位减少 OPC 轮询的重复写入，见 [OPC 点位变化上报](opc/03-change-reporting.md)。

| 来源 | 指南 | 前置检查 |
| --- | --- | --- |
| OPC UA | [OPC UA](opc/opc-ua/index.md) | 插件、端点安全策略、证书信任和点位/事件权限。 |
| OPC DA | [OPC DA](opc/opc-da/index.md) | Windows 采集主机、COM/DCOM 和服务身份。 |
| PI | [PI](03-pi/index.md) | Windows 采集主机、PI 插件、AF SDK、Data Archive/AF 权限和模型。 |
| AVEVA Historian | [AVEVA Historian](04-aveva.md) | History/Live 模式、标签、源查询权限。 |
| KingHistorian | [KingHistorian](05-kinghistorian.md) | Windows 采集主机、厂商客户端依赖、点表和历史/实时模式。 |
| pSpace | [pSpace](06-pspace.md) | 配套插件和 Java 环境、点位范围、采集模式。 |
| 工业网关 | [工业网关](07-gateways.md) | 网关配置不属于 taosX 功能；Kepware 经 taosX OPC UA 接入，Neuron 直连 taosAdapter，不经过 taosX。 |

采用 Sparkplug B 的工业消息见 [Sparkplug B](../04-messages/04-sparkplug-b.md)。Kepware、Neuron 是生态集成入口，不是 taosX 新增的原生来源类型；先确认数据路径，再判断要不要创建 taosX 任务。

:::tip

首次只选一个允许测试的点位或事件源。端口可达、点位浏览成功、目标表创建和新数据入库要分别验证；停机期间未采到的数据不能只靠缓存补回。

:::

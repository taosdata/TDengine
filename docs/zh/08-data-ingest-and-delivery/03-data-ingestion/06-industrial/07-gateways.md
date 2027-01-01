---
slug: /data-ingest-and-delivery/data-ingestion/industrial/gateways/
title: "工业网关"
description: "工业网关"
sidebar_label: 工业网关
---

# 工业网关 {#工业网关}

:::info

使用 Kepware 或 Neuron 时，是否创建 taosX 任务取决于实际数据路径：Kepware 经 OPC UA 由 taosX 读取，Neuron 走 eKuiper 直连 taosAdapter，不经过 taosX。

:::

操作入口：按所用网关进入对应的生态集成指南；只有链路使用 taosX 时，才进入 taosExplorer 配置对应的采集任务。

Kepware、Neuron 是独立的工业网关产品，不属于 taosX 原生连接器。它们的安装、设备驱动、点位采集和网关内部规则由网关侧配置。

是否使用 taosX，取决于实际数据路径。taosExplorer 中有接入配置或管理入口，也不表示数据一定经过 taosX。

| 对接方式 | taosX 是否参与 | 主文入口 |
| --- | --- | --- |
| Kepware 通过 OPC UA 对接 | 参与，taosX 读取 Kepware 提供的 OPC UA 点位。 | [Kepware 集成](../../../13-ecosystem-integrations/01-collection/12-kepware.md)。 |
| Neuron 经 eKuiper 直连 taosAdapter | 不参与，该写入链路不创建 taosX 采集任务。 | [Neuron 集成](../../../13-ecosystem-integrations/01-collection/11-neuron.md)。 |

## 1. Kepware {#kepware}

Kepware 先通过设备驱动采集现场数据，并提供 OPC UA 服务；taosX 通过 OPC UA 连接器读取点位，再写入 TDengine。设备驱动和 Kepware 配置由网关管理员维护；taosX 负责其后的 OPC UA 采集和目标写入，不代替网关管理。

使用已部署的 Kepware 时，请网关管理员提供端点、安全策略、认证和一个允许测试的点位，按 [OPC UA](opc/opc-ua/index.md) 完成单点验证。网关安装和专用配置见 [Kepware 集成指南](../../../13-ecosystem-integrations/01-collection/12-kepware.md)。

## 2. Neuron {#neuron}

既有 Neuron 集成方案的数据路径为：

```text
设备 → Neuron → eKuiper → taosAdapter → taosd
```

Neuron 负责设备协议采集，eKuiper 处理采集报告，并通过 InfluxDB v1 写入动作把 Influx 行协议数据发送到 taosAdapter 的 HTTP 接口；taosAdapter 再把数据写入 TDengine。NeuronEX 集成了 Neuron 和 eKuiper，可以在其界面中配置采集和处理。

:::warning

这条链路直接对接 taosAdapter，不经过 taosX，也不依赖 Xnode 或 taosX-Agent 来执行采集任务。设备、数据流、规则和写入动作的操作见 [Neuron 集成指南](../../../13-ecosystem-integrations/01-collection/11-neuron.md)。不要为同一条直写链路额外创建 taosX 任务，也不要用 taosX 的任务状态、指标或缓存判断这条链路的健康和恢复。

:::

只有在另行设计了经消息服务转发、再由 taosX 消费的链路时，才按所用协议查阅 [MQTT](../04-messages/03-mqtt.md) 或 [Sparkplug B](../04-messages/04-sparkplug-b.md)。上述 Neuron 直连方案不需要这一步。

## 3. 验收与故障排查边界 {#验收与故障排查边界}

- Kepware 链路依次检查设备读值、OPC UA 服务、taosX 采集和目标写入；任务日志和指标按 taosX 运维指南查看。
- Neuron 直连链路依次检查设备读值、Neuron 采集报告、eKuiper 规则和写入动作、taosAdapter 响应和目标记录，不能用 Xnode 在线证明链路正常。
- 两条链路都要在 taosExplorer 的“数据浏览器”或 taos CLI 中查询实际子表，核对同一点位的时间、值和可用的质量信息，并通过一次获准的新值变化验证持续入库。网关在线或发送成功，都不能代替目标验收。

停止或恢复时，在实际负责采集和转发的组件上操作。Neuron/eKuiper 的缓存和补发条件不套用 taosX-Agent 的存储转发说明；源端只保留当前值时，链路恢复也不能自动产生完整的历史数据。

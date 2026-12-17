---
slug: /data-ingest-and-delivery/data-ingestion/messages/
title: "消息队列"
description: "消息队列"
sidebar_label: 消息队列
---

# 消息队列 {#消息队列}

:::info

本章覆盖 Kafka、Apache Pulsar、涂鸦 Pulsar、MQTT 和 Sparkplug B 的消息接入。各来源的起始位置和恢复机制不同，按源端选择对应页面，不要共用一套消费设置；发布到 Kafka、MQTT 不在本章配置。

:::

操作入口：taosExplorer → 数据写入，按源端选择连接器。

消息类接入从 Broker 读取消息，按消息格式解析并写入 TDengine。Broker 是消息服务，不是 taosX-Agent。使用代理时，由所选 Agent 主机实际读取；不使用代理时，由 taosX 主机读取。

| 来源 | 阅读入口 | 创建任务前先确认 |
| --- | --- | --- |
| Kafka | [Kafka](01-kafka.md) | Broker、主题、专用消费组、已有消费位置和认证。 |
| Apache Pulsar | [Pulsar](02-pulsar.md) | 完整主题名、订阅、初始位置和认证。 |
| 涂鸦 Pulsar | [涂鸦接入](02-pulsar.md#涂鸦接入) | 平台地址、Access Id、Access Key 与环境，不能照搬 Apache Pulsar 凭据。 |
| MQTT | [MQTT](03-mqtt.md) | 唯一客户端标识、主题、QoS、会话和证书。 |
| Sparkplug B | [Sparkplug B](04-sparkplug-b.md) | Group、节点/设备、消息类型和 Birth/别名映射。 |

:::tip

先用一个测试对象确认解析、目标表、时间与值，再扩大主题或分区范围。Kafka 消费组、Pulsar 订阅、MQTT 会话的恢复机制不同；不要把一个连接器的起点、确认或补读行为套用到其他来源。发布到 Kafka/MQTT 与本节的读取方向相反，不在这里配置。

:::

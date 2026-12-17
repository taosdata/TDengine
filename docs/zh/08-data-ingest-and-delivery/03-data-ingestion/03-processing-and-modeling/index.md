---
slug: /data-ingest-and-delivery/data-ingestion/processing-and-modeling/
title: "数据处理与建模"
description: "数据处理与建模"
sidebar_label: 处理与建模
---

# 数据处理与建模 {#数据处理与建模}

:::info

本节按样例预览、解析、字段处理、目标映射和写入异常的顺序，说明消息接入的处理流程。各页均要求先用小样例验收。

:::

TDengine 实例之间的迁移见 [迁移与同步](../../04-migration-and-sync/index.md)。

操作入口：支持 Payload 解析的数据写入任务配置页；目标表准备和入库验收在 taosExplorer 的“数据浏览器”或 taos CLI 中执行。

| 页面 | 要完成的任务 |
| --- | --- |
| [样例与预览](01-samples-and-preview.md) | 准备正常和异常样例，区分预览成功与实际入库。 |
| [解析（JSON、Regex、UDT）](02-parsing.md) | 按消息格式选择解析方式，核对输出字段和类型。 |
| [提取、拆分、过滤与转换](03-extract-filter-transform.md) | 逐步处理字段，验证应保留和应排除的记录。 |
| [目标表建模与字段映射](04-modeling-and-mapping.md) | 确定时间、数值、标签和子表，核对目标结构。 |
| [写入错误与异常数据](05-write-errors.md) | 选择异常策略，检查诊断样本并制定补录方案。 |

首次操作可先按 [从 Kafka 写入第一条数据](../../02-quick-start/01-kafka.md) 建立链路，再按本节逐项增加规则。

要查看已运行任务的日志、指标和归档，见 [日志与性能](../../08-operations/03-logs-and-performance.md)。

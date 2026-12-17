---
slug: /data-ingest-and-delivery/data-ingestion/
title: "数据接入"
description: "数据接入"
sidebar_label: 数据接入
---
# 数据接入 {#数据接入}

本章讲述外部系统数据如何通过 taosX 接入 TDengine TSDB：通用接入流程、数据处理与建模，以及消息队列、数据库、工业系统和文件导入的操作指南。

:::tip

首次接入时，建议先阅读《连接器选择矩阵》和《通用接入流程》，需要解析或建模时再阅读《数据处理与建模》。

:::

您可按数据来源查阅具体指南。首次接入时，只选一个主题、点位、查询窗口或小文件进行验证。每个连接器页均提供最小操作步骤、配置要点、结果检查和边界说明，可按需阅读，无需通读所有数据来源的接入指南。

:::info

taosX 数据接入的连接器是指接入消息队列、数据库、工业网关的连接器，不是 TDengine TSDB 语言连接器 (C/C++、Java...)，请注意不要混淆概念

:::

- [连接器选择矩阵](01-connector-matrix.md)
- [通用接入流程](02-common-workflow.md)
- [数据处理与建模](03-processing-and-modeling/index.md)：样例预览、消息解析、字段处理、目标映射和写入异常。
- [消息队列](04-messages/index.md)：Kafka、Pulsar、MQTT、Sparkplug B。
- [数据库](05-databases/index.md)：关系库、MongoDB、InfluxDB、OpenTSDB 及 DM8 版本边界。
- [工业数据采集](06-industrial/index.md)：OPC、PI、工业历史库，以及说明 taosX 职责边界的网关集成入口。
- [文件导入](07-files/index.md)：CSV、ORC、Parquet。
- [组合场景](08-scenarios/index.md)：历史与实时接续、业务切换。

数据接入任务出现无数据、滞后或写入异常时，请参阅 [日常操作](../08-operations/01-daily-operations.md)。

:::note

向外部系统发布、从 TDengine 同步、导出和备份恢复不属于本章的接入范围。

:::

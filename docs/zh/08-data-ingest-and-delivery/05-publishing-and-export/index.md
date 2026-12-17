---
slug: /data-ingest-and-delivery/publishing-and-export/
title: "发布与导出"
description: "发布与导出"
sidebar_label: 发布与导出
---

# 发布与导出 {#发布与导出}

:::info

本章介绍 MQTT、Kafka 和关系数据库持续发布、Parquet 和 CSV 一次性导出，以及独立 Flink 作业联读。持续发布和文件导出不是同一类任务，验收都在接收端，导出文件不会自动下载到浏览器。

:::

操作入口：Kafka、Parquet 使用 taosExplorer → 数据发布或命令行中的 `taosx run`；MQTT、CSV 在本章使用命令行中的 `taosx run`；MySQL、PostgreSQL、SQL Server 使用 taosExplorer → 数据发布，适用于企业版；Flink 作业在 Flink 环境中管理，不是 taosX 任务。

先区分持续发布和一次性导出。持续发布从 TDengine 订阅数据并送往外部 Broker 或关系数据库：消息发布要维护主题、消费组和下游协议，关系数据库发布要核对目标表、主键与事务写入；文件导出读取一次查询结果并生成文件，不代表数据库备份或持续同步。

| 页面 | 要完成的任务 |
| --- | --- |
| [发布到 MQTT](01-mqtt-publishing.md) | 从 TMQ 发布到 MQTT，由下游订阅者验证消息。 |
| [发布到 Kafka](02-kafka-publishing.md) | 配置数据和元数据发布、目标 Topic 及下游验收。 |
| [导出 Parquet](03-parquet-export.md) | 选择只读查询，检查输出主机、文件完成和内容。 |
| [导出 CSV](04-csv-export.md) | 用 `taosx run` 导出查询结果，检查表头、值和覆盖风险。 |
| [Flink 联读](05-flink-integration.md) | 找到独立 Flink 连接器入口，核对读取和跨源处理边界。 |
| [发布到 MySQL](06-mysql-publishing.md) | 配置订阅 SQL、事务表和联合主键，核对时间戳与目标行。 |
| [发布到 PostgreSQL](07-postgresql-publishing.md) | 配置已有数据库与 schema、目标表和主键，验收持续写入。 |
| [发布到 SQL Server](08-sql-server-publishing.md) | 配置目标 schema、加密、主键和时间类型，验收持续写入。 |

:::note

MQTT 和 Kafka 发布的消息各有格式，不承诺彼此一致。外部 Broker 收到消息，不代表业务消费者已经正确处理。导出文件留在执行导出的主机上，不会自动下载到浏览器；读取文件内容后，才算完成导出验收。

:::

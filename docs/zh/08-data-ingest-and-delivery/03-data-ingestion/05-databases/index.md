---
slug: /data-ingest-and-delivery/data-ingestion/databases/
title: "数据库"
description: "数据库"
sidebar_label: 数据库
---

# 数据库 {#数据库}

这组页面按来源收录 8 种数据库连接指南，下表列出各自首先要确认的项目。

操作入口：taosExplorer → 数据写入，选择对应数据库连接器。

:::info

数据库接入按选定对象和查询范围读取数据，不代表复制整个源系统。先选择一个可在源端独立查询的小窗口，再核对目标模型与数据。

:::

| 来源 | 指南 | 首先确认 |
| --- | --- | --- |
| MySQL | [MySQL](02-mysql.md) | SQL 模板、字符集、会话 SQL 模式与时间列。 |
| Oracle | [Oracle](03-oracle.md) | 服务标识、客户端依赖、日期表达式及执行计划。 |
| DM8 | [达梦 DM8](04-dm8.md) | 先确认配套交付，再按条件式步骤配置与验收。 |
| PostgreSQL | [PostgreSQL](05-postgresql.md) | schema、时间类型、时区与 SSL。 |
| SQL Server | [SQL Server](06-sql-server.md) | 时间类型、实例地址与证书验证。 |
| MongoDB | [MongoDB](07-mongodb.md) | 认证库、集合、BSON 时间类型和查询模板。 |
| InfluxDB | [InfluxDB](08-influxdb.md) | 源版本、认证、Bucket/Measurement 与纳秒精度。 |
| OpenTSDB | [OpenTSDB](09-opentsdb.md) | Metric、时间范围与毫秒精度。 |

:::note

MySQL、Oracle、PostgreSQL 和 SQL Server 的窗口查询先了解 [关系库共同规则](01-relational-rules.md)。MongoDB 不使用 SQL 模板；InfluxDB 与 OpenTSDB 的源对象和建模也不同，不要机械套用关系库教程。

:::

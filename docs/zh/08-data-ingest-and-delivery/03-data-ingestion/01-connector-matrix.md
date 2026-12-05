---
slug: /data-ingest-and-delivery/data-ingestion/connector-matrix/
title: "连接器选择矩阵"
description: "连接器选择矩阵"
sidebar_label: 连接器选择
---

# 连接器选择矩阵 {#连接器选择矩阵}

:::info

连接器矩阵按数据来源列出读取方式、执行位置、依赖和对应的操作指南，帮助您选择合适的连接器和主机环境。

:::

操作入口：按下表选择操作指南。图形任务在 taosExplorer 的数据写入页面创建；标明 `taosx run` 的格式在命令行主机上执行 `taosx run`。

:::note

下表均为“来源 → TDengine”的接入方向。OPC DA、PI、KingHistorian 需要 Windows 采集环境；其他来源也必须使用与所选平台匹配的安装包、插件和第三方依赖。

:::

## 1. 消息队列 {#消息队列}

| 连接器           | 读取方式        | 执行位置及依赖                                              | 代理选择                 | 指南                                           |
| ------------- | ----------- | ---------------------------------------------------- | -------------------- | -------------------------------------------- |
| Kafka         | 主题消费        | taosX/Agent 主机；SASL/TLS 按源端配置，GSSAPI 另需 Kerberos 环境。 | taosX 主机无法直连源端时需要配置。 | [Kafka](04-messages/01-kafka.md)             |
| Apache Pulsar | 主题订阅        | taosX/Agent 主机；对应认证与证书。                              | 按网络选择。               | [Pulsar](04-messages/02-pulsar.md)           |
| 涂鸦 Pulsar     | 平台消息订阅      | taosX/Agent 主机；Access Id、Access Key 和执行环境。           | 按网络选择。               | [涂鸦接入](04-messages/02-pulsar.md#涂鸦接入)        |
| MQTT          | 主题订阅        | taosX/Agent 主机；协议、会话和 TLS。                           | 按网络选择。               | [MQTT](04-messages/03-mqtt.md)               |
| Sparkplug B   | MQTT 上的工业消息 | taosX/Agent 主机；Group、节点/设备、Birth 和 alias。            | 按网络选择。               | [Sparkplug B](04-messages/04-sparkplug-b.md) |

## 2. 数据库 {#数据库}

| 连接器        | 读取方式          | 执行位置及依赖                             | 代理选择   | 指南                                          |
| ---------- | ------------- | ----------------------------------- | ------ | ------------------------------------------- |
| MySQL      | SQL 时间窗口      | taosX/Agent 主机；字符集、SQL 模式、TLS。      | 按网络选择。 | [MySQL](05-databases/02-mysql.md)           |
| Oracle     | SQL 时间窗口及定时计划 | taosX/Agent 主机；匹配的 Oracle 客户端运行依赖。  | 按网络选择。 | [Oracle](05-databases/03-oracle.md)         |
| PostgreSQL | SQL 时间窗口      | taosX/Agent 主机；schema、时间类型与 SSL。    | 按网络选择。 | [PostgreSQL](05-databases/05-postgresql.md) |
| SQL Server | SQL 时间窗口      | taosX/Agent 主机；TLS、时间类型，实例发现有平台条件。  | 按网络选择。 | [SQL Server](05-databases/06-sql-server.md) |
| MongoDB    | JSON 查询窗口     | taosX/Agent 主机；认证库和 BSON 时间类型。      | 按网络选择。 | [MongoDB](05-databases/07-mongodb.md)       |
| InfluxDB   | 时间范围读取        | taosX/Agent 主机；配套插件、源版本认证和 DBRP 条件。 | 按网络选择。 | [InfluxDB](05-databases/08-influxdb.md)     |
| OpenTSDB   | Metric 时间范围   | taosX/Agent 主机；源查询服务与访问条件。          | 按网络选择。 | [OpenTSDB](05-databases/09-opentsdb.md)     |

使用 DM8 前，请先确认配套情况，再进行配置，具体见 [达梦 DM8](05-databases/04-dm8.md)。

## 3. 工业采集 {#工业采集}

| 连接器             | 读取方式               | 执行位置及依赖                                   | 代理选择                           | 指南                                                                                      |
| --------------- | ------------------ | ----------------------------------------- | ------------------------------ | --------------------------------------------------------------------------------------- |
| OPC UA          | 点值轮询/订阅、事件订阅       | taosX/Agent 主机；匹配的 OPC 插件、端点策略和证书。        | 按源端可达性选择。                      | [OPC UA](06-industrial/opc-ua/index.md)、[OPC UA 告警与事件](06-industrial/opc-ua/06-alarms-and-events.md) |
| OPC DA          | 当前点值采集             | Windows；OPC 插件、COM/DCOM 和服务身份。            | Linux taosX 需配置 Windows Agent。 | [OPC DA](06-industrial/opc-da/index.md)                                                |
| PI              | 实时或历史回填            | Windows；PI 插件、AF Client/SDK、.NET 和 PI 权限。 | Linux taosX 需配置 Windows Agent。 | [PI](06-industrial/03-pi/index.md)                                                     |
| AVEVA Historian | 历史/History/Live 查询 | taosX/Agent 主机；源查询接口和账号权限。                | 按网络和源依赖选择。                     | [AVEVA Historian](06-industrial/04-aveva.md)                                            |
| KingHistorian   | 历史读取/实时采集          | Windows；配套客户端/SDK。                        | Linux taosX 需配置 Windows Agent。 | [KingHistorian](06-industrial/05-kinghistorian.md)                                      |
| pSpace          | 历史、订阅、查询同步         | taosX/Agent 主机；pSpace 插件和 Java 环境。        | 按网络和插件部署选择。                    | [pSpace](06-industrial/06-pspace.md)                                                    |

## 4. 文件导入 {#文件导入}

| 对象 | 读取方式与入口 | 执行位置/依赖 | 指南 |
| --- | --- | --- | --- |
| CSV | 图形上传或目录监听 | 上传后服务端文件或 taosX 主机目录；读取权限和解析配置。 | [CSV](07-files/01-csv.md) |
| ORC | `taosx run` 指定明确文件路径 | 运行 `taosx run` 的主机；完整文件和映射。 | [ORC 命令行导入](07-files/02-orc.md) |
| Parquet | `taosx run` 指定明确文件路径 | 运行 `taosx run` 的主机；标准 Parquet 和映射。 | [Parquet 命令行导入](07-files/03-parquet.md) |

## 5. 网关集成入口 {#网关集成入口}

以下为生态集成方案，不是 taosX 原生连接器。网关安装、设备配置不属于 taosX 的功能范围。

| 网关 | 对接路径 | taosX 是否参与 | 指南 |
| --- | --- | --- | --- |
| Kepware | Kepware OPC UA → taosX → TDengine。 | 参与 OPC UA 采集，网关和采集主机要分别检查。 | [Kepware](06-industrial/07-gateways.md#kepware) |
| Neuron | Neuron → eKuiper → taosAdapter → TDengine。 | 不参与此直连方案，不需要创建 taosX 采集任务。 | [Neuron](06-industrial/07-gateways.md#neuron) |

## 6. 选择方法 {#选择方法}

您可根据数据源找到对应连接器，核对采集主机、依赖和账号，再按对应指南选择一个小对象试用。

多个任务需要衔接时，请参阅 [组合场景](08-scenarios/index.md)。需要了解解析和建模过程时，请阅读 [通用接入流程](02-common-workflow.md)，具体操作以各连接器指南为准。

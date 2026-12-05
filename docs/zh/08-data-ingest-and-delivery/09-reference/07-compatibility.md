---
slug: /data-ingest-and-delivery/reference/compatibility/
title: "兼容性矩阵"
description: "兼容性矩阵"
sidebar_label: 兼容范围
---

# 兼容性矩阵 {#兼容性矩阵}

taosX 兼容性矩阵按运行方式、平台前提和数据方向给出依赖与源版本的检查入口，供选型和交付核对。矩阵不是已验收的第三方组合清单，解读 `+`、区间和单一示例时，要结合产品发行说明与交付包。

操作入口：目标发行包和插件清单、源系统版本信息、连接器指南及实际部署验收。

:::note

本页区分运行方式、平台前提和版本条件，不能因为存在连接器，就认为任意源版本、操作系统和架构都受支持。操作系统发行版与架构的正式范围以 [支持平台](../../12-operations-and-tooling/05-supported-platforms.md) 和交付包为准。

:::

## 1. 组件与运行方式 {#组件与运行方式}

| 对象 | 范围 | 上线条件 |
| --- | --- | --- |
| taosX 服务 | 企业版数据任务服务；Windows/Linux 依所用发行包 | Xnode 注册、插件和依赖、源目标权限和数据验收 |
| taosX CLI | `run`、`serve`、`privileges`、`archive` 各自用途 | 使用目标版本帮助；某个服务连接器存在不表示同样支持全部命令行组合 |
| taosX-Agent | Windows/Linux 依所用包，连接器可另有限制 | 与所连 taosX 相同版本，插件、源端依赖和服务身份就绪 |
| Xnode DSN 保护 | Linux，Windows 不支持 | 相关组件统一版本、共享密钥、统一维护重启 |
| OpenAPI JSON | taosX `/api-doc/openapi.json` | JSON 定义可读不代表每条路由是稳定的外部约定；Swagger UI 受构建条件限制 |
| 资源预算 | taosX、Agent 独立预算 | cgroup 和 nice 等 Linux 项不推广到 Windows；软预算不是硬资源隔离 |

## 2. 按数据方向选择指南 {#按数据方向选择指南}

先确定数据从哪里来、到哪里去，使用 [按连接器与方向查找](03-dsn-and-parameters.md#按连接器与方向查找) 进入对应的操作指南，再用本页核对平台、依赖与源版本。同一产品既能作为来源又能作为目标时，读取与发布的参数、权限和恢复方式分别配置；某个方向可用，不表示可以任意交换源与目标。

关系数据库发布的目标版本为 MySQL v5.6、v5.7、v8.0+，PostgreSQL v12+，SQL Server 2016+；不能套用下方读取源的版本范围。使用已支持该能力的企业版 taosX，不支持经 taosX-Agent 或 `VIA` 执行；分别见 [MySQL 发布](../05-publishing-and-export/06-mysql-publishing.md)、[PostgreSQL 发布](../05-publishing-and-export/07-postgresql-publishing.md) 和 [SQL Server 发布](../05-publishing-and-export/08-sql-server-publishing.md)。

备份恢复先按 [备份与恢复](../06-backup-and-restore/index.md) 区分增量备份、查询式按表备份及其他工具，再进入运维指南的对应教程。即使目录都在执行主机上或都使用 `local:`，也不表示材料格式、恢复范围和时间选项相同。

上述索引用于定位指南，不是全平台认证表。是否能在指定发行包、平台、Agent 和认证条件下运行，仍要按下表和对应指南逐项确认；各方向的数据结果和恢复边界也分别验收。

## 3. 按来源核对平台与依赖 {#按来源核对平台与依赖}

| 来源或功能 | 平台及执行条件 | 指南 |
| --- | --- | --- |
| Kafka | 匹配发行包、Broker 网络与认证；Kerberos 另备运行环境和 keytab | [Kafka](../03-data-ingestion/04-messages/01-kafka.md) |
| Pulsar 与涂鸦、MQTT、Sparkplug B | 各自协议、安全和任务配置，不互换参数 | [消息队列](../03-data-ingestion/04-messages/index.md) |
| OPC UA | 实际采集主机有匹配 OPC 插件，核对证书、点位与安全模式；告警事件独立核查 | [OPC UA](../03-data-ingestion/06-industrial/opc-ua/index.md)、[OPC UA 告警与事件](../03-data-ingestion/06-industrial/opc-ua/06-alarms-and-events.md) |
| OPC DA | Windows 采集主机，COM/DCOM 与源端权限 | [OPC DA](../03-data-ingestion/06-industrial/opc-da/index.md) |
| PI | Windows 采集主机、PI AF Client 2018+、.NET Framework 4.8+，历史和实时分别配置 | [PI](../03-data-ingestion/06-industrial/03-pi/index.md) |
| AVEVA、KingHistorian、pSpace | 依对应插件、源端接口和运行时限制，不能用 PI 环境代替 | [工业数据采集](../03-data-ingestion/06-industrial/index.md) |
| MySQL、Oracle、PostgreSQL、SQL Server、MongoDB | 按源版本、驱动/客户端、字段类型和读取方式核对；Oracle 等另查原生依赖 | [数据库](../03-data-ingestion/05-databases/index.md) |
| DM8 | 要确认配套交付和实际入口；按条件提供配置和验收，不用于主快速路径 | [达梦 DM8](../03-data-ingestion/05-databases/04-dm8.md) |
| InfluxDB、OpenTSDB | 按实际源版本、查询接口、时间和字段限制核对 | [InfluxDB](../03-data-ingestion/05-databases/08-influxdb.md)、[OpenTSDB](../03-data-ingestion/05-databases/09-opentsdb.md) |
| CSV、ORC、Parquet | 读取格式、类型、路径和 `taosx run`/图形入口分别核对；导出不是导入逆过程的统一保证 | [文件导入](../03-data-ingestion/07-files/index.md)、[发布与导出](../05-publishing-and-export/index.md) |
| Kepware、Neuron | Kepware 可经 OPC UA 接入；Neuron 的对应链路经 eKuiper 到 taosAdapter，不属于 taosX 连接器 | [工业网关](../03-data-ingestion/06-industrial/07-gateways.md) |

本矩阵不是已经验收的第三方版本组合清单。对于尚未公开版本依据的源组合，先确认交付支持，再做限定样本验证；不能从示例连接成功推导出整个大版本的全部类型都可用。

## 4. 源版本与验证边界 {#源版本与验证边界}

:::warning

下表保留既有官网兼容说明列出的源版本，供选型和交付核对，不要把它扩大为所有平台、驱动、认证和数据类型的组合认证。`+`、区间或单一示例必须结合实际产品发行说明与交付包使用；本手册的单链路验证也不会自动扩大或缩小正式支持范围。

:::

| 来源 | 既有说明列出的版本 | 使用时需要核对 |
| --- | --- | --- |
| PI System | PI AF Server v2.10.9.593 或更新版本 | AF Server 版本、采集端 AF Client/SDK、运行身份和历史/实时模式分别确认；服务端版本不代替客户端依赖 |
| AVEVA Historian | AVEVA Historian 2020 RS SP1 | 实际源端构建、查询接口和 History/Live 所选模式；TLS 身份、Live 标签和历史时区边界见 [AVEVA Historian](../03-data-ingestion/06-industrial/04-aveva.md) |
| OPC DA | Matrikon OPC v1.7.2.7433 | 这是列出的服务器版本，不是限定只接 Matrikon；其他厂商服务要验证 COM/DCOM、位数和点类型 |
| OPC UA | Kepware KEPServerEx v6.5 | 这是列出的服务器组合，不代表所有安全策略、厂商扩展和事件类型都相同 |
| MQTT | EMQX v3.0.0—v5.7.1；HiveMQ v4.0.0—v4.31.0；Mosquitto v1.4.4—v2.0.18 | Broker 产品版本与 MQTT 协议版本分开；会话、共享订阅、TLS 和 QoS 分别验收 |
| Kafka | 原说明写为 `2.11 ~ 3.8.0`，下界含义需确认 | 不把含义不明的 `2.11` 擅改为 Kafka 最低版本或 Scala 版本；选型先确认准确 Broker 版本。快速上手的 v3.9.1 隔离练习不自动宣布扩大正式范围 |
| InfluxDB | v1.7、v1.8、v2.0—v2.7 | 两大版本认证与 DBRP 不同；不要从本表推断 InfluxDB v3 支持 |
| OpenTSDB | v2.4.1 | HTTP 查询接口、后端数据及时间精度 |
| MySQL | v5.6、v5.7、v8.0+ | 驱动、字符集、SQL 模式和 TLS；兼容 MySQL 协议的其他数据库不是同一支持组合 |
| Oracle | 11g、12c、19c | OCI 客户端和位数、服务标识、源字段与定时交付入口；定时与持续模式分别验证 |
| PostgreSQL | v15.0+ | 实际服务大版本、SSL、时间列与特殊类型；`+` 不代替未来版本认证 |
| SQL Server | 2012、2022 | 实际实例、认证、TLS 和日期类型，不自动覆盖其间全部发行版 |
| MongoDB | v3.6+ | 服务版本、认证、集合类型和 Date/Timestamp；该连接器是查询窗口，不是 Change Stream |
| Sparkplug B | Sparkplug B v3.0 | 指协议规范，不是 Broker 产品版本；Birth、alias、DATA 类型和设备实现分别核对，缺失类型的限制见 [Sparkplug B](../03-data-ingestion/04-messages/04-sparkplug-b.md) |
| KingHistorian、Pulsar、Pulsar-Tuya、pSpace | 原说明未列精确源版本 | 向源管理员取得真实版本，结合插件和交付支持确认，不解读为任意版本 |
| CSV | 不以服务版本区分 | 编码、格式、字段类型、路径和执行方式 |
| TDengine 查询 | 原说明列 v2.4+、v3.0+ | 具体源目标版本、旧版连接库、结构与时间边界，以迁移组合确认，不视为全部高版本互通 |
| TDengine TMQ | 原说明列 v3.0+ | 源订阅能力、快照、删除和目标版本单独核对，不替代跨版本支持矩阵；关闭删除选项不能作为目标防删保证，见 [删除传播限制](../04-migration-and-sync/02-tmq-sync.md#tmq-delete-boundary) |
| 达梦 DM8 | 保留功能入口与评估资料，目标版本交付还有待确认 | 不要和已确认来源混为同一支持结论，见 [达梦 DM8](../03-data-ingestion/05-databases/04-dm8.md) |

源产品版本范围、采集平台、发行包交付和实际验收是四个不同维度。取得支持确认后，按下文的方法记录一个完整组合；如果版本文字存在歧义，先确认含义，不要把猜测得到的数字作为生产选型依据。

## 5. TDengine 版本与恢复 {#tdengine-版本与恢复}

| 场景 | 版本边界与检查 |
| --- | --- |
| 查询迁移 | 区分旧版本源与 v3 源，核对字段、精度、标签和时间边界；不直接复制不兼容的数据库目录 |
| 普通 TMQ 同步 | 按订阅能力和源目标版本要求选择，不把跨大版本查询迁移与 TMQ 兼容范围合并 |
| 专用双活 | 源目标至少满足 v3.4.0.0 及对应许可等条件；最低版本条件不代表任意混合版本已验证 |
| v3.4 元数据升级 | 新版任务元数据采用 TSDB，旧任务不自动迁入；按 [升级、回退与验收](../08-operations/08-upgrade-and-rollback.md) 导出、导入并验收 |
| Agent 协议 | taosX 与全部连接代理相同版本；不能用数据库版本一致代替代理协议一致 |
| 备份链 | 核对创建与恢复版本、文件格式和布局；不要让不识别新布局的旧程序追加同一链。自动 S3 转储不代表完整异地备份，材料、安全边界和部分恢复错误处置见运维指南的 [数据备份和恢复](../../12-operations-and-tooling/02-operations/10-backup.md) |

## 6. 验收一个具体组合 {#验收一个具体组合}

记录“taosX 与 Agent 版本 → 采集平台和架构 → 插件/驱动 → 源服务版本 → 目标版本 → 实际运行方式”。先验证一条已知记录，再验证代表性类型、时间精度、认证、运行窗口和恢复边界。保留成功项与未覆盖项的记录，不要把单个平台的小样本检查扩大为全部生产平台认证。

更改源端版本、操作系统、插件或认证方式后，重新验证受影响路径。存在公开兼容说明与实际发行包冲突时先联系支持确认，不能因为当前机器恰好能运行就修改正式支持范围。

---
slug: /data-ingest-and-delivery/reference/dsn-and-parameters/
title: "DSN 与连接器参数"
description: "DSN 与连接器参数"
sidebar_label: 连接参数
---

import Link from '@docusaurus/Link';

<!-- markdownlint-configure-file {"MD051": {"ignored_pattern": "^(dsn-结构|query-source-options|query-source-compat-options|query-target-options)$"}} -->

import KafkaSourceParameters from '../_partials/_kafka-source-parameters.mdx';
import MqttSourceParameters from '../_partials/_mqtt-source-parameters.mdx';
import SparkplugbSourceParameters from '../_partials/_sparkplugb-source-parameters.mdx';
import HistorianSourceParameters from '../_partials/_historian-source-parameters.mdx';
import KinghistorianSourceParameters from '../_partials/_kinghistorian-source-parameters.mdx';
import PspaceSourceParameters from '../_partials/_pspace-source-parameters.mdx';
import OpcuaConnectionParameters from '../_partials/_opcua-connection-parameters.mdx';
import OpcdaConnectionParameters from '../_partials/_opcda-connection-parameters.mdx';
import PiRuntimeParameters from '../_partials/_pi-runtime-parameters.mdx';
import PiModelParameters from '../_partials/_pi-model-parameters.mdx';
import OpcRuntimeParameters from '../_partials/_opc-runtime-parameters.mdx';
import QueryWindowParameters from '../_partials/_query-window-parameters.mdx';
import QueryTransferParameters from '../_partials/_query-transfer-parameters.mdx';
import TmqSyncParameters from '../_partials/_tmq-sync-parameters.mdx';
import BackupRestoreParameters from '../_partials/_backup-restore-parameters.mdx';
import SharedAdvancedParameters from '../_partials/_shared-advanced-parameters.mdx';
import PulsarSourceParameters from '../_partials/_pulsar-source-parameters.mdx';
import OpentsdbSourceParameters from '../_partials/_opentsdb-source-parameters.mdx';
import InfluxdbSourceParameters from '../_partials/_influxdb-source-parameters.mdx';
import MongodbSourceParameters from '../_partials/_mongodb-source-parameters.mdx';
import CsvSourceParameters from '../_partials/_csv-source-parameters.mdx';
import MqttSinkParameters from '../_partials/_mqtt-sink-parameters.mdx';
import OrcSourceParameters from '../_partials/_orc-source-parameters.mdx';
import ParquetSourceParameters from '../_partials/_parquet-source-parameters.mdx';
import ParquetSinkParameters from '../_partials/_parquet-sink-parameters.mdx';
import KafkaSinkParameters from '../_partials/_kafka-sink-parameters.mdx';
import MysqlSourceParameters from '../_partials/_mysql-source-parameters.mdx';
import PostgresSourceParameters from '../_partials/_postgres-source-parameters.mdx';
import MssqlSourceParameters from '../_partials/_mssql-source-parameters.mdx';
import OracleSourceParameters from '../_partials/_oracle-source-parameters.mdx';
import RelationalQueryParameters from '../_partials/_relational-query-parameters.mdx';

# DSN 与连接器参数 {#dsn-与连接器参数}

DSN 结构和参数按连接器与方向整理，源端读取、目标写入、查询迁移和文件读写分别使用不同入口，填错方向比写错值更难发现。

操作入口：taosExplorer 任务配置；`taosx run --from`、`--to`；各连接器的实际配置入口。

:::info

DSN 是数据源名称，用来描述协议、连接地址、对象和该方向的选项。源和目标可以使用同名键表达不同语义，例如源端选择对象与目标表重命名不能互换。本页说明已核实的配置位置，并区分入口；不要把部分参数清单当成全部连接器的完整参考。

:::

## 1. DSN 结构 {#dsn-结构}

```text
driver[+protocol]://USER:PASSWORD@host:port/database?key=value&other=value
local:/absolute/path?watch=false
```

结构取决于连接器，不能据此推断每个驱动都有数据库、用户名或所有参数。`taos+ws://` 经 taosAdapter 的 WebSocket 连接，`taos+wss://` 使用其 TLS 端点，`taos://` 原生连接需要有对应的客户端环境；`local:` 是执行主机的文件目录。

| 层次 | 示例 | 配置位置 |
| --- | --- | --- |
| taosx 命令行选项 | `--from`、`--to`、`--config` | 命令参数，见 [CLI](01-cli.md) |
| 源 DSN 查询键 | Kafka 的 `topics`、`group`；查询迁移的 `start`、`end` | `--from` 内，不存在通用 `taosx --topics` |
| 目标 DSN 查询键 | 对应目标支持的写入或文件选项 | `--to` 内，按目标方向查阅 |
| 进程配置 | `data_dir`、`monitor.fqdn`、`resource.maxMemoryMB` | 进程 TOML、明确映射的环境变量和命令行选项，不放进所有源 DSN |
| UI 字段 | 主题、认证、起点、解析和映射等 | 任务表单；可能转换成 DSN 或独立任务定义，不假定英文标签就是 DSN 键 |

在 PowerShell 或 Bash 中对完整 DSN 加引号，避免 `&` 被 shell 解释。密码、路径、SQL 中的保留字符按 DSN/URL 规则编码；shell 引号只保护 shell 解析，不能代替 URL 编码，也不加密凭据。

### 1.1 密码含保留字符时 {#密码含保留字符时}

假设测试账户的原始密码是 `p@ss:word/1?`。其中 `@`、`:`、`/`、`?` 在 DSN 中有结构含义，不能把原密码直接拼进用户信息段。分别编码为 `%40`、`%3A`、`%2F`、`%3F`，得到：

```text
taos+ws://USER:p%40ss%3Aword%2F1%3F@target-host:6041/demo
```

在 Bash 或 PowerShell 中还要给完整 DSN 加单引号。引号只能防止 shell 解释 `&` 等字符，不会把原始密码自动转换成上述形式。原始密码中的 `%` 应编码为 `%25`，空格编码为 `%20`，不要在用户信息段用 `+` 代替空格。

上面的 DSN 已经包含编码结果，不能再次编码，否则 `%40` 会变成 `%2540`，传递的密码也随之改变。换用 UI 的独立密码框时，应填写原始密码，不要照抄 DSN 中已编码的字符串。连接失败时先核对编码次数和实际入口，不要反复修改密码；真实 DSN、命令历史和诊断截图都按敏感信息处理。

## 2. 按连接器与方向查找 {#按连接器与方向查找}

| 类别 | 读取方向指南 | 其他方向 |
| --- | --- | --- |
| 消息队列 | [Kafka](../03-data-ingestion/04-messages/01-kafka.md)、[Pulsar](../03-data-ingestion/04-messages/02-pulsar.md)、[MQTT](../03-data-ingestion/04-messages/03-mqtt.md)、[Sparkplug B](../03-data-ingestion/04-messages/04-sparkplug-b.md) | [发布到 Kafka](../05-publishing-and-export/02-kafka-publishing.md)、[发布到 MQTT](../05-publishing-and-export/01-mqtt-publishing.md)，不复用读取参数表 |
| 数据库 | [MySQL](../03-data-ingestion/05-databases/02-mysql.md)、[Oracle](../03-data-ingestion/05-databases/03-oracle.md)、[PostgreSQL](../03-data-ingestion/05-databases/05-postgresql.md)、[SQL Server](../03-data-ingestion/05-databases/06-sql-server.md)、[MongoDB](../03-data-ingestion/05-databases/07-mongodb.md)、[InfluxDB](../03-data-ingestion/05-databases/08-influxdb.md)、[OpenTSDB](../03-data-ingestion/05-databases/09-opentsdb.md) | [发布到 MySQL](../05-publishing-and-export/06-mysql-publishing.md)、[PostgreSQL](../05-publishing-and-export/07-postgresql-publishing.md)、[SQL Server](../05-publishing-and-export/08-sql-server-publishing.md) 使用独立的目标参数；其他读取源不因此具备写出能力；[达梦 DM8](../03-data-ingestion/05-databases/04-dm8.md) 保留支持边界 |
| 工业源 | [OPC UA](../03-data-ingestion/06-industrial/opc-ua/index.md)、[OPC UA 告警与事件](../03-data-ingestion/06-industrial/opc-ua/06-alarms-and-events.md)、[OPC DA](../03-data-ingestion/06-industrial/opc-da/index.md)、[PI](../03-data-ingestion/06-industrial/03-pi/index.md)、[AVEVA Historian](../03-data-ingestion/06-industrial/04-aveva.md)、[KingHistorian](../03-data-ingestion/06-industrial/05-kinghistorian.md)、[pSpace](../03-data-ingestion/06-industrial/06-pspace.md) | 点位文件、安全设置和插件定义按各自入口；不推广为通用 DSN 键 |
| 文件 | [CSV](../03-data-ingestion/07-files/01-csv.md)、[ORC 命令行导入](../03-data-ingestion/07-files/02-orc.md)、[Parquet 命令行导入](../03-data-ingestion/07-files/03-parquet.md) | [导出 CSV](../05-publishing-and-export/04-csv-export.md)、[导出 Parquet](../05-publishing-and-export/03-parquet-export.md)，读取与写出规则不同 |
| TDengine | [TDengine 查询迁移](../04-migration-and-sync/01-query-migration.md)、[TMQ 持续同步](../04-migration-and-sync/02-tmq-sync.md)、[对象选择与重命名](../04-migration-and-sync/03-object-selection-and-renaming.md) | [备份与恢复](../06-backup-and-restore/index.md)、[灾备与双活](../04-migration-and-sync/06-disaster-recovery-and-dual-active.md) 使用各自条件，不把普通 TMQ 参数当作双活完整配置 |

工业网关不是额外的统一 taosX 驱动；Kepware 和 Neuron 的链路边界见 [工业网关](../03-data-ingestion/06-industrial/07-gateways.md)。

## 3. 重要参数的判读规则 {#重要参数的判读规则}

1. 必填性按方向、认证方式和入口判断，不能把隐藏的 UI 条件字段一律设为必填。
2. “不填”不代表零值。时间可以是带单位字符串，字节数和批次数不能互换，未配置的底层客户端值不能随意写成 taosX 固定默认。
3. Kafka 的 DSN `fallback_offset` 与已有消费组位点共同决定起点；示例显式设 Earliest，不代表界面和直接 DSN 的默认一致。
4. Kafka GSSAPI 要逐项核对 `sasl_kerberos_service_name`、`sasl_kerberos_principal`、`sasl_kerberos_kinit_cmd`、`sasl_kerberos_keytab`；只写“GSSAPI”不足以完成配置。使用方法和文件位置见 Kafka 指南。
5. `@文件` 只在明确支持的字段生效，路径解析规则也按字段核对；不是全局的秘密文件插值语法。
6. 某个键被接受，不代表它对当前运行路径有效，也不代表一定会影响行为。更改参数后应对照日志、任务和业务结果验收。

## 4. 参数参考的覆盖边界 {#参数参考的覆盖边界}

备份与恢复参考按增量备份、增量恢复和查询式备份分组；同名重试、对象选择和 S3 参数的实际效果不同。查询式备份还会接受不执行自动重试或上传的配置，不能以参数被接受作为恢复保证；先按运维指南的 [数据备份和恢复](../../12-operations-and-tooling/02-operations/10-backup.md) 验收，参数定义见 [备份恢复参考](#backup-restore-options)。

:::note

各连接器指南中的最小配置不构成全量参数表；本页索引也不表示所有底层客户端扩展键都受正式支持。查不到某项参数的类型、默认值或生效条件时，不要按其他连接器的同名项推断，应先确认所用版本、方向和入口。

:::

本页列出 Kafka、Pulsar 和涂鸦读取方向的命名连接、认证、消费以及已确认生效的读取批处理参数，也列出 MQTT 读取方向的连接、订阅、解码、队列和留存参数。OpenTSDB 的读取范围、命名和恢复状态配置键及别名，InfluxDB 的连接认证、读取范围、命名和恢复状态键，MongoDB 的连接、TLS、集合查询和窗口参数，以及 CSV 的解析、读取批次、文件监听和保留参数及别名，同样收录在本页。这些参数都按方向区分，但本页不构成全部连接器的全量参数字典。如需使用指南未列出的高级或扩展参数，应向技术支持提供版本、连接器、方向、运行方式和预期效果，确认该入口的参数定义后再配置；不要根据名称相似自行添加。

MQTT 发布参数另列为独立参考，包含发布路由、会话、连接数，以及能被解析但不能据此启用发布 TLS 的证书字段。解析入口不代表可用功能；目标 MQTT 参数、源 TMQ 选项和 MQTT 采集参数分别查阅。

Sparkplug B 单列 10 个读取方向的命名键，其中六个连接参数复用 MQTT 的同一份定义，四个订阅/控制参数独立说明。固定清理会话、QoS、节点/设备主题与 REBIRTH 行为按本入口判断，不能套用普通 MQTT 的主题、会话和留存设置；服务器取样也可能发送控制消息。

MySQL、Oracle、PostgreSQL 和 SQL Server 分别列出 16、13、14、13 个命名查询键。七个查询共用键集中维护一份定义，专有连接、TLS、SQL、定时和实时选项分别查阅；共享高级字段的类型和行为另见下方参考，不计入上述各源的专有键数量。界面初值不能代替直接 DSN 的默认，Oracle 和 SQL Server 没有另外两源可配置的最小实时窗口查询键。Oracle 的单轮窗口模式不代表已配置触发计划，其连接池“连接超时”也不代表 SQL 超时。查询时长的裸整数按秒，不套用其他方向的毫秒规则。

关系数据库发布的目标端参数分别在 [MySQL](../05-publishing-and-export/06-mysql-publishing.md#dsn-示例)、[PostgreSQL](../05-publishing-and-export/07-postgresql-publishing.md#dsn-示例) 和 [SQL Server](../05-publishing-and-export/08-sql-server-publishing.md#dsn-示例) 指南维护。源端 `query` 为订阅 SQL，目标端 `table`、`primary_key`、批次和重试参数按写入方向配置；不要复用关系库读取参数。

Kafka 发布单列目标路由、批次与自动建主题参数，并复用 Kafka 连接认证的单一定义；读取位点、消费批次、环境变量和 Producer 扩展入口要分别核对，不能互相复制。相同的 `batch_timeout` 在读取和发布方向有不同类型与默认值，必须先确认方向。

ORC 读取、Parquet 读取和 Parquet 导出分别列出参数。两个读取方向的同名 `projection` 使用不同的数字编号；导出的 `row_group_size` 也不是读取的 `batch_size`。先选择格式与方向，再配置参数。

pSpace 单列 31 个名称，包含枚举、采集、映射、八个公共高级键与下载控制。公共键被接受并不表示它们都能控制源查询：批次大小用于插件输出，而并发、批次延时和留存天数各有不同的实际边界；不要直接套用其他源的同名参数。CSV 的类型映射、插件取得的源类型与目标实际值也应分别核对。

OPC UA、OPC DA 的连接参考分别覆盖 11、8 个名称，包含两源条件不同的备用端点设置。共用的采集、筛选、上报、缓存、留存和事件配置另列 34 个名称，逐项区分协议和入口；这不代表全部点表模板、发现和高级参数已列完。用户身份、源节点批次、重连与 DA 超时字段分别解释，不混用默认值。DA 超时字段曾在旧版界面可见但不下发，新版已生效；升级前须按下方连接参考复核存量任务的超时配置。

点表 CSV 不是另一串 DSN 查询参数。源标识、目标列、时间变换和标签表头统一查 [OPC UA 点表列](../03-data-ingestion/06-industrial/opc-ua/02-point-mapping.md#point-csv-columns)；DA 的 `tag_name`、`quality_mode`、`value_map` 和 PI 接续条件查 [OPC DA 点表列](../03-data-ingestion/06-industrial/opc-da/01-point-mapping.md#point-csv-columns)。完整定义与示例见对应操作页。

PI 分别列出 26 个连接与运行名称、19 个模型、筛选与文件名称，包含实际列出的别名和前缀，不自动推导更多组合。管道实例数、批次循环、重启补偿、明确回填时间、维护和持久化分别说明；使用时分别核对模型扫描的默认值、空筛选的行为，以及正式采集采用的文件别名。不将可解析的自动边界标志当作续读保证，也不把模板筛选结果当固定元素名单；全部发现和环境设置仍不在上述两组范围内。

TDengine 查询迁移的持续窗口与连接池名称另列两个参数组，区分启动补查、持续推进和未生效的源连接池入口。它们不代表外部关系库查询或 TMQ 参数，也不是全部查询迁移源、目标和客户端参数。

源、目标任务参数分别列出 24、17 个名称，其中源端包含一个别名。它们分别说明对象清单、结构阶段、窗口、调度、目标写入、失败文件和字段映射；持续窗口的五个名称仍在独立参数组中说明，不重复计入上述 24 个名称。客户端扩展、TMQ 与备份恢复另行核对，不能据此认为这两组已覆盖所有迁移参数。

TMQ 写入 TDengine 另列 25 个由主题准备和同步入口明确检查的名称，其中两个为别名。默认空闲等待、并发和提交、删除请求及其生效限制按本入口说明；`client.id` 等客户端透传项的完整默认值和接受集合不在本页范围内，不能据此推导出全部 TMQ、发布或备份参数。

### 4.1 按场景选择查询迁移参数 {#按场景选择查询迁移参数}

下面的源、目标参数片段分别接在源库、目标库 DSN 的 `?` 后；完整连接方式仍按 [DSN 结构](#dsn-结构) 填写。先用独立目标和小窗口执行，再按相同对象、时间和时区核对源端与目标端。

1. **按清单迁移固定历史窗口。** 对象较多时，把表名逐行写入执行主机上的 `/data/migration/tables.txt`，源端使用：

   ```text
   tables=@/data/migration/tables.txt&mode=history&start=2026-01-01T00:00:00Z&end=2026-01-02T00:00:00Z&unit=1h
   ```

   文件每行是一个对象名，不带表头或注释。`unit=1h` 把明确的历史窗口拆成一小时读取单元，窗口仍为左闭右开。空文件可能退回全库枚举，不是“本次不迁移”；启动前必须检查文件非空、实际对象清单和边界。

2. **只同步选定超级表的结构。** 源端使用：

   ```text
   stables=meters&schema=only
   ```

   该任务同步结构后返回，不进入数据读取阶段，即使同时配置历史或实时模式也不迁移数据。完成后用 `DESCRIBE` 和实际子表清单核对目标；目标 DSN 中同名的 `schema=only` 不能代替这个源端设置。

3. **按超级表稀疏读取低频子表。** 明确限定 `meters` 时，源端使用：

   ```text
   stables=meters&sparse=true&mode=history&start=2026-01-01T00:00:00Z&end=2026-01-02T00:00:00Z
   ```

   稀疏模式按超级表和时间窗口读取多个低频子表，不是所有迁移的加速开关。不要再提供有效 `tables` 清单，也不要留空 `stables` 后假设范围为空；先比较源端窗口内的子表集合、行数与目标结果。

4. **降低普通写入频率，并同步已有子表的标签差异。** 目标端可追加：

   ```text
   interval=500ms&update-tags=true&fails-to=/data/migration/errors.log
   ```

   `interval` 是相应写入或结构操作后的等待，不是全任务严格限速；`update-tags` 只处理实际同步的子表标签，不改历史数据值。`fails-to` 的父目录要先建好并允许执行账户写入；任务结束后逐项检查错误文件、目标标签和数据，不能把“已记录错误”当成“已补齐数据”。

以上片段只说明参数组合，完整类型、默认值和方向限制见 [查询源参数](#query-source-options)、[查询源兼容参数](#query-source-compat-options) 与 [查询目标参数](#query-target-options)，操作步骤见 [TDengine 查询迁移](../04-migration-and-sync/01-query-migration.md)。`write-concurrency`、`fails-to` 等键虽然可以写在 `--from`，作用对象仍是目标写入或目标错误记录，不能按源端读取参数理解。

<Link id="tmq-sync-options" />

<TmqSyncParameters />

<Link id="backup-restore-options" />

<BackupRestoreParameters />

<Link id="query-transfer-options" />

<QueryTransferParameters />

<Link id="shared-advanced-options" />

<SharedAdvancedParameters />

<Link id="query-window-options" />

<QueryWindowParameters />

<Link id="kafka-read-options" />

<KafkaSourceParameters />

<Link id="pulsar-read-options" />

<PulsarSourceParameters />

<Link id="mqtt-read-options" />

<MqttSourceParameters />

<Link id="sparkplugb-read-options" />

<SparkplugbSourceParameters />

<Link id="historian-read-options" />

<HistorianSourceParameters />

<Link id="kinghistorian-read-options" />

<KinghistorianSourceParameters />

<Link id="pspace-read-options" />

<PspaceSourceParameters />

<Link id="opcua-connection-options" />

<OpcuaConnectionParameters />

<Link id="opcda-connection-options" />

<OpcdaConnectionParameters />

<Link id="opentsdb-read-options" />

<OpentsdbSourceParameters />

<Link id="influxdb-read-options" />

<InfluxdbSourceParameters />

<Link id="mongodb-read-options" />

<MongodbSourceParameters />

<Link id="csv-read-options" />

<CsvSourceParameters />

<Link id="mqtt-publish-options" />

<MqttSinkParameters />

<Link id="orc-read-options" />

<OrcSourceParameters />

<Link id="parquet-read-options" />

<ParquetSourceParameters />

<Link id="parquet-export-options" />

<ParquetSinkParameters />

<Link id="kafka-publish-options" />

<KafkaSinkParameters />

<Link id="mysql-read-options" />

<MysqlSourceParameters />

<Link id="oracle-read-options" />

<OracleSourceParameters />

<Link id="postgres-read-options" />

<PostgresSourceParameters />

<Link id="mssql-read-options" />

<MssqlSourceParameters />

<Link id="relational-query-options" />

<RelationalQueryParameters />

<Link id="pi-runtime-options" />

<PiRuntimeParameters />

<Link id="pi-model-options" />

<PiModelParameters />

<Link id="opc-runtime-options" />

<OpcRuntimeParameters />

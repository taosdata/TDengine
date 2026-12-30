---
slug: /data-ingest-and-delivery/publishing-and-export/flink-integration/
title: "Flink 联读"
description: "Flink 联读"
sidebar_label: Flink 联读
---

import PublishingSourcePreparation from '../_partials/_publishing-source-preparation.mdx';

# Flink 联读 {#flink-联读}

:::info

Flink 联读由独立作业读取 TDengine 数据，进行跨源关联或处理后输出，也可以写回 TDengine。它不在 taosX 任务调度范围内，验收在 Flink 作业和最终目标完成。

:::

Flink 和 TDengine Flink 连接器有独立的版本和依赖，部署时要核对实际交付的组合。

操作入口：Flink 的作业提交、SQL Client 和 Web UI；TDengine 数据和主题准备可在 taosExplorer 的“数据浏览器”或 taos CLI 中完成。这里不是 taosExplorer 的 taosX 数据发布任务入口。

读取和计算由 Flink 作业执行，不经过 taosX 任务调度；taosX 不负责 Flink 作业的启动、Checkpoint 或跨源 JOIN。

## 1. 确定读取方式与职责 {#确定读取方式与职责}

| 需求 | 对应方式 | 运维检查 |
| --- | --- | --- |
| 读取一段可查询数据 | Flink Source 查询读取。 | 查询范围、时间分片边界、时区和结果数量。 |
| 持续消费 TDengine 新数据 | Flink CDC Source 订阅。 | 主题、消费组、起点、Checkpoint 和 WAL 留存。 |
| 与其他来源关联后输出 | Flink Table SQL 或作业逻辑。 | 两侧连接器、字段类型、关联键、事件时间和输出结果。 |
| 写回 TDengine | Flink Sink。 | 目标结构、权限、重复处理和失败语义。 |

实际连接路径为 Flink 执行节点 → taosAdapter → taosd。使用 WebSocket/JDBC 时 `localhost` 指 Flink 所在的进程或容器，不是浏览器、JobManager 或数据库主机的统一代称。每个需要访问源的执行节点都要能连接配置的地址。

## 2. 部署前确认 {#部署前确认}

部署企业版 Source、CDC 和 Table Source 时，按 [Flink 连接器指南](../09-reference/09-flink-connector.md) 操作，并参考其中的共享说明和示例。生态章节中的 Flink 页面介绍 Sink 和 Table Sink，读取数据时仍要查企业版读取指南。

由 Flink 运维人员取得与所用 Flink、Java、TDengine 匹配的企业版连接器包和依赖，按 [Flink 连接器指南](../09-reference/09-flink-connector.md) 部署。指南的 Flink 前提为 v1.19.0 或以上，但不代表任意更高版本和所有连接器包都已经验证。连接器版本不是 taosX 版本，不要把二者机械对应。

TDengine 管理员提供只读或订阅身份，准备测试数据和主题。Flink 运维人员记录作业 ID、源 Topic、实际消费组、Checkpoint 目录和权限、目标输出和验收方法。应用开发方法和连接器参数按连接器指南核对。

按实际读取方式选择下表入口。完整示例、连接器版本、错误码和类型表以连接器指南及其共享说明为准。

| 任务 | 权威入口 |
| --- | --- |
| 查询按时间、标签、表名分片 | [Source 读取及分片](../09-reference/09-flink-connector.md#source) |
| 查询结果为普通行、批次或自定义类型 | [使用 Source 连接器](../09-reference/09-flink-connector.md#使用-source-连接器) |
| 持续读取与消费位点 | [CDC 数据订阅](../09-reference/09-flink-connector.md#cdc-数据订阅) |
| CDC 普通行、批次及自定义类型 | [使用 CDC 连接器](../09-reference/09-flink-connector.md#使用-cdc-连接器) |
| SQL 查询读入 | [Table Source 连接器](../09-reference/09-flink-connector.md#table-source-连接器) |
| SQL 持续订阅读入 | [Table CDC 连接器](../09-reference/09-flink-connector.md#table-cdc-连接器) |

## 3. 最小持续读取示例 {#最小持续读取示例}

先准备独立测试数据，不需要先创建 MQTT 或 Kafka 发布任务：

<PublishingSourcePreparation />

由有权限的 TDengine TSDB 管理员在 taosExplorer 的“数据浏览器”或 taos CLI 中创建专用查询主题：

```sql
CREATE TOPIC taosx_flink_topic AS
SELECT ts, value, site FROM taosx_out_demo.meters;
```

在已经加载匹配连接器的 Flink SQL Client 中执行下列示例，注意这不是在 taos CLI 中执行：

<!-- autocorrect-disable -->

```sql
SET 'execution.checkpointing.interval' = '10 s';

CREATE TABLE tdengine_test_source (
  ts TIMESTAMP(3),
  `value` DOUBLE,
  site STRING
) WITH (
  'connector' = 'tdengine-connector',
  'td.jdbc.mode' = 'cdc',
  'bootstrap.servers' = '<源taosAdapter主机>:6041',
  'user' = '<订阅用户>',
  'password' = '<订阅密码>',
  'topic' = 'taosx_flink_topic',
  'group.id' = 'taosx_flink_review',
  'auto.offset.reset' = 'earliest',
  'enable.auto.commit' = 'false'
);

SELECT ts, `value`, site FROM tdengine_test_source;
```

<!-- autocorrect-enable -->

示例按连接器指南的 Table CDC 入口组织；正式部署前要由 Flink 运维人员用实际交付包确认这些选项和类型映射。密码由受控配置方式提供，不要把真实凭据留在共享的 SQL 历史中。SQL Client 的显示模式和作业生命周期按所用 Flink 版本操作，不要把退出结果直接当成远端作业已经取消。

## 4. 验收读取及跨源关联 {#验收读取及跨源关联}

1. 在 Flink Web UI 找到实际作业，确认运行状态，并在 Checkpoints 页确认有持续成功的检查点，而不是只填写了间隔。
2. 在 TDengine 的 taosExplorer“数据浏览器”或 taos CLI 中写入一条新记录，带可识别的主时间戳和数值，并记录源查询结果。
3. 在 Flink SQL 结果中核对相同记录的时间、值和标签，随后再写一个新时间点确认持续读取。核对时明确 JDBC 和 Flink 时区，不能只看显示文本是否相同。
4. 需要和第二个数据源联读时，先独立验收该数据源，再由作业提供者交付关联 SQL；用一个已知关联键验证匹配、未匹配、迟到和重复输入的输出。TDengine 一侧读取成功不证明另一侧连接器和关联语义正确。
5. 输出写回数据库时，在最终目标按主键和时间窗口验收，不能只凭 Flink 输入计数判断完成。

## 5. 故障排查 {#故障排查}

| 症状 | 下一步 |
| --- | --- |
| 找不到连接器或选项不识别 | 查看 Flink 作业异常和加载的 JAR，核对包版本、重复依赖和这个包的参数参考；不修改 taosX 插件目录。 |
| TDengine 连接失败 | 从实际 TaskManager 主机或容器查 taosAdapter 地址、TLS、认证和权限。 |
| 已运行但没有旧数据 | 核对实际消费组位点、主题范围和起点，不要和 taosX 的默认值混用。 |
| 重启后重复或缺数据 | 查最近成功 Checkpoint、恢复所用状态、自动提交和源保留窗口。 |
| 读取正常但关联无结果 | 查两侧类型、关联键、事件时间和作业过滤，不要先重建 TDengine 主题。 |

借助 Flink Web UI 的失败异常和 TaskManager 日志定位作业问题；TDengine 侧再查对应的源订阅和服务日志。不要在 `SHOW XNODE TASKS` 中查找这个 Flink 作业。

其他任务、写入和运行问题见 [按症状排障](../08-operations/06-troubleshooting.md)。

## 6. 停止与恢复 {#停止与恢复}

:::warning

由 Flink 运维人员按既有 Stop、Savepoint、Cancel 和恢复流程操作，明确保存的位置和恢复参数。`enable.auto.commit=false` 时位点提交依赖检查点，要验证 Checkpoint 成功；开启自动提交可能使位点先于下游处理推进，不能用它绕过恢复设计。

:::

恢复时保留预期的消费组和 Flink 状态，先验证新数据和故障窗口，再恢复全量负载。需要故障演练时单独审批，不要通过停止 taosX 服务来测试 Flink Checkpoint。

## 7. 限制 {#限制}

示例仍要在现场验收，不能据此认定 Flink 链路或跨源关联已在实际版本组合中通过测试。至少一次处理、目标主键覆盖和下游幂等不是恰好一次事务；多源快照一致性、冲突处理和作业开发不属于 taosX 的产品能力。

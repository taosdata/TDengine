---
slug: /data-ingest-and-delivery/quick-start/kafka/
title: "从 Kafka 写入第一条数据"
description: "从 Kafka 写入第一条数据"
sidebar_label: Kafka 写入
---

import KafkaTestEnvironment from '../_partials/_kafka-test-environment.mdx';
import KafkaTargetPreparation from '../_partials/_kafka-target-preparation.mdx';
import KafkaFirstMessage from '../_partials/_kafka-first-message.mdx';
import KafkaSecondMessage from '../_partials/_kafka-second-message.mdx';

# 从 Kafka 写入第一条数据 {#从-kafka-写入第一条数据}

Kafka 接入读取指定主题的消息，完成解析和映射后写入 TDengine。本节的示例使用专用测试主题和两条温度消息：先验证首次写入，再确认持续消费；两次查询都符合预期后，再配置正式任务。

操作入口：taosExplorer → 数据写入；准备和验收 SQL 在目标集群的“数据浏览器”或 taos CLI 中执行。

实际读取 Kafka 的是 taosX，任务选择代理时则由对应的 taosX-Agent 读取。本节直接使用 taosX，需要 Kafka 主题读取权限、任务管理权限和目标库写入权限；数据库和超级表由有权限的 TDengine TSDB 管理员提前创建。

:::note

使用专用测试主题和新的消费者组，避免与现有采集任务分摊消息。配置页面中的样例只用于预览解析和映射，还需向 Kafka 实际发送消息。

:::

## 1. 前置条件 {#前置条件}

1. 确认 taosExplorer 可以访问，并能在目标集群执行 SQL。
2. 准备本次测试专用的 Kafka 主题，例如 `taosx_quickstart`，记下 Broker 地址和认证配置。实际读取主机必须能访问 Broker 返回的地址，仅初始连接地址可达还不够。没有现成 Kafka 时，可按下面的可选步骤准备测试环境。
3. 创建目标库和超级表，并确认至少一个 Xnode 在线：

<KafkaTargetPreparation />

需要代理时，先按 [Agent 部署与维护](../07-deployment-and-security/03-agent-deployment.md) 让 taosX-Agent 上线，再从代理主机检查 Kafka 连通性。本节可选 Docker 环境使用回环地址，不能直接套用于远程代理。

<!-- autocorrect-disable -->

### 1.1 用 Docker 准备测试 Kafka（可选） {#用-docker-准备测试-kafka可选}

<!-- autocorrect-enable -->

<KafkaTestEnvironment />

## 2. 最小配置与启动 {#最小配置与启动}

在 **数据写入** 页面点击 **创建新任务**，依次完成以下设置：

1. 名称填写 `quickstart_kafka`，类型选择 **Kafka**，目标数据库选择 `taosx_quickstart`。
2. 填写实际的 **bootstrap-server**。taosX 和上述 Docker 环境在同一台主机时，在这里填写 `localhost:19092`。如果 Kafka 要求 SASL 或 SSL，按 Kafka 管理员提供的配置填写，不能为了通过检查而关闭源端认证。
3. 主题填写 `taosx_quickstart`，客户端 ID 填写 `quickstart_client_01`，消费者组填写本次测试专用的新名称，例如 `quickstart_kafka_01`，**Offset** 显式选择 `Earliest`。点击 **检查连通性**。
4. 在 **Payload 转换** 的消息体中填入下列样例。`ts` 使用毫秒时间戳，必须落在目标库保留期内；修改时同步替换后续两条消息和查询，并保持第二条比第一条晚 `1000` 毫秒。样例配置完成后，还要在第 7 步实际发送消息。

```json
{"device":"d001","ts":1795132800000,"temperature":23.5}
```

5. 选择 `json`，查看解析预览，确认得到 `device`、`ts`、`temperature` 三列，再选择目标超级表 `temperatures`。解析成功前，选表控件可能不可用。本例不增加提取、拆分或过滤规则，子表名称模板填写 `t_{device}`。`ts` 按毫秒映射到时间戳列，`temperature` 映射到同名 `DOUBLE` 列，`device` 映射到同名标签。映射预览应得到 `t_d001`、`23.5` 和 `d001`；配置完成后的截图见 [Kafka 接入指南](../03-data-ingestion/04-messages/01-kafka.md#kafka-parse-map)。
6. 点击 **提交**，回到列表确认任务已经启动；如果尚未启动，选中这个任务手动启动。
7. 向测试 Topic 实际发送消息。Docker 练习使用下列命令；现有 Kafka 使用已获授权的生产者和对应的认证配置。

<KafkaFirstMessage />

## 3. 本例必须明确的配置 {#本例必须明确的配置}

本节的示例显式选择 `Earliest`，并使用新的消费者组，避免已有组位置影响首次读取。Kafka 地址、主题、认证、目标库及映射都应与实际环境一致，不依赖未核对的高级选项默认值。

`1795132800000` 对应 UTC `2026-11-20T00:00:00Z`。调整测试时间时，消息、映射预览和查询条件使用同一组毫秒时间戳。完整连接和认证说明参阅 [Kafka](../03-data-ingestion/04-messages/01-kafka.md)。

显式填写的客户端 ID 和消费者组名原样保存，不强制追加前缀或任务标识。排查分区分配时仍使用任务实际保存的组名，按 [消费组位置与 Lag](../08-operations/03-logs-and-performance.md#kafka-consumer-group) 查询；客户端 ID 不决定组内分区分配。

## 4. 验收 {#验收}

在 taosExplorer 的“数据浏览器”或 taos CLI 中执行：

```sql
SELECT ts, temperature, device
FROM taosx_quickstart.t_d001
WHERE ts = 1795132800000;
```

预期返回一行：`temperature` 为 `23.5`，标签 `device` 为 `d001`，时间戳对应测试消息。taos CLI 可能按所在主机的时区显示时间，用毫秒时间戳条件核对同一时刻。

:::tip

再发送一条时间戳增加 1000 毫秒、温度改为 `24.5` 的消息，确认第二行可以查到。用这两条消息验证首次写入和持续消费。重复发送相同时间戳的消息时，目标行数不一定增加，只看行数不能判断消息是否收到。

:::

<KafkaSecondMessage />

在 taosExplorer 的“数据浏览器”或 taos CLI 中按两个测试时间戳查询，预期返回两行，温度分别为 `23.5`、`24.5`，标签都是 `d001`：

```sql
SELECT ts, temperature, device
FROM taosx_quickstart.t_d001
WHERE ts IN (1795132800000, 1795132801000)
ORDER BY ts;
```

第二条消息写入成功后，本节验收完成。任一查询不符合预期，先按 [首次接入无数据](05-no-data.md) 定位。完整配置和限制见 [Kafka](../03-data-ingestion/04-messages/01-kafka.md)；停止与恢复见 [重启、断点与存储转发](../08-operations/04-restart-and-recovery.md)，其他症状见 [按症状排障](../08-operations/06-troubleshooting.md)。

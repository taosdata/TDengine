---
slug: /data-ingest-and-delivery/quick-start/kafka/
title: "Write your first record from Kafka"
description: "Write your first record from Kafka"
sidebar_label: Kafka ingestion
---

import KafkaTestEnvironment from '../_partials/_kafka-test-environment.mdx';
import KafkaTargetPreparation from '../_partials/_kafka-target-preparation.mdx';
import KafkaFirstMessage from '../_partials/_kafka-first-message.mdx';
import KafkaSecondMessage from '../_partials/_kafka-second-message.mdx';

# Write your first record from Kafka {#write-your-first-record-from-kafka}

Kafka ingestion reads messages from specified topics, parses and maps them, and writes them to TDengine. This example uses a dedicated test topic and two temperature messages: first verify the initial write, then confirm continuous consumption. Configure a production task only after both queries return the expected results.

Where to operate: taosExplorer → Data Ingestion. Run preparation and verification SQL in the target cluster's Data Browser or taos CLI.

taosX actually reads Kafka, or the selected taosX-Agent does so when the task uses a proxy. This section uses taosX directly and requires Kafka topic read permissions, task management permissions, and target database write permissions. An authorized TDengine TSDB administrator creates the database and supertable in advance.

:::note

Use a dedicated test topic and a new consumer group to avoid sharing messages with existing collection tasks. Samples on the configuration page only preview parsing and mapping. Messages must also be sent to Kafka.

:::

## 1. Prerequisites {#prerequisites}

1. Confirm that taosExplorer is accessible and SQL can be executed on the target cluster.
2. Prepare a dedicated Kafka topic for this test, such as `taosx_quickstart`, and record the broker addresses and authentication settings. The actual reading host must be able to reach the addresses returned by the brokers; reaching only the initial connection address is not enough. If Kafka is not already available, use the optional test environment setup below.
3. Create the target database and supertable, and confirm that at least one Xnode is online:

<KafkaTargetPreparation />

If a proxy is needed, first bring taosX-Agent online following [Agent deployment and maintenance](../07-deployment-and-security/03-agent-deployment.md), then check Kafka connectivity from the proxy host. The optional Docker environment in this section uses loopback addresses and cannot be used unchanged with a remote proxy.

<!-- autocorrect-disable -->

### 1.1 Prepare a test Kafka environment with Docker (optional) {#prepare-a-test-kafka-environment-with-docker-optional}

<!-- autocorrect-enable -->

<KafkaTestEnvironment />

## 2. Minimal configuration and startup {#minimal-configuration-and-startup}

On the **Data Ingestion** page, click **Create New Task** and configure the following in order:

1. Set the name to `quickstart_kafka`, select **Kafka** as the type, and select `taosx_quickstart` as the target database.
2. Enter the actual **bootstrap-server**. If taosX runs on the same host as the Docker environment above, enter `localhost:19092`. If Kafka requires SASL or SSL, use the settings provided by the Kafka administrator. Do not disable source authentication to pass the check.
3. Set the topic to `taosx_quickstart`, client ID to `quickstart_client_01`, and consumer group to a new name dedicated to this test, such as `quickstart_kafka_01`. Explicitly select `Earliest` for **Offset**. Click **Check Connectivity**.
4. Enter the following sample as the message body in **Payload Transformation**. `ts` is a millisecond timestamp and must fall within target database retention. If changing it, also update both messages and the queries below, keeping the second message `1000` milliseconds later than the first. After configuring the sample, send the actual message in step 7.

```json
{"device":"d001","ts":1795132800000,"temperature":23.5}
```

5. Select `json` and check that the parsing preview produces `device`, `ts`, and `temperature`, then select target supertable `temperatures`. The table selector may be unavailable until parsing succeeds. Do not add extraction, splitting, or filtering rules in this example. Set the child table name template to `t_{device}`. Map `ts` to the timestamp column in milliseconds, `temperature` to the `DOUBLE` column of the same name, and `device` to the tag of the same name. The mapping preview should show `t_d001`, `23.5`, and `d001`. For a screenshot of the completed configuration, see the [Kafka ingestion guide](../03-data-ingestion/04-messages/01-kafka.md#kafka-parse-map).
6. Click **Submit**, return to the list, and confirm that the task has started. If not, select this task and start it manually.
7. Send an actual message to the test topic. Use the command below for the Docker exercise. For existing Kafka, use an authorized producer with the corresponding authentication settings.

<KafkaFirstMessage />

## 3. Configuration that must be explicit in this example {#configuration-that-must-be-explicit-in-this-example}

This example explicitly selects `Earliest` and uses a new consumer group so that existing group positions do not affect the first read. Kafka addresses, topic, authentication, target database, and mapping must match the actual environment. Do not rely on unchecked advanced-option defaults.

`1795132800000` corresponds to UTC `2026-11-20T00:00:00Z`. If changing the test time, use the same millisecond timestamps in messages, mapping previews, and query conditions. For complete connection and authentication instructions, see [Kafka](../03-data-ingestion/04-messages/01-kafka.md).

Explicit client IDs and consumer group names are saved unchanged; no prefix or task identifier is forcibly appended. When troubleshooting partition assignment, still use the group name actually saved for the task and query it as described in [Consumer group positions and lag](../08-operations/03-logs-and-performance.md#kafka-consumer-group). Client IDs do not determine partition assignment within a group.

## 4. Verification {#verification}

Run in the taosExplorer Data Browser or taos CLI:

```sql
SELECT ts, temperature, device
FROM taosx_quickstart.t_d001
WHERE ts = 1795132800000;
```

Expect one row: `temperature` is `23.5`, tag `device` is `d001`, and the timestamp matches the test message. taos CLI may display time in its host's time zone. Use the millisecond timestamp condition to check the same instant.

:::tip

Send another message with a timestamp 1000 milliseconds later and temperature `24.5`, and confirm that the second row can be queried. These two messages verify the initial write and continuous consumption. Resending a message with the same timestamp does not necessarily increase the target row count. Row count alone cannot determine whether a message was received.

:::

<KafkaSecondMessage />

Query both test timestamps in the taosExplorer Data Browser or taos CLI. Expect two rows with temperatures `23.5` and `24.5`, both tagged `d001`:

```sql
SELECT ts, temperature, device
FROM taosx_quickstart.t_d001
WHERE ts IN (1795132800000, 1795132801000)
ORDER BY ts;
```

Verification is complete when the second message is written successfully. If either query differs from expectations, start with [No data on first ingestion](05-no-data.md). For full configuration and limitations, see [Kafka](../03-data-ingestion/04-messages/01-kafka.md). For stopping and recovery, see [Restarts, checkpoints, and store-and-forward](../08-operations/04-restart-and-recovery.md). For other symptoms, see [Troubleshooting by symptom](../08-operations/06-troubleshooting.md).

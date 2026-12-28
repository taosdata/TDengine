---
sidebar_label: Native 订阅
title: Native 订阅
description: 通过连接器 API 创建消费者并订阅主题
toc_max_heading_level: 4
---

TDengine 提供了类似于消息队列产品的数据订阅和消费接口。在许多场景中，采用 TDengine 的时序大数据平台，无须再集成消息队列产品，从而简化应用程序设计并降低运维成本。主题管理等基础知识请参阅 [数据订阅](./index.md)；详细 API 请参阅 [数据订阅编程接口](../10-developer-guide/07-subscription-api.md)。

## 创建主题

如下 SQL 将创建一个名为 `topic_meters` 的订阅。使用该订阅所获取的消息中的每条记录都由查询语句 `SELECT ts, current, voltage, phase, groupid, location FROM meters` 所选择的列组成。

```sql
CREATE TOPIC IF NOT EXISTS topic_meters
  AS
    SELECT
      ts,
      current,
      voltage,
      phase,
      groupid,
      location
    FROM meters;
```

## 连续查询主题消费

连续查询（CQ）主题使用相同的 consumer API 消费，但消费位置按查询级精度的时间戳解释，不读取 WAL。完整语法和窗口规则见 [连续查询订阅](./04-continuous-query.md)。

- 创建 CQ 主题时使用 `OPTIONS` 指定 `type('cq')`、`start`、`interval` 和必填的 `delay`，可选指定 `end`，详见 [创建连续查询主题](./04-continuous-query.md#创建连续查询主题)。
- 每个 CQ Topic 只有一个逻辑分区，`tmq_get_vgroup_id` 返回 `0`，assignment 只有 `vgId = 0` 一项；`tmq_get_vgroup_offset` 返回结果所属窗口的 `_cqstart`，不是批次序号。
- `tmq_offset_seek`、`tmq_commit_offset_sync` 和 `tmq_commit_offset_async` 使用查询级精度（`ms`、`us`、`ns`）的时间戳，只接受大于 0 的值。CQ 沿用普通 Topic 的 seek 和提交交互：seek 不自动提交，旧结果仍可显式提交，提交旧结果可以回退已提交位置但不改变当前读取位置。
- CQ 只在完整窗口全部返回并成功后产生整窗可提交进度；提交未完成窗口的批次结果时只保存该结果关联的此前合法进度。重建 consumer 后从 mnode 保存的最终时间位置恢复，恢复时不加 1；未提交窗口可能再次消费，已完成窗口不会自动回查迟到数据。
- `tmq_consumer_poll` 返回 `NULL` 时，立即通过 `taos_errno(NULL)` 判断本次状态：`0` 表示普通等待或超时，实际错误码表示执行失败，`TSDB_CODE_TMQ_CQ_COMPLETE`（`0x8000401E`）表示当前有效订阅集合非空且全部 Topic 已完成。
- `SHOW CONSUMERS` 和 `SHOW SUBSCRIPTIONS` 支持查看 CQ 消费者和订阅；`SHOW SUBSCRIPTIONS` 中 `vgroup_id` 为 `0`，`offset` 格式为 `cq:<时间戳>(<ms|us|ns>)`。
- 同一 consumer 的有效订阅集合不能同时包含 CQ Topic 和普通 Topic，混合订阅会返回 `TSDB_CODE_TMQ_CQ_MIXED_SUBSCRIPTION`。`auto.offset.reset` 不覆盖 CQ 的保存位置或 `start`。

需要批量修改 CQ Topic 的恢复位置时，使用 [SEEK TOPIC](./04-continuous-query.md#通过-sql-设置消费位置seek-topic)，并先停止消费者、等提交排空，再重建 consumer 并重新初始化。

## 创建消费者

TDengine 消费者的概念与 Kafka 类似，消费者通过订阅主题来接收数据流。消费者可以配置多种参数，如连接方式、服务器地址、自动提交 Offset、自动重连、数据传输压缩等，以适应不同的数据处理需求。创建消费者的常用参数包括：

- `td.connect.ip`：服务端的 FQDN。
- `td.connect.user`：用户名。
- `td.connect.pass`：密码。
- `td.connect.token`：Token。
- `td.connect.port`：服务端的端口号。
- `group.id`：消费组 ID，同一消费组共享消费进度。
- `client.id`：客户端 ID。
- `auto.offset.reset`：消费组订阅的初始位置（默认 `latest`）。
- `enable.auto.commit`：是否启用消费位点自动提交（默认开启）。
- `auto.commit.interval.ms`：自动提交消费位点的时间间隔（默认 `5000`）。
- `msg.with.table.name`：是否允许从消息中解析表名。
- `enable.replay`：是否开启数据回放功能。
- `session.timeout.ms`：消费者心跳丢失后的超时时间（默认 `45000`，自 `v3.4.3.6` 起；此前默认 `12000`）。
- `max.poll.interval.ms`：消费者拉取数据间隔的最长时间（默认 `300000`）。
- `fetch.max.wait.ms`：服务端单次返回数据的最大耗时（默认 `1000`）。
- `min.poll.rows`：服务端单次返回数据的最小条数（默认 `4096`）。

高级参数（`tmq_conf_new` 默认均为关闭，详见 [数据订阅编程接口](../10-developer-guide/07-subscription-api.md)）：

- `enable.wal.marker`：提交位点时是否向 mnode 发送 WAL marker（boolean，默认 `false`）。
- `msg.enable.batchmeta`：是否启用批量元数据返回（非 `0` 开启；默认关闭）。Java WebSocket 侧属性名为 `enable_batch_meta`。

完整参数与各语言示例见 [数据订阅编程接口](../10-developer-guide/07-subscription-api.md)。

## 订阅消费数据

消费者订阅主题后，可以开始接收并处理这些主题中的消息。典型流程如下：

- 订阅数据：调用订阅接口，指定主题列表（名称），支持同时订阅多个主题。
- 拉取数据：调用 poll 类接口，每次调用获取一条消息；一条消息中可能包含多条记录。
- 解析结果：按各语言连接器约定解析消息字段；字段名和数据类型与主题定义的列一一对应。

## 指定订阅的 Offset

消费者可以指定从特定 Offset 开始读取分区中的消息，从而重读消息或跳过已处理的消息。连续查询主题的 Offset 是查询级精度的时间戳而非 WAL 位置，使用 `tmq_offset_seek` 定位后不会自动提交，详见 [Seek、提交与恢复](./04-continuous-query.md#seek提交与恢复)。

## 提交 Offset

当消费者读取并处理完消息后，可以提交 Offset，表示已经成功处理到该 Offset。Offset 提交可以是自动的（根据配置定期提交）或手动的（由应用程序控制何时提交）。连续查询主题按完整窗口推进可提交进度，`tmq_commit_sync(consumer, NULL)` 提交当前可提交进度；尚无进展时成功跳过。连续查询的 `NULL` 返回、完成信号和恢复规则见 [消费窗口与完成状态](./04-continuous-query.md#消费窗口与完成状态)。

## 取消订阅和关闭消费

消费者可以取消对主题的订阅，停止接收消息。当消费者不再需要时，应关闭消费者实例，以释放资源并断开与 TDengine 服务器的连接。连续查询主题关闭或取消订阅后保留已提交的同组进度，新 consumer 从服务端保存位置恢复；同一句柄重新订阅也会建立新的订阅归属并重新读取保存位置。

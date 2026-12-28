---
sidebar_label: Native Subscription
title: Native Subscription
description: Create consumers and subscribe to topics through connector APIs
toc_max_heading_level: 4
---

TDengine TSDB provides data subscription and consumption interfaces similar to those of message queue systems. In many scenarios, using TDengine TSDB as the time-series data platform eliminates the need to integrate an additional message queue, thereby simplifying application design and reducing operational costs.

For fundamental concepts such as topic management, see [Data Subscription](./index.md). For detailed API usage, see [Data Subscription API](../10-developer-guide/07-subscription-api.md).

## Create a Topic

The following SQL statement creates a subscription named `topic_meters`. Each record retrieved from this subscription will contain the columns selected by the query `SELECT ts, current, voltage, phase, groupid, location FROM meters`.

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

## Consume Continuous Query Topics

Continuous query (CQ) topics use the same consumer APIs, but consumption positions are timestamps in the query-level precision and do not read WAL. See [Continuous Query Subscription](./04-continuous-query.md) for the full syntax and window rules.

- Create a CQ topic with `OPTIONS` specifying `type('cq')`, `start`, `interval`, and the required `delay`; `end` is optional. See [Create a Continuous Query Topic](./04-continuous-query.md#create-a-continuous-query-topic).
- Each CQ topic has a single logical partition. `tmq_get_vgroup_id` returns `0`, and the assignment contains only the `vgId = 0` entry. `tmq_get_vgroup_offset` returns the `_cqstart` of the result’s window, not a batch sequence number.
- `tmq_offset_seek`, `tmq_commit_offset_sync`, and `tmq_commit_offset_async` use query-level precision (`ms`, `us`, or `ns`) timestamps and accept only values greater than 0. CQ follows ordinary topic seek and commit semantics: seek does not commit automatically, old results can still be committed explicitly, and committing an old result can move the committed position backward without changing the current read position.
- CQ produces committable progress for a complete window only after all results of that window are returned and the window succeeds. Committing a batch result from an incomplete window saves only the previously valid progress associated with that result. A recreated consumer recovers from the final timestamp saved in mnode without adding 1; an uncommitted window may be consumed again, and completed windows are not automatically backfilled with late data.
- When `tmq_consumer_poll` returns `NULL`, call `taos_errno(NULL)` immediately to determine the status: `0` means normal waiting or timeout, an actual error code means execution failure, and `TSDB_CODE_TMQ_CQ_COMPLETE` (`0x8000401E`) means the effective subscription set is non-empty and all its topics are complete.
- `SHOW CONSUMERS` and `SHOW SUBSCRIPTIONS` display CQ consumers and subscriptions. In `SHOW SUBSCRIPTIONS`, `vgroup_id` is `0` and `offset` has the form `cq:<timestamp>(<ms|us|ns>)`.
- A single consumer’s effective subscription set cannot mix CQ topics and ordinary topics; mixing them returns `TSDB_CODE_TMQ_CQ_MIXED_SUBSCRIPTION`. `auto.offset.reset` does not override a CQ saved position or `start`.

To update the recovery position of a CQ topic in batch, use [SEEK TOPIC](./04-continuous-query.md#set-the-consumption-position-with-sql-seek-topic). Stop consumers and drain commits first, then recreate and re-initialize the consumer.

## Create a Consumer

The concept of a consumer in TDengine TSDB is similar to Kafka: consumers receive data streams by subscribing to topics. Consumers can be configured with various parameters, such as connection method, server address, auto-commit offsets, auto-reconnect, and data compression.

The key parameters for creating a consumer include:

- `td.connect.ip`: FQDN of the server.
- `td.connect.user`: Username.
- `td.connect.pass`: Password.
- `td.connect.token`: Token.
- `td.connect.port`: Server port.
- `group.id`: Consumer group ID; members of the same group share consumption progress.
- `client.id`: Client ID.
- `auto.offset.reset`: Initial position for the group’s subscription (default: `latest`).
- `enable.auto.commit`: Whether to enable automatic offset commits (default: enabled).
- `auto.commit.interval.ms`: Interval for automatically committing offsets (default: `5000`).
- `msg.with.table.name`: Whether to parse the table name from messages.
- `enable.replay`: Whether to enable data replay.
- `session.timeout.ms`: Timeout after missed consumer heartbeats (default: `45000` since v3.4.3.6; previously `12000`).
- `max.poll.interval.ms`: Maximum interval between consumer polls (default: `300000`).
- `fetch.max.wait.ms`: Maximum server wait time for a single fetch response (default: `1000`).
- `min.poll.rows`: Minimum number of rows returned per server fetch (default: `4096`).

Advanced parameters (disabled by default in `tmq_conf_new`; see [Data Subscription API](../10-developer-guide/07-subscription-api.md)):

- `enable.wal.marker`: Whether to send a WAL marker to the mnode when committing an offset (Boolean; default: `false`).
- `msg.enable.batchmeta`: Whether to return metadata in batches (enabled by a nonzero value; disabled by default). The Java WebSocket property is named `enable_batch_meta`.

For the complete parameter list and language-specific examples, see [Data Subscription API](../10-developer-guide/07-subscription-api.md).

## Subscribe and Consume Data

After a consumer subscribes to one or more topics, it can begin receiving and processing messages from those topics.

The typical workflow is as follows:

- Subscribe to data: Call the subscribe function and specify the list of topic names to subscribe to. Multiple topics can be subscribed to simultaneously.
- Pull data: Call the poll function. Each call retrieves one message, which may contain multiple records.
- Process results: Parse message fields according to the conventions of the connector in use. Field names and data types correspond one-to-one with the columns defined by the topic query.

## Specify a Subscription Offset

A consumer can specify an offset to start reading messages from a particular position within a partition. This allows the consumer to re-read previously processed messages or skip those that have already been handled. A continuous query topic’s offset is a timestamp in the query-level precision rather than a WAL position. Positioning with `tmq_offset_seek` does not commit automatically. See [Seek, Commit, and Recovery](./04-continuous-query.md#seek-commit-and-recovery).

## Commit an Offset

After a consumer has successfully read and processed messages, it can commit the offset to record its progress. A committed offset indicates that all messages up to that position have been processed successfully. Offset commits can be performed either automatically (at regular intervals based on configuration) or manually (controlled by the application). A continuous query topic advances committable progress by complete window; `tmq_commit_sync(consumer, NULL)` commits the currently committable progress and succeeds as a no-op when there is no new progress. See [Consumption Windows and Completion](./04-continuous-query.md#consumption-windows-and-completion) for CQ `NULL` returns, completion signals, and recovery.

## Unsubscribe and Close the Consumer

A consumer can unsubscribe from topics to stop receiving messages. When a consumer is no longer needed, it should be closed to release resources and disconnect from the TDengine TSDB server. For a continuous query topic, closing or unsubscribing preserves the committed progress of the group, and a new consumer recovers from the server-saved position. Re-subscribing with the same handle also creates a new subscription ownership and reads the saved position again.

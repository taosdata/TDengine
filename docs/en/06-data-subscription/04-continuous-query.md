---
sidebar_label: Continuous Query Subscription
title: Continuous Query Subscription
description: Create continuous query topics, consume query results by time window, and manage consumption positions
toc_max_heading_level: 4
---

A continuous query (CQ) topic is driven by `tmq_consumer_poll`. It repeatedly executes the query defined at creation time over time windows, and can subscribe to data from normal tables, supertables, virtual tables, and query or subquery results supported by the query engine. CQ does not read the subscription WAL; each window is still executed through the normal query path.

Continuous query subscription is supported in the baseline of Native/TMQ clients and the server that support CQ. Connectors that have not yet implemented CQ report an unsupported error instead of falling back to ordinary WAL consumption or interpreting CQ time positions as WAL offsets.

## Create a Continuous Query Topic

A continuous query topic must use `OPTIONS` to specify `type('cq')`, `start`, `interval`, and `delay`; `end` is optional:

```sql
CREATE TOPIC IF NOT EXISTS cq_meter_detail
  OPTIONS (
    type('cq'),
    start(1640966400000),
    end(1640966460000),
    interval(10s),
    delay(2)
  )
  AS
    SELECT
      ts,
      current,
      voltage
    FROM power.meters
    WHERE ts >= _cqstart AND ts < _cqend;
```

`start` and `end` accept millisecond integer timestamps or string timestamps, and `delay` is specified in seconds. The options are described below:

| Option | Required | Description |
| --- | --- | --- |
| `type` | Yes | Only `'cq'` is supported; the value is case-insensitive. Ordinary topics cannot use `OPTIONS`. |
| `start` | Yes | Initial consumption start; must be greater than 0. Accepts a millisecond integer or a string timestamp. |
| `end` | No | Exclusive upper bound; when specified, must be strictly greater than `start`, and the endpoint is excluded. |
| `interval` | Yes | Positive window span; supports the same ranges and units as `INTERVAL`. |
| `delay` | Yes | Non-negative integer seconds. `0` is allowed explicitly. There is no default value; omitting it causes creation to fail. |

Integer `start` and `end` values are always interpreted as milliseconds, `delay` as seconds, and `interval` in its own unit. Before they participate in window, seek, commit, recovery, and SHOW calculations, they are converted to the query-level time precision (`ms`, `us`, or `ns`) parsed from the original query. Conversion overflow, invalid values, or an `interval` that is not greater than 0 after conversion causes creation to fail.

A string timestamp is parsed in the session time zone at Topic creation time; an explicit time zone offset takes precedence. The parsed result is fixed as an absolute time in the Topic definition. Changing the time zone of a consumer connection, restarting a consumer, or recovering consumption does not reinterpret `start` and `end`.

### Query and Window Pseudo-Columns

The query after `AS` retains its original filtering, aggregation, sorting, `LIMIT`, and subquery semantics. CQ only binds `_cqstart` and `_cqend` to the current window bounds. It does not add a time condition automatically, rewrite `AND` or `OR`, or move an outer window condition into a subquery. Using an explicit left-closed, right-open condition in the query is recommended:

```sql
WHERE ts >= _cqstart AND ts < _cqend
```

Using only one pseudo-column is allowed, and using neither is also allowed. A query with a one-sided condition, an `OR` condition, or no pseudo-columns can return data outside the window and can return the same rows in multiple windows. Aggregation results in different windows are independent; the same `_wstart` can be returned in different windows, and the client does not merge results across windows.

Topic creation also fixes the database and table source bindings referenced by the query, as well as the creation session time zone used to parse time literals and calendar windows. If a source object is dropped or recreated with the same name, the original query does not silently switch to the replacement; it reports a query error.

A single consumer’s effective subscription set cannot contain both continuous query topics and ordinary topics. Mixing them returns `TSDB_CODE_TMQ_CQ_MIXED_SUBSCRIPTION`. To consume both types, use separate consumers or consumer groups.

## Consumption Windows and Completion

For each CQ topic, the window upper bound `L` is calculated from the client system time when `tmq_consumer_poll` is called:

```text
with end:    L = min(end, now - delay)
without end: L = now - delay
_cqstart = B + N * interval
_cqend = min(_cqstart + interval, L)
```

Here `B` is the running start: `start` on the first run without saved progress, the server-saved position on recovery, or the target time after a successful seek. `N` starts from `0`. Windows are left-closed and right-open `[_cqstart, _cqend)`; using this condition explicitly in user SQL is recommended. A window can be truncated to `L` when less than a full `interval` remains; it does not wait for a full window.

The system time `now` is sampled at poll entry and again when the call wakes from waiting or prepares a new window; it is not advanced merely because consumption data advances. If no window is currently in progress and `L <= current start`, the Topic waits and does not execute an empty or reverse interval. The bounds of a query that has already started remain fixed. Subsequent polls continue the same query or current batch, and a timeout does not cancel the query or restart it from the beginning.

Only after all results of the current window are returned and the window succeeds does its `_cqend` become committable progress:

- Multiple batches are returned in order; the next window is not entered until the current window finishes.
- A successful empty query also completes its window and can save progress through `tmq_commit_sync(consumer, NULL)` or auto-commit.
- Committing a batch result from an incomplete window saves only the previously valid progress associated with that result; when there is no associated progress, the commit succeeds as a no-op and does not commit the endpoint of the incomplete window.
- On a normal wait or poll timeout, `tmq_consumer_poll` returns `NULL` and `taos_errno(NULL)` is `0`; on execution failure, it returns the actual error code.
- A topic with `end` completes after its last window finishes successfully, after a successful seek to `end`, or after recovery returns a saved position greater than or equal to `end`. A topic without `end` never completes merely because it temporarily reaches the current upper bound.

When the current effective subscription set is non-empty and all its topics are complete, subsequent `tmq_consumer_poll` calls return `NULL` and `taos_errno(NULL)` returns `TSDB_CODE_TMQ_CQ_COMPLETE` (`0x8000401E`). Read `taos_errno(NULL)` immediately after every `NULL` to distinguish normal waiting (`0`), execution errors, and overall completion. Completion does not mean the latest progress has been committed successfully.

## Seek, Commit, and Recovery

A CQ topic exposes a single logical partition whose `vgId` is always `0`. `tmq_get_topic_assignment` returns only this entry; its `begin` is `1`, its `end` is the configured `end` absolute time when present and `INT64_MAX` otherwise, and `currentOffset` is the current read position. `tmq_get_vgroup_id(msg)` returns `0`, and `tmq_get_vgroup_offset(msg)` returns the `_cqstart` of the window that owns the result. The latter is not a batch sequence number and cannot be incremented to derive a later window.

`tmq_offset_seek`, `tmq_commit_offset_sync`, and `tmq_commit_offset_async` use timestamps in the query-level precision:

- Only timestamps greater than 0 and within the representable range are accepted; `0` and negative values are invalid.
- `tmq_offset_seek` immediately changes the current read position but does not commit automatically. A target earlier than `start` is allowed; a target equal to `end` completes the topic immediately; a target greater than `end` returns an out-of-range error.
- After a successful seek, unreturned batches of the old query are no longer returned, while already delivered results can still be explicitly committed. Committing an old result can move the committed position backward but does not change the current read position.
- `tmq_commit_sync(consumer, NULL)` commits the currently committable progress of each topic. When the consumer has no committable progress, it succeeds as a no-op and does not write new progress. Auto-commit follows the same rule.
- `tmq_commit_offset_sync/async` commits an explicit recovery position specified by the caller without moving the current read position. When `end` is configured, the valid range is `[1, end]`.
- An explicit numeric commit can save a position before or after the current read position and can overwrite a previously saved position for the same group. When a controlled final value is required, call commits sequentially and wait for each confirmation.

When a consumer is recreated for the same group, it recovers from the final timestamp saved in mnode as the new running start, without adding `1`. If the last complete window was delivered but not committed successfully, that window may be consumed again after recreation. Late data and modifications in completed windows are not queried automatically; use an explicit seek when re-reading is required. If no saved record exists, `tmq_committed` returns `TSDB_CODE_TMQ_NO_COMMITTED` and does not report `start` or the current read position as committed progress.

For example, if a consumer successfully commits the millisecond position `1640966430000` and then closes, recreating the consumer for the same topic and group and subscribing again starts the next window at `1640966430000`, without adding `1`. If that window was delivered but not committed, it may be received again after recreation. Use a successful seek or an explicit commit to control the recovery position when skipping or re-reading is required.

### Set the Consumption Position with SQL (SEEK TOPIC)

```sql
SEEK TOPIC cq_meter_detail OFFSET 1640966400000;
```

`SEEK TOPIC` applies only to CQ topics. `OFFSET time` accepts the same input types as `start()`: a millisecond integer greater than 0 or a string timestamp, which is converted to and saved in the topic’s query-level precision. String time zones follow the same rules as `start()`. The SQL can set a position earlier than `start`, later than the current upper bound, or greater than or equal to `end`; it is not restricted by the configured `end`.

`SEEK TOPIC` has no consumer group parameter. It targets all existing valid consumer groups of the current topic instance that are effective when the SQL is applied in mnode, including groups that have not committed a position yet. If no valid consumer group exists, it returns an error; it does not create a virtual consumer group or modify the default `start`. Consumer groups created after the SQL is applied are not affected and still initialize from the configured `start`. The statement only changes the recovery position saved in mnode. It does not change the topic’s `start`, `end`, `interval`, `delay`, or query definition, and it does not cancel existing queries, switch their local windows, clear query failure state, or trigger consumption queries. A consumer that has already initialized under an existing ownership does not switch its local read position immediately. For a valid subscription that has not yet completed its first position initialization, the value it initializes with follows the server order of the position read and the SQL save in mnode: if the read is processed after the SQL save, the consumer can use the new position directly without resubscribing. A new subscription ownership that re-initializes uses the position saved at that time.

To change the consumption position, perform the following steps in order:

1. Stop all affected consumers of the topic. Closing the consumer is the standard path; unsubscribing can be performed before closing.
2. Confirm that auto-commit, manual commit, close-time commit, and in-flight commits have finished, so old consumers will not issue further valid commits. Pausing polls alone is not sufficient.
3. Run `SEEK TOPIC` and wait for a successful persistent response.
4. Recreate the consumer and subscribe again, re-initialize the saved position from mnode, and then resume polling. Re-subscribing with the same handle also creates a new ownership and reads the saved position.

If consumers are not stopped first, a commit arriving from an old consumer after the SQL can still overwrite the setting, including moving the position backward. Close old consumers before running the SQL. Do not run the SQL and then close an old consumer in a way that lets its close-time commit overwrite the target. If the SQL response is lost, keep consumers stopped, confirm there are no other administrative writes, and safely retry the same value until it is confirmed. Do not use the local commit cache as proof that the position was saved.

### View Consumers and Subscriptions

```sql
SHOW CONSUMERS;
SHOW SUBSCRIPTIONS;
```

`SHOW CONSUMERS` includes consumers subscribed to CQ topics, with fields such as `consumer_id`, `consumer_group`, `client_id`, `user`, `fqdn`, `status`, `topics`, and `poll_time`. In `SHOW SUBSCRIPTIONS`, each CQ topic and consumer group has a single logical subscription record with `vgroup_id` fixed at `0`. Its `offset` field uses the query-level precision in the form `cq:<timestamp>(<precision>)`, and `rows` counts the result rows in delivered batches.

| Query-level precision | `offset` example |
| --- | --- |
| Milliseconds | `cq:1640966430000(ms)` |
| Microseconds | `cq:1640966430000000(us)` |
| Nanoseconds | `cq:1640966430000000000(ns)` |

SHOW displays the read position reported by the client. It is not guaranteed to refresh immediately after a seek or commit and cannot replace the persistent commit result in mnode. The `offset` shown by SHOW can differ from the committed position used for recovery. For example, after seeking to `30` and explicitly committing an old result at `20`, the recovery position can be `20` while SHOW still displays `cq:30(ms)` after the next report. After `SEEK TOPIC` succeeds, rows and ownership reported by an existing consumer are not rewritten immediately; they reflect the recovered position only after the consumer re-initializes and reports again.

## Limitations and Compatibility

- Only one active consumer is allowed for the same CQ topic and consumer group; a second consumer receives a group-occupied error. Different groups have independent saved positions.
- CQ does not rebalance by physical vgroup or read WAL. `auto.offset.reset` values `earliest`, `latest`, and `none` do not override the CQ saved position or `start`; without a saved record, consumption starts from `start`.
- `experimental.snapshot.enable` does not add a snapshot-to-WAL stage for CQ; each window executes the original query directly.
- In a multi-topic CQ subscription, waiting, fetching, completion, or an error in one topic does not indefinitely block other ready topics. Result order across topics is not guaranteed.
- CQ results follow the data visibility of the current query engine and do not produce delete or update events. Completed windows are not automatically backfilled with late data. Use a successful seek or recreate the consumer when re-reading or backfilling is required.
- After metadata changes, if the original SQL remains valid and the query-level precision is unchanged, later independent windows deliver columns according to the actual query result; unreleased old results retain their original column metadata. Ordinary topic WAL consumption behavior is unchanged.

## Troubleshooting

| Symptom | Check |
| --- | --- |
| Poll returns no data | Check whether the client time and `delay` make `L` greater than the current start, whether the SQL matches data, and whether the current batch is still pending. |
| Duplicate rows appear | Check one-sided pseudo-columns, `OR`, queries without pseudo-columns, recovery without a commit, an explicit seek, or committing an old result. |
| The same `_wstart` appears multiple times | Check whether the results come from different partial-span windows; each window aggregates independently and results are not merged across windows. |
| Progress is not saved | Distinguish no committable progress yet, an unfinished window, a failed commit, and a completed topic. A successful query does not imply a successful commit. |
| Consumption still starts from the old position after SEEK TOPIC | Confirm all consumers were stopped and commits drained before running the SQL, check whether the consumer was recreated or re-initialized, and check for later commits overwriting the position. |
| CREATE TOPIC fails because delay is missing | `delay` must be explicitly set to a non-negative integer number of seconds, such as `delay(0)`. There is no default. |
| Data at `end` is not returned | `end` is an exclusive bound. Check that the query uses the left-closed, right-open condition `ts >= _cqstart AND ts < _cqend`. |
| An error code is seen after poll returns NULL | Read `taos_errno(NULL)` immediately to distinguish normal waiting, execution failure, and overall completion. |

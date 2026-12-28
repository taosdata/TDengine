---
title: "Runtime Metrics"
sidebar_position: 6
toc_max_heading_level: 4
---

Check that the stream is running, then choose a metric for the symptom. These queries use [`motor_current_1m`](../index.md) in the current database. Substitute the relevant database and stream name for other streams.

| Question | What to check |
| --- | --- |
| Are reports falling further behind a steady input? | Follow `realtime_lag_ms` over time alongside `status` and `message` |
| Is calculation slowing down? | Compare `runner_result_latency_avg_1m_ms` under similar loads and check for a task backlog separately |
| Why is there no result? | Check [whether the window closed](troubleshooting.md#missing-minute), then rates and task status |
| How far has processing progressed? | Check `history_progress_pct` for initial history and [ins_stream_recalculates](manual-recalculation.md) for manual requests |

## View Overall Stream Status

The following query displays stream status, error information, and the primary runtime metrics:

```sql
SELECT
  db_name,
  stream_name,
  stream_id,
  status,
  message,
  realtime_lag_ms,
  input_rows_per_sec_1m,
  output_rows_per_sec_1m,
  runner_result_latency_avg_1m_ms,
  history_progress_pct
FROM information_schema.ins_streams
WHERE db_name = DATABASE() AND stream_name = 'motor_current_1m';
```

| Metric | Unit | Description |
| --- | --- | --- |
| `realtime_lag_ms` | Milliseconds | Real-time processing lag of the slowest valid entry Reader |
| `input_rows_per_sec_1m` | Rows/second | Logical input rate accepted by the Trigger during the latest complete 60-second window |
| `output_rows_per_sec_1m` | Rows/second | Result rate successfully delivered by all final-result Runners during the latest complete 60-second window |
| `runner_result_latency_avg_1m_ms` | Milliseconds | Weighted average time from when a Runner starts processing a calculation request until it forms a logical result during the latest complete 60-second window |
| `history_progress_pct` | Percentage | Completion progress for historical-data processing when the stream is created, from 0 to 100 |

`realtime_lag_ms` uses the slowest progress among all valid entry Readers. A Reader that has caught up but temporarily has no new data does not cause this value to grow indefinitely. A stream that references an external data source has no WAL progress, so this field is `NULL`.

The input rate counts logical rows accepted by the stream after filtering and routing. The output rate counts only final result rows that were delivered successfully. These metrics represent different layers of data and must not be used directly to calculate a loss rate. Window aggregation, filtering, and producing multiple results from one input can all cause the values to differ.

Result latency excludes queueing and network time before the request reaches a Runner, as well as result-table writes or notifications after the result has formed.

**A zero input rate can coexist with output.** A minute report can use a time range to close a window without inspecting each current reading at trigger time. Then `input_rows_per_sec_1m` can be zero. Check the source table or successful client writes for actual ingestion counts.

### Does a 60-to-1 rate ratio mean data loss?

Suppose 60 meters each write one row per second and the stream reports one average per meter per minute. In a complete 60-second measurement period, 3,600 accepted readings and 60 delivered results give 60 input rows per second and one output row per second. Each result summarizes 60 readings, so these rates are expected.

To check for a missing row, query the report by device and window start and compare it with the latest reading from that device. See [troubleshooting a missing report row](troubleshooting.md#missing-minute).

## Drill Down into Tasks

When stream status is abnormal, a stream-level metric is `NULL`, or you need to locate a specific node, query the task view:

```sql
SELECT
  stream_name,
  task_id,
  type,
  deploy_id,
  node_type,
  node_id,
  status,
  last_update,
  message,
  input_rows_per_sec_1m,
  output_rows_per_sec_1m,
  runner_result_latency_avg_1m_ms
FROM information_schema.ins_stream_tasks
WHERE stream_id = (
  SELECT stream_id FROM information_schema.ins_streams
  WHERE db_name = DATABASE() AND stream_name = 'motor_current_1m'
)
ORDER BY type, deploy_id, task_id;
```

Task-level metrics depend on task responsibility:

- An entry `Reader` provides the physical input rate, which counts rows actually read and processed by that Reader.
- A `Runner` responsible for final result delivery provides the output rate and result formation latency.
- These columns are `NULL` for `Trigger` tasks, calculation-data Readers, and non-final-result Runners.

Use `status` to check whether a task is healthy and `last_update` to determine whether its status and metrics are still fresh. The stream-level view does not have a `last_update` column.

## Analyze Stream-Task Memory

When process memory keeps rising, compare the following periodic log fields by `stream_id`, `task_id` and time. They estimate only the memory each component can account for. Adding them does not give the resident memory (RSS) of the `taosd` process.

| Log field | Coverage | Check alongside |
| --- | --- | --- |
| `reader_shallow_memory_bytes_estimate` | Selected Reader structures and caches. `NA` for an external source Reader | Does `table_count` grow with newly added devices? |
| `trigger_pool_memory_bytes_estimate` | Live and history object pools in `record=resources` | Does `*_pool_capacity` also increase? |
| `runner_owned_memory_bytes_estimate` | Runner execution lists and known output blocks | Do `running_exec_count` or `pending_notify_count` keep growing? |
| `executor_memory_bytes_estimate` | Visible task, operator, expression and result-block memory | Is query debug logging enabled? Is the sample recent? |

The estimates exclude some nested objects, shared caches and third-party allocations. Executor estimates are sampled only with query debug logging enabled. An unsampled value is `NA` and a previously sampled value can remain after sampling stops. Runner output-block estimates, executor estimates and Trigger recalculation statistics refresh at intervals of at least one second. Long queries can delay updates. If these estimates stay flat while RSS rises, investigate process memory further.

## View Historical-Data Processing Progress

For a stream created with `STREAM_OPTIONS(FILL_HISTORY)` or `STREAM_OPTIONS(FILL_HISTORY_FIRST)`, `ins_streams.history_progress_pct` reports progress over the initial historical range:

- `0` through `99`: historical-data processing is incomplete.
- `100`: historical-data processing is complete.
- `NULL`: historical-data processing is not enabled or no valid progress is currently available.

Progress measures elapsed coverage of the historical time range. If you omit the start, the range begins at the earliest data timestamp confirmed by the scan. With uneven sampling, 50% can cover more or less than half the rows. At 100%, the [last window](../processing/history.md#history-minute) may still be waiting for a live reading to close it.

## Understand `NULL` and Zero Values

The one-minute metrics cover the latest 60 complete seconds and exclude the current second. After a task starts, restarts, or is redeployed, it must first produce a complete window; until then, the corresponding metrics are `NULL`.

Reader, Trigger, and Runner DEBUG period logs target approximately 180 seconds; use the logged `stats_window_ms` for the actual interval.

- If there is no input or output during a complete window, the corresponding rate is `0`.
- If a Runner forms no result sample during a complete window, result latency is `NULL`.
- The stream-level output rate requires a valid complete window from every final-result Runner. If any required Runner is not ready, this field is `NULL`.
- Stream-level result latency also requires at least one result sample. Otherwise, it is `NULL`.
- A metric that does not apply to a task type is `NULL`.
- A `NULL` field does not invalidate unrelated fields. For example, input rate can remain available when there is no result-latency sample.
- During a short heartbeat interruption, the management node may retain the last successful metric snapshot. Use task `status` and `last_update` to evaluate freshness.
- During a rolling upgrade, tasks that have not yet been upgraded cannot provide the new metrics, so the corresponding columns may temporarily be `NULL`.

## Stream Maintenance

Record latency, rates and task health under normal load. Compare the same stream over equivalent intervals at similar write rates. If a metric changes abruptly, check for task restarts and recent stream creation, stops or recalculations. See [troubleshooting](troubleshooting.md).

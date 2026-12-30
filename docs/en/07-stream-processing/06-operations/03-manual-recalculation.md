---
title: "Manual Recalculation"
toc_max_heading_level: 4
---

## Recomputation

If the source readings have been corrected but a report still shows an old value, recalculate the affected period. Choose the appropriate action first.

| Goal | Action |
| --- | --- |
| Wait a few seconds for late readings before closing | Delay triggers with [WATERMARK](../03-processing/02-late-data.md#watermark) |
| Correct results automatically after future late arrivals, updates or deletes | Check the [late-data policy](../03-processing/02-late-data.md) and [update and delete options](../03-processing/03-updates-deletes.md) |
| Repair a known period missed by automatic processing | Specify the period with `RECALCULATE STREAM` |

Recalculation evaluates windows and reruns the query using the data and tag values now available. It writes by key **without clearing existing results first**. If a correction moves a window start from 10:00:10 to 10:00:12 and the start is the key, the old row can remain. Check the [key](../05-performance.md#output-keys) and consider whether `NOW()` or a changed threshold will alter the meaning of a result.

### Manual Recalculation

Run the command in the stream's database or qualify the stream name with its database.

```sql
RECALCULATE STREAM [db_name.]stream_name FROM start_time [TO end_time]
  [NOTIFY_OPTIONS(NOTIFY_HISTORY)];
```

- Specify event times. The range includes `FROM` and excludes `TO`. If you omit `TO`, the upper bound follows existing stream progress. The request does not wait for future writes.
- Choose a range covering complete windows. Data-dependent boundaries can require reading adjacent rows. Regrouping a count window can change its result key.
- `PERIOD` does not support manual recalculation. External trigger tables are also unsupported. An accepted request for such a source enters `Failed`.
- Command success means the request was accepted. Track the background job by `recalc_id`. Avoid resubmitting while it is `Pending` or `Running`.

### Should recalculation send notifications again? {#notify-history}

Suppose an operator missed the [average current alarm](../04-results/04-notifications.md#notify-where). The example stream `notify_demo.avg_alarm` has history notifications disabled. To correct just its report, omit the notification option. To send qualifying alarms again for this request, append `NOTIFY_OPTIONS(NOTIFY_HISTORY)`. First check that the receiver can handle duplicate alarms.

```sql
RECALCULATE STREAM notify_demo.avg_alarm
  FROM '2025-12-09 00:00:00' TO '2025-12-09 00:00:20'
  NOTIFY_OPTIONS(NOTIFY_HISTORY);
```

The stream calculates at the close of each ten-second window and filters on `avg_current > 20`. The averages are 15 A and 40 A. Both rows are recalculated. Only the window starting at 00:00:10 sends another notification.

| End of command | Rule for this request |
| --- | --- |
| Option omitted | Inherit the stream's `NOTIFY_HISTORY` setting. Omitting the option leaves existing history notifications enabled |
| `NOTIFY_OPTIONS(NOTIFY_HISTORY)` | Enable notifications for this request only, using the stream's existing WebSocket URLs, events and filters. The definition stays unchanged |

An explicit option requires a WebSocket URL in the original stream. This rules out streams without a notification address, including [storage-only notifications](../04-results/06-notification-persistence.md) configured with `NOTIFY()`.

## Repair one minute of a report {#repair-minute}

Consider the [motor current report](../index.md) created without `DELETE_RECALC`. During the 10:00 minute on January 1, 2026, `d1` reported 2 A and 6 A. After the report recorded 4 A, an operator removed the erroneous 6 A reading. Confirm that only 2 A remains in the source and that the stream has progressed past 10:01:00 before submitting the request.

```sql
RECALCULATE STREAM motor_current_1m
  FROM '2026-01-01 10:00:00' TO '2026-01-01 10:01:00';
```

The command covers the specified period for the stream, including other groups. The check below focuses on `d1`. Track this `recalc_id` with the query in the next section and wait for `Finished` before checking the report.

```sql
SELECT minute_start, avg_current FROM motor_current_report
WHERE tag_tbname = 'd1' AND minute_start = '2026-01-01 10:00:00';
```

Expect one row with `avg_current` equal to 2 A. If it still reads 4 A, check the request status, the remaining source records and the query time zone. Repeating the same request adds work.

## View Manual Recalculations

This query selects only `motor_current_1m` in the current database. Match the request time and range, then track the `recalc_id`. Use this view for manual progress. `ins_streams.history_progress_pct` tracks initial history processing only.

```sql
SELECT
  stream_name,
  recalc_id,
  `start`,
  `end`,
  progress,
  status,
  request_time,
  message
FROM information_schema.ins_stream_recalculates
WHERE stream_id = (
  SELECT stream_id FROM information_schema.ins_streams
  WHERE db_name = DATABASE() AND stream_name = 'motor_current_1m'
)
ORDER BY request_time DESC, recalc_id;
```

| Status | Description |
| --- | --- |
| `Pending` | The request has been accepted, but recalculation has not started |
| `Running` | Recalculation has started but is not yet complete |
| `Finished` | Recalculation is complete and progress is `100%` |
| `Failed` | An unrecoverable error prevents the recalculation from completing |

During a rolling upgrade, `status` may be `NULL` when an older task can report recalculation progress but not the typed status. The `progress` field remains available.

`request_time` records when the mnode accepted the request. On `Failed`, inspect `message` for a cause before correcting the problem and considering another request.

- Unfinished requests resume after a service or stream-task restart or redeployment. Transient failures are retried automatically.
- Completed or failed records remain for one hour after the mnode first observes the terminal status, with at most 100 per stream. These records are in memory and can disappear on restart. `Pending` and `Running` jobs do not count toward the limit.

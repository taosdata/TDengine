---
title: "Notification Payload"
toc_max_heading_level: 4
---

A WebSocket message is a JSON object. It can contain multiple streams, each with multiple events. Iterate over both `streams[]` and `events[]`. The example shows the second ten-second window in the [average current alarm](04-notifications.md#notify-where). Its one result row reports 40 A.

For [stored notifications](06-notification-persistence.md#table), `msg` contains one object from the `streams` array below. Read `streamName` and `events` directly from that object and use the notification table columns `ts` and `messageId` as the row key.

```json
{
  "messageId": "9f55cc2c-f784-4d38-8dde-0764308cfd9a",
  "timestamp": 1765209621500,
  "streams": [
    {
      "streamName": "notify_demo.avg_alarm",
      "events": [
        {
          "eventType": "WINDOW_CLOSE",
          "eventTime": 1765209610000,
          "triggerType": "Interval",
          "triggerTableName": "",
          "tableName": "avg_results",
          "triggerId": "1631232426646836264",
          "groupId": "0",
          "windowStart": 1765209610000,
          "windowEnd": 1765209620000,
          "result": {
            "data": [{"window_start": 1765209610000, "avg_current": 40}],
            "curSize": 1,
            "curOffset": 0,
            "finish": true
          }
        }
      ]
    }
  ]
}
```

- Identify the stream by `streamName`. The regular source table has no grouping by subtable, so `triggerTableName` is empty. `tableName` names the result table.
- Check `eventType` for an open, close or other event. Process event-only messages even if there is no `result`.
- Identify the whole message by `messageId`. Within a stream and group, `triggerId` helps pair an open with its close. Different streams or windows can share a `triggerId`. Deduplicating by that field alone can discard valid events.

## Read a calculation result {#read-result}

Read each row by column name in `result.data`. In this example `curSize` counts result rows and `n` counts input samples in the window.

In the [filtered meter notification](04-notifications.md#meter-alert), the second incident on `d1` runs from second 2 through second 4. If second 0 has millisecond timestamp `1767232800000`, the receiver finds these fields in the event. This excerpt omits unrelated fields.

```json
{
  "triggerTableName": "d1",
  "eventTime": 1767232802000,
  "eventType": "WINDOW_CLOSE",
  "windowStart": 1767232802000,
  "windowEnd": 1767232804000,
  "triggerCondition": {
    "conditionPath": "0",
    "fieldValues": {"voltage": 249}
  },
  "result": {
    "data": [{"ts": 1767232802000, "recovery_time": 1767232804000, "n": 3}],
    "curSize": 1,
    "curOffset": 0,
    "finish": true
  }
}
```

Here `result.data[0].n` is 3 because the window contains three samples. The value of `result.curSize` is 1 because the notification carries one result row. The closing voltage is `triggerCondition.fieldValues.voltage`, or 249. For multiple rows, read the column names and values in each element of `data`.

For any trigger type, one calculation can produce several batches. When batches arrive in order, track the current calculation for each combination of `streamName`, `groupId`, `eventType` and `triggerId`. A batch with `result.finish = true` ends that calculation.

- `result.curOffset` counts the rows that matched the notification filter in all earlier batches. The first offset is 0. Each subsequent offset should equal the previous batch’s `curOffset` plus its `curSize`.
- Only the last batch has `result.finish` set to `true`. A single batch has `curOffset` set to 0 and `finish` set to `true`.

After you receive the last batch, check that the offsets start at 0 and have no gaps. For example, if the first batch contains 10 rows and the second starts at offset 15, five rows are missing.

A later calculation can reuse all four values. For example, with `COUNT_WINDOW(1)`, two rows in the same group with the same timestamp and different primary key values each form a separate window. Both close events can have the same four values, and each starts at offset 0. If the last batch is missing or batches arrive out of order, those four fields alone cannot reliably tell the two calculations apart.

The [`meter_alarm_only` example](04-notifications.md#calc-notify-only) sends the same result with `n = 3` and `triggerTableName = "d1"`. This stream omits `INTO` and creates no output table. Process the alert even when the message omits `tableName`.

First check whether `result` exists and then iterate over `data`. The array can be empty even when `curSize` is positive. Check for rows before reading `data[0]`.

## Notification timestamps {#notification-time}

For single-level triggers, these fields use milliseconds since the Unix epoch.

| Field | Applies to | Meaning |
| --- | --- | --- |
| Top-level `timestamp` | All messages | System time when the message was generated |
| `eventTime` | Window open and close | Window start. The example closes at second 4 and its `eventTime` refers to second 2. |
| `windowStart`, `windowEnd` | Window triggers | Window boundaries. Only a close event includes `windowEnd`. |
| `windowStart`, `windowEnd` | `ON_TIME` for `Period` and `Sliding` | Both use the scheduled time for a period. For a sliding trigger they give [the range of this step](#time-bounds). `eventTime` equals `windowStart`. |
| `idleStart`, `idleEnd` | `IDLE`, `RESUME` | Time from the last input to the event. `eventTime` equals `idleStart`. |

### Query bounds and event times {#time-bounds}

For a single-level live stream, event-only and result notifications can express the same range differently. These examples use millisecond precision and count seconds from 10:00:00.

| Trigger and range | `NOTIFY` without a calculation | Notification with a result | Predicate on source rows |
| --- | --- | --- | --- |
| `INTERVAL(10s)`, first ten seconds | `windowEnd` at 9.999 s | `windowEnd` at 10 s | `ts >= _twstart AND ts < _twend` |
| Standalone `SLIDING(5s)`, step from 0 to 5 s | `windowStart` at 0.001 s | `windowStart` at 0 s | `ts > _tprev_ts AND ts <= _tcurrent_ts` |

Each pair represents the same readings. If receivers need to reproduce a query range, include the time placeholders used in the calculation as result columns.

[Nested windows](../02-triggers/09-nested.md) notify on leaf events. Here `eventTime` is the system time of event generation in milliseconds, window boundaries retain their original precision, and idle times retain nanosecond precision. Interpret timestamp columns inside the calculation result according to the query separately from the surrounding event fields.

## Root-Level Fields

| Field | Type | Use |
| --- | --- | --- |
| `messageId` | String | Identify, trace and deduplicate a message |
| `timestamp` | Integer | Message creation time in Unix milliseconds |
| `streams` | Array | Streams in this message |

## Fields of the stream Object

`streamName` includes the database and stream name. `events` is the array of events for this stream. Event types can differ within a message.

## Fields of the event Object

### Common Fields

| Field | Meaning |
| --- | --- |
| `triggerTableName` | Source subtable name without a database prefix for groups including `tbname`. A virtual source gives the virtual subtable name. Empty (`""`) for tag-only grouping, no grouping or an unavailable name |
| `tableName` | Optional output table name. Some versions use the stream name here even without an output table. Do not infer storage from this field |
| `eventType` | What happened. One of `ON_TIME`, `WINDOW_OPEN`, `WINDOW_CLOSE`, `IDLE` or `RESUME` |
| `eventTime` | [Event time](#notification-time) in milliseconds |
| `triggerType` | Trigger mechanism. One of `Period`, `Sliding`, `Interval`, `State`, `Session`, `Event` or `Count` |
| `groupId` | Group ID as a string. The subtable UID when grouped only by subtable, or `"0"` for no grouping |
| `triggerId` | String identifier shared by an open and close or an idle and resume pair. An event resent after a restart retains its ID |
| `result` | When a calculation result is present, read [result.data](#read-result). A close event can have no result |

### Fields for Scheduled Triggers

For `Period`, an `ON_TIME` event sets both `windowStart` and `windowEnd` to this scheduled time. Their difference cannot tell you the period.

### Fields for Sliding Triggers

For `Sliding`, `windowEnd` is the current tick. Depending on the [boundary convention](#time-bounds), `windowStart` can be the previous tick or the first possible timestamp after it. Use [`_tprev_ts` and `_tcurrent_ts`](../02-triggers/03-sliding.md) when querying the samples for this step.

### Fields for Time Windows (Interval)

`WINDOW_OPEN` includes `windowStart`. `WINDOW_CLOSE` adds `windowEnd`. See [time boundaries](#notification-time).

### Fields for State Windows

`State` includes `windowStart`, `prevState` and `curState` at open. The first `prevState` is JSON `null`. At close, it includes `windowStart`, `windowEnd`, `curState` and `nextState`.

State keys are arrays in `STATE_WINDOW` order, even for a single column. These excerpts show a single-column open and a two-column close.

```json
{"prevState":[1],"curState":[2]}
```

```json
{"curState":[2, "a"],"nextState":[2, "b"]}
```

### Fields for Session Windows

`Session` includes `windowStart` at open. At close it adds `windowEnd`, the time of the last reading in the session. The first reading in the next session can arrive later.

### Fields for Event Windows

`Event` includes `windowStart` at open and adds `windowEnd` at close. These fields describe why the event fired.

- `triggerCondition.fieldValues` lists the condition columns and their values, such as `voltage = 249` in the closing reading.
- `triggerCondition.conditionPath` identifies the matching condition. In an [event tree](../02-triggers/07-event.md), the root path is `""`. First-level paths start at `"0"` and `"1"`. Deeper paths use dots, as in `"0.1"`. A single-condition event can also report `"0"`.
- `parentTriggerId` lists ancestor trigger IDs from the root to the immediate parent. The root has no ancestors and uses `[]`. A condition can match repeatedly, so pair opens and closes by `triggerId` rather than path.

### Fields for Count Windows

`Count` gives the first reading's time in `windowStart`. At close, `windowEnd` is the time of the last reading in this window. Include `_twrownum` in the result if the receiver needs a count.

### Fields for Idle Triggers

Within a group, a matching `IDLE` and `RESUME` share a `triggerId`. With a [30-second idle timeout](../03-processing/01-trigger-events.md#idle-timeout), suppose the last reading arrives at 10:00:00. The idle event fires at 10:00:30 and readings resume at 10:00:40.

| Field | `IDLE` | `RESUME` |
| --- | --- | --- |
| `idleStart` | 10:00:00, the last input | 10:00:00, the start of the same idle period |
| `idleEnd` | 10:00:30, the idle event | 10:00:40, the next input |
| `idleDurationMs` | 30,000 | 40,000 |

The table shows clock times for readability. `idleStart` and `idleEnd` are Unix millisecond timestamps for single-level triggers and retain nanosecond precision for nested windows. `idleDurationMs` always gives elapsed milliseconds measured by a monotonic clock. Scheduling can affect the actual notification time.

[Full CREATE STREAM syntax](../07-reference/01-create-stream.md)

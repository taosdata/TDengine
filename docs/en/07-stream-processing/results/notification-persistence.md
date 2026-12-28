---
title: "Notification Persistence"
sidebar_position: 6
toc_max_heading_level: 4
---

The alarm receiver went offline during the night shift. To let the next shift look up high-voltage events with SQL, add `NOTIFY_PERSIST('db_name')` when creating the stream. It stores events that pass the notification conditions in the specified database.

| Delivery | Notification clause for a window close |
| --- | --- |
| Push only | `NOTIFY('ws://localhost:8080/notify') ON (WINDOW_CLOSE)` |
| Store for later queries | `NOTIFY() ON (WINDOW_CLOSE) NOTIFY_PERSIST('alarm_log')` |
| Push and store | `NOTIFY('ws://localhost:8080/notify') ON (WINDOW_CLOSE) NOTIFY_PERSIST('alarm_log')` |

An empty URL list, `NOTIFY()`, requires a notification database and opens no WebSocket connection. `NOTIFY('')` specifies an invalid URL. `INTO` stores calculation results. `NOTIFY_PERSIST` stores notifications. Omit `AS` and `INTO` if you need only event details such as timestamps. To include calculation results in notifications, use [CALC_NOTIFY_ONLY](notifications.md#calc-notify-only) or also write to a result table.

## Store only qualifying voltage alarms {#meter-history}

Upgrade all cluster nodes before enabling persistence. The notification database must exist when you create the stream, and the creator needs `USE` on that database. The example creates a microsecond database for notifications and a stream in `test`, which uses milliseconds. If you have a notification database, skip the first statement and substitute its name.

```sql
CREATE DATABASE alarm_log PRECISION 'us';
USE test;

CREATE STREAM meter_alarm_history
  EVENT_WINDOW(START WITH voltage > 250 END WITH voltage <= 250)
  FROM meters PARTITION BY tbname
  STREAM_OPTIONS(CALC_NOTIFY_ONLY)
  NOTIFY() ON (WINDOW_CLOSE) WHERE n >= 3
    NOTIFY_PERSIST('alarm_log')
  AS SELECT _twstart AS ts, _twend AS recovery_time, _twrownum AS n;
```

Use subtable `d1` of `test.meters` and a period with no other readings. Once the stream is `Running`, insert five samples.

```sql
INSERT INTO d1 (ts, voltage) VALUES
  ('2026-01-01 10:00:00', 253)
  ('2026-01-01 10:00:01', 248)
  ('2026-01-01 10:00:02', 252)
  ('2026-01-01 10:00:03', 255)
  ('2026-01-01 10:00:04', 249);
```

As in the [meter alarm](notifications.md#meter-alert), the recovery reading counts. The first event goes from 253 V to 248 V in two readings. The second goes from 252 V to 249 V in three. Only the second close meets `n >= 3`. Allow time for submission, then query the latest notifications.

```sql
SELECT ts, `messageId`, msg
FROM alarm_log.stream_notifications
WHERE stream_name = 'test.meter_alarm_history'
ORDER BY ts DESC, `messageId` DESC LIMIT 10;
```

In `msg`, `events[0].eventType` is `WINDOW_CLOSE` and `events[0].result.data[0].n` is `3`. This stream has no separate result table. To inspect every high-voltage event, including those below the notification threshold, use a definition with `INTO`.

## Read the notification table {#table}

Stream creation provisions the shared supertable `stream_notifications` as needed and one subtable per stream ID. The names and schema are fixed.

| Column or tag | Type | Meaning |
| --- | --- | --- |
| `ts` | `TIMESTAMP` | Node clock just before the first attempt to submit the batch, in the notification database's `ms`, `us` or `ns` precision. Use the event fields in `msg` for the alarm time |
| `messageId` | `VARCHAR(36)` | Forms a composite primary key with `ts`. Several rows in one batch can share a timestamp |
| `msg` | `BINARY(32768)` | May appear as `VARCHAR(32768)` in `DESCRIBE`. A JSON object with `streamName` and an `events` array |
| `stream_name` | `VARCHAR(257)` tag | Qualified name such as `test.meter_alarm_history`. Recreating a stream under the same name can leave several subtables |
| `stream_id` | `BIGINT` tag | Identifies one instance of the stream |

`msg` corresponds to one element of `streams[]` in a [WebSocket message](notification-payload.md). Iterate over `events[]` directly. The outer `messageId`, `timestamp` and `streams[]` fields are absent. Here `ts` has microsecond precision, while `windowStart` and `windowEnd` use milliseconds for this single-level event.

If several stream instances share a name, look up the current ID and match it to a notification subtable.

```sql
SELECT stream_id FROM information_schema.ins_streams
WHERE db_name = 'test' AND stream_name = 'meter_alarm_history';

SELECT DISTINCT tbname, stream_id, stream_name
FROM alarm_log.stream_notifications
WHERE stream_name = 'test.meter_alarm_history';
```

The first query returns a hexadecimal string. The second returns a signed integer in `stream_id`. Avoid comparing the two columns directly. For example, if the first query returns `85dd21e0af169605`, use `stream_notifications_85dd21e0af169605`. Substitute the actual subtable name below.

## Page through rows and catch late arrivals {#pagination}

For example, suppose the readings above were imported on December 28 between 16:00 and 17:00. Use that hour for `ts` to look up the stored notifications. Fix the time range for this scan and order by `ts` and `messageId` to fetch the first page.

```sql
SELECT ts, `messageId`, msg
FROM alarm_log.stream_notifications_85dd21e0af169605
WHERE ts >= '2026-12-28 16:00:00' AND ts < '2026-12-28 17:00:00'
ORDER BY ts, `messageId` LIMIT 100;
```

Keep the same range for the next page. Substitute both key values from the last row, preserving all fractional digits of `ts`. The second branch picks up remaining rows in the same microsecond.

```sql
SELECT ts, `messageId`, msg
FROM alarm_log.stream_notifications_85dd21e0af169605
WHERE ts >= '2026-12-28 16:00:00' AND ts < '2026-12-28 17:00:00'
  AND (ts > '2026-12-28 16:55:36.627330'
       OR (ts = '2026-12-28 16:55:36.627330'
           AND `messageId` > '4b280bd8-7b6f-4653-9ffb-1f5e821c1576'))
ORDER BY ts, `messageId` LIMIT 100;
```

**Use the key pair only within one scan.** Suppose the reader reaches 16:55 before a batch timestamped 16:53 commits. Starting the next scan after 16:55 would miss that batch. Node clocks can also move backwards. The server exposes no timestamp that guarantees all earlier rows have committed.

1. Start each new scan at the beginning of an overlapping time range. Periodically recheck earlier ranges still within retention.
2. Deduplicate repeated reads by `(stream_id, ts, messageId)`. Add the index in `events` when processing individual events. A window start and group alone cannot identify an event. One window can open and close, idle and resume events may lack window fields, and recalculation can produce new events.
3. To reconcile the final visible set, stop producing notifications, wait for submissions to finish and rescan the stable range before the rows expire.

## Retention and failures {#retention}

- Notifications can share a database with business data. They also share storage, submission resources and access controls. Set retention to cover the period you need to reread and limit who can read the database.
- `DROP STREAM` retains the notification subtable and its history. Recreating the stream under the same name uses a new subtable. Dropping the stream database removes tables inside it. History stored in another database remains available.
- The stream checks the identity of its original targets. It does not recreate a missing database or table at runtime or write to a replacement with the same name. If the target becomes invalid, check the database and privileges, then recreate affected streams. Streams with persistence cannot [reload their plans](../operations/reload.md).
- Push delivery, notification storage, source writes and result writes commit independently. An empty query immediately after a push can mean submission is pending. Storage failures neither pause the stream nor prevent pushes. Crashes, storage failures, retention and table deletion can make events unavailable. Logs provide no complete loss count. The table alone cannot provide a reliable audit trail.

### Large notifications

The complete JSON in each `msg` is limited to 32768 UTF-8 bytes, including the stream name, keys, punctuation and escaping. Larger batches split at event boundaries. If a single event with its minimal JSON wrapper still exceeds the limit, the log records `notify event too large to persist`. The stream discards that event's storage copy and continues processing other events. Select only the result columns the notification needs to keep messages small.

Nested windows can buffer up to 1 MiB of storage copies per batch. An event that would exceed this limit loses its storage copy. Neither limit prevents configured WebSocket pushes.

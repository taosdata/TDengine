---
title: "Event Notifications"
toc_max_heading_level: 4
---

`NOTIFY` selects the events or calculation results to report. You can push them over WebSocket, [store them for SQL queries](06-notification-persistence.md), or do both.

| Requirement | Stream definition |
| --- | --- |
| Report only the meter and time of voltage recovery | Use [NOTIFY alone](../05-performance.md#event-only), omitting `AS SELECT` and `INTO` |
| Send qualifying results to the operator without storing them | Use [CALC_NOTIFY_ONLY](#calc-notify-only), `NOTIFY` and `AS SELECT` |
| Store every incident but send selected results | Combine `NOTIFY ... WHERE`, `INTO` and `AS SELECT` as in the [meter alarm](#meter-alert) |
| Look up alarms after a receiver outage | Use `NOTIFY()` with [NOTIFY_PERSIST](06-notification-persistence.md#meter-history). Add a URL inside the parentheses for push delivery |

```sql
[notification_definition]

notification_definition:
  NOTIFY([url [, ...]]) [ON (event_types)] [WHERE condition]
    [NOTIFY_OPTIONS(NOTIFY_HISTORY)] [NOTIFY_PERSIST('db_name')]

event_types:
  event_type [| event_type ...]

event_type: {WINDOW_OPEN | WINDOW_CLOSE | IDLE | RESUME}
```

## Choose events and conditions {#events}

- `NOTIFY()` requires `NOTIFY_PERSIST('db_name')`. The empty string in `NOTIFY('')` is invalid. Storage and push delivery use the same events and filters.
- `ON (...)` selects events for the receiver. Separate keywords with `|`, as in `ON (WINDOW_OPEN | WINDOW_CLOSE)`. Window triggers require `ON`. Omit `ON` for regular scheduled and standalone `SLIDING` ticks. `ON_TIME` appears only in messages.
- `IDLE` and `RESUME` report when input stops and resumes. Both require [IDLE_TIMEOUT](../03-processing/01-trigger-events.md#idle-timeout).
- `WHERE` selects rows from the calculation result. Only rows that evaluate to `TRUE` enter a notification. If every row evaluates to `FALSE` or `NULL`, no result notification is sent. The condition requires an `AS` query and can use only output columns, output expressions or aliases, and constants.
- History notifications are off by default. Setting `NOTIFY_OPTIONS(NOTIFY_HISTORY)` on the stream enables them during backfill and manual recalculation. You can also [enable them for one request](../06-operations/03-manual-recalculation.md#notify-history). Recalculating an event window can send `WINDOW_CLOSE` again. Within the same stream, use `triggerId` to update `windowEnd`. `ON_FAILURE_PAUSE` is unsupported.

[EVENT_TYPE](../03-processing/01-trigger-events.md#event-type) selects calculation events. `NOTIFY ... ON` selects notification events. If you keep the default close calculation and subscribe to both open and close, the opening message contains only event information and **bypasses the result condition**. Use `ON (WINDOW_CLOSE)` to receive only qualifying close results.

## Receiver addresses {#endpoint}

Quote each URL and include a scheme, hostname or IP address and port. Paths and query parameters are optional. Separate multiple URLs with commas. In `ws://localhost:8080/notify`, `localhost` is the host running `taosd`.

Notification URLs support both `ws://` and `wss://`. For `wss://`, the server certificate must be valid, trusted, and match the hostname in the URL. When connecting by IP address, the certificate must include that IP address in its Subject Alternative Name (SAN). Certificate validation does not affect plain `ws://` connections.

For a private notification service, add its CA certificate to the trust store used by libcurl in each taosd runtime environment, including containers. With the bundled libcurl, Linux and macOS use the CA bundle or directory selected when libcurl was built; Windows uses the system root certificate store. Before upgrading, configure trust for private CAs and replace expired certificates or certificates that do not match the notification URL. Untrusted or invalid certificates cause the notification connection to fail; stream notifications do not provide an option to disable certificate validation.

## Filter Notifications by Condition {#notify-where}

A sensor may report a quality problem even when the average current over ten seconds is normal. The two streams below process the same readings. One sends an alert based on the average current and the other on data quality. Both store all calculated results.

This example needs an extra `quality` flag, so it uses a regular table `measurements` for one sensor. Have an snode and a WebSocket receiver at `ws://localhost:8080/notify` ready. The client and server use `Asia/Shanghai` time and the database uses millisecond precision.

```sql
CREATE DATABASE notify_demo
  VGROUPS 1
  PRECISION 'ms'
  KEEP 3650;

USE notify_demo;

CREATE TABLE measurements (
  ts      TIMESTAMP,
  current DOUBLE,
  quality INT
);
```

**Example 1: Filter notifications by computation results**

Compute the average current when each 10-second window closes and send a result notification only when the average exceeds 20:

```sql
CREATE STREAM avg_alarm
  INTERVAL(10s)
  FROM measurements
  NOTIFY('ws://localhost:8080/notify') ON (WINDOW_CLOSE) WHERE avg_current > 20
  INTO avg_results
  AS
    SELECT
      _twstart AS window_start,
      AVG(current) AS avg_current
    FROM measurements
    WHERE ts >= _twstart AND ts < _twend;
```

`avg_current` is an output alias in the computation query. Results whose average does not exceed 20 are still written to `avg_results`; they are simply excluded from result notifications.

**Example 2: Filter notifications based on source column values**

Suppose `quality = 0` marks an abnormal reading. Send a notification if a window contains at least one abnormal row, while computing the average current over all rows in the window. Add an abnormal-row count, `bad_rows`, to the computation results and use it in the notification condition:

```sql
CREATE STREAM quality_alarm
  INTERVAL(10s)
  FROM measurements
  NOTIFY('ws://localhost:8080/notify') ON (WINDOW_CLOSE) WHERE bad_rows > 0
  INTO quality_results
  AS
    SELECT
      _twstart AS window_start,
      AVG(current) AS avg_current,
      SUM(CASE WHEN quality = 0 THEN 1 ELSE 0 END) AS bad_rows
    FROM measurements
    WHERE ts >= _twstart AND ts < _twend;
```

This condition means that at least one row in the window is abnormal. It does not mean that the last row, or every row, is abnormal. `bad_rows` is an explicit output column, so it appears in both `quality_results` and matching notification results. If the computation query does not output `quality`, directly specifying `NOTIFY ... WHERE quality = 0` is rejected.

**Insert data and check the results**

Wait until the query shows both `avg_alarm` and `quality_alarm` as `Running`. Then run the `INSERT` separately.

```sql
SELECT stream_name, status
FROM information_schema.ins_streams
WHERE db_name = 'notify_demo' AND stream_name IN ('avg_alarm', 'quality_alarm');
```

```sql
INSERT INTO measurements
VALUES ('2025-12-09 00:00:00', 10, 0)
       ('2025-12-09 00:00:01', 20, 1)
       ('2025-12-09 00:00:10', 30, 1)
       ('2025-12-09 00:00:11', 50, 1)
       ('2025-12-09 00:00:20', 0, 1);
```

The last row advances event time to `00:00:20`, closing the first two 10-second windows. The row itself belongs to the third window, which remains open. The first two windows produce the following results and notifications:

| window_start | avg_current | bad_rows | avg_alarm result notification | quality_alarm result notification |
| --- | --- | --- | --- | --- |
| 2025-12-09 00:00:00.000 | 15 | 1 | Not sent | Sent |
| 2025-12-09 00:00:10.000 | 40 | 0 | Sent | Not sent |

Both output tables store the results for both windows; only `quality_alarm` outputs `bad_rows`. Query the output tables and compare them with the notifications received over WebSocket for each stream:

```sql
SELECT window_start, avg_current FROM avg_results
ORDER BY window_start;

SELECT window_start, avg_current, bad_rows FROM quality_results
ORDER BY window_start;
```

The first average is (10 + 20) ÷ 2 = 15 A, including the flagged reading. Appending `AND quality = 1` to the time bounds in `quality_alarm` would leave only 20 A and make `bad_rows` zero. The quality alert would be lost.

## Where the filter runs

![Pre-filtering removes both recovery readings. Filtering the calculation yields two excursion averages. Filtering notifications sends only the second window.](../../assets/stream-filter-stages.svg)

The five currents are 1, 2, 3, 4 and 5 A in arrival order. Each row shows a separate configuration with a filter at just one stage.

With 253, 248, 252, 255 and 249 V, the two closed excursions contain 2 and 3 readings. If the calculation returns `_twrownum AS n` and the notification uses `WHERE n >= 3`, both rows reach the result table and only the second close reaches the receiver. A trigger-side `PRE_FILTER(voltage > 250)` removes the recovery rows and prevents both normal closes.

A `WHERE` clause on an explicit calculation table filters the aggregate input. For example, reading the current subtable with `ts >= _twstart AND ts <= _twend AND voltage > 250` retains both close events. [Calculation input](01-calculation.md)

### Store every incident and notify only for at least three samples {#meter-alert}

Use the five voltage readings in the diagram. Meter `d1` writes one row per second starting at second 0. A WebSocket receiver listens on port 8080 on the `taosd` host.

```sql
CREATE STREAM meter_alarm_table
  EVENT_WINDOW(START WITH voltage > 250 END WITH voltage <= 250)
  FROM meters PARTITION BY tbname
  NOTIFY('ws://localhost:8080/notify') ON (WINDOW_CLOSE) WHERE n >= 3
  INTO meter_alarm_log
  AS SELECT _twstart AS ts, _twend AS recovery_time, _twrownum AS n;
```

| Readings | `ts` and `recovery_time` in the table | `n` | Receiver |
| --- | --- | --- | --- |
| 253, 248 V | Seconds 0 and 1 | 2 | No notification |
| 252, 255, 249 V | Seconds 2 and 4 | 3 | Gets the second result |

The count `n` includes the recovery reading. For three consecutive readings above 250 V, use `TRUE_FOR(START(COUNT 3))` in the [event window](../02-triggers/07-event.md#debounce). This input never reaches three consecutive high readings.

## CALC_NOTIFY_ONLY {#calc-notify-only}

If you need only the second incident's notification, replace `meter_alarm_table` with this definition. `CALC_NOTIFY_ONLY` keeps the calculation and notification and omits `INTO`. The query is still needed to produce `n`.

```sql
CREATE STREAM meter_alarm_only
  EVENT_WINDOW(START WITH voltage > 250 END WITH voltage <= 250)
  FROM meters PARTITION BY tbname
  STREAM_OPTIONS(CALC_NOTIFY_ONLY)
  NOTIFY('ws://localhost:8080/notify') ON (WINDOW_CLOSE) WHERE n >= 3
  AS SELECT _twstart AS ts, _twend AS recovery_time, _twrownum AS n;
```

This stream writes no result table. The receiver reads computed rows from the `result.data` array in the [notification payload](05-notification-payload.md#read-result).

[Full CREATE STREAM syntax](../07-reference/01-create-stream.md)

---
title: "Compare Trigger Types"
sidebar_position: 1
toc_max_heading_level: 4
---

Should the calculation still run on schedule if a meter goes silent? If so, use `PERIOD`. Otherwise, choose the trigger by what matters to the report, such as sample timestamps, changes in values, or a number of readings. **Event time** comes from the reading. **System time** comes from the server clock.

| Type | Trigger condition | Example |
| --- | --- | --- |
| [Scheduled Trigger (PERIOD)](period.md) | Schedule by wall clock, even without writes | Scheduled report |
| [Sliding Trigger (SLIDING)](sliding.md) | Advance when event time crosses a step | Refresh a daily total as readings advance |
| [Time Window (INTERVAL)](interval.md) | Assign readings to fixed-width windows | Average current for each minute |
| [Session Window (SESSION)](session.md) | Separate sessions when the gap exceeds a threshold | Separate bursts of activity |
| [State Window (STATE_WINDOW)](state.md) | Split on a change of state | Measure time in a high-voltage state |
| [Event Window (EVENT_WINDOW)](event.md) | Form an event from start and end conditions | Record an excursion until recovery |
| [Count Window (COUNT_WINDOW)](count.md) | Form windows over a number of qualifying rows | Aggregate every ten readings |
| [Nested Windows (WINDOW)](nested.md) | Evaluate a leaf window within enclosing windows | Detect excursions during a run |

## What makes a once-a-minute calculation run?

A meter takes a reading at 10:00:40 and loses its connection. At 10:02, the server has received nothing newer than 10:00:40. With default options, the three triggers behave as follows.

| Requirement | Trigger | While the meter is offline |
| --- | --- | --- |
| Check for reports at each whole minute | `PERIOD(1m)` | The system clock can trigger a check at 10:01 and 10:02. The query decides which records to check. |
| Update a shift total each time the readings advance by a minute | `SLIDING(1m)` | Event time is still 10:00:40. The next tick has not occurred. The query defines the range for the total. |
| Compute a separate average current for each minute | `INTERVAL(1m)` | The 10:00 window stays open until event time in this group reaches 10:01:00. |

To update a five-minute average every minute, use `INTERVAL(5m) SLIDING(1m)`. The first value sets the width of each window. The second sets the distance between consecutive starts.

## Record every state or only the incident? {#state-or-event}

A meter reports voltage once a second. The workshop considers readings above 250 V high. Use a [state window](state.md) to count samples in each normal and high period. Use an [event window](event.md) to capture the entire incident through recovery.

![Voltage exceeds 250 V at 2 and 3 seconds. The 249 V reading at 4 seconds starts a normal state and is the last reading of the high-voltage event.](../../assets/stream-state-or-event.svg)

Both examples use the default close trigger. When 249 V arrives at second 4, `STATE_WINDOW(voltage > 250)` closes a high state containing two readings. `EVENT_WINDOW(START WITH voltage > 250 END WITH voltage <= 250)` closes an event containing three. Before averaging the readings, decide whether to include the recovery sample.

## Actions after a trigger

The trigger determines when to process data. Choose the output based on what the report or alert needs.

| Desired result | Clauses |
| --- | --- |
| Send a message when the device recovers | `NOTIFY` only, omitting `AS SELECT` and `INTO` |
| Store a minute average | `INTO` and `AS SELECT` |
| Store the average and notify the operator | `NOTIFY`, `INTO`, and `AS SELECT` |
| Send the average without storing it | `STREAM_OPTIONS(CALC_NOTIFY_ONLY)`, `NOTIFY`, and `AS SELECT`, omitting `INTO` |

See [Calculation Queries and Input Rows](../results/calculation.md) and [Event Notifications](../results/notifications.md).

[Full CREATE STREAM syntax](../reference/create-stream.md)

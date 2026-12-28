---
title: "State Window (STATE_WINDOW)"
sidebar_position: 6
toc_max_heading_level: 4
---

`STATE_WINDOW` groups consecutive readings in the same state. To count how many successive readings exceed 250 V, define the state as `voltage > 250`. Adjacent readings of 253 V and 255 V both belong to the same high-voltage window.

## Count samples in each run of a state

```sql
CREATE STREAM meter_state_runs STATE_WINDOW(voltage > 250)
  FROM meters PARTITION BY tbname INTO meter_runs
  AS SELECT _twstart AS ts, _twend AS end_time, _twrownum AS samples;
```

Starting at second 0, the meter reports 248, 249, 253, 255 and 249 V at one-second intervals. At second 2 the voltage rises. The first result covers seconds 0 and 1 and counts two samples. At second 4 the voltage falls. The second result covers seconds 2 and 3 and also counts two samples. The new state starting at second 4 is still open. Window placeholders supply all three values directly.

[Compare state and event boundaries](comparison.md#state-or-event)

## EXTEND: which state owns the gap? {#extend}

One meter last reports normal voltage at second 1 and first reports high voltage at second 4. `EXTEND(0)` leaves the boundaries at the respective samples. `EXTEND(1)` extends the old state up to the tick before the new one starts. `EXTEND(2)` assigns the gap to the new state. The diagram uses millisecond precision.

![Normal and high-voltage window boundaries between seconds 1 and 4 for each EXTEND value.](../../assets/stream-state-extend.svg)

One meter reports 248, 249, 253, 254 and 247 V at seconds 0, 1, 4, 5 and 8. The last reading closes the high-voltage window. The first two closed windows have the following boundaries, in seconds.

| Setting | Normal window | High-voltage window |
| --- | --- | --- |
| `EXTEND(0)` | [0, 1] | [4, 5] |
| `EXTEND(1)` | [0, 3.999] | [4, 7.999] |
| `EXTEND(2)` | [0, 1] | [1.001, 5] |

## Which state owns a one-reading spike?

Use `voltage > 250` as the state, `TRUE_FOR(START(COUNT 2), END(COUNT 2))` for confirmation, and the default `EXTEND(0)`. Starting at second 0, one meter reports 248, 249, 253, 247, 252, 255, 249 and 248 V at one-second intervals.

| Time | Effect on the window |
| --- | --- |
| Seconds 0 through 3 | The first two readings confirm the normal state. The 253 V spike at second 2 subsides at second 3. All four readings belong to the normal window. |
| Seconds 4 and 5 | Two successive high readings confirm the switch. The new window starts at second 4. The closed normal window spans seconds 0 through 3, and its `MAX(voltage)` is still 253 V. |
| Seconds 6 and 7 | Two successive normal readings confirm recovery. The closed high window contains just the readings at seconds 4 and 5. |

## Syntax and behavior

```sql
STATE_WINDOW(state_expr [, state_expr ...]) [EXTEND(extend_val)] [ZEROTH_STATE(zeroth_val [, zeroth_val ...])] [TRUE_FOR(true_for_expr)]
```

Specify a trigger table. On a supertable, group by `tbname` so each device tracks its own state. By default, a change in any key closes the current window and starts another at the changed row. Calculation occurs at close. With `PRE_FILTER`, only rows that pass the filter affect state changes.

| Parameter | Decision | Values |
| --- | --- | --- |
| `state_expr` | Which readings belong together? | One or more columns, tags, or expressions returning integers, Boolean values, or `VARCHAR`. Expressions can use `CASE WHEN`, `IF`, and `CAST`. For floating-point current, use a condition such as `current > 10`. |
| `EXTEND` | Which state owns a sampling gap? | The default `0` uses actual sample times. `1` extends the previous state to one timestamp unit before the next start. `2` starts the next state one unit after the previous end. See the [boundary diagram](#extend). |
| `ZEROTH_STATE` | Which state should be omitted from the report? | Supply a constant convertible to each corresponding key type, or `NO_ZEROTH` to skip that position. The window is filtered only if all participating positions match. |
| `TRUE_FOR` | Should a brief change count? | Filter the entire window or use `START` and `END` to confirm a transition. See [Confirming state changes](#state-confirmation). |

### Missing state keys {#null-keys}

A missing value for a single key does not introduce a new state. For example, with the default settings and the sequence `1, 1, NULL, 1, 2`, the first window includes rows 1 through 4 and `_twrownum` is 4. Use `PRE_FILTER` to exclude missing readings from evaluation entirely.

For multiple keys, TDengine uses neighboring states to assign a run of partially missing keys. The table shows where the middle rows go.

| Input sequence (state keys) | `EXTEND(0)` | `EXTEND(1)` | `EXTEND(2)` |
| --- | --- | --- | --- |
| `(1, 10) -> (1, NULL) -> (1, 20)` | Merge into previous | Merge into previous | Merge into next |
| `(1, 'a') -> (1, NULL) -> (2, 'a')` | Merge into previous | Merge into previous | Independent window |
| `(1, 'a') -> (NULL, 'b') -> (1, 'b')` | Merge into next | Independent window | Merge into next |
| `(1, 'a') -> (NULL, 'b') -> (2, 'a')` | Independent window | Independent window | Independent window |

If a consecutive partial-`NULL` run contains all-`NULL` rows in the middle, those all-`NULL` rows are handled together with that run. For example, in `(1, 'a') -> (1, NULL) -> (NULL, NULL) -> (1, NULL) -> (2, 'a')`, the three middle rows are handled together: `EXTEND(0)` and `EXTEND(1)` merge them into the previous window, while `EXTEND(2)` keeps them as an independent window.

### Choose a voltage limit by workshop {#tag-state}

Workshop 1 has a limit of 250 V and other workshops use 240 V. The `groupId` tag selects the limit. A 245 V reading is normal in workshop 1 and high elsewhere.

```sql
CREATE STREAM s_tag_state
  STATE_WINDOW(voltage > CASE WHEN groupId = 1 THEN 250 ELSE 240 END)
  FROM meters
  PARTITION BY tbname
  INTO meters_state_out
  AS
    SELECT
      _twstart AS ts,
      _twend AS te,
      _twrownum AS cnt;
```

### Omit stopped periods with ZEROTH_STATE {#zeroth-state}

Equipment log `ntb(ts TIMESTAMP, s1 INT, s2 INT)` has two state codes. For `s1`, 1 means stopped and 2 means running. The mode `s2` is 10 or 20 for two different speeds. The report distinguishes speeds while running and omits stopped periods.

```sql
CREATE STREAM s_multi_state
  STATE_WINDOW(s1, s2) EXTEND(0) ZEROTH_STATE(1, NO_ZEROTH)
  FROM ntb
  PARTITION BY tbname
  INTO result_table
  AS
    SELECT
      _twstart AS ts,
      _twend AS te,
      _twrownum AS cnt;
```

Starting at second 0, write one pair per second in this order, `(1, 10)`, `(1, 20)`, `(2, 10)`, `(2, 10)`, `(2, 20)` and `(1, 20)`. The first two windows are stopped periods and produce no rows. The speed change at second 4 closes a run covering seconds 2 and 3 with `cnt` equal to 2. Stopping at second 5 closes a one-reading run at second 4 with `cnt` equal to 1.

The stream above cuts a new window whenever either `s1` or `s2` changes. Zero-state filtering is applied only to `s1 = 1`; `s2` does not participate in zero-state matching.

### Confirming state changes {#state-confirmation}

| Expression | What determines the result |
| --- | --- |
| `TRUE_FOR(5s)` | Report states lasting at least five seconds |
| `TRUE_FOR(COUNT 3)` | Report states containing at least three readings |
| `TRUE_FOR(5s AND COUNT 3)` | Require both limits. Use `OR` to accept either |
| `TRUE_FOR(START(COUNT 2), END(COUNT 3))` | Two consecutive readings confirm a new state. Three consecutive readings outside the old state confirm its end |

Durations accept milliseconds through weeks. See [Time Units](../../05-tdengine-sql/01-datatype.md#time-units).

`TRUE_FOR(COUNT 3)` requires at least three readings in the state itself. `TRUE_FOR(END(COUNT 3))` waits for three consecutive readings outside the old state before confirming its end. If the old state returns after just two readings, both still belong to the old window.

The table `temp_tb_1(ts TIMESTAMP, status INT)` stores a machine state code that can fluctuate briefly. The following stream requires two consecutive readings to confirm a new state and three to confirm the end of the previous state.

```sql
CREATE STREAM s_state_debounce
  STATE_WINDOW(status) TRUE_FOR(START(COUNT 2), END(COUNT 3))
  FROM temp_tb_1
  INTO state_debounce_out
  AS SELECT _twstart AS ts, _twend AS te, _twrownum AS cnt;
```

Report `1, 1, 2, 1, 2, 2, 2, 1, 1, 1` once per second starting at second 0. The brief change at second 2 reverses, so the first window spans seconds 0 through 3 with `cnt = 4`. The reading at second 6 confirms departure from state 1. The reading at second 9 confirms departure from state 2. The second window spans seconds 4 through 6 with `cnt = 3`.

Why does the second window start at second 4 if the change is confirmed at second 6? The reading at second 4 starts the uninterrupted sequence outside state 1. Confirmation comes later, but the boundary stays at the first reading of that sequence. State output and `ZEROTH_STATE` use the confirmed state. Aggregates such as averages and maxima still use the original readings.

**Check these limits when configuring confirmation.**

- Configure `START` and `END` independently. Each accepts a duration, `COUNT`, or both joined by `AND` or `OR`. A zero value removes that constraint.
- `START` requires consecutive readings with identical, complete state keys. A partial key can count toward leaving a state only if a known key differs. A row with all keys `NULL` interrupts a sequence awaiting confirmation.
- Duration checks require readings. A device reporting only changes `A → B → A` supplies a single B reading, even if B lasts minutes. It cannot establish `END(30s)`. Report periodically or choose a condition suited to the data. At the end of input or on `MAX_DELAY`, the stream can output only the portion whose window is known.
- `START` and `END` thresholds cannot reference tags. These settings apply only to single-level state windows. No layer of a [nested window](nested.md#layers) accepts explicit state `START` or `END`, even with zero thresholds.
- With an effective confirmation threshold, state expressions and `PRE_FILTER` must give the same answer when processing resumes after recovery. They cannot use `RAND`, current-time functions, or user-defined functions. A threshold that imposes no constraint, such as `START(COUNT 0)` or `START(0s OR COUNT 2)`, does not impose this restriction.

[Full CREATE STREAM syntax](../reference/create-stream.md)

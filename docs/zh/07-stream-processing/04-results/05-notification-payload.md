---
title: "通知消息格式"
toc_max_heading_level: 4
---

一条 WebSocket 消息是一个 JSON 对象，里面可以有多个流，每个流可以有多个事件。接收端应逐个遍历 `streams[]` 和 `events[]`。下面是[按平均电流发送通知](04-notifications.md#notify-where)的第二个 10 秒窗口。它只含一条结果，平均电流为 40 A。

通过 SQL 读取[持久化通知](06-notification-persistence.md#table)时，`msg` 只包含下例中 `streams` 数组内的一个对象。直接读取 `msg` 中的 `streamName` 和 `events`，从通知表的 `ts`、`messageId` 两列取行键。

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

- 用 `streamName` 确认是哪条流。上例的触发表是普通表，没有按子表分组，因此 `triggerTableName` 为空字符串。`tableName` 是结果表名。
- 用 `eventType` 区分开窗、关窗和其他事件。只发事件信息时可以没有 `result`，此时仍然要处理事件。
- 用 `messageId` 识别整条消息。在同一条流、同一分组内，可用 `triggerId` 关联开窗和关窗。不同的流或窗口可能有相同的 `triggerId`，仅凭它去重可能丢掉通知。

## 从通知中读取计算结果 {#read-result}

按 `result.data` 中的列名读取各行。下例中，`curSize` 是返回的结果行数，`n` 是源电表在窗口内的采样数，两者不同。

例如，[保留全部记录、只通知一次](04-notifications.md#meter-alert) 的示例中，`d1` 第二次事件从第 2 秒持续到第 4 秒。假设第 0 秒的毫秒时间戳为 `1767232800000`，接收端在 `events` 中读到的关键字段如下。这里仅展示该事件的部分字段。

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

`result.data[0].n` 为 3，表示窗口内共有 3 条采样。`result.curSize` 为 1，表示本次通知包含 1 行计算结果。`triggerCondition.fieldValues.voltage` 为 249，表示使窗口关闭的电压。若查询返回多行，逐行读取 `data` 数组中的列名和对应值。

无论使用哪种触发方式，一次计算的结果都可能分成多批发送。按序接收时，可用 `streamName`、`groupId`、`eventType` 和 `triggerId` 匹配当前一轮计算的各批结果。收到 `result.finish = true` 后，这一轮结束。

- `result.curOffset` 表示本批之前已有多少行结果符合通知条件。第一批从 0 开始，下一批的偏移量应等于上一批的 `curOffset` 加上 `curSize`。
- 只有最后一批的 `result.finish` 为 `true`。如果只有一批，`curOffset` 为 0，`finish` 为 `true`。

收到最后一批后，还要检查偏移量是否从 0 开始且连续。例如，第一批有 10 行，第二批的偏移量却是 15，说明中间缺了 5 行。

下一轮计算可能复用这四个字段。例如，使用 `COUNT_WINDOW(1)` 时，同组内时间戳相同、主键值不同的两行各自形成一个窗口。两条关窗通知的这四个字段可以完全相同，偏移量都从 0 开始。若末批丢失或批次乱序，仅凭这四个字段无法可靠区分两轮结果。

接收端应先检查 `result` 是否存在，再遍历 `data`。数组可能为空，即使 `curSize` 大于零，也不要直接假定 `data[0]` 存在。

换用[只发通知的 `meter_alarm_only`](04-notifications.md#calc-notify-only)，接收端仍能读到 `n = 3` 和 `triggerTableName = "d1"`。这条流省略了 `INTO`，不会创建输出表。即使消息中没有 `tableName`，接收端也应处理这条告警。

## 通知时间字段 {#notification-time}

下表说明单层触发的时间字段，单位均为自 Unix epoch 起的毫秒数。

| 字段 | 应用场景 | 含义 |
| --- | --- | --- |
| 根级 `timestamp` | 所有消息 | 生成消息的系统时间 |
| `eventTime` | 窗口开关事件 | 窗口起点。上例在第 4 秒关窗，`eventTime` 对应第 2 秒。 |
| `windowStart`、`windowEnd` | 窗口触发 | 事件所对应的窗口边界。关窗时才有 `windowEnd`。 |
| `windowStart`、`windowEnd` | `Period`、`Sliding` 的 `ON_TIME` | 定时触发两者都取调度时间。滑动触发给出[本步的时间范围](#time-bounds)。`eventTime` 取 `windowStart`。 |
| `idleStart`、`idleEnd` | `IDLE`、`RESUME` | 从最后一次收到数据到本次事件的时间范围。`eventTime` 取 `idleStart`。 |

### 计算查询和事件通知的时间边界 {#time-bounds}

单层实时流中，只发事件信息与发送计算结果时，时间边界的写法可能不同。下表使用毫秒精度，时间均从 10:00:00 起算。

| 触发方式与读数范围 | 只写 `NOTIFY`，无计算 | 带计算结果的通知 | 查询原表的时间条件 |
| --- | --- | --- | --- |
| `INTERVAL(10s)`，第一段 10 秒 | `windowEnd` 为第 9.999 秒 | `windowEnd` 为第 10 秒 | `ts >= _twstart AND ts < _twend` |
| 独立 `SLIDING(5s)`，从第 0 秒到第 5 秒的一步 | `windowStart` 为第 0.001 秒 | `windowStart` 为第 0 秒 | `ts > _tprev_ts AND ts <= _tcurrent_ts` |

这两种表示选中的读数范围相同。接收端要复现计算范围时，可以把计算使用的时间占位符直接作为结果列输出。

[嵌套窗口](../02-triggers/09-nested.md) 的通知使用叶层事件。`eventTime` 为生成事件时的系统毫秒时间，窗口边界保留原时间精度，空闲时间字段保留纳秒精度。计算结果中的时间列由计算查询决定，解析时请与通知外层字段区分。

## 根级字段说明

| 字段 | 类型 | 用途 |
| --- | --- | --- |
| `messageId` | 字符串 | 标识整条消息，可用于追踪和去重 |
| `timestamp` | 整数 | 消息生成时的 Unix 毫秒时间戳 |
| `streams` | 数组 | 消息包含的流 |

## stream 对象的字段说明

`streamName` 是流名，包含所属数据库。`events` 是该流的事件数组。同一条消息中的事件类型可以不同。

## event 对象的字段说明

### 通用字段

| 字段 | 含义 |
| --- | --- |
| `triggerTableName` | 源子表名，不带库名。按 `tbname` 分组时提供，虚拟表使用虚拟子表名。仅按标签分组、不分组或取不到名称时为 `""` |
| `tableName` | 可选的输出表名。部分版本在无结果表时也会填入流名。不要根据此字段判断是否存表 |
| `eventType` | 本次发生了什么，可为 `ON_TIME`、`WINDOW_OPEN`、`WINDOW_CLOSE`、`IDLE`、`RESUME` |
| `eventTime` | [事件时间](#notification-time)，单位为毫秒 |
| `triggerType` | 触发方式，可为 `Period`、`Sliding`、`Interval`、`State`、`Session`、`Event`、`Count` |
| `groupId` | 字符串形式的分组 ID。仅按子表分组时对应子表 UID，不分组时为 `"0"` |
| `triggerId` | 字符串形式的触发标识。开窗和关窗共享标识，停报和恢复也可配对。故障重启后同一事件可能重发，标识不变 |
| `result` | 有计算结果时，按 [result.data](#read-result) 读取。不要假设每个关窗事件都带计算结果 |

### 定时触发相关字段

`Period` 的 `ON_TIME` 消息中，`windowStart` 和 `windowEnd` 都是本次调度时间。两者之差不能用来计算调度周期。

### 滑动触发（Sliding）相关字段

`Sliding` 的 `ON_TIME` 消息中，`windowEnd` 是本次触发点。`windowStart` 可能是上次触发点，也可能比它晚一个时间精度单位，见[时间边界](#time-bounds)。按采样时间查询这一步的读数时，使用 [`_tprev_ts` 和 `_tcurrent_ts`](../02-triggers/03-sliding.md)。

### 时间窗口（Interval）相关字段

`WINDOW_OPEN` 带 `windowStart`，`WINDOW_CLOSE` 另带 `windowEnd`。详见[时间边界](#notification-time)。

### 状态窗口相关字段

`State` 在开窗时提供 `windowStart`、`prevState` 和 `curState`。首次开窗的 `prevState` 是 JSON `null`。关窗时提供 `windowStart`、`windowEnd`、`curState` 和 `nextState`。

状态键按 `STATE_WINDOW` 中的顺序组成数组，单列也是数组。下面依次是单列开窗和双列关窗的状态字段。

```json
{"prevState":[1],"curState":[2]}
```

```json
{"curState":[2, "a"],"nextState":[2, "b"]}
```

### 会话窗口相关字段

`Session` 开窗时提供 `windowStart`。关窗时增加 `windowEnd`，表示本次会话最后一条读数的时间。下一次会话的第一条读数可能更晚才到达。

### 事件窗口相关字段

`Event` 开窗时给出 `windowStart`，关窗时增加 `windowEnd`。以下字段说明为什么触发。

- `triggerCondition.fieldValues` 记录触发条件所用的列名和值，如关窗读数中的 `voltage = 249`。
- `triggerCondition.conditionPath` 标识命中的条件。在[多条件事件树](../02-triggers/07-event.md)中，最外层路径是 `""`，第一层从 `"0"`、`"1"` 开始，多级使用 `"0.1"` 等路径。普通单条件事件也可能写成 `"0"`。
- `parentTriggerId` 按从根到直接父节点的顺序列出祖先的 `triggerId`。最外层没有祖先，值为 `[]`。同一条件可多次命中，不能用路径代替 `triggerId` 关联开关窗。

### 计数窗口相关字段

`Count` 的 `windowStart` 是本组窗口的首条读数时间。关窗时的 `windowEnd` 是该窗口末条读数时间。要知道具体条数，可以在计算结果中输出 `_twrownum`。

### 空闲触发相关字段

同时订阅停报和恢复时，同一分组的一次停报对应一对 `IDLE`、`RESUME` 事件，两者共享 `triggerId`。以 [30 秒未上报就通知](../03-processing/01-trigger-events.md#idle-timeout) 为例，最后一条读数在 10:00:00 到达，10:00:30 发出停报通知，10:00:40 恢复。

| 字段 | `IDLE` | `RESUME` |
| --- | --- | --- |
| `idleStart` | 10:00:00，最后一次收到数据 | 10:00:00，同一次停报的起点 |
| `idleEnd` | 10:00:30，确认停报 | 10:00:40，重新收到数据 |
| `idleDurationMs` | 30,000 | 40,000 |

表中把时间戳换成了时刻。单层触发的 `idleStart` 和 `idleEnd` 是 Unix 毫秒时间戳，嵌套窗口保留纳秒精度。`idleDurationMs` 始终是按单调时钟计算的毫秒数，实际通知时刻还受调度影响。

[查看完整建流语法](../07-reference/01-create-stream.md)

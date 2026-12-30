---
title: "事件通知"
toc_max_heading_level: 4
---

`NOTIFY` 选择哪些事件或计算结果需要通知。可以通过 WebSocket 推送、[保存到通知库](06-notification-persistence.md)，也可以同时使用两种方式。

| 需求 | 建流时怎么写 |
| --- | --- |
| 电压恢复时只报告设备和时间 | [只写 NOTIFY](../05-performance.md#event-only)，省略 `AS SELECT` 和 `INTO` |
| 只把达到条件的计算结果发给值班员 | 使用 [CALC_NOTIFY_ONLY](#calc-notify-only)、`NOTIFY` 和 `AS SELECT` |
| 保存每次事件，只通知其中一部分 | 同时写 `NOTIFY ... WHERE`、`INTO` 和 `AS SELECT`，见[电表告警](#meter-alert) |
| 接收端离线时仍希望事后查询告警 | 使用 `NOTIFY()` 和 [NOTIFY_PERSIST](06-notification-persistence.md#meter-history)，需要推送时在括号内加上地址 |

```sql
[notification_definition]

notification_definition:
  NOTIFY([url [, ...]]) [ON (event_types)] [WHERE condition]
    [NOTIFY_OPTIONS(NOTIFY_HISTORY)] [NOTIFY_PERSIST('db_name')]

event_types:
  event_type [| event_type ...]

event_type: {WINDOW_OPEN | WINDOW_CLOSE | IDLE | RESUME}
```

## 选择事件和通知条件 {#events}

- `NOTIFY()` 只用于指定了 `NOTIFY_PERSIST('db_name')` 的流。空字符串 `NOTIFY('')` 无效。持久化与推送使用相同的事件选择和过滤条件。
- `ON (...)` 选择接收端订阅的事件，多个关键字用 `|` 分隔，例如 `ON (WINDOW_OPEN | WINDOW_CLOSE)`。窗口触发必须指定 `ON`。定时触发和独立 `SLIDING` 的常规通知省略 `ON`，消息里的 `ON_TIME` 不能写进 SQL。
- `IDLE` 和 `RESUME` 分别表示停报和恢复，需同时设置 [IDLE_TIMEOUT](../03-processing/01-trigger-events.md#idle-timeout)。
- `WHERE` 只筛选计算结果中的行。只有条件为 `TRUE` 的行进入通知，若全部为 `FALSE` 或 `NULL`，本次结果通知就不发送。它要求有 `AS` 查询，只能引用计算输出的列、表达式或别名以及常量。
- 默认不发送历史通知。建流时设置 `NOTIFY_OPTIONS(NOTIFY_HISTORY)` 后，历史计算和手动重算都会沿用通知规则。也可[只为一次重算开启](../06-operations/03-manual-recalculation.md#notify-history)。事件窗口重算后可能再次发送 `WINDOW_CLOSE`，接收端可在同一个流内按 `triggerId` 更新 `windowEnd`。目前不支持 `ON_FAILURE_PAUSE`。

[EVENT_TYPE](../03-processing/01-trigger-events.md#event-type) 选择何时计算，`NOTIFY ... ON` 选择何时通知。如果保留默认关窗计算，同时订阅开窗和关窗，开窗通知只有事件信息，**不受结果条件限制**。只需要符合计算条件的关窗告警时，用 `ON (WINDOW_CLOSE)`。

## 接收地址 {#endpoint}

每个地址用引号包围，包含协议、主机名或 IP 地址、端口，可带路径和查询参数。多个地址用逗号分隔。`ws://localhost:8080/notify` 中的 `localhost` 指运行 `taosd` 的主机。

通知地址支持 `ws://` 和 `wss://`。使用 `wss://` 时，服务端证书必须有效、受信任，且与 URL 中的主机名匹配。使用 IP 地址连接时，证书的主题备用名称（SAN）必须包含该 IP 地址。证书校验不影响普通 `ws://` 连接。

私有通知服务需要将其 CA 证书加入各个 taosd 运行环境中 libcurl 使用的信任库，容器部署时也需要配置容器内的信任库。仓库自带的 libcurl 在 Linux 和 macOS 上使用构建时选定的 CA 证书文件或目录，在 Windows 上使用系统根证书库。升级前，应配置私有 CA 信任，并更换过期或与通知 URL 不匹配的证书。不受信任或无效的证书会导致通知连接失败；流通知不提供关闭证书校验的选项。

## 按条件发送通知 {#notify-where}

同一个 10 秒窗口可能电流正常，但传感器报告了数据异常。下面对同一批读数建立两条流，分别按平均电流和数据质量发送通知。两条流都保留完整的计算结果。

本例需要额外的质量标记 `quality`，因此使用普通表 `measurements`，整张表对应一个传感器。运行前准备可用的 snode 和 `ws://localhost:8080/notify` 接收服务。客户端和服务端时区均为 `Asia/Shanghai`，数据库精度为毫秒。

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

**示例一：按计算结果过滤通知**

每个 10 秒窗口关闭时计算平均电流，只有平均值大于 20 时才发送结果通知：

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

`avg_current` 是计算查询的输出别名。平均值不超过 20 的结果仍然写入 `avg_results`，只是不会出现在结果通知中。

**示例二：根据原始列值过滤通知**

假设 `quality = 0` 表示异常，要求窗口内只要有一条异常记录就通知，同时仍对窗口内全部记录计算平均电流。可以在计算结果中增加异常行数 `bad_rows`，再根据它筛选通知：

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

这里判断的是“窗口内至少有一条异常记录”，不等同于“最后一条记录异常”或“全部记录异常”。`bad_rows` 是显式输出的结果列，会同时保存在 `quality_results` 和匹配的通知结果中。如果计算查询未输出 `quality`，直接使用 `NOTIFY ... WHERE quality = 0` 会被拒绝。

**写入数据并核对结果**

等查询显示 `avg_alarm`、`quality_alarm` 均为 `Running` 后，再单独执行下面的 `INSERT`。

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

最后一行使事件时间推进到 `00:00:20`，关闭前两个 10 秒窗口；它自身属于第三个尚未关闭的窗口。前两个窗口的计算和通知情况如下：

| window_start | avg_current | bad_rows | avg_alarm 结果通知 | quality_alarm 结果通知 |
| --- | --- | --- | --- | --- |
| 2025-12-09 00:00:00.000 | 15 | 1 | 不发送 | 发送 |
| 2025-12-09 00:00:10.000 | 40 | 0 | 发送 | 不发送 |

两个输出表均保存这两个窗口的计算结果，其中 `bad_rows` 仅由 `quality_alarm` 输出。可以查询输出表，并与 WebSocket 接收到的两个流的通知分别对照：

```sql
SELECT window_start, avg_current FROM avg_results
ORDER BY window_start;

SELECT window_start, avg_current, bad_rows FROM quality_results
ORDER BY window_start;
```

第一个窗口的平均值是 (10 + 20) ÷ 2 = 15 A，异常读数也参加了计算。若在 `quality_alarm` 查询的时间条件后加 `AND quality = 1`，只剩下 20 A 这一条，`bad_rows` 也会变成 0，原本应该发送的质量告警就会消失。

## 区分三处过滤

![对同一组读数，预过滤会排除两条恢复记录，计算侧过滤只计算电压高于 250 V 时的均值，通知过滤只发送第二个窗口的结果。](../../assets/stream-filter-stages.svg)

图中五条读数的电流依次为 1、2、3、4、5 A。三行分别表示三种配置，每次只在一个位置过滤。

以 253、248、252、255、249 V 为例，电压从高于 250 V 到恢复正常，两次事件分别包含 2 条和 3 条读数。若计算输出 `_twrownum AS n`，通知加 `WHERE n >= 3`，结果表仍有两行，接收端只收到第二次关窗的结果。把条件改放到 `PRE_FILTER(voltage > 250)` 会删掉恢复行，两个事件都无法正常关闭。

显式计算表的 `WHERE` 只筛聚合输入。例如读取当前子表，限定 `ts >= _twstart AND ts <= _twend AND voltage > 250`，仍保留两次关窗。[计算查询与数据范围](01-calculation.md)

### 保留全部记录，只通知采样数达到 3 的事件 {#meter-alert}

下面沿用图中的 5 条电压读数。假设 `d1` 从第 0 秒开始每秒写入一条，WebSocket 服务运行在 `taosd` 所在主机的 8080 端口。

```sql
CREATE STREAM meter_alarm_table
  EVENT_WINDOW(START WITH voltage > 250 END WITH voltage <= 250)
  FROM meters PARTITION BY tbname
  NOTIFY('ws://localhost:8080/notify') ON (WINDOW_CLOSE) WHERE n >= 3
  INTO meter_alarm_log
  AS SELECT _twstart AS ts, _twend AS recovery_time, _twrownum AS n;
```

| 采样电压 | 结果表中的 `ts` 和 `recovery_time` | `n` | 接收端 |
| --- | --- | --- | --- |
| 253、248 V | 第 0 秒、第 1 秒 | 2 | 不发送 |
| 252、255、249 V | 第 2 秒、第 4 秒 | 3 | 发送第二个事件的结果 |

`n` 包括最后一条恢复读数。若要求连续 3 条电压都高于 250 V，应该在 [事件窗口](../02-triggers/07-event.md#debounce) 中指定 `TRUE_FOR(START(COUNT 3))`。这 5 条读数没有连续 3 次高压。

## CALC_NOTIFY_ONLY {#calc-notify-only}

沿用电表示例，如果只需要第二次事件的通知，无需保留结果表，使用下面的定义代替 `meter_alarm_table`。`CALC_NOTIFY_ONLY` 保留计算和通知，省略 `INTO`。这里仍需计算查询提供 `n`。

```sql
CREATE STREAM meter_alarm_only
  EVENT_WINDOW(START WITH voltage > 250 END WITH voltage <= 250)
  FROM meters PARTITION BY tbname
  STREAM_OPTIONS(CALC_NOTIFY_ONLY)
  NOTIFY('ws://localhost:8080/notify') ON (WINDOW_CLOSE) WHERE n >= 3
  AS SELECT _twstart AS ts, _twend AS recovery_time, _twrownum AS n;
```

这条流不写结果表。接收端从 [通知消息](05-notification-payload.md#read-result) 的 `result.data` 数组读取计算结果。

[查看完整建流语法](../07-reference/01-create-stream.md)

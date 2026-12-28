---
title: "通知持久化"
sidebar_position: 6
toc_max_heading_level: 4
---

夜班时告警接收服务短暂离线。早班想用 SQL 查哪些电表出现过高电压，可以在建流时加上 `NOTIFY_PERSIST('db_name')`，把符合通知条件的事件保存到指定数据库。

| 需要什么 | 通知子句（以关窗为例） |
| --- | --- |
| 只在线推送 | `NOTIFY('ws://localhost:8080/notify') ON (WINDOW_CLOSE)` |
| 只保存通知，供以后查询 | `NOTIFY() ON (WINDOW_CLOSE) NOTIFY_PERSIST('alarm_log')` |
| 推送并保存 | `NOTIFY('ws://localhost:8080/notify') ON (WINDOW_CLOSE) NOTIFY_PERSIST('alarm_log')` |

`NOTIFY()` 省略地址时必须指定通知库，此时不建立 WebSocket 连接。`NOTIFY('')` 是无效地址。`INTO` 决定是否保存计算结果，`NOTIFY_PERSIST` 决定是否保存通知。只需要事件时间等信息时可省略 `AS` 和 `INTO`。需要在通知里带上计算结果时，可使用 [CALC_NOTIFY_ONLY](notifications.md#calc-notify-only)，也可同时写结果表。

## 只保存符合条件的电压告警 {#meter-history}

启用前先升级集群中的所有节点。建流时通知库必须已存在，建流用户需要该库的 `USE` 权限。下面先创建一个微秒精度的通知库，再在毫秒精度的 `test` 库中建流。已有通知库时，跳过第一条语句并替换库名。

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

以 `test.meters` 的子表 `d1` 为例。假设下面这段时间还没有其他数据。等流进入 `Running` 后，再写入五条读数。

```sql
INSERT INTO d1 (ts, voltage) VALUES
  ('2026-01-01 10:00:00', 253)
  ('2026-01-01 10:00:01', 248)
  ('2026-01-01 10:00:02', 252)
  ('2026-01-01 10:00:03', 255)
  ('2026-01-01 10:00:04', 249);
```

和[电表告警](notifications.md#meter-alert)一样，恢复读数也计入窗口。第一次从 253 V 到 248 V，只有两条读数。第二次从 252 V 到 249 V，包含三条读数。只有第二次关窗满足 `n >= 3`。稍后查询最近的通知。

```sql
SELECT ts, `messageId`, msg
FROM alarm_log.stream_notifications
WHERE stream_name = 'test.meter_alarm_history'
ORDER BY ts DESC, `messageId` DESC LIMIT 10;
```

在返回的 `msg` 中，`events[0].eventType` 为 `WINDOW_CLOSE`，`events[0].result.data[0].n` 为 `3`。这条流没有单独的结果表。要检查每一次电压升高，包括未达到通知条件的事件，改用带 `INTO` 的定义。

## 读懂通知表 {#table}

建流时按需创建共享超级表 `stream_notifications`，每条流按流 ID 对应一张子表。表名和结构固定。

| 列或标签 | 类型 | 读取时要注意什么 |
| --- | --- | --- |
| `ts` | `TIMESTAMP` | 该批通知第一次尝试提交前的节点时钟，使用通知库的 `ms`、`us` 或 `ns` 精度。查告警发生时间用 `msg` 内的事件字段 |
| `messageId` | `VARCHAR(36)` | 与 `ts` 组成复合主键。同批多行可能共用 `ts` |
| `msg` | `BINARY(32768)` | `DESCRIBE` 可显示为 `VARCHAR(32768)`。一个 JSON 对象，含 `streamName` 和 `events` 数组 |
| `stream_name` | `VARCHAR(257)` 标签 | 含库名，例如 `test.meter_alarm_history`。同名流重建前后可有多张子表 |
| `stream_id` | `BIGINT` 标签 | 标识一次建流产生的流实例 |

`msg` 对应 [WebSocket 消息](notification-payload.md)中 `streams[]` 的一个元素。解析时从 `events[]` 逐个取事件，无需再找外层的 `messageId`、`timestamp` 或 `streams[]`。本例中 `ts` 精确到微秒，事件里的 `windowStart` 和 `windowEnd` 是单层事件的毫秒时间戳。

按名称查到多代流时，先找当前流的 ID，再核对通知子表。

```sql
SELECT stream_id FROM information_schema.ins_streams
WHERE db_name = 'test' AND stream_name = 'meter_alarm_history';

SELECT DISTINCT tbname, stream_id, stream_name
FROM alarm_log.stream_notifications
WHERE stream_name = 'test.meter_alarm_history';
```

第一条查询返回十六进制字符串，第二条查询中的 `stream_id` 是有符号整数。不要直接比较这两列。以第一条返回的 `85dd21e0af169605` 为例，当前子表为 `stream_notifications_85dd21e0af169605`。以下分页示例请换成实际的子表名。

## 分页读取与补读 {#pagination}

假设 12 月 28 日 16:00 至 17:00 才补录上述读数。要查这一小时保存的通知，`ts` 应使用 12 月 28 日的时间，告警实际发生在 1 月 1 日。先固定本轮的起止时间，按 `ts` 和 `messageId` 排序读取第一页。

```sql
SELECT ts, `messageId`, msg
FROM alarm_log.stream_notifications_85dd21e0af169605
WHERE ts >= '2026-12-28 16:00:00' AND ts < '2026-12-28 17:00:00'
ORDER BY ts, `messageId` LIMIT 100;
```

下一页保留原时间范围，填入上一页最后一行的两个键值。保留 `ts` 的全部小数位。下例中的第二个条件分支能取到同一微秒内尚未读到的行。

```sql
SELECT ts, `messageId`, msg
FROM alarm_log.stream_notifications_85dd21e0af169605
WHERE ts >= '2026-12-28 16:00:00' AND ts < '2026-12-28 17:00:00'
  AND (ts > '2026-12-28 16:55:36.627330'
       OR (ts = '2026-12-28 16:55:36.627330'
           AND `messageId` > '4b280bd8-7b6f-4653-9ffb-1f5e821c1576'))
ORDER BY ts, `messageId` LIMIT 100;
```

**这对键只用于本轮翻页。** 例如，已经读到 16:55，一批时间戳为 16:53 的通知才写入成功。如果下一轮只读 16:55 以后，就会漏掉这批通知。节点时钟也可能回退，服务端没有表示此前所有行均已提交的时间点。

1. 每轮从一段重叠时间的起点重新分页，定期复查保留期内更早的范围。
2. 按 `(stream_id, ts, messageId)` 去掉重复读取的行。逐事件消费时再加上 `events` 数组下标。不要只按窗口起点和分组去重。同一窗口可能有开窗和关窗两种事件，停报和恢复事件可能没有窗口，重算也会产生新事件。
3. 需要核对最终可见的记录时，先停止产生新通知，等待提交完成，在过期前重扫这个稳定的时间段。

## 保存期限和失败处理 {#retention}

- 通知库可与业务库共用，存储空间、提交资源和访问权限也由该库管理。按所需的补读时长设置保留期，限制有权读取通知的用户。
- `DROP STREAM` 保留通知子表和历史。重建同名流会使用新的子表。删除流所在库时，库内的通知表一同删除，其他库中的通知历史仍可查询。
- 运行时不会重建缺失的通知库或表。流会核对原对象的标识，删除后再建同名表也无法恢复写入。目标失效时，先检查库和权限，再重建受影响的流。启用持久化的流不支持[重载计划](../operations/reload.md)。
- 推送、通知落库、源数据和结果写入分别完成。收到推送后立即查询为空，可能只是提交还没完成。落库失败不会暂停流，也不影响已有推送。崩溃、存储故障、过期清理或删表均可能导致无法补读。日志没有完整的丢失计数，不能仅靠通知表做可靠审计。

### 大通知如何处理

每行 `msg` 的完整 JSON 最多为 32768 个 UTF-8 字节，包括流名、键名、标点和转义。多事件超过上限时按事件拆成多行。单个事件连同必要的 JSON 结构仍超限时，日志记录 `notify event too large to persist`，仅丢弃该事件的落库副本，其余事件继续处理。只在通知中返回需要的结果列可减小消息。

嵌套窗口每批暂存的落库副本上限为 1 MiB。追加某个事件会超限时，该事件的落库副本被丢弃。上述两种限制都不阻止已配置的 WebSocket 推送。

---
title: "会话窗口 SESSION"
sidebar_position: 5
toc_max_heading_level: 4
---

## 语法与行为

```sql
SESSION(ts_col, session_val)
```

用 `SESSION` 将连续上报的读数划成一批。例如，设备只在生产时上报，每批持续时间不固定，但批次之间有明显停顿。`SESSION` 比较同一分组内相邻两条有效读数的时间差。

- `ts_col` 指定主时间戳列。
- `session_val` 是相邻读数仍属于同一会话的最大间隔。恰好等于这个间隔时仍属同一会话。超过时，上一条读数是旧会话的终点，当前读数是新会话的起点。

必须指定触发表。超级表可以不分组，也可以按子表、标签或层级路径分组。若先用 `PRE_FILTER` 排除读数，间隔按过滤后相邻的读数计算。默认在会话关闭时计算，也可选择[开窗事件](../processing/trigger-events.md)。

## 示例：按采样间隔划分会话

```sql
CREATE STREAM meter_sessions SESSION(ts, 2s)
  FROM meters PARTITION BY tbname INTO meter_session_bounds
  AS SELECT _twstart AS ts, _twend AS end_time;
```

同一电表在第 0、2、5 秒上报。前两条相距恰好 2 秒，同属一个会话。第三条与前一条相距 3 秒，关闭第一个会话，输出起点 0 秒、终点 2 秒。

假设第 2 秒那一条是自检读数。若用 `PRE_FILTER` 排除它，前两条有效读数就变成第 0、5 秒，第一段会话只剩第 0 秒这一条。

## 两秒的间隔能形成多长的会话？

把同一电表的上报时间改成第 0、2、4、7 秒。判断时只比较相邻两条记录的时间戳。前两个间隔都是 2 秒，所以前三条仍是一段会话，起止时间相差 4 秒。

![第 0、2、4 秒的三条记录连成一个会话。第 7 秒与上一条相隔 3 秒，关闭前一会话并开始下一会话。](../../assets/stream-session-gap.svg)

第 7 秒这条记录使流写出 `ts` 为第 0 秒、`end_time` 为第 4 秒的一行结果。它自己属于下一段会话。如果设备停在第 4 秒就不再上报，单靠服务器时钟走过 2 秒不会触发上述关窗。需要发现设备停报时，使用 [空闲检测](../processing/trigger-events.md#idle-timeout)。

[查看完整建流语法](../reference/create-stream.md)

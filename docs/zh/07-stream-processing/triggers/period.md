---
title: "定时触发 PERIOD"
sidebar_position: 2
toc_max_heading_level: 4
---

## 语法与行为

```sql
PERIOD(period_time[, offset_time])
```

`PERIOD` 按服务器时钟调度。即使电表没有上报，也可以到点执行。若只想在有新写入时执行，指定触发表并使用 `IGNORE_NODATA_TRIGGER`。定时触发没有开窗和关窗，查询范围由计算查询决定。

| 参数 | 含义与取值 |
| --- | --- |
| `period_time` | 必填。固定时长为 `10a`（10 毫秒）至 `3650d`。按月为 `1n` 至 `120n`，按季度为 `1q` 至 `40q`，按年为 `1y` 至 `10y`。参见 [时间单位](../../05-tdengine-sql/01-datatype.md#时间单位)。 |
| `offset_time` | 可选，默认不偏移。触发时刻从对齐点向后平移。不能为负值或 `AUTO`，必须小于周期。校验月与天的相对大小时，每月按 28 天估算。例如 `PERIOD(1n, 27d)` 有效，`PERIOD(1n, 28d)` 会被拒绝。 |

### 下次何时触发？ {#schedule}

**周期短于一天** 时，每天从零点加偏移量重新排定时刻。因此跨午夜的两次触发可能相隔不到一个完整周期。

| 写法 | 当天的触发时刻 |
| --- | --- |
| `PERIOD(330m)` | 00:00、05:30、11:00、16:30、22:00 |
| `PERIOD(330m, 1m)` | 00:01、05:31、11:01、16:31、22:01 |

第二条流若在 12:00 建好，当天剩下 16:31、22:01 两次。次日第一次是 00:01，不必等到 03:31。

**周期达到一天或更长** 时，按流保存的时区和日历边界对齐。多日周期从该时区的 1970-01-01 00:00:00 起算，再加偏移量。例如 `PERIOD(2d)` 的对齐点包括 1970-01-03 和 1970-01-05 零点。创建后改变连接或服务器时区不会调整已建流的时刻。

| 写法 | 触发时刻 |
| --- | --- |
| `PERIOD(1w)` 和 `PERIOD(1w, 1d)` | `firstDayOfWeek = 1` 时分别为周一和周二零点 |
| `PERIOD(1n)` 和 `PERIOD(1n, 14d)` | 每月 1 日和 15 日零点 |
| `PERIOD(1q)` | 每季度首日零点，一个季度为 3 个月 |
| `PERIOD(1y)` 和 `PERIOD(1y, 31d)` | 每年 1 月 1 日和 2 月 1 日零点 |

时区和每周起始日的设置见 [CONFIG](../processing/trigger-events.md#config)。

## 统计刚收到的读数

网关断线后会补传旧读数。值班员想知道每块电表这次传来了多少条数据。下面的流每分钟检查一次，只在这段时间有写入时记录条数。数据库使用毫秒精度。

```sql
CREATE STREAM meter_arrivals PERIOD(1m)
  FROM meters PARTITION BY tbname
  STREAM_OPTIONS(IGNORE_NODATA_TRIGGER)
  INTO meter_arrival_counts
  AS SELECT CAST(_tlocaltime / 1000000 AS TIMESTAMP) AS report_time,
            COUNT(*) AS samples FROM %%trows;
```

假设 10:01 和 10:02 两次触发之间，流收到了同一电表的 3 条新写入记录，采样时间分别为 09:58:10、09:59:10、10:01:30。10:02 的结果是 `samples = 3`。接下来一分钟没有新写入，10:03 就不生成这一行。`_tlocaltime` 是纳秒时间，除以 1,000,000 后转换为毫秒时间戳。

如果要统计 10:01 这一分钟**采到**的读数，以上三条里只有最后一条符合条件。可以按下面的方式限定原表时间范围，或用 [时间窗口](interval.md) 按采样时间分配读数。

## 按日结算和整点提醒 {#定时触发}

每块电表每天生成一行平均电流，计算范围为上一调度点（含）到本次调度点（不含）。例子使用毫秒精度库，系统时钟占位符的单位为纳秒。用 `%%tbname` 将读取范围限定到当前设备。

```sql
CREATE STREAM meter_daily_current PERIOD(1d)
  FROM meters PARTITION BY tbname INTO meter_daily_readings
  AS SELECT CAST(_tprev_localtime / 1000000 AS TIMESTAMP) AS ts,
            AVG(current) AS avg_current
     FROM %%tbname
     WHERE ts >= CAST(_tprev_localtime / 1000000 AS TIMESTAMP)
       AND ts < CAST(_tlocaltime / 1000000 AS TIMESTAMP);
```

同一写法可以按周、月、年汇总。用 `PERIOD(1w)` 并配置 `CONFIG(firstDayOfWeek = 1)` 可在周一汇总上周。`PERIOD(1n)` 在月初汇总，`PERIOD(1n, 14d)` 在每月 15 日结算，`PERIOD(1y)` 在年初汇总。跨组报告可按 `location` 或 `location, groupId` 分组，同时在计算查询中限定相应标签和时间范围。

如果整点只需要发送一次提醒，省略触发表与计算查询。

```sql
CREATE STREAM hourly_tick PERIOD(1h)
  NOTIFY('ws://localhost:8080/notify');
```

[查看完整建流语法](../reference/create-stream.md)

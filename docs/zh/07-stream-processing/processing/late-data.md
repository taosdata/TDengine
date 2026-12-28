---
title: "乱序与迟到数据"
sidebar_position: 2
toc_max_heading_level: 4
---

设备恢复通信后会补传断线期间的读数。处理补传时，先决定 **愿意等多久再出第一版报表**，再决定 **已经出过的报表允许改到多早**。两者都按同一分组的采样时间判断。

| 业务要求 | 设置 |
| --- | --- |
| 读数通常相差几秒到达，希望等一等再关窗 | [WATERMARK](#watermark) |
| 允许更正近期报表，更早的修订不必自动处理 | [EXPIRED_TIME](#expired-time) |
| 已处理的时段不因补传或更新而自动重算 | [IGNORE_DISORDER](#ignore-disorder) |

## 数据乱序

假设流已经处理到 10:00:50，又写入一条采样时间为 10:00:21 的读数。先前已经生成的结果是否会因此改变，取决于触发方式和设置。

| 触发方式 | 对已处理时段的补传或更新 |
| --- | --- |
| `PERIOD`、独立 `SLIDING` | 不会为过去的触发点自动重算。`PERIOD` 的 `%%trows` 仍可包含两次定时触发之间新收到的旧读数。 |
| `COUNT_WINDOW` 步长不为 1 | 忽略乱序和更新。`COUNT_WINDOW(3)` 默认步长为 3。 |
| `COUNT_WINDOW` 步长为 1，以及 `INTERVAL`、`SESSION`、`STATE_WINDOW`、`EVENT_WINDOW` | 默认允许自动重算。可以限制可修订的时间范围，或忽略乱序写入。 |

这里讨论触发表的写入。若停机记录触发对另一张电表读数表的查询，读数表事后补写的数据不会自动重新触发这条停机记录。应确保计算所需的读数及时写入。

## 过期数据

对支持重算的实时窗口，从该组已处理到的采样时刻向前减去 `EXPIRED_TIME`。采样时刻 **等于或早于** 这个边界的补传不会触发自动修正。该限制不适用于建流时的历史计算。

过期判断只决定这次写入能否触发计算。读数仍保存在原表中，后续查表的时间范围若包含它，仍可能读到它。需要追溯更早的记录时，参见 [手动重算](../operations/manual-recalculation.md)。

## WATERMARK {#watermark}

`WATERMARK(duration_time)` 为到达稍晚的记录留出等待范围，默认为 0。例如 `WATERMARK(10s)` 使最新采样时间到达 10:01:00 时的水位线为 10:00:50。对 `INTERVAL(1m)`，要结算到 10:01:00 结束的窗口，通常要等最新采样推进到 10:01:10。设备停报后，等待 10 秒本身不会推进水位线。

## EXPIRED_TIME {#expired-time}

`EXPIRED_TIME(exp_time)` 限制自动修订的时间范围。省略时不设过期边界。支持毫秒、秒、分、时、天（`a`、`s`、`m`、`h`、`d`）。与 `WATERMARK` 同时配置时，过期时长必须严格大于水位线时长，两者相等也会被拒绝。

## IGNORE_DISORDER {#ignore-disorder}

默认不启用。启用后，已处理区间内的乱序写入和更新不再触发自动重算。尚未处理到的读数仍可参加正常计算。如果报表必须反映每一次更正，保留重算能力。

### 同一电表补传三条读数

报表按电表每秒汇总一次电流。电表偶尔补传，业务允许常见的小幅迟到，较早的更正也要有机会更新已出报表。使用 `WATERMARK(10s) | EXPIRED_TIME(30s)`。假设本组最新采样为 10:01:00，流已处理到 10:00:50。下面三次补传均发生在这个处理位置，而且都把原来 1 A 的读数更正为 8 A。

下表假设第 20 秒和第 21 秒的初始报表已经写出，再提交更正。需要重算时，查询当前电表在这一秒内的最新数据。

```sql
CREATE STREAM meter_second_totals INTERVAL(1s)
  FROM meters PARTITION BY tbname
  STREAM_OPTIONS(WATERMARK(10s) | EXPIRED_TIME(30s) | IGNORE_NODATA_TRIGGER)
  INTO meter_second_report
  AS SELECT _twstart AS ts, SUM(current) AS total_current
     FROM %%tbname WHERE ts >= _twstart AND ts < _twend;
```

先从 10:01:00 减去 10 秒，得到水位线 10:00:50。再从水位线往前推 30 秒，得到本例的过期边界 10:00:20。`IGNORE_NODATA_TRIGGER` 只跳过没有读数的秒，不改变这两个时间点。

![最新采样为 10:01:00。按采样时间，10:00:20 的更正已过期，10:00:21 可触发重算，10:00:58 仍在等待正常计算。](../../assets/stream-late-readings.svg)

| 后到的读数时间 | 流怎样处理 | 再加 `IGNORE_DISORDER` |
| --- | --- | --- |
| 10:00:20 | 恰好达到过期边界，这次写入不会自动修正报表，仍为 1 A。 | 仍为 1 A。 |
| 10:00:21 | 已经过这个采样时刻，但未过期。重算后为 8 A。 | 跳过这次修正，仍为 1 A。 |
| 10:00:58 | 尚未处理到这个采样时刻。后续读数推进水位并关闭对应窗口后为 8 A。 | 同样为 8 A。 |

这里比较的是分组的采样时间。墙上时钟走过 10 秒不会自行推进水位。若只关心在线仪表盘且允许舍弃旧修订，可以选择 `IGNORE_DISORDER`；若报表必须接受所有迟到修订，保留支持重算的窗口并省略 `EXPIRED_TIME` 和 `IGNORE_DISORDER`。

[查看完整建流语法](../reference/create-stream.md)

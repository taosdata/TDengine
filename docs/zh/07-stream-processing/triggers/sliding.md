---
title: "滑动触发 SLIDING"
sidebar_position: 3
toc_max_heading_level: 4
---

## 语法与行为

```sql
SLIDING(sliding_val[, offset_time][, col1[, ...]])
```

单独使用 `SLIDING`，由同一分组内的采样时间推动计算。比如每当采样时间跨过一个小时，就更新当天累计产量。设备停报时，即使服务器时钟已到整点，采样时间也不会自行推进。如果整点必须执行，使用 [定时触发 PERIOD](period.md)。

- `sliding_val` 是相邻触发点的步长，必须大于 0。除固定时长外，还支持月、季、年（`n`、`q`、`y`）。
- `offset_time` 可选，默认不偏移。`SLIDING(5s, 2s)` 将触发点从整分钟的第 0、5、10 秒移到第 2、7、12 秒。偏移量必须非负且小于步长，不支持 `AUTO`。跨单位校验时每月按 28 天估算。自然周期按流保存的时区和每周起始日对齐。
- `col1[, ...]` 可选。`SLIDING(5m, current)` 让 `current` 引用的表推进触发点。若需偏移，写成 `SLIDING(5m, 10s, current)`。限制和示例见[按列选择触发数据源](../sources/trigger-source.md#source-columns)。

必须指定触发表。超级表可以不分组，也可按子表、标签或层级路径分组。实时处理时，只有通过 `PRE_FILTER` 的读数才能推动触发。回填时，各组按[最后一条源记录的时间](../processing/history.md#history-boundary)确定处理到哪个触发点。

单独使用 `SLIDING` 时，用 `_tprev_ts` 和 `_tcurrent_ts` 引用前后两个触发点。与 `INTERVAL` 一起使用时，`SLIDING` 表示相邻窗口起点的间距，此时用 `_twstart` 和 `_twend` 引用窗口边界。

## 一个步长里收到了哪些读数？

先建流再按采样时间顺序写入。每隔 5 秒统计一次当前电表的读数，排除上一个触发点，包含当前触发点。

```sql
CREATE STREAM meter_step_readings SLIDING(5s)
  FROM meters PARTITION BY tbname INTO meter_step_report
  AS SELECT _tcurrent_ts AS ts, COUNT(*) AS samples, AVG(current) AS avg_current
     FROM %%tbname
     WHERE ts > _tprev_ts AND ts <= _tcurrent_ts;
```

假设从整分钟开始计时，同一电表在第 1、5、7、10、15、16 秒依次上报 2、4、6、20、100、200 A。按顺序写入并推进到第 16 秒后，前三个触发点的结果如下。

| `_tprev_ts` | `_tcurrent_ts` | 本次读数 | `avg_current` |
| --- | --- | --- | --- |
| 第 0 秒 | 第 5 秒 | 2、4 A | 3 A |
| 第 5 秒 | 第 10 秒 | 6、20 A | 13 A |
| 第 10 秒 | 第 15 秒 | 100 A | 100 A |

第 5 秒的读数计入第 5 秒这个触发点。若同一时刻要计算过去 10 秒的读数，使用 [`INTERVAL(10s) SLIDING(5s)`](interval.md)。时间窗口包含起点，排除终点，恰在边界上的行归属也会变化。

## 按步长读取还是按触发行读取？ {#滑动触发}

上例按时间查原表。若要的只是本次触发收集到的读数，也可将计算侧的 `FROM` 和 `WHERE` 换成 `FROM %%trows`。建流前已有数据或源记录在计算前发生更新时，两种写法可能选出不同的读数。

每当事件时间跨过一个 5 分钟步长，就计算上一触发点之后、当前触发点及以前的平均电流。下面显式限定当前电表和时间范围。

```sql
CREATE STREAM meter_current_step SLIDING(5m)
  FROM meters PARTITION BY tbname INTO meter_current_steps
  AS SELECT _tcurrent_ts AS ts, AVG(current) AS avg_current
     FROM %%tbname WHERE ts > _tprev_ts AND ts <= _tcurrent_ts;
```

需要按固定宽度取窗、在窗口未关时更新，见[时间窗口示例](interval.md)。按层级标签汇总见[触发分组](../sources/grouping.md)。

[查看完整建流语法](../reference/create-stream.md)

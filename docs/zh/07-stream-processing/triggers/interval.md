---
title: "时间窗口 INTERVAL"
sidebar_position: 4
toc_max_heading_level: 4
---

## 语法与行为

```sql
INTERVAL(interval_val[, interval_offset][, col1[, ...]]) [SLIDING(sliding_val)]
```

`INTERVAL` 按采样时间把读数分到固定宽度的窗口内。以 `INTERVAL(1m)` 为例，10:00 这一分钟包含 10:00:00，不包含 10:01:00。实时处理使用默认设置时，同一分组有读数到达或跨过 10:01:00 才结算这个窗口。设备没有继续上报时，服务器时钟走到整分钟也不会使它关闭。

| 参数 | 控制什么 | 例子 |
| --- | --- | --- |
| `interval_val` | 必填，每个窗口覆盖多长时间 | `INTERVAL(5m)` 每窗覆盖 5 分钟 |
| `interval_offset` | 可选，窗口起点向后移动多少 | `INTERVAL(5m, 1m)` 的起点包括 10:01、10:06 |
| `col1[, ...]` | 可选，按虚拟列选择[哪些源表能推进窗口](../sources/trigger-source.md#source-columns) | `INTERVAL(1h, 10m, current, voltage) SLIDING(5m)`。列名写在 `INTERVAL` 内 |
| `sliding_val` | 可选，相邻起点相隔多久，默认等于窗口宽度 | `INTERVAL(5m) SLIDING(1m)` 每分钟开始一个 5 分钟窗口 |

必须指定触发表。超级表可用一个分组，也可按子表、标签或层级路径分组。实时处理时，只有通过 `PRE_FILTER` 的读数能推进窗口。只需要随采样进度定时触发、由查询自行规定统计范围时，参见 [滑动触发 SLIDING](sliding.md)。

### 时间单位和偏移 {#offset}

- 窗口宽度支持毫秒、秒、分、时、天、周、月、季、年（`a`、`s`、`m`、`h`、`d`、`w`、`n`、`q`、`y`），一季按 3 个月计算。固定窗口以 Unix 时间原点为对齐基准，按日、周、月等自然边界对齐时还要考虑流保存的时区和每周起始日。
- 显式步长必须大于 0，只支持 `a`、`s`、`m`、`h`、`d`、`w`。要按自然月无重叠地汇总，写 `INTERVAL(1n)`，不能写 `INTERVAL(1n) SLIDING(1n)`。流的步长可小于窗口宽度的 1%，也可大于窗口宽度。步长越小，一条读数可能参与的窗口越多。
- 偏移量写在 `INTERVAL` 中，不能再给相邻的 `SLIDING` 指定偏移量。偏移量必须非负且小于窗口宽度，不能使用 `AUTO`。
- 校验跨单位的偏移时，每月按 28 天估算。`INTERVAL(29d, 1n)`、`PERIOD(1n, 27d)`、`SLIDING(1q, 83d)` 有效。`INTERVAL(1w, AUTO)`、`PERIOD(1n, 28d)`、`SLIDING(1q, 84d)` 会被拒绝。偏移校验规则相同，三种方式的[触发时机](comparison.md)仍有区别。

## 示例：每 10 秒统计电流

```sql
CREATE STREAM meter_current_10s INTERVAL(10s)
  FROM meters PARTITION BY tbname INTO meter_current_windows
  AS SELECT _twstart AS ts, AVG(current) AS avg_current
     FROM %%tbname WHERE ts >= _twstart AND ts < _twend;
```

一块电表在 10:00:00、10:00:02 分别上报 2 A、6 A，10:00:10 的下一条采样使前窗关闭。10:00:00 这一行的均值为 4 A。

`%%tbname` 指向当前电表的子表。`INTERVAL` 窗口包含起点，不包含终点，因此用 `ts >= _twstart AND ts < _twend` 限定采样时间。如果把结束条件写成 `<=`，恰好落在 10:00:10 的读数会被多算一次。

## 每 5 秒更新最近 10 秒的均值

```sql
CREATE STREAM meter_rolling_current INTERVAL(10s) SLIDING(5s)
  FROM meters PARTITION BY tbname INTO meter_rolling_report
  AS SELECT _twstart AS ts, AVG(current) AS avg_current
     FROM %%tbname WHERE ts >= _twstart AND ts < _twend;
```

同一电表在第 1、5、7、10、15 秒依次上报 2、4、6、20、100 A。只看从第 0 秒和第 5 秒开始的两个窗口。

![第 0 至 10 秒的窗口取 2、4、6 A，均值为 4 A。第 5 至 15 秒的窗口取 4、6、20 A，均值为 10 A。](../../assets/stream-interval-overlap.svg)

第 5 秒和第 7 秒的两条读数同时参与这两个窗口。第 10 秒的 20 A 只参与图中的第二个窗口，第 15 秒的 100 A 已在两个窗口之外。输出行的 `ts` 分别为第 0 秒和第 5 秒，表示窗口起点。

把步长改为 `SLIDING(15s)`，窗口仍然只有 10 秒宽。第一个窗口到第 10 秒结束，下一个到第 15 秒才开始。第 10 秒的 20 A 落在空隙中，不参与这两个窗口。若每条读数都应恰好统计一次，省略 `SLIDING` 即可。

## 按表读取、提前计算和通知

以下三个例子相互独立。前两个按电表统计，第三个合并全部电表并发送通知。

### 关窗后再写结果 {#closed-report}

每块电表每 5 分钟输出一个平均值。只要最终值时，使用默认的关窗触发。

```sql
CREATE STREAM meter_final_current_5m
  INTERVAL(5m)
  FROM meters
  PARTITION BY tbname
  INTO meter_avg_5m
  AS
    SELECT
      _twstart AS ts,
      AVG(current) AS avg_current
    FROM %%tbname
    WHERE ts >= _twstart
      AND ts < _twend;
```

> `%%tbname` 查询计算时子表中符合条件的读数，`%%trows` 提供本次触发收集到的读数。两者取数相同时，优先用 `%%tbname` 和时间条件。建流前已有数据或计算前发生更新时，先确认两种写法是否仍然等价。参见 [流计算 SQL 性能指南](../performance.md#window-rows)。

### 窗口未关时刷新报表 {#early-report}

本例从最早的读数开始补历史，再处理实时数据。实时窗口打开后若迟迟未关，每隔 1 分钟计算一次，关窗时再计算。以同一窗口起点作为主时间戳，后续结果会更新同一行。仅当业务需要提前刷新时才设置 [MAX_DELAY](../processing/trigger-events.md#max-delay)。

```sql
CREATE STREAM meter_live_current_5m
  INTERVAL(5m)
  FROM meters
  PARTITION BY tbname
  STREAM_OPTIONS(MAX_DELAY(1m) | FILL_HISTORY_FIRST)
  INTO meter_live_avg_5m
  AS
    SELECT
      _twstart AS ts,
      AVG(current) AS avg_current
    FROM %%tbname
    WHERE ts >= _twstart
      AND ts < _twend;
```

### 同时发送开窗和关窗通知 {#history-notice}

下面的流把所有电表的读数合在一起计算每分钟均值。开窗时只发事件，关窗时计算并发送结果。`NOTIFY_HISTORY` 使补历史时也发送通知。示例指定了历史起点，实际使用时按报表需要调整。只需要实时通知时，去掉历史选项和 `NOTIFY_OPTIONS(NOTIFY_HISTORY)`。把两个地址换成接收端的实际地址。

```sql
CREATE STREAM plant_avg_current_1m
  INTERVAL(1m)
  FROM meters
  STREAM_OPTIONS(FILL_HISTORY_FIRST('2026-01-01 10:00:00'))
  NOTIFY('ws://localhost:8080/notify', 'ws://localhost:8081/notify')
    ON (WINDOW_OPEN | WINDOW_CLOSE) NOTIFY_OPTIONS(NOTIFY_HISTORY)
  INTO plant_current_1m
  AS SELECT _twstart AS ts, _twend AS window_end, AVG(current) AS avg_current
     FROM meters
     WHERE ts >= _twstart AND ts < _twend;
```

例如，10:00 这一分钟两块电表分别上报 8、12 A 和 40 A。关窗通知中的 `avg_current` 为 (8 + 12 + 40) ÷ 3 = 20 A。两个接收地址都会收到消息。

如果最后一条历史记录是 10:00:40 的 40 A，[回填结束](../processing/history.md#history-boundary)时该分钟尚未结束，既不发这分钟的历史开窗通知，也不提前发送关窗结果。随后任意一块电表上报 10:01:00 的读数，才会关闭这个合并计算的窗口。

[查看完整建流语法](../reference/create-stream.md)

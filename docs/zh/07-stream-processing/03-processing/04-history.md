---
title: "历史数据计算"
toc_max_heading_level: 4
---

建流时，库中可能已经有一批采样。先决定是否处理这些旧记录，再决定新数据能否先出结果。历史计算以建流前已有的数据为对象。建流后的补传属于 [乱序与迟到数据](02-late-data.md) 的处理范围。

| 报表的要求 | 建流选项 | 处理顺序 |
| --- | --- | --- |
| 只让新写入触发计算 | 省略两个历史选项 | 不主动扫描历史记录来触发窗口 |
| 旧报表也要补，在线报表要尽快更新 | `FILL_HISTORY` | 通常优先处理实时数据，同时补算历史 |
| 先处理已有记录，再接收后续计算结果 | `FILL_HISTORY_FIRST` | 等历史计算完成后再处理实时数据 |

写出选项但省略起点时，历史计算从最早可用的记录开始。明确写出起点时，按采样时间筛选，起点本身包含在内。

**历史选项控制哪些记录参与触发。** 若计算查询显式读取原表，查询范围内建流前写入的读数仍然可见。对于同一个跨过建流时刻的窗口，使用 `%%trows` 和按时间查表可能得到不同结果。

## FILL_HISTORY {#fill-history}

`FILL_HISTORY[(start_time)]` 在处理实时写入的同时补算历史。省略 `start_time` 时，从最早的记录开始。带有效 `START` 或 `END` 门限的状态窗口是一个例外。任务必须先处理完历史状态，实时通知也要等到回填结束。

## FILL_HISTORY_FIRST {#fill-history-first}

`FILL_HISTORY_FIRST[(start_time)]` 优先处理指定起点以来的历史数据，省略起点时从最早的记录开始。要让实时计算等待历史计算完成时，选择这个选项。

这两个选项只能选一个。`PERIOD` 和直接使用[外部数据源](../01-sources/04-external-sources.md)的触发表均不支持这两个选项。两种模式都会在最后一条历史记录处关闭仍开启且满足触发条件的非嵌套事件窗口。

使用 `FILL_HISTORY` 时，首次实时关窗若触发该窗口重算，窗口终点可能改变。选择结果表主时间戳时要考虑这个变化。以 `_twstart` 为主时间戳可以更新原行，以 `_twend` 为主时间戳可能写入另一行。

如果只需补齐今天的报表，显式指定今天的起点。省略起点可能让流从多年前开始扫描。可在[运行指标](../06-operations/06-metrics.md)中查看 `history_progress_pct`，确认历史计算是否完成。

## 回填结束时，哪些窗口会关闭？ {#history-boundary}

单层 `INTERVAL` 和独立的 `SLIDING` 使用同一条规则。流启动时，按分组分别确定历史数据的最后一个时间戳。两种回填模式都只处理到各组的这个时刻。一个车间的电表已经上报到 10:05，不会让另一块只上报到 10:02 的电表提前关窗。

**最后一行即使被 `PRE_FILTER` 排除，仍能确定回填的时间范围。** 例如，`d2` 在 10:00:10 和 10:00:30 先后上报 2 A 和 8 A，最后一条历史记录是 10:01:00 的自检数据，电压为 0。使用 `INTERVAL(1m)` 和 `PRE_FILTER(voltage > 0)` 时，回填能关闭 10:00 这一分钟的窗口，按两条有效读数算出 5 A。实时处理时，单靠一条被过滤的自检记录不能推进窗口。

尚未到关闭时间的窗口留给后续实时数据继续推进。即使开启了历史通知，这类窗口也不发送历史开窗通知。显式指定的[开窗计算](01-trigger-events.md)仍会执行。实时关窗时按完整窗口计算，触发行最早从指定的回填起点开始。查询直接读取原表时，如需严格遵守回填起点，还要在 `WHERE` 中限制起始时间。

## 建流前后的读数落在同一分钟 {#history-minute}

电表 `d1` 在 2026 年 1 月 1 日 10:02:00 上报 20 A，随后创建流。要补齐当天 10:00 起的分钟报表，可以指定下面的起点。示例假设读数和 SQL 中的时间使用同一时区。

```sql
CREATE STREAM meter_history_1m INTERVAL(1m)
  FROM meters PARTITION BY tbname
  STREAM_OPTIONS(FILL_HISTORY_FIRST('2026-01-01 10:00:00'))
  INTO meter_history_report
  AS SELECT _twstart AS ts, AVG(current) AS avg_current FROM %%trows;
```

建流前，09:59:59 有一条 90 A 的读数，10:00 这一分钟有 8、12 A，10:01 有 14、18 A，10:02 只有 20 A。历史计算完成后，又收到 10:02:10 的 22 A 和 10:03:00 的 26 A。

**回填进度达到 100% 时，只有 10:00 和 10:01 两行报表。** 10:02:00 的读数刚好开启下一分钟。收到 10:02:10 的 22 A 时，窗口仍未关闭。直到 10:03:00 的读数到达，流才第一次写出 10:02 的均值 21 A。换用 `FILL_HISTORY`，在相同的写入顺序下，结果相同。

![10:02 的 20 A 在建流前写入，22 A 在建流后写入。10:03 关窗时，补过历史的流使用两条读数，结果为 21 A。只处理新写入时结果为 22 A。](../../assets/stream-history-minute.svg)

| 报表时间 | 指定上述历史起点 | 省略两个历史选项 |
| --- | --- | --- |
| 09:59 | 起点之前，无结果 | 无结果 |
| 10:00 | 10 A | 无结果 |
| 10:01 | 16 A | 无结果 |
| 10:02 | (20 + 22) ÷ 2 = 21 A | 22 A |

本例特意使用 `%%trows`，便于比较两种设置下流收集到了哪些读数。若改成[首页](../index.md)的子表加时间范围查询，10:02 这一分钟的 20 A 和 22 A 都在原表中。即使省略历史选项，10:02 的结果也是 21 A。此前两个完整分钟仍不会自动生成报表。

处理到 10:03:00 后，按电表和时间查询前面三分钟。26 A 属于下一分钟。

```sql
SELECT ts, avg_current FROM meter_history_report
WHERE tag_tbname = 'd1'
  AND ts >= '2026-01-01 09:59:00' AND ts < '2026-01-01 10:03:00'
ORDER BY ts;
```

### 计数窗口能否接着历史记录计数？

还要看计数步长。以 `FILL_HISTORY_FIRST` 为例，假设建流前依次写入 8、12 A，历史处理完成后再依次写入 16、20、24 A。两种窗口都需要 3 条读数。

- `COUNT_WINDOW(3, 1)` 每次滑动 1 条。首个跨越建流时刻的窗口取 8、12、16 A，平均为 12 A。
- `COUNT_WINDOW(3)` 默认步长为 3。这个例子中，历史部分不足 3 条，实时部分从 16 A 重新计数，首个完整实时窗口取 16、20、24 A，平均为 20 A。

## 归档写入后，报表会跟着变吗？ {#archive-writes}

电表离线后补传了昨天的读数。要先把数据补进原表，等核对完再统一修报表，可以用 `INSERT ... ARCHIVE SELECT`。从 `v3.4.5.0` 起支持这种写法，一次只能写入一张已经存在的子表。这次写入不会触发实时计算，也不会因数据乱序而自动重算。同一子表后续的普通写入仍正常触发。

沿用[首页的分钟报表](../index.md)。假设 `test.d1` 在 10:00 这一分钟只有 10:00:10 的 8 A，10:01:00 的读数已使报表写出 8 A。在 `test` 库中把补传的 12 A 先放进临时存放读数的普通表 `meter_buffer`，再归档到 `d1`。

```sql
CREATE TABLE meter_buffer (ts TIMESTAMP, current FLOAT, voltage INT, phase FLOAT);
INSERT INTO meter_buffer VALUES ('2026-01-01 10:00:40', 12, 230, 0.4);
INSERT INTO d1 (ts, current, voltage, phase) ARCHIVE
  SELECT ts, current, voltage, phase
  FROM meter_buffer
  WHERE ts >= '2026-01-01 10:00:00' AND ts < '2026-01-01 10:01:00';
```

```sql
SELECT AVG(current) AS source_avg FROM d1
WHERE ts >= '2026-01-01 10:00:00' AND ts < '2026-01-01 10:01:00';

SELECT avg_current FROM motor_current_report
WHERE tag_tbname = 'd1' AND minute_start = '2026-01-01 10:00:00';
```

写入成功后，第一条查询立刻得到 **10 A**，第二条仍得到 **8 A**。对这一分钟执行[手动重算](../06-operations/03-manual-recalculation.md#repair-minute)并等待完成，报表才更新为 10 A。

`ARCHIVE` 只影响这次写入如何触发流。后续计算若直接查询原表，仍会读到范围内的归档数据。建流回填、故障恢复和手动重算也可能读到这些数据。订阅默认仍能收到归档写入。语法和限制见[归档查询写入](../../05-tdengine-sql/03-data-write/01-insert.md#归档查询写入)。

[手动重算](../06-operations/03-manual-recalculation.md)

[运行指标](../06-operations/06-metrics.md)

[流计算性能指南](../05-performance.md)

[查看完整建流语法](../07-reference/01-create-stream.md)

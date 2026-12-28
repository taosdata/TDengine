---
title: "计数窗口 COUNT_WINDOW"
sidebar_position: 8
toc_max_heading_level: 4
---

## 语法与行为

```sql
COUNT_WINDOW(count_val[, sliding_val][, col1[, ...]])
```

按条数选择样本时用 `COUNT_WINDOW`。即使电表的上报间隔不固定，也能每收齐一批有效读数就计算一次。默认关窗时计算，最后不足一批的读数需要等后续输入。

- `count_val` 是每个完整窗口需要的有效行数，最小为 1，必须小于 2,147,483,647。
- `sliding_val` 是相邻窗口起点相隔的有效行数。省略时等于 `count_val`。显式指定步长时建议使用正整数。单层流的步长写成 0 时也按 `count_val` 处理。
- `col1, ...` 可选，只能指定普通数据列。指定多列时，至少一列非 `NULL` 才计为一条。要让每一列都有值才计数，可用 `PRE_FILTER(current IS NOT NULL AND voltage IS NOT NULL)`。

假设有 6 条有效读数，按到达顺序编号，采样时间递增。

| 写法 | 完整窗口使用的行号 | 适用场景 |
| --- | --- | --- |
| `COUNT_WINDOW(3)` | 1、2、3 和 4、5、6 | 每批统计一次 |
| `COUNT_WINDOW(3, 2)` | 1、2、3 和 3、4、5 | 每增加两条就刷新最近三条的均值 |
| `COUNT_WINDOW(2, 3)` | 1、2 和 4、5 | 每三条只取前两条，第 3、6 条跳过 |

必须指定触发表，超级表要按 `tbname` 分组。`PRE_FILTER` 在计数前生效。步长还决定能否处理更正，只有步长为 1 的计数窗口支持[乱序和更新重算](../processing/late-data.md)以及[删除重算](../processing/updates-deletes.md)。

## 每收到两条新读数，更新最近三条的均值

有些电表每次都上报电压，偶尔缺少电流。报表只统计有电流值的采样。用 `COUNT_WINDOW(3, 2, current)`，先凑齐 3 条有效记录，之后每增加 2 条就计算一次。

```sql
CREATE STREAM meter_three_samples COUNT_WINDOW(3, 2, current)
  FROM meters PARTITION BY tbname INTO meter_sample_report
  AS SELECT _twstart AS ts, _twend AS end_time, AVG(current) AS avg_current
     FROM %%tbname
     WHERE ts >= _twstart AND ts <= _twend AND current IS NOT NULL;
```

先建流，再按采样时间顺序写入 6 行，其间不修改读数。计数窗口的终点是最后一条有效读数，查询包含终点。若要保留本次触发实际收集的行，可以使用 `FROM %%trows` 代替计算查询的 `FROM` 和 `WHERE`。第 1 秒那一行只有电压，没有电流。

![电流依次为 2 A、NULL、4 A、6 A、8 A、10 A。跳过空值后，两次计算分别取 2、4、6 A 和 6、8、10 A。](../../assets/stream-count-step.svg)

| 结果 | 起止时间 | 用于计算的电流 | 均值 |
| --- | --- | --- | --- |
| 第 1 行 | 第 0 至 3 秒 | 2、4、6 A | 4 A |
| 第 2 行 | 第 3 至 5 秒 | 6、8、10 A | 8 A |

第 3 秒的 6 A 是两个窗口共用的一条读数。若要每 3 条有效读数只计算一次，用 `COUNT_WINDOW(3, 3, current)`。上述数据只够输出第一行。若写成 `COUNT_WINDOW(3)`，缺少电流的行也占一个位置，`AVG(current)` 求均值时仍会跳过 `NULL`，第一个均值变成 3 A。

## 计数窗口触发

计数窗口决定何时触发。计算可以查询另一张表，也可以只使用凑齐这一批的读数。

### 每次停机时查询前 5 分钟的读数 {#one-row}

沿用[首页的停机示例](../index.md)。`motor_status(ts TIMESTAMP, running INT)` 只记录 1 号电机的启停，1 表示启动，0 表示停机。电表子表 `d1` 保存它的电流。先用 `PRE_FILTER` 排除启动记录，每次停机就查一次此前 5 分钟的读数。要让报表完整，先写入电流读数，再上报停机事件。

```sql
CREATE STREAM motor_stop_current COUNT_WINDOW(1)
  FROM motor_status
  STREAM_OPTIONS(PRE_FILTER(running = 0))
  INTO motor_stop_report
  AS SELECT _twstart AS stop_time, AVG(current) AS avg_current
     FROM d1
     WHERE ts >= _twend - 5m AND ts < _twend;
```

例如，电机在 14:05 停机，`d1` 在 14:00、14:03、14:05 分别记录 6、10、0 A。`_twend` 是停机时刻。查询包含 14:00，排除 14:05 的 0 A，均值是 (6 + 10) ÷ 2 = 8 A。

若把触发表改成每秒都上报的电表，查询就要每秒重读 5 分钟的数据。只要分钟报表时，使用[时间窗口](interval.md)。

### 每十条有效读数发送一次均值 {#notify-batch}

每块电表单独计数，只统计电流大于 0 的读数。每收齐十条就发送一次均值，不写结果表。这里要的恰好是触发这次通知的十条读数，用 `%%trows` 取得这一批。

```sql
CREATE STREAM meter_ten_readings COUNT_WINDOW(10)
  FROM meters PARTITION BY tbname
  STREAM_OPTIONS(CALC_NOTIFY_ONLY | PRE_FILTER(current > 0))
  NOTIFY('ws://localhost:8080/notify') ON (WINDOW_CLOSE)
  AS SELECT _twstart AS ts, AVG(current) AS avg_current
     FROM %%trows;
```

若一块电表依次上报 1 到 10 A，中间另有一条 0 A，`PRE_FILTER` 会排除 0 A。收到第十条正数时，通知中的 `avg_current` 为 5.5 A。

**为什么这里保留 `%%trows`？** 假设流已按顺序处理了 1 至 5 A，随后补传一条 100 A，采样时间在第 1 条和第 2 条之间，最后再写入 6 至 10 A。这个计数窗口的步长为 10，补传的 100 A 不参加计数。`%%trows` 仍只有十条，平均为 5.5 A。若按时间范围查子表，即使加上 `current > 0`，也会读到那条 100 A，变成 (55 + 100) ÷ 11 ≈ 14.09 A。要把补传也算进报表，需先核对[计数窗口对乱序的处理](../processing/late-data.md)。

[查看完整建流语法](../reference/create-stream.md)

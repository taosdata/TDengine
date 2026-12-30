---
title: "流计算性能指南"
toc_max_heading_level: 4
---

<span id="建流前设计">车间有 1,000 块电表，每块每秒上报一次，值班员只看每块电表每分钟的平均电流。</span>一分钟要接收 60,000 条读数，报表只需要 1,000 行。如果等到每分钟结束时才计算，就不必每来一条读数都更新一次报表。

先确定 **每组要用哪些读数、什么时候出结果、迟到的读数是否要修正报表**。下面按需求列出优先考虑的写法。示例沿用本章的电表超级表 `meters`。文末提供 [建表语句和测试数据](#compare-inputs) 以及 [SQL 生成规则](#sql-generation)。

| 业务需求 | 优先考虑的写法 |
| --- | --- |
| 电压恢复时通知值班员 | [只发送关窗事件，省略计算查询](#event-only) |
| 记录起止时间或窗口自带的行数 | [直接用窗口占位符，省略计算侧的 `FROM`](#window-info) |
| 按采样时间计算每块电表的分钟平均电流 | [优先用 `%%tbname` 和窗口时间条件](#window-rows) |
| 统计分钟均值时排除电表自检读数 | [在子表查询中加上电压条件](#filtered-readings) |
| 统计两次定时触发之间新收到的读数，包括网关补传的数据 | [用 `%%trows` 取得本次收到的读数](#arrivals) |
| 只统计凑齐计数窗口的十条读数 | [用 `%%trows`，避免重读时把窗口忽略的补传也算进去](02-triggers/08-count.md#notify-batch) |
| 查询另一段时间或另一张表 | [明确指定设备和时间范围](#read-range) |
| 只保存每分钟的最终值 | [默认关窗计算，避免多余的中间结果](#frequency) |
| 按设备统计，或按车间汇总 | [按报表的统计单位分组，检查结果主键](#group-output) |
| 告警需要更早送达 | [区分等待关窗和触发后的调度](#latency) |
| 只处理新写入，或只接受近期更正 | [限定历史计算和自动重算的范围](#history-recalc) |

## 哪些因素影响流计算性能 {#cost}

<span id="为相同业务结果减少工作量">以每块电表的分钟报表为例，写入量相同时，触发次数、每次计算读取的数据量和结果交付量都可能不同。</span>

![一分钟内 60,000 条读数按电表分成 1,000 组，每组用 60 条读数算一次平均值，最终写入 1,000 行。](../assets/stream-perf-cost.svg)

假设每块电表都连续上报，按 `tbname` 分组，窗口不重叠，只在关窗时计算，不涉及补历史和重算。等所有电表都已推进到下一分钟，比较刚刚结束的完整一分钟。

| 触发方式 | 每块电表何时出结果 | 每分钟所有电表合计的关窗次数 |
| --- | --- | --- |
| `INTERVAL(1m)` | 每分钟一次 | 1,000 |
| `INTERVAL(10s)` | 每 10 秒一次 | 6,000 |
| `COUNT_WINDOW(1)` | 每条读数一次 | 60,000 |

从每 10 秒统计一次改成每分钟统计一次，关窗次数降到原来的六分之一，计算耗时未必也按相同比例缩短。**如果值班员需要每 10 秒看到一次结果，改成每分钟出一次就不满足要求。**

同样是每分钟关窗 1,000 次，记录开始时间可以直接用窗口信息，求平均电流则要为每个窗口读取 60 条采样值。跨表查询还要读取关联表的数据。补算历史或修订旧结果时，还要处理以前的读数。

## 如何减少计算时的数据读取量 {#read-less}

### 只关心事件，省略计算查询 {#event-only}

电压超过 250 V 后，值班员只想在电压恢复到 250 V 或以下时收到消息。关窗事件的 [通知消息](04-results/05-notification-payload.md) 已包含电表名和窗口起止时间，可以省略 `AS SELECT` 和 `INTO`。示例中的 WebSocket 地址需替换为流计算节点可访问的接收地址。

```sql
CREATE STREAM meter_recovery_notice
  EVENT_WINDOW(START WITH voltage > 250 END WITH voltage <= 250)
  FROM meters
  PARTITION BY tbname
  NOTIFY('ws://localhost:8080/notify') ON (WINDOW_CLOSE);
```

### 只需要窗口信息，省略计算侧的 `FROM` {#window-info}

<span id="只输出窗口边界">如果维修人员需要查阅每次电压过高的起止时间，保留计算查询，把窗口边界写入表。</span>

```sql
CREATE STREAM meter_overvoltage
  EVENT_WINDOW(START WITH voltage > 250 END WITH voltage <= 250)
  FROM meters
  PARTITION BY tbname
  INTO meter_overvoltage_periods
  AS
    SELECT
      _twstart AS start_time,
      _twend AS end_time;
```

`FROM meters` 指定用哪张表判断电压变化，仍须保留。`AS SELECT` 直接取本次触发已有的 `_twstart` 和 `_twend`，不用再读取采样行。例如，电压依次为 253、254、243 V 时，上面的查询只返回一行。加上 `FROM %%trows` 后，每条读数都会产生一行，三行的起止时间完全相同。写入同一主键后，结果表里仍可能只看见一行。

#### 比较两种计数写法 {#count-samples}

<span id="比较两种计数写法">要统计每块电表在每段连续状态下的采样次数，可以直接使用 `_twrownum`。</span>这里用 `voltage > 250` 区分正常和高压两种状态，状态变化时输出刚结束的一段。

```sql
CREATE STREAM meter_state_count
  STATE_WINDOW(voltage > 250)
  FROM meters
  PARTITION BY tbname
  INTO meter_state_counts
  AS
    SELECT
      _twstart AS ts,
      _twrownum AS samples;
```

下面的对照写法把窗口里的采样行交给计算查询，再用 `COUNT(*)` 计数。

```sql
CREATE STREAM meter_state_count_rows
  STATE_WINDOW(voltage > 250)
  FROM meters
  PARTITION BY tbname
  INTO meter_state_row_counts
  AS
    SELECT
      _twstart AS ts,
      COUNT(*) AS samples
    FROM %%trows;
```

![第 0、1 秒的正常读数和第 4、5 秒的高压读数分别形成两个已关闭的窗口。两种写法都得到 2 和 2。第 8 秒开始的新窗口还没有结果。](../assets/stream-perf-count.svg)

以 [状态窗口的五条读数](02-triggers/06-state.md#extend) 为例，两张结果表各有两行。窗口起点分别是第 0 秒和第 4 秒，`samples` 都是 2。第 8 秒的读数让高压窗口关闭，它属于下一个正常窗口。

只有报表要的计数与窗口自带的行数相同时，才可以这样改写。例如，三条采样中有一条电流为 `NULL`，`COUNT(current)` 只计 2 条，`COUNT(*)` 计 3 条。带连续关窗条件的事件窗口也要单独核对。在 [连续两次低温才确认关窗](02-triggers/07-event.md#count-confirmed-close) 的例子中，`_twrownum` 为 3，`COUNT(*) FROM %%trows` 为 4。需要统计实际传给查询的 4 条读数时，应保留 `COUNT(*)`。

### 按电表统计分钟均值，优先限定子表和时间范围 {#window-rows}

<span id="怎么判断能不能省掉一次读表">计算每块电表每分钟的平均电流时，先确认报表按采样时间还是按收到数据的时间统计。</span>如果能根据电表、采样时间和过滤条件选出报表需要的读数，优先用 `FROM %%tbname` 查询当前子表。下面按 `tbname` 分组，用 `ts >= _twstart AND ts < _twend` 限定 `INTERVAL` 窗口，包含起点，排除终点。

```sql
CREATE STREAM meter_avg_source
  INTERVAL(1m)
  FROM meters
  PARTITION BY tbname
  INTO meter_source_report
  AS
    SELECT
      _twstart AS ts,
      AVG(current) AS avg_current
    FROM %%tbname
    WHERE ts >= _twstart
      AND ts < _twend;
```

下面的写法使用 `%%trows`，只对本次触发收集到的读数求平均。

```sql
CREATE STREAM meter_avg_input
  INTERVAL(1m)
  FROM meters
  PARTITION BY tbname
  INTO meter_input_report
  AS
    SELECT
      _twstart AS ts,
      AVG(current) AS avg_current
    FROM %%trows;
```

**两种写法选出的读数相同时，优先用 `%%tbname` 和时间条件。** 在 [32 块电表的对照测试](#measurements) 中，两张报表都得到 320 行相同的结果。查询子表的整批计算耗时较短，但看到完整报表的等待时间只缩短了约 0.7 秒。评估自己的报表时，先逐行核对结果，再测从写入到全部结果可查的时间。

#### 预过滤后如何查询子表 {#filtered-readings}

同一分钟内，电表依次上报 8、40、12 A。中间的 40 A 是自检读数，电压标记为 0 V。如果自检读数既不能影响开关窗，也不能计入平均值，查询原表时就要在两处过滤。在 `meter_avg_source` 的 `INTO` 前加上 `STREAM_OPTIONS(PRE_FILTER(voltage > 0))`，再将计算查询的 `FROM` 和 `WHERE` 子句改为下面的写法。

```sql
FROM %%tbname
WHERE ts >= _twstart AND ts < _twend
  AND voltage > 0;
```

**使用 `PRE_FILTER` 时仍可优先查子表。** `PRE_FILTER` 在判断窗口前过滤读数，`%%trows` 只包含通过过滤的行。查询原表时，`WHERE` 决定哪些行参与计算，不会自动沿用 `PRE_FILTER` 的条件。只在求均值时排除自检读数，写查询条件即可。

用 [四条测试数据](#compare-inputs) 比较上面的两条流。读数在建流后按采样时间顺序写入，计算前没有更新或删除。

| 两条流的触发条件 | `%%tbname` 查询条件 | `%%tbname` 的平均电流 | `%%trows` 的平均电流 |
| --- | --- | --- | --- |
| 不预过滤 | 只限定时间 | 20 A | 20 A |
| `PRE_FILTER(voltage > 0)` | 限定时间并加上 `AND voltage > 0` | 10 A | 10 A |
| `PRE_FILTER(voltage > 0)` | 只限定时间，仍读到 40 A | 20 A | 10 A |

建流前已有读数时，即使过滤条件相同，[首个窗口的平均值](#backfill) 也可能不同。完整 SQL 见 [触发源与预过滤](01-sources/01-trigger-source.md#valid-readings)。核对结果时要同时比较行数和平均值，参见 [行数相同但均值不同的例子](#filtered-batch)。

### 统计网关本次上报的读数 {#arrivals}

网关恢复连接后会补传断网期间的读数。值班员想每隔 15 秒查看每块电表 **自上次触发以来新写入的有效读数**，包括补传的读数。报表需要记录条数和平均电流。

上面的 `INTERVAL` 仍按采样时间划分窗口，即使用 `%%trows` 也不会改变这一点。`meters` 只记录采样时间 `ts`，按 `ts` 查询最近 15 秒会漏掉补传的旧读数。此时用 `PERIOD(15s)` 定时触发，用 `%%trows` 取得两次触发之间写入并通过预过滤的读数。

```sql
CREATE STREAM meter_arrival_current PERIOD(15s)
  FROM meters PARTITION BY tbname
  STREAM_OPTIONS(PRE_FILTER(voltage > 0) | IGNORE_NODATA_TRIGGER)
  INTO meter_arrival_report
  AS SELECT CAST(_tlocaltime / 1000000 AS TIMESTAMP) AS report_time,
            COUNT(*) AS samples, AVG(current) AS avg_current
     FROM %%trows;
```

示例使用毫秒精度的数据库，把纳秒单位的 `_tlocaltime` 换算成毫秒作为报表时间。没有新写入时，`IGNORE_NODATA_TRIGGER` 跳过本次触发。

假设两次触发时刻为 10:00:00 和 10:00:15。两块电表在 09:58、09:59 和 10:00:01 采到的有效读数都是 8、12、16 A，但本次补传的读数不同。

| 电表 | 上次触发前已写入 | 本次补传 | 本次正常上报 | 本次结果 |
| --- | --- | --- | --- | --- |
| `d1` | 8 A | 12 A | 16 A | 2 条，平均 14 A |
| `d2` | 12 A | 8 A | 16 A | 2 条，平均 12 A |

按这 15 秒的采样时间查询原表，两块电表都只能查到 16 A。把起点提前到 09:58，又会把之前已收到的读数算进去，两块电表的平均值都会变成 12 A。仅凭原表中的采样时间，无法区分哪条旧读数是本次补传的。

`PERIOD` 需要指定触发表才能使用 `%%trows`。窗口触发使用 `%%trows` 时只支持默认关窗或单独的 `WINDOW_CLOSE`。其他限制见 [触发占位符](04-results/02-placeholders.md)。

### 重读数据时限定设备和时间 {#read-range}

- **查哪块电表？** 触发侧按 `tbname` 分组时，`FROM %%tbname` 指向当前子表。改成 `FROM meters` 再只写时间条件，会读到其他电表。查询另一张超级表时，要用两张表共有的设备标识限定范围。
- **查哪段时间？** 假设电机在 14:05 停机。查询停机前 5 分钟的读数时，应包含 14:00，排除 14:05。若停机时刻是事件窗口的起点，条件可写成 `ts >= _twstart - 5m AND ts < _twstart`。要把电压恢复那条读数算进上面的事件窗口，则应包含终点，使用 `ts >= _twstart AND ts <= _twend`。
- **需要哪些列？** 只求平均电流就取 `AVG(current)`，无需把全部采样列传给下游。跨表计算时，还要确认触发时另一张表的数据已写入。缩小查询范围无法补回尚未到达的读数。

**逐条判断告警时，能直接查最新一条吗？** 假设上限为 80，设备一次写入 90 和 70。`COUNT_WINDOW(1)` 会触发两次，但两次查询执行时，表里最新的值都可能是 70。直接取 `LAST(vol)` 就会漏掉第一次告警。按设备分组、每个时间戳只有一条读数时，用 `FROM %%tbname WHERE ts = _twend` 只读触发本次判断的那条记录。完整示例见 [可修改的告警阈值](06-operations/05-schema-and-compatibility.md#dynamic-threshold)。

### 把过滤条件放在正确的位置 {#filter}

| 希望排除什么 | 条件放在哪里 | 对结果的影响 |
| --- | --- | --- |
| 不应参与开窗和关窗的自检记录 | `PRE_FILTER(voltage > 0)` | 触发和 `%%trows` 都看不到这些行。查询原表时仍能读到，参见 [计算查询与数据范围](04-results/01-calculation.md#input-after-filter) |
| 既不参与触发，也不计入原表均值的自检记录 | `PRE_FILTER(voltage > 0)` 和 [查询中的 `AND voltage > 0`](#filtered-readings) | 两处都排除自检记录 |
| 只在计算均值时排除自检记录 | 显式读表查询的 `WHERE` | 不改变开关窗。单独使用 `FROM %%trows` 时不能直接追加 `WHERE` |
| 只向值班员报告平均电流大于 20 A 的结果 | `NOTIFY` 子句的 `WHERE avg_current > 20` | 计算仍会执行。若同时写表，未通知的结果也会写入 |

例如，把 `voltage > 250` 提前放进电压恢复告警的 `PRE_FILTER`，会连恢复正常的读数一起过滤掉，窗口就无法按原条件关闭。参见 [通知条件与过滤示例](04-results/04-notifications.md#notify-where)。

## 如何减少不必要的计算 {#frequency}

### 按报表的更新频率选择触发方式

同样是“每小时一次”，选哪种触发方式取决于报表怎样更新。

- 到整点就刷新当日报表，使用按系统时钟运行的 `PERIOD(1h)`。它可以省略触发表，但需要按触发表分组或使用 `%%trows` 时仍要指定触发表。
- 采样时间每推进一小时就更新当天累计值，考虑独立的 `SLIDING(1h)`。
- 每行只统计所属一小时的读数，使用 `INTERVAL(1h)`。

按条数、状态或事件出结果的场景见 [触发方式对照](02-triggers/01-comparison.md)。

**窗口有多长和多久出一次结果是两个问题。** 例如，车间要看 5 分钟的平均电流。

| 报表要求 | 触发写法 | 10:04:30 的读数参与哪些计算 |
| --- | --- | --- |
| 每 5 分钟出一行，相邻时段不重叠 | `INTERVAL(5m)` | 只参与 10:00 开始的窗口 |
| 每分钟更新最近 5 分钟的均值 | `INTERVAL(5m) SLIDING(1m)` | 参与 10:00、10:01、10:02、10:03、10:04 开始的 5 个窗口 |

![10:04:30 的一条读数落入一个固定窗口和五个重叠窗口。每个窗口宽 5 分钟。](../assets/stream-perf-overlap.svg)

在数据连续、各窗口都完整的情况下，缩短步长会让同一条读数参与更多窗口。只有需要逐分钟刷新的报表才值得承担这些计算。

### 只生成需要的结果

- **每段高压只在结束时记录一次。** 沿用默认的关窗事件即可。同时指定 `EVENT_TYPE(WINDOW_OPEN | WINDOW_CLOSE)` 会在开始和结束时分别触发。只有开始时也要告警，才需要开窗事件。
- **高压持续期间也要刷新。** 用 `MAX_DELAY(5s)` 可以在窗口保持开启时按处理时间每隔 5 秒产生中间结果。按同一主键写入时，最终表中可能仍然只有一行。参见 [同一窗口内的多次触发](03-processing/01-trigger-events.md#max-delay)。
- **同一份报表需要多个指标。** 如果读数范围、分组、触发时机和输出主键都相同，可以在一次查询里同时计算 `AVG(current)` 和 `MAX(current)`，省去为第二个指标单独建流的开销。
- **空时段不需要报表。** 对 `INTERVAL`、独立 `SLIDING` 和指定了触发表的 `PERIOD`，可按需使用 [`IGNORE_NODATA_TRIGGER`](03-processing/01-trigger-events.md#ignore-nodata-trigger)。若空时段本身就代表设备停报，跳过它可能漏掉业务需要的信息。

## 如何设计分组和结果输出 {#group-output}

### 按统计对象分组

同一车间里，电表 `d1` 在 10:00:10 和 10:00:40 上报 8 A 和 12 A，`d2` 在 10:00:20 上报 40 A。两块电表都在 10:01:00 上报下一条读数。用 `INTERVAL(1m)` 和 `AVG(current)` 计算时，不同分组回答不同的问题。

| 统计对象 | 触发侧写法 | 本例结果 |
| --- | --- | --- |
| 每块电表 | `PARTITION BY tbname` | 两行，分别为 10 A 和 40 A |
| 每个车间的全部读数 | `PARTITION BY groupId`，假设 `groupId` 表示车间 | 一行，(8 + 12 + 40) ÷ 3 = 20 A |
| 全厂的全部读数 | 省略分组 | 其他车间也有数据时，会一起参与计算 |

先算每块电表的均值再取平均，得到 (10 + 40) ÷ 2 = 25 A。这样每块电表权重相同，和车间全部读数的均值 20 A 不同。需要后者时，直接 [按车间分组](01-sources/02-grouping.md#meter-or-shop) 即可。超级表上的状态窗口、事件窗口和计数窗口要求按 `tbname` 分组，不能直接套用这里的按车间写法。

用 `PARTITION BY tbname` 分组并从 `%%tbname` 读取当前电表的读数时，无需在计算查询中再按电表分组。只有报表需要把同一块电表的读数再分成多组时，才需要考虑 `GROUP BY`。查询其他表时，仍需限定设备和时间范围。

### 避免输出覆盖和重复写入 {#output-keys}

默认按触发分组分别写子表，同一分钟的 `d1` 和 `d2` 各写一行，互不影响。分组很多时，结果子表也会很多。用 `OUTPUT_SUBTABLE` 让多组共用子表前，先检查 [结果表与输出子表](04-results/03-output-tables.md) 的主键设计。

- 两块电表都用 10:00 作为主时间戳，写入同一张只有时间戳主键的表时，一行会覆盖另一行。要保留两行，可将设备标识作为第二列并声明为 `COMPOSITE KEY`，保证组合键唯一。
- 同一设备同一窗口的更正应写回原来的键。若重算会改变窗口终点，以 `_twend` 为主时间戳可能多写一行。起点稳定时可用 `_twstart`。主时间戳为 `NULL` 的结果行会被丢弃。
- 通知不会像相同主键的表记录那样被覆盖。接收端若只需要每个窗口的最新值，应能识别同一窗口的重复通知和更正。

例如，同一工厂的电表共用子表 `plant_1_report`。工厂名是整张子表的标签，电表名和时间戳一起标识每一行。

共用子表时请保留默认的删表策略。不要启用 [DELETE_OUTPUT_TABLE](03-processing/03-updates-deletes.md#delete-output-table)，否则设备退役、删除 `d1` 时，整张 `plant_1_report` 都可能被删，`d2` 的结果也会丢失。

```sql
CREATE STREAM meter_shared
  INTERVAL(1m)
  FROM meters
  PARTITION BY tbname
  INTO meter_shared_report
    OUTPUT_SUBTABLE('plant_1_report') (ts, meter_name COMPOSITE KEY, avg_current)
    TAGS (plant VARCHAR(16) AS 'plant_1')
  AS
    SELECT
      _twstart AS ts,
      %%tbname AS meter_name,
      AVG(current) AS avg_current
    FROM %%tbname
    WHERE ts >= _twstart
      AND ts < _twend;
```

用上例的两块电表验证，10:00 会保留 `d1` 的 10 A 和 `d2` 的 40 A。如果将 `d1` 原来 12 A 的读数更正为 16 A，重算后只更新 `d1` 的那一行，平均值变为 12 A。`d2` 仍是 40 A。

### 只要计算结果通知，不保存结果表 {#notify-only}

只在某块电表的分钟平均电流超过 20 A 时通知值班员。和 [电压恢复通知](#event-only) 不同，这里必须先算平均值。使用 `CALC_NOTIFY_ONLY` 保留计算和通知，省去写表。

```sql
CREATE STREAM meter_current_notice
  INTERVAL(1m)
  FROM meters
  PARTITION BY tbname
  STREAM_OPTIONS(CALC_NOTIFY_ONLY)
  NOTIFY('ws://localhost:8080/notify') ON (WINDOW_CLOSE) WHERE avg_current > 20
  AS
    SELECT
      _twstart AS ts,
      AVG(current) AS avg_current
    FROM %%tbname
    WHERE ts >= _twstart
      AND ts < _twend;
```

平均值为 25 A 时发送通知，为 12 A 时不发送。两个窗口都要计算。若还要保存每分钟的报表，应去掉 [`CALC_NOTIFY_ONLY`](04-results/04-notifications.md#calc-notify-only) 并指定 `INTO`。

如果只需事后查询告警，可以在 `CALC_NOTIFY_ONLY` 的基础上加 [NOTIFY_PERSIST](04-results/06-notification-persistence.md)，按通知条件保存符合要求的事件。每次匹配都会增加通知库的写入和存储开销。只需在线推送时可省略持久化。

## 如何平衡计算延迟和资源消耗 {#latency}

要让值班员更早看到结果，先找出时间花在哪里。以电压恢复通知为例，如果还没收到恢复读数，调快计算也无法提前确认电压已经恢复。

| 在等什么 | 可以怎样调整 | 需要承担的代价 |
| --- | --- | --- |
| 等迟到的采样 | 按每组常见的迟到幅度设置 [`WATERMARK`](03-processing/02-late-data.md#watermark) | 留出的时间越长，结果通常越晚。它按采样时间推进，停报时不会随系统时钟自动前进 |
| 窗口还在持续，想先看进度 | 允许中间结果时用 `MAX_DELAY` | 会增加触发次数，得到的也只是当时的结果 |
| 事件已经触发，等待调度 | 对时效要求高的流使用 `STREAM_OPTIONS(LOW_LATENCY_CALC)` | 单次触发尽早开始处理，减少了批量处理的机会，可能需要更多计算资源 |

![三次关窗的时间不变。默认调度可以合并处理，低延迟调度让每次触发尽早开始处理。](../assets/stream-perf-latency.svg)

普通报表优先使用默认调度。[`LOW_LATENCY_CALC`](04-results/01-calculation.md#low-latency-calc) 不会改变关窗条件，也不保证通知在指定毫秒内到达。要衡量值班员的实际等待时间，还需记录消息到达接收端的时间。

## 如何降低历史计算和重算开销 {#history-recalc}

批量补传到已有子表时，先确认报表是否必须立即修正。如果允许统一核对后再更新，可用[归档写入](03-processing/04-history.md#archive-writes)避免每次补传都触发乱序重算，最后对受影响的时段发起一次手动重算。

### 只补报表需要的历史数据 {#backfill}

如果只希望建流后的写入触发计算，省略历史选项。要补当月报表，可以用 `STREAM_OPTIONS(FILL_HISTORY('2026-12-01 00:00:00'))` 从 12 月 1 日零点开始，通常优先处理实时数据。要求先算完历史再处理实时数据时，用 `FILL_HISTORY_FIRST`。写了历史选项却省略起点，会从最早可用的记录开始。`PERIOD` 不支持这两个选项。

**省略历史选项时，显式查询仍会读取符合条件的旧记录。** 假设 10:02 这一分钟内，建流前写入 20 A，建流后写入 40 A 的自检读数和 22 A 的正常读数。两条 [分钟均值流](#filtered-readings) 都用 `PRE_FILTER(voltage > 0)`，查询子表时也加了 `AND voltage > 0`。两种写法都排除了自检读数，但首个窗口的结果仍有区别。

- 要统计这一分钟采集的全部有效读数，用 `%%tbname` 读取 20 A 和 22 A，平均为 21 A。
- 只统计建流后新收到的有效读数，用 `%%trows`，本例只有 22 A 参与计算。

计数窗口还要看步长。即使用了 `FILL_HISTORY_FIRST`，建流前只有两条读数时，`COUNT_WINDOW(3, 1)` 可以接上第一条实时读数，`COUNT_WINDOW(3)` 在这个例子中会从实时部分重新计数。参见 [历史和实时数据如何衔接](03-processing/04-history.md#history-minute)。

### 先减少乱序，再决定允许舍弃哪些修订 {#corrections}

尽量让每个触发分组内的读数按采样时间写入，减少对已计算时段的补传和更新。已经出报表后才收到的更正，可能需要重新计算受影响的窗口。账单需要追溯更正时，应保留必要的重算能力。

| 业务要求 | 处理方式 |
| --- | --- |
| 允许近期修订，太早的更正不再自动处理 | 用 `EXPIRED_TIME` 限定范围。与 `WATERMARK` 同时使用时，前者必须严格大于后者 |
| 看板允许已处理时段的读数不再修订 | `IGNORE_DISORDER` 会忽略已处理范围的乱序写入，也会忽略该范围内的更新 |
| 删掉误采记录后报表也要修正 | 在支持的窗口上启用 [`DELETE_RECALC`](03-processing/03-updates-deletes.md#delete-recalc)。计数窗口只有步长为 1 时支持 |

例如，`WATERMARK(10s)` 和 `EXPIRED_TIME(30s)` 一起使用时，某块电表的最新采样在 10:01:00，流已处理到 10:00:50。此时补传 10:00:20 的更正已过期，10:00:21 的更正仍可触发重算。若同时启用 `IGNORE_DISORDER`，这两次修订都会被忽略。参见 [三条补传读数的处理结果](03-processing/02-late-data.md#ignore-disorder)。

这些选项控制流如何响应写入，不会从原表中删除读数。步长不为 1 的计数窗口本身就会忽略乱序写入和更新。依赖更正的报表必须先确认所选窗口支持相应处理。

## 如何验证优化效果 {#verify}

### 用四条读数核对窗口边界和平均值 {#compare-inputs}

在一个空的测试库中创建电表。下例使用同一时区，假设示例日期在数据库的保留范围内。

```sql
CREATE STABLE meters (
  ts      TIMESTAMP,
  current FLOAT,
  voltage INT,
  phase   FLOAT
) TAGS (
  groupId  INT,
  location BINARY(24)
);

CREATE TABLE d1
  USING meters
  TAGS (1, 'A.Shop1.Line1');
```

在该库执行 [两条分钟均值流](#window-rows) 的原始定义。用 [运行指标查询](#check-metrics) 确认 `meter_avg_input` 和 `meter_avg_source` 都进入 `Running` 状态，再写入下面的读数。

```sql
INSERT INTO d1
VALUES ('2026-01-01 10:00:10', 8, 230, 0.4)
       ('2026-01-01 10:00:20', 40, 0, 0.4)
       ('2026-01-01 10:00:40', 12, 235, 0.4)
       ('2026-01-01 10:01:00', 60, 240, 0.4);
```

10:01:00 的读数推动上一个窗口关闭，它自己属于下一分钟。等待结果写入后，按电表名 `tag_tbname` 和窗口起点 `ts` 排序，逐行比较两张表的平均电流。

```sql
SELECT
  tag_tbname,
  ts,
  avg_current
FROM meter_input_report
ORDER BY tag_tbname, ts;

SELECT
  tag_tbname,
  ts,
  avg_current
FROM meter_source_report
ORDER BY tag_tbname, ts;
```

两张表都应只有一行，电表名为 `d1`，窗口起点为 10:00:00，平均电流为 20 A。最后一条特意设为 60 A。若把结束条件误写成 `ts <= _twend`，重读原表的均值会变成 (8 + 40 + 12 + 60) ÷ 4 = 30 A。

### 让两种写法处理相同的负载 {#measure}

把测试扩大到 32 块电表。每块电表从整分钟开始，每秒采样一次，电流交替为 8 A 和 12 A。连续采样 10 分钟后，每块再写入下一分钟起点的一条读数，合计 32 × (600 + 1) = 19,232 条。用上面的查询核对结果。每块电表应有 10 行，共 320 行，每行的平均电流都是 10 A。

在相同版本、节点和数据库配置下，分别运行两种写法，保持分组、写入顺序、批次大小、速率和触发事件相同。等两次测试处理到相同的采样时间再比较。需要考察持续处理能力时，应连续写入多个统计周期，排除建流、首次创建结果子表和补历史的影响。

### 结合运行指标判断瓶颈 {#check-metrics}

在创建流的数据库里执行以下查询。比较不同测试库时，分别切换到对应的数据库。

```sql
SELECT
  stream_name,
  status,
  realtime_lag_ms,
  input_rows_per_sec_1m,
  output_rows_per_sec_1m,
  runner_result_latency_avg_1m_ms,
  history_progress_pct
FROM information_schema.ins_streams
WHERE db_name = DATABASE()
  AND stream_name IN ('meter_avg_input', 'meter_avg_source');
```

| 要判断的问题 | 怎样看指标 |
| --- | --- |
| 流能否跟上持续写入？ | 确认 `status` 为 `Running`。写入速率稳定时，如果 `realtime_lag_ms` 持续增大，说明实时处理越来越落后 |
| 输入与输出速率不同，是否丢了数据？ | `input_rows_per_sec_1m` 和 `output_rows_per_sec_1m` 分别统计流接纳的输入和成功交付的结果。分钟均值把多条读数汇总成一行。要判断是否缺行，按电表和窗口核对结果 |
| 每个窗口平均要算多久？ | `runner_result_latency_avg_1m_ms` 反映窗口从开始处理到形成结果的平均延迟，不含处理前的等待。要知道整张报表何时可查，需 [单独计时](#measurements) |
| 是否仍在补历史？ | 有历史任务时查看 `history_progress_pct`。不要把回填期间的指标和纯实时运行的指标混在一起比较 |

**为什么写入了数据，输入速率仍可能是 0？** 上面两条流可以根据采样时间范围判断关窗，无需逐条检查电流值。此时，即使报表已有结果，`input_rows_per_sec_1m` 也可能为 0。核对写入量时，用写入端的成功记录或源表行数。

带 `1m` 的指标统计最近完整的 60 秒。短批次的输入和输出可能落在不同的统计时段，`NULL` 也不能当作 0。关注告警送达时间时，应另测从写入到接收通知的耗时。更多解释见 [运行指标](06-operations/06-metrics.md)。

### 写入后多久能看到完整报表？ {#measurements}

以 [32 块电表的分钟报表](#measure) 为例，第一行出现时，其他电表的结果可能还没写完。要衡量值班员需要等多久，**从开始写入计时，直到能查到全部 320 行**。计时结束后，再逐行核对电表名、窗口起点和平均电流。

下面的测试使用 TDengine `v3.4.4.2.alpha.enterprise`，单节点部署，1 个 snode，测试库有 1 个 vgroup。每轮在新库中只创建一条待测流。流进入 `Running` 后，每块电表一次写入 601 条按采样时间排列的读数。每种配置测试三轮，表中列出中位数。

测试中约每 300 毫秒查询一次结果表，首次查到预期行数时停止计时。表中还列出了根据服务端日志统计的整批计算耗时，只计算从开始处理这批窗口到处理完成的时间，不含计算前的等待。

| 电表数 | 取数方式 | 报表行数 | 查到全部结果用时 | 整批计算耗时 |
| --- | --- | --- | --- | --- |
| 1 | `%%tbname` 加时间条件 | 10 | 约 6.4 秒 | 37.7 ms |
| 1 | `%%trows` | 10 | 约 6.1 秒 | 44.1 ms |
| 32 | `%%tbname` 加时间条件 | 320 | 约 6.2 秒 | 156.5 ms |
| 32 | `%%trows` | 320 | 约 6.9 秒 | 596.4 ms |

32 块电表时，查询子表缩短了整批计算耗时，但两种写法都要等约 6 到 7 秒才能看到完整报表。计算只占等待时间的一部分。只有 1 块电表时，两种写法的等待时间相差约一个查询间隔，难以据此判断哪种更快。

只看单个窗口的平均延迟也容易误判。32 块电表时，`%%trows` 的 `runner_result_latency_avg_1m_ms` 三轮中位数较低（51.2 ms，查询子表为 127.9 ms），完整报表却更晚可查。

#### 结果都是 320 行，平均值也一样吗？ {#filtered-batch}

沿用 32 块电表的数据，把每块电表每分钟第 20 秒和第 21 秒的读数改为自检记录（电压 0 V，电流 40 A）。所有流都使用 `PRE_FILTER(voltage > 0)`。这次只核对结果，不计入上表的耗时统计。

| 取数方式 | 每块电表每分钟参与计算的读数 | 报表行数 | 每行的平均电流 |
| --- | --- | --- | --- |
| `%%tbname` 加时间条件和 `AND voltage > 0` | 58 条正常读数 | 320 | 10 A |
| `%%trows` | 58 条正常读数 | 320 | 10 A |
| `%%tbname` 只加时间条件 | 58 条正常读数和 2 条自检读数 | 320 | 11 A |

最后一种写法漏掉了查询中的电压条件。每分钟多算了两条 40 A 的自检读数，平均电流变成 (58 × 10 + 2 × 40) ÷ 60 = 11 A。只核对行数就会漏掉这个错误。

## 附录 A 高性能流计算 SQL 生成规则 {#sql-generation}

<span id="sql-生成规则">下面的规则用于编写、生成和检查建流 SQL。</span>示例使用 [本页对照测试的版本](#measurements) 验证。生成 SQL 前，先确认目标版本支持相应语法。只有匹配条件成立、例外已排除时才采用推荐写法。缺少业务条件时，保留原有统计范围、交付时机和修订要求。

| 编号 | 匹配条件 | 推荐写法 | 不适用或需核对的情况 |
| --- | --- | --- | --- |
| [P01](#window-info) | 只用边界、窗口自带的计数或常量 | 直接投影 `_twstart`、`_twend`、`_twrownum` 等，省略计算侧 `FROM` | 非空列计数、过滤后计数或连续关窗确认可能需要实际采样行 |
| [P02](#window-rows) | `INTERVAL` 按 `tbname` 分组，能按采样时间和过滤条件选出所需读数 | 优先用 `FROM %%tbname WHERE ts >= _twstart AND ts < _twend`，按需追加过滤条件 | 替换前核对建流前的读数和后续修订。原表无法区分 [本次收到的读数](#arrivals) 时用 `%%trows` |
| [P03](#frequency) | 只要关窗最终值 | 沿用默认的 `WINDOW_CLOSE` 和批量调度 | 开窗告警、中间结果或严格的送达时限需单独配置 |
| [P04](#group-output) | 每台设备独立统计 | `PARTITION BY tbname` | 按车间或全厂汇总时，先核对统计对象和各读数的权重 |
| [P05](#backfill) | 只让建流后的写入触发计算 | 省略 `FILL_HISTORY` 和 `FILL_HISTORY_FIRST` | 显式查表时检查首个窗口是否包含旧记录。需补历史时核对起点和衔接方式 |
| [P06](#corrections) | 允许舍弃部分或全部迟到修订 | 用 `EXPIRED_TIME` 限定范围，允许忽略已处理区间的全部乱序修订时才用 `IGNORE_DISORDER` | 必须追溯更正的报表需要保留重算能力 |
| [P07](#event-only) | 只发通知 | 只要事件就省略查询。要计算值且无需写表时用 [`CALC_NOTIFY_ONLY`](#notify-only) | 需保留报表时指定 `INTO` |
| [P08](#read-range) | 必须显式读表 | 限定设备、时间范围和所需列。按 `tbname` 分组时可用 `FROM %%tbname` | 逐条判断时不要直接取全表最新值。核对窗口终点的含义和关联表的数据是否已到达 |
| [P09](#filter) | 需要过滤 | 用 `PRE_FILTER` 筛选触发输入。查原表时若要排除相同的行，在 [查询 `WHERE`](#filtered-readings) 中也写明条件。只筛选通知时用通知 `WHERE` | 开关窗依赖的读数不能提前滤掉 |
| [P10](#output-keys) | 多组共用结果子表或允许重算 | 用 `COMPOSITE KEY` 区分同一时刻的多行结果。同一结果的修订复用原键 | 检查主时间戳为空、主键冲突和重算时键值变化的情况 |

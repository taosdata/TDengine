---
title: "事件窗口 EVENT_WINDOW"
sidebar_position: 7
toc_max_heading_level: 4
---

如果报表只关心电压从升高到恢复这一段，可以用 `EVENT_WINDOW`。`START WITH` 指定事件何时开始。要把恢复读数也记入事件，用 `END WITH` 指定结束条件。每块电表独立判断。

## 记录从电压升高到恢复的过程

```sql
CREATE STREAM meter_voltage_events
  EVENT_WINDOW(START WITH voltage > 250 END WITH voltage <= 250)
  FROM meters PARTITION BY tbname INTO meter_incidents
  AS SELECT _twstart AS ts, _twend AS recovery_time, _twrownum AS samples;
```

从第 0 秒起，电表每秒上报 248、249、253、255、249 V。第 2 秒的 253 V 开启事件，第 3 秒的 255 V 仍属于这次事件，第 4 秒的 249 V 结束事件。结果只有一行，起点为第 2 秒，恢复时间为第 4 秒，`samples` 为 3。若只想统计高压状态下的两条读数，参见 [两类窗口的分界](comparison.md#state-or-event)。

## TRUE_FOR：连续几次超过 250 V 才确认开窗？ {#debounce}

对 `START WITH voltage > 250 END WITH voltage <= 250` 加上 `TRUE_FOR(START(COUNT 2))`。连续两次高于 250 V 才确认开窗，窗口起点取这两条记录中较早的那一条。

![253、248、252、255、249 V：只有一次高于 250 V 时不开窗，第 3 秒确认从第 2 秒开始的窗口。](../../assets/stream-event-start-count.svg)

`TRUE_FOR(COUNT 2)` 则检查整个窗口的行数。需要电压连续超过上限时，门限应写在 `START(...)` 内。

## 语法与行为

```sql
EVENT_WINDOW(START WITH start_condition [END WITH end_condition]) [TRUE_FOR(true_for_expr)]
```

### 恢复读数是否计入？ {#end-condition}

同一块电表从第 0 秒开始每秒上报 248、253、253、249 V。两种写法都在收到第 3 秒的 249 V 后确认事件结束，记录的终点不同。

| 条件 | 事件中的读数 | `_twend` | `_twrownum` |
| --- | --- | --- | --- |
| `START WITH voltage > 250` | 253、253 V | 第 2 秒 | 2 |
| `START WITH voltage > 250 END WITH voltage <= 250` | 253、253、249 V | 第 3 秒 | 3 |

单个开始条件省略 `END WITH` 时，开始条件不再成立就结束事件。指定结束条件后，可以设置不同的开启和恢复标准。例如，高于 250 V 才开始，降至 245 V 或以下才结束，期间的 248 V 不会结束事件。

必须指定触发表。超级表的分组必须包含 `tbname`。开始和结束条件可引用列和标签。`PRE_FILTER` 先于两个条件执行，应保留用于确认恢复的行。

### 按车间确定电压上限 {#tag-threshold}

假设 1 号车间的上限是 250 V，其他车间是 240 V。用 `groupId` 选择上限。同样的 245 V 在 1 号车间不会开窗，在 2 号车间会开窗。

```sql
CREATE STREAM s_tag_event
  EVENT_WINDOW(
    START WITH voltage > CASE WHEN groupId = 1 THEN 250 ELSE 240 END
    END WITH voltage <= CASE WHEN groupId = 1 THEN 250 ELSE 240 END
  )
  FROM meters
  PARTITION BY tbname
  INTO meters_event_out
  AS
    SELECT
      _twstart AS ts,
      _twend AS te,
      _twrownum AS cnt;
```

### TRUE_FOR 配置示例

`TRUE_FOR` 可以检查整段事件，或要求一段连续的读数来确认开窗、关窗。三种条件用逗号分隔，顺序任意，各自最多出现一次。时长支持毫秒至周，参见 [时间单位](../../05-tdengine-sql/01-datatype.md#时间单位)。

- **整个窗口** 的门限决定事件是否足够长或读数是否足够多。
- **`START(...)`** 满足后才确认开窗。`_twstart` 回到这段连续读数的第一条，确认前的这些行也参与计算。
- **`END(...)`** 满足后才确认关窗。`_twend` 取这段连续读数的第一条，该行参与计算，后面的确认行不计入。确认前若结束条件中断，窗口保持开启，重新累计。

| 配置 | 含义 |
| --- | --- |
| `TRUE_FOR(1m)` | 过滤持续时长不足 1 分钟的窗口；不要求开始条件在窗口内一直成立。 |
| `TRUE_FOR(START(1m))` | 开始条件连续成立至少 1 分钟后确认开窗。 |
| `TRUE_FOR(END(1m))` | 结束条件连续成立至少 1 分钟后确认关窗。 |
| `TRUE_FOR(START(COUNT 3))` | 连续 3 行满足开始条件后确认开窗。 |
| `TRUE_FOR(START(1m AND COUNT 3))` | 开始条件连续成立，且时长至少 1 分钟、行数至少 3 行。 |
| `TRUE_FOR(END(10s OR COUNT 3))` | 结束条件连续成立，时长达到 10 秒或行数达到 3 行即可确认关窗。 |
| `TRUE_FOR(2m, START(1m), END(COUNT 2))` | 分别设置开窗和关窗条件，并过滤最终持续时长不足 2 分钟的窗口。 |

- 时长按参与窗口判断的数据的时间戳计算，不是等待相同长度的系统时间。例如，第一条满足开始条件的数据时间戳为 `10:00:00`，需要后续仍满足条件、时间戳至少为 `10:01:00` 的数据才能满足 `START(1m)`。没有新数据时，不会仅因现实时间过去了 1 分钟而确认开窗。
- “连续”指中间没有不满足相应条件的数据行，不要求固定采样间隔；条件中断后，时长和行数都从下一段连续满足条件的数据重新累计。
- 省略 `START(...)` 或 `END(...)` 时，相应条件首次成立即可开窗或关窗；省略窗口整体 `limit_expr` 时，不额外按整个窗口的时长或行数过滤。三种参数用逗号分隔，不表示逻辑 `OR`。
- `START(...)` / `END(...)` 可用于单层 `STATE_WINDOW` 和单条件 `EVENT_WINDOW`；不支持本节之后介绍的多条件开始事件树，也不支持嵌套状态窗口。单个开始条件中使用 `AND` / `OR` 连接的布尔表达式仍属于单开窗条件。

下面以温度告警为例：温度连续至少 1 分钟不低于 80 后确认开窗，连续 2 行低于 80 后确认关窗，仅在关窗时输出统计结果。

```sql
CREATE DATABASE true_for_demo;

USE true_for_demo;

CREATE TABLE sensor (
  ts          TIMESTAMP,
  temperature INT
);

CREATE STREAM temperature_alarm
  EVENT_WINDOW(START WITH temperature >= 80 END WITH temperature < 80) TRUE_FOR(START(1m), END(COUNT 2))
  FROM sensor
  STREAM_OPTIONS(EVENT_TYPE(WINDOW_CLOSE))
  INTO temperature_alarm_out
  AS
    SELECT
      _twstart AS ts,
      _twend AS te,
      COUNT(*) AS cnt
    FROM %%trows;
```

等待流就绪后，按时间顺序写入以下数据：

```sql
INSERT INTO sensor
VALUES ('2026-01-01 10:00:00', 85)
       ('2026-01-01 10:00:30', 70)
       ('2026-01-01 10:01:00', 85)
       ('2026-01-01 10:01:30', 86)
       ('2026-01-01 10:02:00', 87)
       ('2026-01-01 10:02:10', 70)
       ('2026-01-01 10:02:20', 69);

SELECT
  ts,
  te,
  cnt
FROM temperature_alarm_out;
```

窗口判断过程如下：

| 数据时间 | 温度 | 窗口判断 |
| --- | --- | --- |
| `10:00:00` | 85 | 开始累计开窗条件的持续时长。 |
| `10:00:30` | 70 | 开窗条件中断，清空累计值，不形成窗口。 |
| `10:01:00` | 85 | 重新累计开窗条件的持续时长。 |
| `10:01:30` | 86 | 持续 30 秒，尚未确认开窗。 |
| `10:02:00` | 87 | 持续 1 分钟，确认开窗，`_twstart` 为 `10:01:00`。 |
| `10:02:10` | 70 | 第一行满足关窗条件，尚未确认关窗。 |
| `10:02:20` | 69 | 连续第二行满足关窗条件，确认关窗，`_twend` 为 `10:02:10`。 |

等待流完成计算后，预期输出一行：`ts = 2026-01-01 10:01:00.000`、`te = 2026-01-01 10:02:10.000`、`cnt = 4`。窗口包含从 `10:01:00` 到 `10:02:10` 的四行，`10:02:20` 这一行仅用于确认关窗。如果再增加窗口整体过滤，改为 `TRUE_FOR(2m, START(1m), END(COUNT 2))`，该窗口的持续时长仅为 70 秒，因此不会输出。

### 为什么这个例子使用 COUNT(*)？ {#count-confirmed-close}

这里要统计实际参加计算的读数，即 85、86、87 和 70 °C。`END(COUNT 2)` 把第一次低于 80 °C 的读数作为窗口终点，第二条只用来确认。对于上面的输入和门限，当前版本的 `_twrownum` 返回 3，`COUNT(*) FROM %%trows` 返回 4。报表需要把终点那一条也计入，保留 `COUNT(*)`。

## 事件窗口触发（支持开始事件树）

```sql
EVENT_WINDOW(START WITH start_event_item [END WITH end_condition]) [TRUE_FOR(true_for_expr)]

start_event_item:
    search_condition [TRUE_FOR(limit_expr)]
  | (start_event_item, start_event_item [, ...])
```

当一次告警要区分“哪一类异常”和“具体哪条条件命中”时，可用括号把开始条件分组。`START WITH (a, b)` 能分别标识条件 `a` 和 `b`。若只需知道两者是否有一个成立，写 `START WITH a OR b` 即可。

- **最外层事件（envelope）** 记录整次事件。没有任何开始条件成立时，整次事件结束。可选的 `END WITH` 只能给出一个结束表达式，命中时也会结束整次事件和所有已打开的下级窗口。
- **分组** 用括号和逗号组合条件，还可继续嵌套。**叶子** 是具体条件。分组后不能直接写 `TRUE_FOR`，如 `START WITH (c1 >= 12, c2 < 215) TRUE_FOR(1s)` 会被拒绝。
- 任一时刻只有一条从最外层到叶子的活跃路径。同一行命中多个叶子时，优先使用按 SQL 从左到右、逐层展开后排在前面的条件。更高优先级的叶子达到自身门限后，可以接替当前叶子。
- 最外层和分组使用窗口整体的 `TRUE_FOR`。叶子可以单独指定时长、条数或二者的 `AND`、`OR` 组合，省略时沿用外层的设置。开始事件树不支持 `TRUE_FOR` 内的 `START(...)` 和 `END(...)`。
- 开始和结束条件仍可使用标签。与单条件事件窗口一样，超级表按 `tbname` 分组，预过滤在条件判断之前执行。

最外层的路径是空字符串。每层按书写顺序从 `0` 开始编号，下级路径用点连接，例如 `0.1`。同一条件多次命中时，通知中的 `conditionPath` 可以相同，用 `triggerId` 区分不同事件。

```sql
CREATE STREAM s_event_tree
  EVENT_WINDOW(
    START WITH (
      (current >= 12 TRUE_FOR(1s), current >= 10),
      voltage < 215 TRUE_FOR(COUNT 3)
    )
    END WITH voltage < 210
  ) TRUE_FOR(10s)
  FROM meters
  PARTITION BY tbname
  INTO event_tree_out(ts, path COMPOSITE KEY, cnt)
  AS
    SELECT
      _twstart,
      _event_condition_path,
      _twrownum;
```

假设 `d1` 的电压保持 240 V，第 0、5、10 秒的电流都是 11 A，第 12 秒降到 8 A。11 A 满足 `current >= 10`，持续时间达到了外层 `TRUE_FOR(10s)` 的要求。第 12 秒所有开始条件都不再成立，窗口关闭。

![11 A 命中路径 0.1，同时产生路径为空字符串的最外层事件和路径为 0 的分组结果。路径 0.0 和 1 未命中。](../../assets/stream-event-path.svg)

结果表里有 3 行，起点都是第 0 秒，`cnt` 都为 3，`path` 分别为 `""`、`"0"`、`"0.1"`。最外层事件称为 envelope。它记录整次事件，中间的分组记录是哪一类条件命中，叶子记录具体是哪条条件命中。这里通过 `_twrownum` 直接取得记录数。若仅用起点做结果主键，三行无法同时保留。

上例的条件路径如下：

| 节点 | `conditionPath` |
| --- | --- |
| envelope | `""` |
| 分组 `(current >= 12 TRUE_FOR(1s), current >= 10)` | `"0"` |
| `current >= 12 TRUE_FOR(1s)` | `"0.0"` |
| `current >= 10` | `"0.1"` |
| `voltage < 215 TRUE_FOR(COUNT 3)` | `"1"` |

`_event_condition_path` 可以写入结果表。建议将 `_twstart` 与 `_event_condition_path` 一起作为结果行标识，避免 envelope、分组节点和叶子节点共享同一个 `_twstart` 时互相覆盖。

## 事件窗口触发

下面的工位使用虚拟表 `idmp.vt_气象传感器02_471544`，主时间戳为 `ts`，温度列为 `环境温度`。温度超过 80 °C 时开窗，降到 80 °C 或以下时关窗。窗口持续至少 10 分钟才计算平均温度。此例从原表读取含恢复行的整个时段，并忽略乱序触发。

```sql
CREATE STREAM `idmp`.`ana_temp`
  EVENT_WINDOW(START WITH `环境温度` > 80 END WITH `环境温度` <= 80) TRUE_FOR(10m)
  FROM `idmp`.`vt_气象传感器02_471544`
  STREAM_OPTIONS(IGNORE_DISORDER)
  INTO `idmp`.`ana_temp`
  AS
    SELECT
      _twstart AS output_timestamp,
      AVG(`环境温度`) AS `平均环境温度`
    FROM idmp.`vt_气象传感器02_471544`
    WHERE ts >= _twstart
      AND ts <= _twend;
```

[查看完整建流语法](../reference/create-stream.md)

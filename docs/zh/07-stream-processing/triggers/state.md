---
title: "状态窗口 STATE_WINDOW"
sidebar_position: 6
toc_max_heading_level: 4
---

`STATE_WINDOW` 把状态相同的连续读数分成一段。以电表为例，想知道电压每次连续高于 250 V 有多少条读数，可以用 `voltage > 250` 定义状态。相邻的 253 V 和 255 V 虽然电压不同，但都属于高压状态。

## 统计每段状态的采样次数

```sql
CREATE STREAM meter_state_runs STATE_WINDOW(voltage > 250)
  FROM meters PARTITION BY tbname INTO meter_runs
  AS SELECT _twstart AS ts, _twend AS end_time, _twrownum AS samples;
```

从第 0 秒起，电压每秒依次为 248、249、253、255、249 V。第 2 秒电压升高，流写出第一行，起止时间为第 0、1 秒，采样数为 2。第 4 秒电压恢复，流写出第二行，起止时间为第 2、3 秒，采样数也是 2。第 4 秒开始的新状态尚未结束。这里只要起止时间和条数，直接读窗口占位符即可。

[对比状态窗口和事件窗口的分界](comparison.md#state-or-event)

## EXTEND：两次采样之间算给谁？ {#extend}

同一块电表在第 1 秒最后一次采到正常电压，第 4 秒第一次采到高压。`EXTEND(0)` 把边界留在各自的采样点；`EXTEND(1)` 假定旧状态一直持续到新状态开始之前；`EXTEND(2)` 把这段间隔计入新状态。下图按毫秒精度标记分界。

![不同 EXTEND 取值下正常与高压状态在 1 至 4 秒之间的边界。](../../assets/stream-state-extend.svg)

同一电表在第 0、1、4、5、8 秒依次上报 248、249、253、254、247 V。最后一次采样使高压窗口关闭。前两个已关闭窗口的边界如下，单位为秒。

| 取值 | 正常窗口 | 高压窗口 |
| --- | --- | --- |
| `EXTEND(0)` | [0, 1] | [4, 5] |
| `EXTEND(1)` | [0, 3.999] | [4, 7.999] |
| `EXTEND(2)` | [0, 1] | [1.001, 5] |

## 电压只升高一次，这条读数算在哪个状态？ {#短暂越限的那条读数算在哪个状态}

设状态为 `voltage > 250`，使用 `TRUE_FOR(START(COUNT 2), END(COUNT 2))` 和默认的 `EXTEND(0)`。同一块电表从第 0 秒起每秒上报一次，电压依次为 248、249、253、247、252、255、249、248 V。

| 时间 | 读数如何影响窗口 |
| --- | --- |
| 第 0 至 3 秒 | 前两条确认正常状态。第 2 秒的 253 V 只出现一次，第 3 秒就恢复正常，所以这四条都归入正常窗口。 |
| 第 4、5 秒 | 连续两次高于 250 V 才确认切换。新窗口从第 4 秒开始，已关闭的正常窗口覆盖第 0 至 3 秒。对正常窗口取 `MAX(voltage)` 仍得到 253 V。 |
| 第 6、7 秒 | 连续两次恢复正常，高压窗口关闭。该窗口只含第 4、5 秒的两条读数。 |

## 语法与行为

```sql
STATE_WINDOW(state_expr [, state_expr ...]) [EXTEND(extend_val)] [ZEROTH_STATE(zeroth_val [, zeroth_val ...])] [TRUE_FOR(true_for_expr)]
```

必须指定触发表。超级表按 `tbname` 分组，每台设备独立判断状态。默认情况下，任一状态键变化，流就关闭先前窗口，并从发生变化的那一行开始新窗口。默认在关窗时计算。若使用 `PRE_FILTER`，只有通过过滤的行参与判断。

| 参数 | 解决的问题 | 取值 |
| --- | --- | --- |
| `state_expr` | 哪些读数算同一状态？ | 一个或多个列、标签或表达式，结果须为整数、布尔值或 `VARCHAR`。可用 `CASE WHEN`、`IF`、`CAST`。例如将浮点电流写成 `current > 10`，不要直接用 `current` 作状态键。 |
| `EXTEND` | 两条读数之间的时间算给谁？ | 默认 `0`，边界取实际采样时刻。`1` 把前一段延长到下一段开始前一个时间精度单位，`2` 将后一段提前到上一段结束后一个时间精度单位。见[边界图](#extend)。 |
| `ZEROTH_STATE` | 哪种状态不需要报表？ | 指定与状态键等长的常量列表，按位置转换成对应类型。`NO_ZEROTH` 表示跳过该位置。全部参与判断的位置都相等时，过滤这个窗口。 |
| `TRUE_FOR` | 短暂的状态变化要不要算？ | 可以过滤整段状态，或用 `START` 和 `END` 确认切换。见[状态切换确认](#state-confirmation)。 |

### 状态键有空值时如何分段？ {#null-keys}

单个状态键遇到 `NULL` 时，不会凭空增加一种新状态。例如默认设置下依次收到 `1、1、NULL、1、2`，第一段从第 1 行到第 4 行，`_twrownum` 为 4。若希望缺失行直接不参与判断，在 `PRE_FILTER` 中排除它们。

有多个状态键时，部分键为空的连续记录要结合前后状态判断。下表给出中间一段的归属。

| 输入序列（状态键） | `EXTEND(0)` | `EXTEND(1)` | `EXTEND(2)` |
| --- | --- | --- | --- |
| `(1, 10) -> (1, NULL) -> (1, 20)` | 并入前窗 | 并入前窗 | 并入后窗 |
| `(1, 'a') -> (1, NULL) -> (2, 'a')` | 并入前窗 | 并入前窗 | 独立成窗 |
| `(1, 'a') -> (NULL, 'b') -> (1, 'b')` | 并入后窗 | 独立成窗 | 并入后窗 |
| `(1, 'a') -> (NULL, 'b') -> (2, 'a')` | 独立成窗 | 独立成窗 | 独立成窗 |

如果一段连续的部分 `NULL` 行中夹杂全 `NULL` 行，夹在中间的全 `NULL` 行随这一段一起处理。例如 `(1, 'a') -> (1, NULL) -> (NULL, NULL) -> (1, NULL) -> (2, 'a')` 中间三行会一起处理：`EXTEND(0)` 和 `EXTEND(1)` 并入前窗，`EXTEND(2)` 独立成窗。

### 按车间设置不同的电压标准 {#tag-state}

假设 1 号车间以 250 V 为上限，其他车间以 240 V 为上限。用标签 `groupId` 选择上限，同样的 245 V 在 1 号车间属于正常状态，在其他车间属于高压状态。

```sql
CREATE STREAM s_tag_state
  STATE_WINDOW(voltage > CASE WHEN groupId = 1 THEN 250 ELSE 240 END)
  FROM meters
  PARTITION BY tbname
  INTO meters_state_out
  AS
    SELECT
      _twstart AS ts,
      _twend AS te,
      _twrownum AS cnt;
```

### 用 ZEROTH_STATE 排除停机时段 {#zeroth-state}

设备运行记录表 `ntb(ts TIMESTAMP, s1 INT, s2 INT)` 用两个状态码描述设备。`s1` 为运行状态，1 表示停机，2 表示运行。`s2` 为工作模式，10 和 20 分别表示两种速度。报表要区分运行中的不同速度，不保留停机时段。

```sql
CREATE STREAM s_multi_state
  STATE_WINDOW(s1, s2) EXTEND(0) ZEROTH_STATE(1, NO_ZEROTH)
  FROM ntb
  PARTITION BY tbname
  INTO result_table
  AS
    SELECT
      _twstart AS ts,
      _twend AS te,
      _twrownum AS cnt;
```

例如，从第 0 秒开始每秒写入一组状态码，依次为 `(1, 10)`、`(1, 20)`、`(2, 10)`、`(2, 10)`、`(2, 20)`、`(1, 20)`。前两条都在停机时段，结果表不记录这两个窗口。第 4 秒切换速度时写出一行，起止为第 2 至 3 秒，`cnt` 为 2。第 5 秒停机时再写出一行，起止都是第 4 秒，`cnt` 为 1。

上面的流会在 `s1` 或 `s2` 任一变化时切窗，只对 `s1 = 1` 做零状态过滤，`s2` 不参与零状态判断。

### 确认状态切换还是过滤整段状态？ {#state-confirmation}

| 写法 | 哪些记录决定结果 |
| --- | --- |
| `TRUE_FOR(5s)` | 只输出持续至少 5 秒的状态段 |
| `TRUE_FOR(COUNT 3)` | 只输出至少有 3 条读数的状态段 |
| `TRUE_FOR(5s AND COUNT 3)` | 时长和条数都要满足。把 `AND` 改成 `OR` 则满足其一即可 |
| `TRUE_FOR(START(COUNT 2), END(COUNT 3))` | 连续两条读数确认新状态，连续三条离开原状态才确认原状态结束 |

时长支持毫秒至周，参见 [时间单位](../../05-tdengine-sql/01-datatype.md#时间单位)。

`TRUE_FOR(COUNT 3)` 要求整段状态至少有三条读数。`TRUE_FOR(END(COUNT 3))` 则要等到连续三条读数都离开原状态，才确认原状态结束。如果只有两条读数与原状态不同，随后就恢复原状态，这两条仍算在原来那一段。

下面用 `temp_tb_1(ts TIMESTAMP, status INT)` 记录设备状态码。状态码可能短暂跳变，需要连续两次读数确认新状态，连续三次满足结束条件才确认原状态结束。

```sql
CREATE STREAM s_state_debounce
  STATE_WINDOW(status) TRUE_FOR(START(COUNT 2), END(COUNT 3))
  FROM temp_tb_1
  INTO state_debounce_out
  AS SELECT _twstart AS ts, _twend AS te, _twrownum AS cnt;
```

从第 0 秒开始每秒上报一次状态码，依次为 `1、1、2、1、2、2、2、1、1、1`。第 2 秒短暂变为 2 后又恢复，第一段仍覆盖第 0 至 3 秒，`cnt` 为 4。第 6 秒确认离开状态 1。随后第 9 秒确认离开状态 2，第二段覆盖第 4 至 6 秒，`cnt` 为 3。

第 6 秒才确认切换，为什么第二段从第 4 秒开始？第 4 秒是连续离开状态 1 的第一条记录。确认发生在第 6 秒，分界仍取这一串记录的起点。判断 `ZEROTH_STATE` 和输出窗口状态时用确认后的状态，求均值、最大值等仍用原始读数。

**配置确认条件时还需注意以下限制。**

- `START` 和 `END` 可以单独设置。两者都支持时长、`COUNT` 或用 `AND`、`OR` 组合两者。零值表示该项没有约束。
- `START` 要求连续读数的状态键完整且相同。部分键为 `NULL` 时，只有已知的键与原状态不同时，才可用来确认离开。键全为 `NULL` 会中断尚未完成的连续判断。
- 时长按采样记录判断。若设备只在状态变化时上报 `A → B → A`，即使 B 持续几分钟，也只有一条 B 记录，无法确认 `END(30s)`。可改为周期上报，或改用适合现有采样方式的条件。输入暂时结束或触发 `MAX_DELAY` 时，只能输出归属已确定的部分。
- `START` 和 `END` 的门限不支持标签，只能用于单层状态窗口。[嵌套窗口](nested.md#layers) 的任何一层都不能显式设置状态窗口的 `START` 或 `END`，即使门限为零。
- 设置有效的确认条件后，恢复处理时必须能重复得出相同判断。因此状态表达式和 `PRE_FILTER` 不能使用 `RAND`、当前时间函数或用户自定义函数。没有实际约束的条件（例如 `START(COUNT 0)` 或 `START(0s OR COUNT 2)`）不受此限制。

[查看完整建流语法](../reference/create-stream.md)

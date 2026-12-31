---
title: "触发占位符"
toc_max_heading_level: 4
---

占位符把本次触发的信息带进计算查询。例如，`d1` 的 10:00 这一分钟结束时，`%%tbname` 指向 `d1`，`_twstart` 是 10:00:00，`_twend` 是 10:01:00。用 `FROM %%tbname WHERE ts >= _twstart AND ts < _twend` 就能选出这块电表在这一分钟的读数。

## 设备、分组和触发行 {#group}

| 占位符 | 取值 | 使用位置与条件 |
| --- | --- | --- |
| `%%tbname` | 当前分组的源子表名 | 分组包含 `tbname` 时可作表名或值，如 `FROM %%tbname`、`SELECT %%tbname` 和 `WHERE tbname = %%tbname` |
| `%%n` | 第 n 个分组值，从 1 开始 | `PARTITION BY groupId, tbname` 中 `%%1` 是车间编号，`%%2` 是电表名 |
| `_tgrpid` | 触发分组 ID，类型为 `BIGINT` | 区分触发分组。需要业务上的车间编号时使用对应的分组值 |
| `%%trows` | 本次触发提供给计算的行 | 仅用作 `FROM` 数据源，见[使用限制](#trigger-rows) |
| `%%rollup_tag` | 当前汇总路径的最后一段 | 仅用于 `ROLLUP BY`，可用于 `OUTPUT_SUBTABLE`、`TAGS` 和计算查询 |
| `_trollup_tbcount` | 本次触发时该节点关联的源子表数 | 仅在 `ROLLUP BY` 的计算查询中可用 |

例如，[分层汇总](../01-sources/02-grouping.md) 的当前节点为 `A.Shop1` 时，`%%1` 取完整路径 `A.Shop1`，`%%rollup_tag` 取 `Shop1`。`%%trows` 包含本级和所有下级路径所关联子表的触发行。

在流计算的计算查询中，标签列与分组占位符 `%%n` 可以用 `=` 或 `<=>` 比较。例如，按标签 `groupId` 分组时，`WHERE groupId = %%1` 和 `WHERE groupId <=> %%1` 都会在 `%%1` 为 `NULL` 时匹配 `groupId` 为 `NULL` 的子表。只有一侧为 `NULL` 时不匹配，两侧均为非 `NULL` 值时按等值规则比较。普通查询可用 `IS NULL` 筛选空值。

## 窗口的边界和行数 {#window}

`_twstart`、`_twend`、`_tcurrent_ts` 等事件时间和 `_twduration` 的单位由触发表所在库决定。虚拟表触发时用虚拟表所在库的精度，计算查询引用其他库不会改变单位。例如，4 秒的窗口在毫秒库中时长为 `4000`，在微秒库中为 `4000000`。写入结果表前先核对[主时间戳的精度](03-output-tables.md#timestamp-precision)。系统时间占位符的单位见[下表](#clock)。

| 占位符 | 含义 |
| --- | --- |
| `_twstart`、`_twend` | 当前窗口的开始、结束时间。`INTERVAL` 的结束时间不属于该窗口。数据决定边界的窗口要看[最后一条读数是否计入](../02-triggers/07-event.md#end-condition) |
| `_tpre_wstart`、`_tpre_wend` | 本组最近一个已关闭窗口的起止时间。还没有已关闭窗口时为 `NULL` |
| `_twduration` | 窗口时长。毫秒精度下，从第 0 秒到第 4 秒的会话取值为 4000 |
| `_twrownum` | 触发窗口记录数。在计算查询中加 `WHERE` 不会改变这个值 |
| `_event_condition_path` | [多条件事件窗口](../02-triggers/07-event.md)中当前节点的路径。`START WITH` 须包含至少一层括号分组 |

要取得完整的行数和时长，使用 `WINDOW_CLOSE`。开窗时也可以引用 `_twrownum` 和 `_twduration`，但数据可能还在到来。使用连续读数确认关窗时，`_twrownum` 与 `COUNT(*) FROM %%trows` 可能不同，见 [温度告警的计数差异](../02-triggers/07-event.md#count-confirmed-close)。

开窗时，`INTERVAL` 已经知道 `_twend`。由读数决定何时结束的窗口通常先取 `_twstart`。有一种例外，单层且只有一个开始条件的事件窗口，如果对整个窗口的 `TRUE_FOR` 只限制时长，开窗时 `_twend` 取 `_twstart` 加该时长。例如 `TRUE_FOR(1m, START(10s), END(10s))` 取 `_twstart + 1m`。

[嵌套窗口](../02-triggers/09-nested.md)中，未写层名时取最内层的值。要在计算查询或其子查询中引用外层，使用 `层名._twstart` 等形式。嵌套窗口和多开始条件的事件窗口都不支持前序窗口占位符。

## 定时、滑动和停报时间 {#clock}

| 触发方式 | 占位符 | 取值 |
| --- | --- | --- |
| 通用 | `_tlocaltime` | 本次触发的系统时间，纳秒 |
| [PERIOD](../02-triggers/02-period.md) | `_tprev_localtime`、`_tnext_localtime` | 上一次、下一次定时触发的系统时间，纳秒 |
| [独立 SLIDING](../02-triggers/03-sliding.md) | `_tprev_ts`、`_tcurrent_ts`、`_tnext_ts` | 上一个、当前、下一个触发点的事件时间，精度与记录相同 |
| [IDLE 和 RESUME](../03-processing/01-trigger-events.md#idle-timeout) | `_tidlestart`、`_tidleend` | 空闲前本组最后一次收到数据的时间、本次空闲或恢复事件的触发时间，均为系统时间，纳秒 |

例如，10:00:00 收到最后一条读数，10:00:30 发出 `IDLE`，10:00:40 发出 `RESUME`。两次的 `_tidlestart` 都是 10:00:00，`_tidleend` 分别是 10:00:30 和 10:00:40。写入毫秒精度数据库时，可用 `CAST(_tidleend / 1000000 AS TIMESTAMP)` 转换。

只有触发事件全为 `IDLE`、`RESUME` 或两者组合时，才可用这两个空闲占位符。一旦包含空闲或恢复事件，就不能再用窗口边界、行数、时长或定时、滑动触发点专用的占位符。

## 什么时候可以使用 %%trows？ {#trigger-rows}

能按设备、时间和过滤条件选出相同的读数时，优先[限定查询范围](../05-performance.md)。如果只想统计[两次定时触发之间的新写入](../05-performance.md#arrivals)，或只取[计数窗口实际接纳的十条读数](../02-triggers/08-count.md#notify-batch)，按采样时间查原表可能会漏算或多算。此时用 `FROM %%trows`，并留意一次触发要处理多少行。

- 窗口触发只支持默认关窗或单独的 `WINDOW_CLOSE`。`PERIOD` 和独立 `SLIDING` 须指定触发表并使用默认触发事件。触发侧使用 `TIME_ALIGN` 时不能用 `%%trows`。虚拟触发表使用 `PRE_FILTER` 时也不能用。
- 单独查询 `FROM %%trows` 时不能加 `WHERE`。需要过滤原表时，参见 [计算查询与数据范围](01-calculation.md#input-after-filter)。
- 直接连接时，最外层 `SELECT` 可将 `%%trows` 与一张普通表或派生表做一次二元 `JOIN`，支持 INNER、OUTER、SEMI、ANTI、CROSS、ASOF 和 WINDOW JOIN。连接后的 `WHERE` 遵循相应批查询规则。另一侧表的时间范围需显式限定。
- 这种连接按单组计算。整个查询只能引用一次 `%%trows`，派生表和表达式子查询也不能再次引用。不支持在嵌套查询、嵌套连接或 `UNION` 分支中直接连接 `%%trows`。

## 怎样取得前一个窗口的时间？

同一设备连续两个生产批次之间可能有停顿。下面按 2 秒的采样间隔划分会话，同时记录上一次会话的结束时间，无需再次查询结果表。

```sql
CREATE STREAM meter_session_gaps SESSION(ts, 2s)
  FROM meters PARTITION BY tbname INTO meter_batch_times
  AS SELECT _twstart AS ts, _twend AS end_time, _tpre_wend AS previous_end;
```

同一块电表在第 0、2、4、7、10 秒上报。第 7 秒使第一段会话关闭，第 10 秒使第二段会话关闭。

| `ts` | `end_time` | `previous_end` | 含义 |
| --- | --- | --- | --- |
| 第 0 秒 | 第 4 秒 | `NULL` | 本组还没有更早的已关闭会话。 |
| 第 7 秒 | 第 7 秒 | 第 4 秒 | 第二段只有一条读数，距上一次结束相隔 3 秒。 |

`_tpre_wend` 取得同一组上一个已关闭窗口的终点。需要上一个触发点时，按触发类型查看 [`SLIDING`](../02-triggers/03-sliding.md) 的 `_tprev_ts` 或 [`PERIOD`](../02-triggers/02-period.md) 的 `_tprev_localtime`。后者的单位固定为纳秒。

`WINDOW_OPEN` 取开窗时已经关闭的最近窗口，仍打开的重叠窗口不算。`WINDOW_CLOSE` 取当前窗口关闭前最近的已关闭窗口。因此同一个窗口的两次触发可能得到不同的前序窗口。

如果乱序写入、更新或删除触发自动重算，前序关系改变的后继窗口也会刷新，即使它自己的读数没有改变。删除最近的已关闭窗口后，后继窗口的开窗结果也能修正，无需等待关窗。对于由读数决定边界的窗口，恢复前序关系可能需要从历史处理起点重新计算。

[查看完整建流语法](../07-reference/01-create-stream.md)

---
title: "数据更新与删除"
toc_max_heading_level: 4
---

电表误报一条读数时，可以覆盖原值，也可以删除误采记录。这两种操作对已生成的报表有不同影响。另一个独立的选择是设备退役、整张源子表被删除后，是否保留它的结果子表。

## 数据更新

以 `meters` 为例，在同一子表中用相同时间戳重新写入一条记录，就会更新原读数。对于已经处理的时段，能否自动重算取决于触发方式。

| 触发方式 | 更新已处理的读数 | 删除读数 |
| --- | --- | --- |
| `PERIOD`、独立 `SLIDING` | 不自动重算过去的触发点 | 不自动重算过去的触发点 |
| `COUNT_WINDOW` 步长不为 1 | 忽略 | 忽略，不能启用 `DELETE_RECALC` |
| `COUNT_WINDOW` 步长为 1、`INTERVAL`、`SESSION`、`STATE_WINDOW`、`EVENT_WINDOW` | 默认按乱序写入处理 | 默认不重算，可启用 `DELETE_RECALC` |

`IGNORE_DISORDER` 和 `EXPIRED_TIME` 可能使更新不再触发重算，见 [乱序与迟到数据](02-late-data.md)。

向已有子表执行 [INSERT ... ARCHIVE SELECT](04-history.md#archive-writes) 时，即使写入的时间戳已存在，这次写入也不会触发实时重算。需要更新已生成的报表时，可核对后手动重算。

## 数据删除

删除触发表中的读数，不会直接删除已经写入的报表行。若只修改计算查询读取的另一张表，变更本身也不会触发这条流。下次查表时，查询会使用当时可见的数据。

## DELETE_RECALC {#delete-recalc}

要让删除操作触发自动重算，在建流时启用 `DELETE_RECALC`。该选项也涉及删除触发子表的场景。若要连同源子表一起删除结果子表，参见 [DELETE_OUTPUT_TABLE](#delete-output-table)。

### 让报表随误采记录的删除而修正

该报表需要反映源表当前保存的读数。重算时查受影响的电表和分钟，沿用原来的窗口起点写回。

```sql
CREATE STREAM meter_corrected_1m INTERVAL(1m)
  FROM meters PARTITION BY tbname
  STREAM_OPTIONS(DELETE_RECALC)
  INTO meter_corrected_report
  AS SELECT _twstart AS ts, AVG(current) AS avg_current
     FROM %%tbname WHERE ts >= _twstart AND ts < _twend;
```

假设 `d1` 的 2 A 和 6 A 分别采于 10:00:10 和 10:00:40，10:01:00 的新读数已使上一分钟关窗。下面两种操作分别从原始均值 4 A 开始，互不叠加。

| 对 10:00:40 的源记录执行的操作 | 默认行为 | 启用 `DELETE_RECALC` |
| --- | --- | --- |
| 在相同时间戳重新写入 10 A | 更新触发重算，均值为 6 A | 均值为 6 A |
| 删除该条记录 | 删除本身不触发重算，报表仍为 4 A | 用剩余的 2 A 重算，报表改为 2 A |

本例没有设置过期限制或 `IGNORE_DISORDER`。重算后，结果仍使用 10:00:00 作为主时间戳，因此修正的是原先那一行。若删掉了窗口内的全部记录，重算可能没有替代行，已有结果不会因此自动清除。已运行的流若未开启删除重算，可以 [手动重算受影响的时间段](../06-operations/03-manual-recalculation.md#repair-minute)。

## DELETE_OUTPUT_TABLE {#delete-output-table}

设备退役时，通常还要保留过去的报表。默认删除触发子表会保留它的结果表。只有当每台设备独占一张结果子表，且退役后不再需要这些结果时，才考虑 `DELETE_OUTPUT_TABLE`。删掉一条错误读数要用的是 [DELETE_RECALC](#delete-recalc)。

![删除 d1 时，按设备独立写表可以保留 report_d2。若两台设备共用 plant_1_report，整张表都会被删。](../../assets/stream-drop-output.svg)

:::warning

`DELETE_OUTPUT_TABLE` 删除的是整张表。请仅在按 `tbname` 分组且源子表与结果子表一一对应时使用。

- 不分组时，删除一张源子表可能删除整张普通结果表。当前版本继续删除其他源子表还可能导致服务异常退出。
- 多组共用结果子表时，删除一个组的源子表可能让其他组的历史结果一起丢失。复合主键只能区分行，不能隔离删表操作。
- 仅按标签分组时，多个设备可以属于同一组，不能依靠这个选项逐台清理。`ROLLUP BY` 与此选项互斥。

:::

建流前可用[结果子表名和标签](../04-results/03-output-tables.md)核对对应关系。例如，`d1` 写 `report_d1`，`d2` 写 `report_d2`，删除 `d1` 后 `report_d2` 仍可查询。

[查看完整建流语法](../07-reference/01-create-stream.md)

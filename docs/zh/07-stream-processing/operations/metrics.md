---
title: "运行指标"
sidebar_position: 6
toc_max_heading_level: 4
---

先确认流是否在运行，再按问题选择指标。下面的查询都使用当前数据库的 [`motor_current_1m`](../index.md)。检查其他流时，替换库名和流名。

| 问题 | 看哪些值 |
| --- | --- |
| 读数一直在写，报表是否越来越落后？ | 连续观察 `realtime_lag_ms`，结合 `status` 和 `message` |
| 计算是否变慢？ | 比较相近负载下的 `runner_result_latency_avg_1m_ms`，另查任务是否积压 |
| 为什么没有结果？ | 先核对[是否关窗](troubleshooting.md#missing-minute)，再看输入、输出速率和任务状态 |
| 补算到哪里了？ | 建流补历史看 `history_progress_pct`，手动重算查 [ins_stream_recalculates](manual-recalculation.md) |

## 查看流的总体状态

下面的查询同时显示流状态、错误信息和主要运行指标：

```sql
SELECT
  db_name,
  stream_name,
  stream_id,
  status,
  message,
  realtime_lag_ms,
  input_rows_per_sec_1m,
  output_rows_per_sec_1m,
  runner_result_latency_avg_1m_ms,
  history_progress_pct
FROM information_schema.ins_streams
WHERE db_name = DATABASE() AND stream_name = 'motor_current_1m';
```

| 指标 | 单位 | 含义 |
| --- | --- | --- |
| `realtime_lag_ms` | 毫秒 | 最慢有效入口 Reader 的实时处理延迟 |
| `input_rows_per_sec_1m` | 行/秒 | 最近一个完整 60 秒窗口内，Trigger 接纳的逻辑输入速率 |
| `output_rows_per_sec_1m` | 行/秒 | 最近一个完整 60 秒窗口内，所有最终结果 Runner 成功交付的结果速率 |
| `runner_result_latency_avg_1m_ms` | 毫秒 | 最近一个完整 60 秒窗口内，从 Runner 开始处理计算请求到形成逻辑结果的加权平均时间 |
| `history_progress_pct` | 百分比 | 建流时历史数据计算的完成进度，取值为 0 到 100 |

`realtime_lag_ms` 选择所有有效入口 Reader 中最慢的进度。已经追平但暂时没有新数据的 Reader 不会使该值持续增长。引用外部数据源的流没有 WAL 实时进度，该字段为 `NULL`。

输入速率统计过滤和路由后由流实际接纳的逻辑行，输出速率只统计成功交付的最终结果行。因此输入与输出不是同一层数据，不能用二者直接推导丢失率。窗口聚合、过滤以及一个输入产生多个结果等情况都可能使两者不同。

结果延迟不包含请求进入 Runner 前的排队和网络时间，也不包含结果形成后的写入或通知时间。

**输入速率为 0，也可能有结果。** 例如，分钟报表可以根据读数的时间范围判断关窗，无需在触发时逐条读取电流值。此时 `input_rows_per_sec_1m` 可能为 0。要核对实际写入量，查源表或写入端的成功记录。

### 输入速率比输出速率高 60 倍，丢数据了吗？

假设 60 块电表每秒各写一行，流按电表每分钟输出一行平均值。在一个完整的 60 秒统计周期内，如果接纳了 3,600 条采样、交付了 60 行结果，输入速率就是 60 行/秒，输出速率是 1 行/秒。每一行结果汇总了 60 条采样，速率不同符合预期。

要判断某块电表是否少了一行，按设备和窗口起点查报表，再核对该设备的最新读数。可参考 [报表缺行的检查方法](troubleshooting.md#missing-minute)。

## 下钻到任务

当流状态异常、流级指标为 `NULL` 或需要定位具体节点时，查询任务视图：

```sql
SELECT
  stream_name,
  task_id,
  type,
  deploy_id,
  node_type,
  node_id,
  status,
  last_update,
  message,
  input_rows_per_sec_1m,
  output_rows_per_sec_1m,
  runner_result_latency_avg_1m_ms
FROM information_schema.ins_stream_tasks
WHERE stream_id = (
  SELECT stream_id FROM information_schema.ins_streams
  WHERE db_name = DATABASE() AND stream_name = 'motor_current_1m'
)
ORDER BY type, deploy_id, task_id;
```

任务级指标按职责提供：

- 入口 `Reader` 提供物理输入速率。它表示 Reader 实际读取和处理的输入行数。
- 负责最终结果交付的 `Runner` 提供输出速率和结果形成延迟。
- `Trigger`、计算数据 Reader 和非最终结果 Runner 的上述列为 `NULL`。

使用 `status` 查看任务是否正常，并使用 `last_update` 判断状态和指标是否仍然新鲜。流级视图没有 `last_update` 列。

## 分析流任务内存

进程占用内存持续上升时，在周期日志中按 `stream_id`、`task_id` 和时间对照以下字段。它们是各模块能统计的内存估算，不能相加当作整个 `taosd` 进程的常驻内存（RSS）。

| 日志字段 | 包含的内容 | 同时观察 |
| --- | --- | --- |
| `reader_shallow_memory_bytes_estimate` | Reader 的部分结构和缓存容量，外部数据源 Reader 为 `NA` | `table_count` 是否随新增设备而增长 |
| `trigger_pool_memory_bytes_estimate` | `record=resources` 中实时和历史计算的对象池容量 | `*_pool_capacity` 是否一同增长 |
| `runner_owned_memory_bytes_estimate` | Runner 执行列表和已知输出数据块 | `running_exec_count`、`pending_notify_count` 是否持续上升 |
| `executor_memory_bytes_estimate` | 执行器的任务、算子、表达式和结果块等可统计内存 | 是否已启用查询调试日志，采样时间是否足够新 |

这些估算不包括所有嵌套对象、共享缓存和第三方分配。执行器估算只在开启查询调试日志时采样，未采样过显示 `NA`，停止采样后可能保留上次的值。Runner 的输出块和执行器估算以及 Trigger 的重算统计，刷新间隔至少为 1 秒。长查询期间数值可能滞后。若上述估算稳定而 RSS 仍在增加，需要进一步检查进程内存。

## 查看历史计算进度

使用 `STREAM_OPTIONS(FILL_HISTORY)` 或 `STREAM_OPTIONS(FILL_HISTORY_FIRST)` 创建流后，`ins_streams.history_progress_pct` 显示初始历史范围的计算进度：

- `0` 到 `99`：历史计算尚未完成。
- `100`：历史计算已经完成。
- `NULL`：未启用历史计算，或当前没有有效进度信息。

进度按已经处理的历史时间范围计算。未指定起点时，从扫描确认的最早数据时间算起。数据密度可能不均，50% 不代表已处理一半的行。达到 100% 时，[最后一个窗口](../processing/history.md#history-minute)仍可能在等实时读数关窗。

## 理解 `NULL` 和零值

一分钟指标统计最近 60 个已经结束的完整秒，不包含当前秒。任务启动、重启或重新部署后，需要形成首个完整窗口；在此之前相应指标为 `NULL`。

Reader、Trigger、Runner 的 DEBUG 周期日志目标约为 180 秒，实际窗口以日志中的 `stats_window_ms` 为准。

- 完整窗口内没有输入或输出时，对应速率为 `0`。
- Runner 在完整窗口内没有形成结果样本时，结果延迟为 `NULL`。
- 流级输出速率要求所有最终结果 Runner 都具有有效的完整窗口；任一相关 Runner 尚未就绪时，该字段为 `NULL`。
- 流级结果延迟还要求至少有一个结果样本，否则为 `NULL`。
- 指标不适用于当前任务类型时为 `NULL`。
- 某个字段为 `NULL` 不会使其他无关字段失效。例如，没有结果延迟样本时，输入速率仍可正常显示。
- 心跳短暂中断时，管理节点可能保留最后一次成功的指标快照。应结合任务的 `status` 和 `last_update` 判断其是否新鲜。
- 滚动升级期间，尚未升级的任务无法提供新增指标，对应列可能暂时为 `NULL`。

## 流的维护

记录正常负载下的延迟、速率和任务状态，排障时对照同一条流、相近写入量和相同的统计周期。如果指标突然变化，先确认任务是否刚重启，再核对最近的建流、停流和重算操作。具体排查步骤见 [故障诊断](troubleshooting.md)。

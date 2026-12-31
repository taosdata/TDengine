---
title: "重载流计算计划"
toc_max_heading_level: 4
---

升级后，已有流仍使用原来的计算计划。停流再启动也不会重新编译。如果希望已有流用上当前优化器的改进，可以执行 `RELOAD`，让系统按原建流 SQL 重新生成计划。

| 需要做什么 | 选择哪种操作 |
| --- | --- |
| 保留原定义，更新一条流的计划 | `RELOAD STREAM db_name.stream_name;` |
| 逐条更新某个库中所有流的计划 | `RELOAD STREAMS IN db_name;` |
| 继续处理停流期间的数据 | [START STREAM](02-lifecycle.md) |
| 按当前数据修正已经写出的历史报表 | [RECALCULATE STREAM](03-manual-recalculation.md) |

重载保留流 ID、结果表、结果子表名、水位和检查点进度，不会重新执行已完成的 `FILL_HISTORY`，也不会改写历史结果。新旧计划的计算结果可能有差异。建议先选一条有代表性的流，核对下一次输出，再决定是否按库重载。

## 重载前检查 {#before-reload}

1. 确认客户端、全部 mnode、可承载该流的主 snode 和配对 snode 都已升级。执行者需要流所在库的 `CREATE STREAM` 权限，以及原定义要求的源表和目标库权限。
2. 确认历史计算已经完成，并已保存可用的检查点。检查点记录了流可以从哪里接着处理。进度不明确时，先让原流继续运行并检查[历史进度](06-metrics.md)。
3. 排除 `PERIOD` 和使用 [NOTIFY_PERSIST](../04-results/06-notification-persistence.md) 的流。定时触发流的时钟对齐调度和已保存的检查点进度与当前部署的计划绑定，不支持重载执行计划。两类流都不支持重载。单条命令报错并保留旧计划，按库命令仍受理批次，这些流会计入失败数。

<details>
<summary>外部触发表、输出表或部署位置变过，还要核对什么？</summary>

- 外部源要核对数据源名称、类型、主机和端口，以及远端库名、模式名、表名和时间戳列。InfluxDB 还要核对版本（1.8 或 3）及 1.8 显式指定的保留策略。若使用远端默认策略，重载无法发现该默认策略的变化。
- 输出表名和原写入列的映射必须匹配。若定义保存了表 UID，当前 UID 也必须相同。未保存普通输出表 UID 的旧流、建流后才自动创建普通输出表的流，在首次重载成功时记录当前 UID。在此之前，即使同名普通表被重建，列映射相同也可能通过检查，需自行确认目标表。
- 计算结果 [首列时间精度](../04-results/03-output-tables.md#timestamp-precision) 与输出库不符时，重新编译失败，保留原计划。若旧计划对其他时间戳列做过单位换算，先核对历史值与新结果的单位，以免同一列混入两种单位。
- 若旧触发器不在配置的主、副 snode 上，系统在停用前把交接检查点同步到两个节点并核对内容。复制或校验失败时旧流继续运行。后续重载不会采用未完成交接的临时副本。恢复所用的检查点必须包含可用进度，版本不能早于本次重载确认的版本。

</details>

## 先重载一条流 {#run}

以[电机分钟报表](../index.md)为例。先用[下方查询](#progress)记下 `stream_id`，再执行单条重载。即使已经执行过 `USE test`，也必须写出流所属的库名。

```sql
RELOAD STREAM test.motor_current_1m;
```

命令等待本次重载成功或返回错误。

- 对运行中的流，系统先检查新触发器能否运行，再暂停旧触发器并保留旧任务。新触发器从交接检查点恢复日志和窗口状态。切换提交前，它不会写出结果、发送通知或更新正式检查点。切换成功后新任务开始处理，旧任务随后由心跳清理。
- 切换失败时优先恢复原实例。原实例已丢失时，系统尝试从检查点恢复旧计划。
- 已停止的流只更新计划，仍保持 `Stopped`。如需运行，执行 `START STREAM test.motor_current_1m;`。刚停流时若提示 `waiting for the previous stream deployment to stop`，等旧任务退出后再重试。

重载后再查流 ID，确认与原来一致。假设 `d1` 在 10:02 这一分钟只上报了 24 A 和 26 A，10:03:00 的读数到达后，原结果子表中应出现 10:02 的 25 A。按[输出子表查询示例](../04-results/03-output-tables.md)核对即可。

## 按库重载 {#batch}

```sql
RELOAD STREAMS IN test;
```

**命令成功只表示批次已受理。** 它不返回逐条结果。空库也会成功。系统按顺序处理属于 `test` 库的流，某条失败后会继续处理下一条。

例如，库中只有上面的分钟报表和一条 `PERIOD` 流。即使命令立即成功，批次结束时也可能看到 `total:2 succeeded:1 failed:1 skipped:0`。分钟报表换用了新计划，定时流仍按旧计划运行。用下面的方法确认失败的是哪一条。

## 查看进度和结果 {#progress}

在另一个连接中执行以下语句。按库重载时，可以去掉流名条件查看整个库。

```sql
SHOW TRANSACTIONS;

SELECT stream_id, status, message
FROM information_schema.ins_streams
WHERE db_name = 'test' AND stream_name = 'motor_current_1m';
```

在 `SHOW TRANSACTIONS` 中按 `db`、`stable` 和 `oper` 找到目标事务并记下 `id`。仅凭 `Running` 或 `ins_stream_tasks.start_time` 无法判断新计划是否已生效。

| 在哪里看 | 怎么判断 |
| --- | --- |
| 父事务 `reload-streams` | `last_action_info` 显示进度和当前流，如 `reload batch 0/2 current=1.test.motor_current_1m` |
| 单流事务，`oper` 可能截断为 `reload-stream-p` | 查看交接阶段、等待原因和耗时。`ins_streams.message` 也可能显示重载或回滚阶段 |
| `waiting for outstanding WAL Reader reply` | 正在等待已经发出的预写日志（WAL）读取请求返回 |
| `checkpoint WAL replay in progress` | 正在回放恢复检查点所需的日志，交接无需等全部实时积压处理完毕 |
| 事务重试码 `0x3d3` | 查看 `last_action_info` 中的检查点版本、探测错误码 `raw` 和可能出现的 `last task error`，再按事务 ID 和流 ID 查 mnode 日志 |

要确认整库结果，按父事务 ID 在各 mnode 日志中查找 `reload batch accepted`（库名和总数）、`reload stream succeeded`（INFO）和 `reload stream failed`（ERROR）。逐流记录包含流全名、流 ID 和处理序号，失败记录还给出错误码和原因。最后用 `reload batch summary` 核对成功、失败、跳过数量和耗时。在日志轮转前保存结果。

## 取消重载和处理回滚 {#cancel}

关闭连接或按 Ctrl+C 不会取消服务端已经受理的操作。使用有权限的连接执行 `SHOW TRANSACTIONS`，核对事务 ID、阶段和 `killable`。只有确认目标事务允许取消（`yes`）后，才将下列 `trans_id` 换成对应 ID 执行。

```sql
KILL TRANSACTION trans_id;
```

- 取消一条正在运行的流的重载，使用该流的事务 ID。切换提交前会进入回滚。若它属于一个批次，批次仍会处理其他流。
- 取消整个批次，使用父事务 ID。系统停止派发后续流，并请求取消当前仍可回滚的子事务。已经提交的计划保留，未派发的流计入跳过数。

`old plan recovery pending` 或批次日志中的 `rollback pending` 表示后台仍在确认旧计划恢复。此时该流的冲突操作仍会受阻，批次可以继续处理其他流。

:::warning

**不要重复取消正在回滚的单流事务。** 当 `stage` 为 `undoAction`、`last_action_info` 显示 `confirm old Trigger recovery` 且 `killable` 为 `yes` 时，再次取消会请求把流安全停止在旧计划上。只有允许该流停机时才进行此操作。

:::

看到 `safe stop requested` 后，仍需等待系统确认相关触发器退出并验证检查点。若节点不可达或检查点不可读，先恢复访问。等事务消失且状态为 `Stopped` 后，修复恢复失败的原因，再执行 `START STREAM test.motor_current_1m;` 从保留的检查点继续。

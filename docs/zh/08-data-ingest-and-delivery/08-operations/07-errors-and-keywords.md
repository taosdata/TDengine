---
slug: /data-ingest-and-delivery/operations/errors-and-keywords/
title: "错误码与日志关键字"
description: "错误码与日志关键字"
sidebar_label: 错误索引
---

import Tabs from '@theme/Tabs';
import TabItem from '@theme/TabItem';

# 错误码与日志关键字 {#错误码与日志关键字}

:::info

错误码和日志关键字构成排查索引，用来判断一条报错往哪个方向查，不替代错误码参考。关键字多是片段，部分还是正常启用信息，同一数字在不同组件含义可能不同，处理完要回到任务状态和目标数据验收。

:::

操作入口：任务失败原因、实际执行主机的日志及错误码参考；SQL 查询在 taosExplorer 的“数据浏览器”或 taos CLI 中执行。

结合完整错误码、原始消息、发生组件和上下文判断原因。

## 1. 记录完整错误 {#记录完整错误}

记录发生时间与时区、任务和子任务 ID、实际执行节点、源目标类型、错误码及前后日志。调用链可能同时出现 taosX、连接器、源端驱动及 TDengine 返回的消息，不能只根据一个数字认定发生组件。

TDengine 错误码参见 [错误码参考](../../10-developer-guide/09-error-codes.md)，Xnode 管理错误也可通过 [数据接入（Xnode）](../../05-tdengine-sql/08-cluster-management/02-xnode.md) 中的错误码链接查询。检索时同时保留十六进制或十进制原值、消息原文及组件版本。

## 2. 按错误找到完整上下文 {#按错误找到完整上下文}

1. 从任务的 `reason` 或首条报错记录完整错误码和消息，不只复制“失败”状态。
2. 按 [日志与性能](03-logs-and-performance.md) 确认实际执行主机及覆盖故障时段的文件，先按错误原文检索，再按同一任务标识关联前后记录。
3. 判断消息来自源端驱动、taosX 处理还是目标 TDengine。数字相同不代表同一组件的同一错误；没有数值错误码时按原文继续定位。
4. 在错误码参考中查准确值，在本页关键字表中选择处理方向。仍无法确认时保存上下文，不自行解释未知错误码。

<Tabs groupId="operating-system">
<TabItem value="linux" label="Linux">

以下是 Linux Bash 中的等价检索。请在实际保存日志的主机执行，并替换文件路径：

```bash
grep -n -F -B 5 -A 10 -- 'Commit timeout, commit error' '/var/log/taos/taosx_16_20261121.log'
```

`-n` 显示行号，`-F` 按错误原文匹配，`-B 5`、`-A 10` 保留前 5 行、后 10 行。退出码 0 表示有匹配，1 表示无匹配，大于 1 表示读取或用法错误；不要把无权限或文件不存在当作“未报错”。如果文件已压缩为 `.gz`，按 [日志与性能](03-logs-and-performance.md) 的 `zgrep` 方法检查对应轮转文件。资源控制等其他关键字也可使用相同方法，但要保留其所在任务和时段的上下文。

</TabItem>
<TabItem value="windows" label="Windows">

以下是 Windows PowerShell 示例。请先将文件路径替换为实际日志路径：

```powershell
Select-String -LiteralPath 'C:\TDengine\log\taosx_16_20261121.log' -SimpleMatch 'Commit timeout, commit error' -Context 5,10
```

`-SimpleMatch` 按原文匹配，不把错误内容解释为正则表达式；`-Context 5,10` 附带前 5 行、后 10 行。相邻行可能属于其他任务，还要核对任务标识。未检索到时检查轮转文件、时间范围、组件和日志级别，而不是认定错误从未发生。

</TabItem>
</Tabs>

## 3. 可搜索的日志关键字 {#可搜索的日志关键字}

以下字符串用于检索同类日志，实际行还会包含时间、标识、数值和具体原因。部分是正常启用信息，不能看到关键字就判定故障。

| 关键字 | 含义 | 后续操作 |
| --- | --- | --- |
| `Deserialize json from`、`Parse json row` | JSON 原文反序列化失败；数据写入任务中被识别为行错误的记录由“解析错误”策略处理，默认归档；预览可能只保留正常输入 | 在实际解析主机核对完整原文、编码及括号/转义，并确认任务配置的处理动作；选择归档时检查归档通道和文件，结合拒收指标核对范围。按 [JSON 解析](../03-data-ingestion/03-processing-and-modeling/02-parsing.md#json-最小解析) 验证；没有归档文件不能反证消息都有效 |
| `udt parse data error`、`Failed to evaluate UDT` | UDT 输入解析或规则求值失败；默认可能跳过该输入，预览仍返回空结果 | 在实际解析主机核对消息格式、段数和数值，检查输出行数；不要假定已归档或重试，按 [UDT 排查](../03-data-ingestion/03-processing-and-modeling/02-parsing.md#三相电压拆行示例) 保留样例并确定补录范围 |
| `Store offset error in partition` | Kafka 分区位点存储失败；完整日志可能说明分区分配已变化 | 核对 topic、分区、消费组和重平衡时段，检查是否重复出现及目标记录是否有缺口 |
| `Commit timeout, commit error` | Kafka 提交位点超时或提交失败 | 检查 broker 连接和同期重平衡、认证及网络日志；恢复后核对重放范围 |
| `Consumer assignment lost, skip` | Kafka 消费者已失去当前分区分配 | 结合重平衡判断是否短暂变化；持续出现时检查消费者稳定性与同组实例 |
| `Pulsar task timeout` | Pulsar 正值无消息等待到期后结束采集，不单独表示故障 | 核对任务 `timeout` 和最后一条消息；需要持续等待时用 `0`，先按 [Pulsar](../03-data-ingestion/04-messages/02-pulsar.md) 核对目标，不重置订阅 |
| `pulsar cumulative ack offset error` | Pulsar 消费位置累计确认失败 | 保存完整主题、分区及消息位置，查源端连接与权限，核对目标是否已处理；不认定一定未写入，恢复后检查重放 |
| `pulsar source codec process message error` | 消息体编码处理失败 | 核对实际消息编码、字节样本和 `char_encoding`，用实际业务样本重新预览，不能靠提高写入并发修复 |
| `pulsar tuya decrypt message error` | 涂鸦消息解密失败 | 核对项目、Access Id/Key、环境及真实设备事件，不向普通 Apache 主题发送自制 JSON 代替涂鸦验收 |
| `selected column ts not found in stream message` | 处理阶段未找到所选时间列；Parquet 导入时可能由投影漏列造成 | 按 [Parquet 导入故障排查](../03-data-ingestion/07-files/03-parquet.md#故障排查) 核对 schema、投影和映射；同时查看 `receive failed ack` 及目标数据，不能因 `taosx run` 退出码为 0 就认定写入成功 |
| `Failed to promote Parquet output without overwrite` | 不覆盖模式下最终文件就位失败 | 按 [Parquet 导出故障排查](../05-publishing-and-export/03-parquet-export.md#故障排查) 保留完整原因和 `.part`，检查硬链接支持及运行身份权限，不直接开启覆盖绕过 |
| `resource egress bucket armed` | 写入带宽限制已启用 | 核对配置预算；作为生效证据，不能当作写入失败 |
| `resource memory brake armed` | 内存软预算已启用 | 核对预算及实际内存；反复暂停时再分析工作负载 |
| `resource cpu brake armed` | CPU 预算已启用 | 核对高低水位及正常 CPU 基线 |
| `memory brake max pause expired` | 内存控制已达到单次暂停上限并放行 | 检查预算是否过低、内存是否持续增长及目标是否变慢 |
| `cpu brake max pause expired` | CPU 控制已达到单次暂停上限并放行 | 检查 CPU 基线、恢复水位及负载，评估调整预算或容量 |

:::note

Kafka 位点错误不代表该批目标写入必然失败；目标已处理而位点未确认时可能发生重放，必须结合数据核对。资源限制相关处理见 [调优与资源控制](05-tuning-and-resources.md)。

:::

### 3.1 备份和许可关键字 {#备份和许可关键字}

| 错误码或原文片段 | 检查方向 | 下一步与验收 |
| --- | --- | --- |
| `[0x038C] WAL retention period is zero` | 源库 WAL 保留期为零，不能按该订阅方式备份 | 请有权限的 TDengine TSDB 管理员核对配置及源保留窗口，按运维指南的 [数据备份和恢复](../../12-operations-and-tooling/02-operations/10-backup.md) 处理并检查可恢复点 |
| `backup layout marker is missing; using legacy layout detection` | 历史目录无布局标记，正在兼容探测 | 不是单独的损坏结论，按运维指南的 [数据备份和恢复](../../12-operations-and-tooling/02-operations/10-backup.md) 核对实际文件和目录布局 |
| `License error`、`expired` | 企业版、功能或连接器授权校验问题 | 查正确集群、授权项、有效期和额度，按 [许可与版本](../07-deployment-and-security/07-license-and-version.md) 验证，不通过改时钟或无限重试解决 |

这些片段用于选择检查方向，不是所有包含 `expired` 的消息都属于许可证错误；同时保留完整消息和发生组件。

### 3.2 两个处理示例 {#两个处理示例}

- 遇到 `Commit timeout, commit error`：记录 topic、消费组、分区及同期重平衡日志；确认 broker 和认证恢复，再观察同类错误是否仍持续。用消息标识核对受影响范围是否已写入或重放，不要通过换新消费组绕过旧进度。
- 遇到 `memory brake max pause expired`：检查配置的内存预算、实际进程与连接器 RSS，以及目标处理是否变慢；按 [调优与资源控制](05-tuning-and-resources.md) 查看暂停计数和吞吐。该消息表示资源控制达到暂停上限，不代表操作系统内存不足，也不能只凭它认定内存泄漏。

摘要出现 `Primary timestamp ts is null after mapping.` 时，检查任务时间字段映射、输入字段是否存在及转换单位。用 [日志与性能](03-logs-and-performance.md) 读取少量样本，修正后发送新的可识别记录验收；这类错误不要通过调整并发解决。

### 3.3 改密与 Xnode 凭证错误 {#改密与-xnode-凭证错误}

| 错误码或原文片段 | 检查方向 | 下一步与验收 |
| --- | --- | --- |
| `0x80000357`、`Authentication failure` | 改密后，服务端在心跳中断开旧密码连接，后续请求认证失败；执行改密的连接本身和 Token 连接不受影响 | 用新密码重新登录，并分别更新 taosKeeper、Xnode 管理凭证和任务 DSN；按 [修改密码的影响与操作](../../05-tdengine-sql/07-user-and-privilege/03-password-change-impact.md) 验证监控、节点、任务及外部系统 |
| `0x8000802C`、`Xnode credential does not match the existing credential` | `CREATE XNODE` 提供的用户名/密码或 Token 与集群已有凭证不一致，包括认证方式切换；本次不会创建节点 | 使用 `ALTER XNODE SET USER ... PASS ...` 或 `ALTER XNODE SET TOKEN ...` 更新凭证；操作会重启 `xnoded` 并短暂中断任务，不要反复执行。删除重建节点不会清除凭证，处理后检查 `SHOW XNODES;` 和实际任务 |

已保存的任务连接串不会因重新登录或更新守护进程凭证而自动改写。使用新密码登录后逐个重新保存连接或重建任务，步骤见 [修改数据库密码后同步凭证](../07-deployment-and-security/05-identity-and-privileges.md#修改数据库密码后同步凭证)。

## 4. 状态值索引 {#状态值索引}

任务健康状态中的 `source_error`、`sink_error`、`bounce` 和 `fatal` 是排查方向，具体含义与判断方法见 [健康判断与无数据定位](02-health-and-no-data.md)。管理状态与健康状态要分别观察。

双活任务出现 `deleting` 表示仍在异步清理；出现 `delete_failed` 时读取 `reason`，修复权限、凭据或连接后按管理步骤重试删除。不能通过启动任务来消除删除失败，也不要手工删除不明归属的订阅资源。

## 5. 检索结果验收 {#检索结果验收}

保留首次错误、重复次数、处理动作及最后一次发生时间。修复后观察一段覆盖正常业务波动的时间，确认错误不再持续、任务状态符合预期，并核对受影响时间段的目标数据。无法确认时，提交完整错误上下文及 [诊断包与工单](09-diagnostics.md)。

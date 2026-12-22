---
slug: /data-ingest-and-delivery/operations/logs-and-performance/
title: "日志与性能"
description: "日志与性能"
sidebar_label: 日志性能
---

import Link from '@docusaurus/Link';

import Tabs from '@theme/Tabs';
import TabItem from '@theme/TabItem';

# 日志与性能 {#日志与性能}

:::info

排查失败、延迟或数据缺失时，将任务日志、监控曲线和异常归档按同一时间窗口对齐，再判断故障环节。累计指标不能当作当前速率；异常归档只保留每种失败原因的首个批次，不能据此反推完整故障范围。

:::

操作入口：实际执行主机的日志；Grafana 的 TDinsight for taosX 面板；监控数据库；taosX 的 `/metrics` 接口。SQL 操作在 taosExplorer 的“数据浏览器”或 taos CLI 中执行，归档查看命令在 PowerShell 或 Bash 中执行。

先记录故障时间、时区、任务 ID 和实际执行主机，再按下列步骤操作。

## 1. 找到任务对应的日志 {#找到任务对应的日志}

### 1.1 确认主机、目录和文件 {#确认主机目录和文件}

1. 在 taosExplorer 的“数据浏览器”或 taos CLI 中执行 `SHOW XNODE TASKS;`、`SHOW XNODE JOBS;`，记录目标任务的 ID、执行节点和失败原因。节点地址用 `SHOW XNODES;` 核对。
2. 登录实际执行任务的 taosX 主机，查看启动时使用的 `taosx.toml` 中 `[log]` 段的 `path`。默认目录为 Linux 的 `/var/log/taos`、Windows 的 `C:\TDengine\log`，启动参数覆盖了配置时以实际值为准。
3. 在该目录找到故障时段的 `taosx_<实例 ID>_<日期>.log` 及其轮转文件。文件名中的实例 ID 不是任务 ID；同一进程日志可能包含多个任务。
4. 经过 taosX-Agent 的任务，还需在代理主机查看 `agent.toml` 的日志目录，收集 `taosx_agent_<实例 ID>_<日期>.log` 及对应连接器日志。不要只查看 taosExplorer 所在主机。

<Tabs groupId="operating-system">
<TabItem value="linux" label="Linux">

在 Linux 主机的 Bash 中，使用 GNU `find`、`sort` 和 `head` 列出最近更新的日志：

```bash
find '/var/log/taos' -maxdepth 1 -type f -name 'taosx_*.log*' \
  -printf '%TY-%Tm-%Td %TH:%TM:%TS %s %f\n' | sort -r | head -n 10
```

各列依次为修改日期、时间、文件字节数和文件名；仅列出指定目录第一层的普通文件，按修改时间倒序取前 10 个。目录要按实际 `log.path` 替换。该模式也可能列出压缩轮转文件，不能直接把压缩文件交给普通文本检索命令。

对选定的未压缩日志按任务标识检索：

```bash
grep -n -F -B 3 -A 5 -- 'task.id:123,' '/var/log/taos/taosx_16_20261121.log'
```

`-n` 显示行号，`-F` 按原文匹配，`-B 3`、`-A 5` 保留前 3 行、后 5 行。如果故障时段日志已压缩为 `.gz`，使用主机已安装的 `zgrep` 读取，不必修改或解压覆盖原文件：

```bash
zgrep -n -F -B 3 -A 5 -- 'task.id:123,' '/var/log/taos/taosx_16_20261121.log.1.gz'
```

文件名仅为占位示例，实际轮转后缀以目录清单为准。普通 `grep` 返回 0 表示匹配，1 表示没有匹配，大于 1 表示读取或用法错误；无权读取时要申请授权或由服务管理员提取，不修改生产日志目录的归属或权限来绕过限制。

Linux 上使用 systemd 部署时，还可查看服务日志：

```bash
journalctl -u taosx --since "30 minutes ago" --no-pager
```

该命令在 taosX 服务主机查看最近 30 分钟的服务输出；检查代理时在代理主机将单元名换为 `taosx-agent`。查看历史故障时可使用 `--since '2026-11-21 10:00:00' --until '2026-11-21 10:30:00'` 指定窗口，时间按该主机时区解释，要与故障记录核对。有日志读取权限的账户才能看到完整结果；无权访问时由授权管理员执行。journal 可能只有服务启停信息，详细应用日志仍要按实际 `log.path` 收集；journal 为空也不代表应用没有报错。服务未启动、没有应用日志时，先检查服务启动失败信息。

</TabItem>
<TabItem value="windows" label="Windows">

在 Windows 主机的 PowerShell 中列出最近更新的 taosX 日志：

```powershell
Get-ChildItem -LiteralPath 'C:\TDengine\log' -Filter 'taosx_*.log*' -File |
  Sort-Object LastWriteTime -Descending |
  Select-Object -First 10 Name, Length, LastWriteTime
```

选择覆盖故障时段的文件后，按任务标识检索。例如日志中目标任务的标识为 `task.id:123,` 时：

```powershell
Select-String -LiteralPath 'C:\TDengine\log\taosx_16_20261121.log' -SimpleMatch 'task.id:123,' -Context 3,5
```

路径、实例 ID、日期和任务 ID 都要替换。`-Context 3,5` 同时显示匹配行前 3 行、后 5 行，保留错误上下文。不同组件日志的任务标识格式可能不同，先查看原始日志再选择检索字符串。未匹配到字符串不能证明任务没有报错。

</TabItem>
</Tabs>

### 1.2 日志留存内容 {#日志留存内容}

记录第一次错误、完整错误码和消息、前后连接或重试记录，以及最后一次错误时间。同一时间段内按任务 ID、子任务 ID 和主机关联。需要查找具体字符串时，参阅 [错误码与日志关键字](07-errors-and-keywords.md)。

临时提高日志级别前，保存原配置并约定观察时长；按 [日志重载步骤](../09-reference/02-configuration.md#log-reload) 修改、检查生效证据并恢复。只有全局日志级别和模块过滤规则属于该重载范围，路径和轮转设置仍要按维护计划生效。诊断结束后恢复原级别，检查磁盘使用情况。不要直接在已有服务旁启动第二个 `taosx serve` 进程来获取日志。

## 2. 查看向 taosKeeper 上报的指标 {#查看向-taoskeeper-上报的指标}

taosKeeper 接收指标并写入 TDengine 监控库，它不是用于浏览曲线的图形界面。完成上报配置后，需要通过 Grafana 面板或 SQL 查看数据。

### 2.1 确认监控数据存储位置 {#确认监控数据存储位置}

向监控管理员确认以下信息：

| 信息 | 从哪里确认 | 用途 |
| --- | --- | --- |
| taosKeeper 地址 | taosX 启动配置的 `[monitor]`；`fqdn` 未配置时监控关闭，默认端口为 `6043` | 核对 taosX 向哪个收集服务上报 |
| 监控目标集群 | taosKeeper 的 `[tdengine]` 配置 | SQL 和 Grafana 必须连接该集群，不一定是业务数据所在集群 |
| 监控库名 | taosKeeper 的 `[metrics.database]` 下的 `name`，默认 `log` | 选择查询数据库；不能只按默认值查找 |
| 查看权限 | 监控集群账户及 Grafana 访问权限 | 使用有监控库查询权限的账户，不需要为查看指标授予业务库写权限 |

后文 SQL 以库名 `log` 为例。如果环境不同，替换为实际监控库名；表和字段通过查询确认，不自行推测。

### 2.2 在 Grafana 中查看曲线 {#在-grafana-中查看曲线}

1. 打开已部署的 Grafana，进入 TDengine 数据源配置。确认数据源连接的是上述监控集群的 taosAdapter 地址，并且测试连接成功。
2. 在数据源的 **Dashboards** 页签导入 **TDinsight for taosX**；已导入时直接打开该面板。不要误用只展示 taosd、taosAdapter 的 **TDinsight for 3.x** 面板。
3. 在面板的 **Log from** 中选择实际监控库，时间范围先选最近 15 分钟。查历史故障时改为故障发生前后的一段时间，并核对显示时区。
4. 找到对应 taosX、taosX-Agent 或任务的监控行，用任务 ID、名称和执行实例核对对象，不要把其他节点的曲线当作本任务数据。
5. 同时查看读取、处理、失败和进程资源曲线。记录异常开始时间，然后按下文的判断表定位。

没有部署 Grafana、TDengine 数据源插件或无法导入面板时，参阅 [运行监控](../../12-operations-and-tooling/02-operations/05-monitor.md)；在完成面板配置前，可以直接使用下面的 SQL 查询。Grafana 数据源插件要求及安装步骤以该指南为准。

### 2.3 查询监控库 {#在-taos-cli-中查询监控库}

在监控集群的 taosExplorer“数据浏览器”或 taos CLI 中执行，先确认已生成哪些超级表：

```sql
SHOW log.STABLES;
```

常用表的用途如下；只有对应对象产生并上报指标后，表才可能出现。

| 超级表 | 查看对象 |
| --- | --- |
| `taosx_sys` | taosX 进程及所在主机的资源 |
| `taosx_agent` | 已上报的 taosX-Agent 进程资源 |
| `taosx_connector` | 连接器子进程资源 |
| `taosx_task_kafka` | Kafka 接入任务 |
| `taosx_task_opcua` | OPC UA 接入任务 |
| `taosx_resource` | 启用资源控制后上报的 taosX 资源限制指标 |

以下以 OPC UA 为例。其他连接器先从表清单中确认对应的 `taosx_task_` 表，不要直接照抄表名。

```sql
DESCRIBE log.taosx_task_opcua;
SELECT DISTINCT taosx_id, task_id, task_name
FROM log.taosx_task_opcua;
```

`DESCRIBE` 用于确认实际列名；查询结果中的 `taosx_id` 是监控实例标识，不是 SQL 中的 Xnode 数字 ID。下例的 `'123'` 和 `'taosx-host:6050'` 必须替换为查到的任务 ID 和实例标识：

```sql
SELECT _ts, start_time, received_batches, processed_batches,
       failed_rows, rejected_rows, total_rejected_rows, total_written_rows
FROM log.taosx_task_opcua
WHERE task_id = '123' AND taosx_id = 'taosx-host:6050'
  AND _ts > NOW - 15m
ORDER BY _ts DESC LIMIT 20;
```

| 字段 | 如何使用 |
| --- | --- |
| `_ts` | 监控采样时间，不是业务记录的时间戳；先确认数据是否仍在更新 |
| `start_time` | 本次任务运行的起始标识；发生变化时不要直接跨运行计算速率 |
| `received_batches` | 本次运行收到的批次数；连续样本增长说明有输入活动 |
| `processed_batches` | 本次运行成功处理的批次数；结合失败、过滤和目标记录判断，不代表新增业务行数 |
| `failed_rows` | 本次运行处理失败的行数；持续增长时先查错误及异常归档 |
| `rejected_rows` | 本次运行中由“解析错误”策略拒收的源行数，按原始源行去重；不是归档行数 |
| `total_rejected_rows` | 任务累计拒收源行数；重置本次运行统计时保留累计值 |
| `total_written_rows` | 累计成功写入行数，包含重复写入；不是目标表唯一行数 |

本次运行计数与历史累计都不是“当前采样周期内的数量”。`received_batches`、`processed_batches`、`failed_rows`、`rejected_rows` 按本次运行解释；`total_written_rows`、`total_rejected_rows` 为累计量，不能承诺每次重启都会归零。比较同一任务、实例、运行的两个样本，用后一次值减前一次值。计数变小、运行起点变化或任务换节点后，要重新建立基线。缺失的列不能按零值处理，先确认连接器是否提供该指标。其他连接器与资源计数的口径见 [指标字典与告警建议](../09-reference/06-metrics-and-alerts.md)。

例如，同一次运行的两个样本相隔 10 秒，`total_written_rows` 从 1000 增至 1600，则这段时间写入速率约为 60 行/秒；`failed_rows` 同期增加时，先处理错误，不要仅因吞吐增长认定任务健康。`received_batches` 与 `processed_batches` 的差额也不能直接作为精确积压量，失败处置会影响二者关系。

查看同一 taosX 实例的资源时，先确认进程监控表结构和实例标识：

```sql
DESCRIBE log.taosx_sys;
SELECT DISTINCT taosx_id FROM log.taosx_sys;
```

将下面的实例标识替换为查到的值，再查看同一故障窗口的资源：

```sql
SELECT _ts, taosx_id, process_cpu_percent, process_memory_percent
FROM log.taosx_sys
WHERE taosx_id = 'taosx-host:6050' AND _ts > NOW - 15m
ORDER BY _ts DESC LIMIT 20;
```

任务和资源查询使用相同时间范围。如果需要检查连接器或代理，先对对应超级表执行 `DESCRIBE` 并确认其标签，再筛选相同任务或代理，不要把所有实例直接汇总。

### 2.4 没有指标时按顺序检查 {#没有指标时按顺序检查}

1. `SHOW log.STABLES` 失败：确认连接的是监控集群、库名正确且账户有查询权限。
2. 表不存在：核对是否启用上报、对应任务是否运行过，以及 taosKeeper 日志是否有接收或入库错误。
3. 表存在但查询为空：先取消任务、实例及时间筛选查看少量最近记录，核对真实标签和采样时间，再逐项加回条件。
4. 只有旧数据：任务已停止时保留旧监控记录是正常情况；任务应运行时，检查 taosX 到 taosKeeper 的连接、上报配置及两端日志。
5. SQL 有数据而面板为空：检查 Grafana 数据源、**Log from**、时间范围及面板筛选条件，而不是先重启采集任务。

没有运行过接入任务时，监控库中可能已有 `taosx_sys` 的进程资源记录，但没有对应的 `taosx_task_` 表；未启用资源控制时也可能没有 `taosx_resource` 表。这些情况不能只凭表不存在判定监控上报失败。先区分进程监控、任务监控和资源控制指标，再检查对应对象及开关。SQL 出现 `DB error` 时要按错误处理，不能把报错查询当作“查询成功但没有数据”。

## 3. 不经过 taosKeeper 查看即时指标 {#不经过-taoskeeper-查看即时指标}

在能够访问 taosX HTTP 监听地址的主机上，直接读取 `/metrics`。默认 HTTP 端口为 `6050`；HTTPS、自定义端口和访问控制以实际部署为准，不要为了排障公开暴露接口。

<Tabs groupId="operating-system">
<TabItem value="linux" label="Linux">

Linux Bash 示例：

```bash
curl --fail --silent --show-error --connect-timeout 5 --max-time 10 \
  'http://taosx-host:6050/metrics'
```

</TabItem>
<TabItem value="windows" label="Windows">

Windows PowerShell 示例：

```powershell
(Invoke-WebRequest -Uri 'http://taosx-host:6050/metrics' -UseBasicParsing -TimeoutSec 10).Content
```

</TabItem>
</Tabs>

将 `taosx-host` 替换为实际 taosX 主机。Linux 需要安装 `curl`；上述参数限制连接阶段最多 5 秒、整个请求最多 10 秒，并在连接失败或 HTTP 4xx/5xx 时返回非零退出码。接口无法访问时按 [健康判断与无数据定位](02-health-and-no-data.md) 核对服务、地址与网络，不把空输出当作所有指标为零。输出为 Prometheus 文本格式，指标值前的标签用于区分实例、任务等对象。例如 `process_cpu_percent` 带有 `stable="taosx_sys"` 和 `taosx_id` 标签。先按标签选择对象，再比较指标值。

该接口提供当前进程暴露的指标，不是历史曲线查询接口；任务停止或进程重启后，不保证还能取得原任务的即时指标。需要分析故障历史时使用已保存的监控数据。taosX-Agent 不提供 `/metrics` 接口，也不导出 `resource_*` 指标；代理资源限制需结合代理日志和主机监控查看。

## 4. 用指标决定下一步检查哪里 {#用指标决定下一步检查哪里}

先确认采样时间仍在更新，再按相同任务和时间段比较。按下表缩小检查范围，再结合日志和数据确认原因。

| 观察到的现象 | 下一步操作 | 如何确认方向正确 |
| --- | --- | --- |
| 源端确认有新记录，但 `received_batches` 不增长 | 在实际采集主机查源端连接、认证、对象范围和采集模式；按 [健康判断与无数据定位](02-health-and-no-data.md) 使用一条已知记录检查 | 该记录被读取，并出现在正确的目标表 |
| 有输入，`failed_rows` 持续增长 | 查同一时段的完整错误，再查看归档样本；优先处理数据类型、映射、权限或目标结构问题 | 新的失败不再增加，错误样本修正后可入库 |
| 输入持续增长，处理跟不上且目标延迟增加 | 检查目标服务负载和错误、taosX/代理/连接器资源，再评估批次和并发 | 在同等负载下处理速率提高、延迟和源端积压下降 |
| `process_cpu_percent` 高，同时转换复杂 | 用小范围任务比较转换前后负载，检查过滤、拆分和计算配置；不要直接增加并发 | CPU 或处理耗时降低，同时值和标签仍正确 |
| 内存或磁盘持续增长 | 确认增长属于进程工作集、待写缓存还是原始数据文件；按 [调优与资源控制](05-tuning-and-resources.md) 处理 | 资源趋势稳定，未通过丢弃缓存“消除积压” |
| 有 `resource_*` 暂停或限速等待，吞吐下降 | 对照预算及启用日志，区分主动限速和目标变慢 | 在批准的预算下持续处理，且能在源端保留期内追赶 |

端到端延迟需要对照同一条记录的源端时间和目标可查询时间，不是所有连接器都有统一的“延迟”字段。主机时钟、源端迟到及业务时间戳不更新都可能影响判断。

<Link id="kafka-consumer-group" />

### 4.1 Kafka 消费组位置与 Lag {#kafka-消费组位置与-lag}

Kafka 接入还要从源端核对每个分区的消费位置。先从已保存的任务配置中取得实际消费者组名；它与 Client ID 是两个字段。检查主机必须能访问 Kafka 初始地址及 Broker 公告地址，并有查看该组和主题的权限。

使用 [Kafka 练习环境](../03-data-ingestion/04-messages/01-kafka.md#kafka-test-environment) 时，容器内已经有 Kafka 工具。确认专用容器正在运行后，在 PowerShell 或 Bash 中执行以下完整一行；组名要与任务中填写的一致：

```shell
docker exec taosx-kafka-demo /opt/kafka/bin/kafka-consumer-groups.sh --bootstrap-server localhost:29092 --describe --group quickstart_kafka_01
```

这里使用容器内部地址 `localhost:29092`。Windows Git Bash 可能转换容器绝对路径，可在命令前加 `MSYS_NO_PATHCONV=1`；PowerShell 不需要此前缀。不要为查询生产位点启动这套测试 Kafka。

已有 Kafka 使用管理员提供的客户端及配置文件。下面假设已安装含所需脚本的 Kafka 工具和匹配 Java 运行时；将路径、Broker 和组名替换为实际值。`--command-config` 文件保存该工具所需的 SASL/TLS 配置，由管理员准备并限制访问，不把 taosX DSN 直接放入文件：

<Tabs groupId="operating-system">
<TabItem value="linux" label="Linux">

在有访问权限的 Linux 工具主机的 Bash 中执行：

```bash
kafka_home='/opt/kafka'
kafka_broker='broker.example.com:9092'
kafka_group='quickstart_kafka_01'
kafka_config='/etc/kafka-client/admin.properties'
"$kafka_home/bin/kafka-consumer-groups.sh" \
  --bootstrap-server "$kafka_broker" --describe --group "$kafka_group" \
  --command-config "$kafka_config"
```

</TabItem>
<TabItem value="windows" label="Windows">

在有访问权限的 Windows 工具主机的 PowerShell 中执行：

```powershell
$kafkaHome = 'C:\kafka'
$kafkaBroker = 'broker.example.com:9092'
$kafkaGroup = 'quickstart_kafka_01'
$kafkaConfig = 'C:\kafka-client\admin.properties'
& "$kafkaHome\bin\windows\kafka-consumer-groups.bat" --bootstrap-server $kafkaBroker --describe --group $kafkaGroup --command-config $kafkaConfig
```

</TabItem>
</Tabs>

工具安装包未提供对应平台脚本时，使用管理员已确认可运行的工具主机。不要为运行示例关闭 Kafka 认证。上述命令只查询状态，不执行组删除或位点重置。

| 输出列或现象 | 读法与下一步 |
| --- | --- |
| `GROUP`、`TOPIC`、`PARTITION` | 核对实际组、主题和每个分区；不要只看汇总值。 |
| `CURRENT-OFFSET` | 该分区已提交的下一消费位置，不是目标表行数。 |
| `LOG-END-OFFSET` | 该分区日志末尾位置。 |
| `LAG` | 两个位置的差值；持续增长时结合任务日志和指标检查。 |
| `CONSUMER-ID`、`HOST`、`CLIENT-ID` | 运行中用于识别组成员和分配；同组其他消费者可能分摊分区。任务停止后没有活跃成员可以是预期状态。 |
| 位点为 `-`、组不存在或命令报错 | 先核对组名、权限、任务是否加入过该组并提交位点；不能当作 Lag 为零。 |

单分区隔离练习消费两条消息且位点提交后，可见 `CURRENT-OFFSET=2`、`LOG-END-OFFSET=2`、`LAG=0`；主题有其他消息时不能套用这组数字。默认提交间隔为 `5000 ms`，实际配置可覆盖，目标已出现新记录而组位点短暂滞后时，等待提交后复查。Lag 为零仍要按主键核对目标时间、值和标签；被过滤、归档或丢弃的消息不会因此自动补回。修改 `Earliest`/`Latest` 不会重置已有有效组位点，历史重放另行确认范围和重复处理规则。

## 5. 查看异常归档 {#查看异常归档}

### 5.1 归档内容 {#归档内容}

异常归档是任务按“归档”策略保存的异常数据样本，用于分析解析、映射或写入错误。例如主时间戳映射为空时，可在样本中检查输入值和失败原因。它不是普通文本日志，不是目标数据库备份，也不是全部失败记录的完整副本。

目标连接异常时的“缓存”则用于保存待重写的数据；满足恢复条件后由任务重写。虽然 `taosx archive` 能查看这两类文件，但归档与缓存的用途和处理方式不同。

### 5.2 定位输入文件 {#定位输入文件}

1. 在任务配置中确认异常处理策略及归档、缓存位置。未采用对应策略或未发生对应错误时，可能没有文件。
2. 在任务执行的 taosX 主机查找，不要在浏览器主机或代理原始数据目录中盲目查找。默认归档路径为 `${data_dir}/tasks/<任务 ID>/<子任务 ID>/archived/`，目标异常缓存位于相同层级的 `cache/`；有自定义位置时以配置和日志为准。子任务 ID 可能为 `-1`，不要自行改成任务 ID。
3. 确认文件属于故障任务和时段。文件名可能为 `archive.<日期>.<序号>`，不能只按 `.parquet` 扩展名查找；文件可以是含多个数据片段的容器。
4. 对仍在写入的文件，先保留现场并选取已轮转的稳定文件或其副本分析，避免将读取期间的变化误判为损坏。不要移动或删除任务仍需重写的缓存文件。

### 5.3 先摘要后样本 {#先摘要后样本}

命令格式：

```text
taosx archive [--limit N] [-o OUTPUT_DIR] INPUT_FILE [INPUT_FILE ...]
```

| 部分 | 含义 |
| --- | --- |
| `INPUT_FILE` | 需要读取的现有归档或缓存文件，可指定多个；不是输出路径 |
| `--limit N` | 每个输入文件最多打印 N 行样本，默认 20；不是限制读取的文件数或失败总数 |
| `--limit 0` | 仅打印摘要，不打印样本行；仍需读取文件计算摘要，不表示不读取内容 |
| `-o OUTPUT_DIR` | 可选：将文件内每个数据片段提取成标准 Parquet 文件，保存到该输出目录 |

路径和 ID 都是占位示例，执行前要替换为已定位的文件。先只看摘要，确认文件内容与预期任务和时段一致，再查看少量样本：

<Tabs groupId="operating-system">
<TabItem value="linux" label="Linux">

在保存归档文件的 Linux taosX 主机上执行。先替换输入文件路径，并确保当前账户有读取权限、`taosx` 已加入 PATH；否则使用实际可执行文件完整路径：

```bash
archive_file='/var/lib/taos/taosx/tasks/123/-1/archived/archive.20261121.1'
taosx archive --limit 0 "$archive_file"
taosx archive --limit 5 "$archive_file"
```

两条归档命令分别查看摘要和前 5 行样本。同一 Bash 会话中保留 `archive_file` 变量，下一步提取时继续使用该输入文件。

</TabItem>
<TabItem value="windows" label="Windows">

在 Windows PowerShell 中执行。没有将 taosX 加入 PATH 时使用可执行文件完整路径：

```powershell
$archiveFile = 'C:\TDengine\data\taosx\tasks\123\-1\archived\archive.20261121.1'
& 'C:\TDengine\taosx.exe' archive --limit 0 $archiveFile
```

需要查看具体字段时打印前 5 行：

```powershell
& 'C:\TDengine\taosx.exe' archive --limit 5 $archiveFile
```

</TabItem>
</Tabs>

摘要显示格式、文件大小、数据片段数（`frames`）、批次数（`batches`）、行数（`rows`）、结构种类数（`schemas`）和最多 20 种主要失败原因。如果显示 `Primary timestamp ts is null after mapping.`，先回到任务映射中检查时间字段及单位，并用该样本验证，而不是增加写入并发。

样本中的 `_taosx_error_` 是失败原因；不同结构的样本会分组打印。缓存文件可能没有该列。`rows` 和按原因统计都仅描述当前文件保存的内容，不代表故障期间全部失败行。

### 5.4 `-o` 参数与输出路径 {#-o-参数与输出路径}

只查看摘要或样本时不需要 `-o`。需要用 Parquet 分析工具进一步筛选、聚合，或向支持人员提供标准格式数据时，才提取文件：

<Tabs groupId="operating-system">
<TabItem value="linux" label="Linux">

在前文定义 `archive_file` 的同一 Bash 会话中，选取独立输出目录执行：

```bash
output_dir="$HOME/taosx-diagnostics/case-001/archive-frames"
(
  umask 077
  taosx archive --limit 0 -o "$output_dir" "$archive_file"
)
find "$output_dir" -type f -name '*.parquet' -print
```

同一 Bash 会话中保留前文的 `archive_file` 变量。`$HOME` 是当前操作账户的主目录，输出目录不能改成任务的归档或缓存目录。`umask 077` 在子 shell 中限制新建目录和文件的权限，不改变既有目录权限；先确认上级目录访问受控。`find` 仅列出已提取的 Parquet 路径，仍要与工具打印的结果核对，不能只凭旧文件存在判断本次成功。空间不足、无权读取或提取失败时先保留错误，不修改任务缓存权限或删除文件重试。

</TabItem>
<TabItem value="windows" label="Windows">

在前文定义 `$archiveFile` 的同一 PowerShell 会话中执行：

```powershell
$outputDir = 'C:\taosx-diagnostics\archive-frames'
& 'C:\TDengine\taosx.exe' archive --limit 0 -o $outputDir $archiveFile
```

`$outputDir` 是输出目录，`$archiveFile` 是前文已定位的输入文件。命令打印实际输出路径，按该路径检查新文件。

</TabItem>
</Tabs>

`-o` 只接收紧随其后的一个输出目录，后面的路径是要读取的输入文件。该命令读取输入文件，将其中所有数据片段写成独立的 `.parquet` 文件，并打印实际输出路径。`--limit 0` 只关闭终端样本打印，不限制提取的数据量。多个输入文件会分别输出到独立子目录。

:::warning

输出目录应选用有足够空间、访问受控的新诊断目录，不要与任务正在使用的归档或缓存目录混用。同一输入文件重复提取到同一目录时，生成的同名 Parquet 文件会被覆盖；需要保留旧结果时换用新目录。工具不会修改源文件，也不会将提取结果写回 TDengine。需要补录时，先修复原始错误、确认可恢复数据范围和重复风险，再制定独立补录方案。

:::

### 5.5 查看结果验收 {#查看结果验收}

- 出现摘要和预期样本：用错误原因、字段类型和源记录定位配置问题，再以小样本验证修正。
- 提取成功：检查命令打印的路径，确认存在输出文件；提取成功不代表业务数据恢复成功。
- 报文件不存在或无权读取：检查命令执行主机、路径及服务文件权限，不要修改缓存归属来强行读取。
- 出现损坏或打捞告警：保留原件和完整输出。工具可能只读出完整片段，不能把部分可读当作文件完整；无法读取时向支持人员提交原件的受控副本。

异常归档按每个文件中每种失败原因保留首个批次，不包含全部失败行；队列满、写文件失败和轮转留存还可能造成缺失。失败范围要结合任务指标、日志和源目标数据核对，不能用归档样本数量反推。不同恢复材料的用途见 [重启、断点与存储转发](04-restart-and-recovery.md)。

## 6. 留下一份可比较的性能记录 {#留下一份可比较的性能记录}

选择有代表性的固定观察窗口，例如 10 分钟，记录任务 ID、运行起点、配置、源端负载和以下结果：

| 记录项 | 获取方法 |
| --- | --- |
| 输入与处理变化 | 保存窗口前后的任务监控查询结果或 Grafana 曲线 |
| 写入及失败变化 | 比较同一次运行的计数增量，并注明重启或换节点 |
| 延迟 | 选定一条可识别的源记录，记录其时间及首次在目标查到的时间 |
| 积压 | 记录源端消费位点、未处理时间范围或缓存增长；写明计算口径 |
| 资源 | 保存相同窗口的 taosX、代理、连接器和目标服务资源数据 |
| 错误 | 保存窗口内首次错误、最后一次错误、重复情况及归档摘要 |

调整后按相同口径再测一次。如何选择调整项见 [调优与资源控制](05-tuning-and-resources.md)；如何整理和脱敏见 [诊断包与工单](09-diagnostics.md)。

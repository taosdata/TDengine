---
slug: /data-ingest-and-delivery/operations/tuning-and-resources/
title: "调优与资源控制"
description: "调优与资源控制"
sidebar_label: 调优资源
---

import Link from '@docusaurus/Link';

import Tabs from '@theme/Tabs';
import TabItem from '@theme/TabItem';

# 调优与资源控制 {#调优与资源控制}

:::tip

调优前，先记录固定基线并定位瓶颈，一次只改一项设置，再决定是否保留。内存是软预算，代理和 taosX 的预算互不覆盖；调整后要在相近负载下复测，达到预算但追不上源端保留期不算成功。

:::

操作入口：taosExplorer 任务高级选项、实际执行主机的 `taosx.toml` 或 `agent.toml`；独立运行的任务使用 `taosx run`。

调优目标是在满足数据时效和完整性要求的同时，使 taosX、采集代理及目标服务的资源占用保持可控。

## 1. 常用调优：先测量，再改一项 {#常用调优先测量再改一项}

先按 [日志与性能](03-logs-and-performance.md) 记录基线，定位限制来自源端、网络、解析转换、目标写入还是主动资源限制。一次只修改一类设置，记录原值、预期改善和回退条件。

| 现象 | 优先处理 | 验收关注点 |
| --- | --- | --- |
| 目标写入失败持续增长 | 先修复连接、权限、结构和数据错误 | 失败停止增加，缺失数据已核对 |
| 积压增长但主机资源充足 | 检查目标承载能力，再调整该连接器支持的批次或并发 | 处理速率、目标延迟及目标服务资源 |
| 内存持续增长 | 检查数据批次、排队量、源端突发及目标变慢 | 内存趋势稳定，积压没有转移到磁盘或源端失控 |
| CPU 高且转换复杂 | 先检查过滤、拆分和转换是否必要，再评估处理容量 | 相同输入下的 CPU、延迟和失败率 |
| 历史追赶挤占其他业务 | 为实际执行进程设置适当预算，或分批安排任务 | 其他服务恢复，历史任务仍能按计划完成 |

不同连接器的批次、轮询和并发设置不同，不能复制同一套参数到全部数据源。增大队列只能暂时容纳更多待处理数据，不会提高目标端的持续处理能力。

先查 [共享高级字段的适用范围](../09-reference/03-dsn-and-parameters.md#shared-advanced-options)，区分配置能否保存与实际是否生效。例如 InfluxDB、OpenTSDB 的直接源 DSN 中，`write_concurrency` 和 `batch_timeout` 未用于对应的插件输出控制，OpenTSDB 的 `batch_size` 也不能从该入口调整；不能只凭同名控件或保存成功推断有效。SQL Server 即使减小输出批次，仍可能缓存整次 SQL 查询结果，要同时控制查询窗口并观察内存。

修改前先用 [配置文件](../09-reference/02-configuration.md) 区分进程预算与任务 DSN 参数。CLI 的 `--jobs` 是运行时线程设置，不是连接器 `workers` 或任务总数；代理和 taosX 预算独立，只改其中一端，不能假定整条链路已限速。

### 1.1 执行一次可回退的调整 {#执行一次可回退的调整}

1. 从 [日志与性能](03-logs-and-performance.md) 的 SQL 或 Grafana 查看方法取得同一任务的基线，例如连续 10 分钟的输入、写入、失败及目标延迟；注明运行起点和负载。
2. 如果失败持续增长，先按错误原因修复，不开始性能调参。如果目标已饱和，先安排目标容量或降低输入，避免靠提高并发加重拥塞。
3. 导出任务或保存进程配置，选择一个已经定位的调整项。例如当前连接器确实提供批次设置时，先在测试任务调整该项，不同时修改采集周期、批次与并发。
4. 保存后按该项要求重启任务或进程，用相近负载重复同样时长的观察，并核对一条真实记录的时间、值和标签。
5. 只有处理改善、错误未增加且源端积压可追赶时才保留新值；否则恢复旧值并重新验收。不要将“CPU 降低但数据不再进入目标”记为优化成功。

<Tabs groupId="operating-system">
<TabItem value="linux" label="Linux">

### 1.2 在 Linux 主机观察进程资源 {#在-linux-主机观察进程资源}

在实际 taosX 或代理主机的 Bash 中，使用 procps 提供的 `ps` 查找对应进程；需要持续观察时使用 `top`。精简容器可能没有安装这些工具，要按原部署方式从有进程可见性的环境查看，不另起业务进程：

```bash
ps -C taosx,taosx-agent -o pid,ppid,user,pcpu,rss,etimes,args
```

输出依次包含 PID、父 PID、账户、CPU 百分比、RSS、已运行秒数和启动命令。RSS 单位为 KiB，除以 1024 可换算为 MiB；没有列出进程时先确认执行主机、进程命名及权限，而不是按零占用处理。启动命令可能含敏感参数，对外提供前要先脱敏。

取得真实 PID 后，例如 PID 为 `1234`，检查其直接子进程并观察主进程：

```bash
ps --ppid 1234 -o pid,ppid,user,pcpu,rss,etimes,args
top -d 2 -p 1234
```

`--ppid` 只列直接子进程，不代表所有层级；连接器位于更深层时继续按父 PID 检查。当前没有直接子进程时，`ps` 可能只显示表头并返回退出码 1，不能据此认定主进程异常，要结合任务类型和运行状态判断。`top` 每 2 秒刷新，按 `q` 退出；通过 `-p` 指定的 PID 不包含子进程，要对已确认的相关 PID 分别观察。服务重启后 PID 可能改变，必须重新查找。

在非交互终端收集材料时，可改用批处理模式，避免命令一直等待人工退出：

```bash
top -b -n 2 -d 2 -p 1234
```

`-b` 使用适合文本保存的批处理输出，`-n 2` 采样两次后退出，`-d 2` 设置两次刷新间隔为 2 秒；PID 仍要替换为实际值。保存结果时保留采样时间及两次输出，比较刷新后的结果，不只截取首屏。

`ps` 的 `%CPU` 通常是进程运行以来的平均值，`top` 则按刷新窗口显示，CPU 口径还受显示模式影响，多核进程可能超过 100%。这些值不能直接与 taosX 按全部 CPU 核数的总能力计算的预算百分比比较，也不要把各进程 RSS 简单相加当作无共享内存的精确总占用。先统一对象、时间和单位，再结合任务吞吐及错误判断瓶颈。

</TabItem>
<TabItem value="windows" label="Windows">

Windows 可在任务管理器中按 PID 查看 taosX、代理及连接器进程的 CPU、内存；PID 可与进程日志或监控对应。主机监控与任务监控使用相同时间窗口，不把连接器子进程遗漏在外。

</TabItem>
</Tabs>

<Link id="message-batch-settings" />

### 1.3 MQTT 与 Sparkplug B 消息批处理 {#mqtt-与-sparkplug-b-消息批处理}

这两个入口的批次设置有相同含义，表单初值见各源页面，不推广到 Kafka 或查询源。

| 设置 | 如何影响处理 |
| --- | --- |
| 处理中批次上限 | 限制同时进入处理流程的批次数量，至少为 `1`；达到上限可能使上游积压，不是单批消息数或磁盘缓存容量。 |
| 批次大小 | 满批就发送；增大可能提高吞吐，也会增加单批处理和内存负担。解析拆分、过滤和主键覆盖会改变最终行数。 |
| 批次延时 | 从本批首条消息起算，到时即使未满批也发送；它不是 Broker 消费等待超时。 |
| 写入并发数量 | 控制目标写入的并发任务，不是设备数、主题数或 QoS；先比较延迟、错误和目标负载，再决定是否增加。 |

按前述基线和回退步骤调整，同时核对新消息延迟和应保留的数据，不通过丢弃积压改善指标。MQTT 的等待队列、实时缓存和原始留存另按其源页配置；Sparkplug B 不提供相同的三个开关。

## 2. 设置进程资源预算 {#设置进程资源预算}

服务模式使用 `taosx.toml`，采集代理使用 `agent.toml`；每个进程独立配置。默认配置目录为 Linux 的 `/etc/taos` 或 Windows 的 `C:\TDengine\cfg`。独立 `taosx run` 使用其支持的 `--resource.*` 参数，先执行 `taosx run --help` 核对。

未配置 `[resource]` 时资源控制关闭。下面是内存预算的示例值，不是默认值或通用推荐规格：

```toml
[resource]
enabled = true
maxMemoryMB = 2048
maxPauseSecs = 10
```

该示例以 `2048 MiB` 为进程及纳入统计的连接器子进程的内存软预算。超过预算会调节处理速度，不能保证实际 RSS 永远低于该值。预算要结合主机总内存、其他服务和代表性负载决定。

网络写入占用需要控制时，可以在同一 `[resource]` 配置段增加：

```toml
maxWriteMBps = 20
```

此处单位按 `1 MiB = 1024 × 1024` 字节计算，计量的是交给写入端的数据载荷，包含短时突发；它不代表网卡上的全部协议流量。不要在已有配置段后重复添加同名 `[resource]` 段。

修改后在维护窗口重启对应进程，确认启动日志中的资源限制已启用，并重复测量基线。恢复原配置也需要重启；要保留配置段而关闭资源控制，可设置 `enabled = false`。

### 2.1 确认预算生效 {#确认预算生效}

先在对应进程日志中检索 `resource memory brake armed`、`resource egress bucket armed` 或 `resource cpu brake armed`，核对实际预算；检索方法见 [错误码与日志关键字](07-errors-and-keywords.md)。这类 `armed` 消息表示已启用，不表示发生故障。

taosX 已向 taosKeeper 上报监控且生成资源表时，可在监控集群的 taosExplorer“数据浏览器”或 taos CLI 中先执行 `DESCRIBE log.taosx_resource;`，再查询：

```sql
SELECT _ts, taosx_id, resource_rss_bytes, resource_brake_paused,
       resource_bucket_wait_ms_total, resource_brake_max_pause_total,
       resource_cpu_brake_max_pause_total
FROM log.taosx_resource
WHERE taosx_id = 'taosx-host:6050' AND _ts > NOW - 15m
ORDER BY _ts DESC LIMIT 20;
```

库名和实例标识必须按 [日志与性能](03-logs-and-performance.md) 替换。表不存在时先确认本进程是否启用资源控制及监控，不要为了让查询成功创建同名空表。

| 观察项 | 含义与处置 |
| --- | --- |
| `resource_rss_bytes` | 受统计进程的 RSS 字节数；除以 `1024 × 1024` 后与 MiB 预算比较，不能与百分比直接比较 |
| `resource_brake_paused=1` | 采样时正在暂停数据处理；结合多次采样及日志判断是否频繁发生 |
| `resource_bucket_wait_ms_total` 增长 | 存在带宽限速等待；对照预算和实际吞吐，判断是否为预期的主动限速 |
| 内存或 CPU 的 max-pause 计数增长 | 达到单次暂停上限后放行；检查预算是否低于正常工作集，或下游是否变慢，不要直接认定内存泄漏 |

累计等待和次数在同一进程运行期间比较增量；重启后重新建立基线。采集间隔可能错过短暂停顿，因此没有采到 `1` 不能证明从未暂停。代理没有这些导出指标，要查看代理日志和代理主机的系统监控。

<!-- autocorrect-disable -->

## 3. 高级调优：CPU 与资源边界 {#高级调优cpu-与资源边界}

<!-- autocorrect-enable -->

CPU 预算可以使用 `maxCpuPercent` 与 `cpuResumePercent`。例如在同一配置段设置 `maxCpuPercent = 50`、`cpuResumePercent = 30`，表示超过全部 CPU 核数总能力的高水位时调节写入，低于恢复水位后恢复；恢复水位要低于高水位。

`maxCpuCores` 用于限制运行时线程数量，不能当作 CPU 使用率硬上限。需要操作系统级硬限制时，由部署环境设置限制，并预先验证达到限制时的任务恢复与缓存容量。

资源控制有以下边界：

- 内存是软预算；单次暂停受 `maxPauseSecs` 限制，预算过低可能反复暂停和放行。
- MQTT 与 Sparkplug B 为推送式数据源，不通过读侧内存暂停控制其接收；不能据此承诺接收内存的硬上限。
- 连接器自身缓冲仍要结合实际进程监控。对 taosX 设置预算，不会自动给另一台主机上的代理设置相同预算。
- taosX-Agent 的资源控制通过代理日志与代理主机的系统监控观察；taosX-Agent 不提供用于读取 `resource_*` 指标的接口。

详细默认值、环境变量和平台限制见 [资源配置映射](../09-reference/02-configuration.md#资源配置映射)。首次在具体平台使用前，先用实际发行包和任务做验证。

## 4. 控制磁盘增长 {#控制磁盘增长}

按目录用途区分日志、原始数据留存、异常归档、待写缓存、代理持久化队列及数据库备份。先找到增长目录及其归属任务，再决定处置方式。

异常归档用于诊断，备份用于恢复；两者都不能代替待发送缓存。持久化队列要在确认数据已交付并由产品正常回收前保留。

:::warning

目标写入的待重写缓存不按保留天数或文件数量自动淘汰；界面的空间配置实际是单文件轮转阈值，不限制目录总占用。不要依赖 `30d`、`100` 个文件或 `1GB` 等默认配置防止缓存撑满磁盘。完整参数及归档清理规则见 [写入异常策略](../03-data-ingestion/03-processing-and-modeling/05-write-errors.md#按错误选择写入异常策略)。检查容量和配置告警时，要区分归档与待重写缓存。

:::

磁盘告警要给处置和追赶预留时间。容量可按“实测每小时缓存增长量 × 允许中断时长”估算，再增加追赶、日志及异常峰值余量；不要只按目标库压缩后的数据大小估算代理缓存。

例如隔离演练中未交付缓存每小时增长 2 GiB，要求覆盖 6 小时中断，仅缓存就至少需要 12 GiB，再另加追赶期间新增量、日志及安全余量。这是计算方法示例，不是连接器固定容量规格。

<Tabs groupId="operating-system">
<TabItem value="linux" label="Linux">

在保存缓存的 Linux 主机上，使用 Bash 及 GNU `df`、`du`、`find` 和 `awk` 做只读检查，路径要替换为已确认归属的实际目录：

```bash
queue_dir='/var/lib/taos/taosx/tasks/123/-1/cache'
df -h -- "$queue_dir"
du -sh -- "$queue_dir"
find "$queue_dir" -type f -printf '%s\n' |
  awk '{total_bytes += $1} END {printf "%.0f\n", total_bytes}'
```

`df -h` 查看该目录所在文件系统的容量、已用、可用和使用率，空间告警以这里的可用量为依据；`du -sh` 汇总目录实际磁盘占用，以便于阅读的单位显示。最后一条命令合计普通文件的逻辑大小，输出单位为字节，用于与 Windows 示例相同口径地观察增长；逻辑大小与实际磁盘占用会因稀疏文件、文件系统分配及元数据而不同，不能混算。

代理持久化队列要在代理主机将 `queue_dir` 换为真实 `persist_data_dir`，不要把此处 taosX 目标缓存路径照搬到代理。间隔固定时长重复采样，记录开始、结束时间和目录；有权限错误、文件扫描期间轮转或进程持续写入时，统计可能不完整或只是近似快照，不能当作精确未交付量。大目录递归统计会消耗 I/O，要降低频率；上述命令都不删除文件。

</TabItem>
<TabItem value="windows" label="Windows">

Windows 可在实际保存目录的主机上只读统计一个已经确认归属的目录：

```powershell
$queueDir = 'D:\taosx-cache\task-123'
Get-ChildItem -LiteralPath $queueDir -File -Recurse |
  Measure-Object -Property Length -Sum
```

`$queueDir` 要替换为真实缓存目录，输出的 `Sum` 是当前文件大小合计，单位为字节。间隔一段固定时间重复统计才能得到增长量；目录较大时避免频繁递归扫描。统计命令不执行清理，也不能证明这些字节全部对应未交付业务数据。

</TabItem>
</Tabs>

## 5. 配置、查看与清理原始数据留存 {#配置查看与清理原始数据留存}

仅对支持原始数据留存的连接器启用该功能。它会增加实际采集主机的磁盘及 I/O 负担，也可能保存敏感业务数据。

以 MQTT 为例，在任务高级选项中启用原始数据留存；用源 DSN 配置时，对应参数为 `keep_raw_data=true`、`keep_raw_data_dir` 和 `keep_raw_data_days`。先确定采集主机上的可写目录，再明确设置保留值，例如 `keep_raw_data_days=1`。该目录属于实际采集主机，不是运行浏览器的主机。修改后重新启动任务。

发送一条带明确标识的测试消息，检查采集主机指定目录下的文件时间及内容，确认记录包含该消息。MQTT 默认目录位于任务和子任务的数据目录下的 `rawdata` 子目录；采用自定义路径时，以实际配置为准。查看样本时保持只读，并按敏感数据要求控制访问。

先列出该目录最近更新的文件，再选择一个小文件或稳定副本查看；不要直接打开整个留存目录或把所有内容粘贴到工单。文本格式使用文本工具，非文本格式按连接器说明处理，不把 `taosx archive` 当作所有原始数据文件的通用读取器。没有找到测试消息时，先核对任务实际采集主机、配置是否保存及是否已重新启动，再检查文件权限和日志。

保留规则因连接器而异：MQTT 按日文件处理保留；AVEVA Historian 的 `keep_raw_data_days` 实际用于轮转文件数量，不能用该数字承诺保留多少天。不要将一个连接器的参数含义直接推广到其他连接器。

### 5.1 查看 OPC 普通点值留存 {#查看-opc-普通点值留存}

OPC UA、OPC DA 的普通点值留存文件以 `opc_data.dump.` 开头，后接轮转时间，内容是没有表头的 CSV。它不是 OPC 点位映射 CSV，也不是异常归档，不能上传回点表或使用 `taosx archive` 解释；事件订阅不按这份普通点值格式验收。

先核对任务的 `keep_raw_data`、`keep_raw_data_dir` 及保留值。旧别名 `enable`、`path`、`keep` 存在时各自优先，不要给同一设置填两组不同值。任务管理的默认目录可由执行上下文生成；独立 `taosx run` 没有相同上下文时，不能只打开留存而不提供实际可写路径。参数与生效条件见 [OPC 采集与运行参数](../09-reference/03-dsn-and-parameters.md#opc-runtime-options)。

文件中每条 CSV 记录依次为：

| 位置 | 含义 | 如何核对 |
| --- | --- | --- |
| 1、2 | 源点标识、名称 | 与完整 NodeId 或 DA 点名及任务范围核对，不按名称相似判断同一源点。 |
| 3、4 | 本次采集开始、结束时刻 | UA 轮询时可辅助查看读取阶段耗时；UA 订阅时两列都是通知处理时刻，差值不能代表源读取耗时。都不代表目标写入成功时刻。 |
| 5 | 点值时间 | UA 优先使用源时间戳，缺失时依次回退到服务器时间戳、采集主机当前时刻；不能一律当作源事件时间。按采集主机时区显示，并与源端记录核对。 |
| 6、7 | 值、输出类型 | 检查是否符合获准测试点；字符串中的逗号、引号或换行要按 CSV 规则解释。 |
| 8 | 状态 | UA 使用状态名称，DA 使用数值质量编码，不把两者按同一文本比较。 |

时间字段采用月日和时分秒格式，不含年份或时区偏移。分析跨年、夏令时或跨主机数据时，另保存任务窗口、主机时区和文件来源；不能只凭这一列还原完整事件时刻。需要判断 UA 源值新鲜度时，还要确认源实际提供的时间戳；使用回退时间的记录不能单独证明源值刚刚更新。

<Tabs groupId="operating-system">
<TabItem value="linux" label="Linux">

在实际采集主机的 Bash 中查看 UA 普通点值留存，或查看经授权复制的稳定副本。DA 的实际采集仍在 Windows 主机进行，能读取副本不代表 Linux 可运行 DA 插件：

```bash
raw_directory='/var/lib/taos/taosx/opc raw'
find "$raw_directory" -maxdepth 1 -type f -name 'opc_data.dump.*' -printf '%TY-%Tm-%Td %TH:%TM:%TS %s %f\n' | sort -r
raw_file=$(find "$raw_directory" -maxdepth 1 -type f -name 'opc_data.dump.*' -print -quit)
if [ -n "$raw_file" ]; then
  printf 'Previewing: %s\n' "$raw_file"
  head -n 6 -- "$raw_file"
else
  printf 'No OPC raw files found; check the task, host and directory.\n'
fi
```

文件列表显示修改时间、字节数和文件名；预览选择目录中找到的一个文件，不保证是最新文件。需要特定窗口时，从列表确认文件后再查看该文件。此处使用 GNU `find` 和 `sort`，精简容器要先确认工具可用。

</TabItem>
<TabItem value="windows" label="Windows">

在实际采集主机的 PowerShell 中，将目录替换为任务保存的留存目录。以下命令只列文件并预览最近文件的前六行，不修改文件：

```powershell
$raw_directory = 'C:\TDengine\data\opc raw'
$raw_files = @(Get-ChildItem -LiteralPath $raw_directory -File -Filter 'opc_data.dump.*' |
    Sort-Object LastWriteTime -Descending)
if ($raw_files.Count -eq 0) { throw 'No OPC raw files found; check the task, host and directory.' }
$raw_files | Select-Object -First 5 Name, Length, LastWriteTime
Get-Content -LiteralPath $raw_files[0].FullName -Encoding UTF8 -TotalCount 6
```

</TabItem>
</Tabs>

以上只是文本预览，六行不代表六条完整 CSV 记录；含换行的字符串要用 CSV 工具读取稳定副本。文件仍在写入时可能暂未出现最新数据，缺行先查日志中的 `dump channel is full`、`failed to write csv`、路径权限及剩余磁盘，不把文件存在当作采集或写入完整。启用留存还会增加队列与磁盘负担，不作为降低采集压力的优化项；清理规则也不能代替磁盘容量告警。

### 5.2 查看 pSpace 原始留存 {#查看-pspace-原始留存}

pSpace 启用留存后，将数据追加到实际读取主机上的 UTF-8 TSV 文件，文件名为 `rawdata-YYYY-MM-DD.tsv`。日期是插件运行当天，不是每条记录的业务日期。默认目录为插件工作目录下的 `./rawdata`，并不自动按任务隔离；建议通过 `keep_raw_data_dir` 为不同任务指定独立、受控的绝对目录。

先按前述步骤启用并重启原任务，再由源管理员提供一个已知测试新值。执行下面的命令前，先将目录替换为任务实际配置的留存目录。命令只列出文件，并读取按文件名日期排序的最新文件前六行，不删除或修改文件。没有文件时先确认任务确实收到新值、目录权限和实际读取主机，不创建空文件来代替验证。

<Tabs groupId="operating-system">
<TabItem value="linux" label="Linux">

在实际 Linux 读取主机的 Bash 中执行：

```bash
raw_dir='/var/lib/taosx-diagnostics/pspace-task'
find "$raw_dir" -maxdepth 1 -type f -name 'rawdata-*.tsv' -printf '%f\n' |
    LC_ALL=C sort -r | head -n 5
sample_name=$(find "$raw_dir" -maxdepth 1 -type f -name 'rawdata-*.tsv' -printf '%f\n' |
    LC_ALL=C sort | tail -n 1)
if [ -z "$sample_name" ]; then
    printf '%s\n' '未找到 pSpace 留存文件，请检查任务和目录' >&2
    exit 1
fi
head -n 6 -- "$raw_dir/$sample_name"
```

</TabItem>
<TabItem value="windows" label="Windows">

在实际 Windows 读取主机的 PowerShell 中执行：

```powershell
$rawDir = 'C:\taosx-diagnostics\pspace-task'
$rawFiles = @(Get-ChildItem -LiteralPath $rawDir -Filter 'rawdata-*.tsv' -File |
    Sort-Object Name -Descending)
$rawFiles | Select-Object -First 5 Name, Length, LastWriteTime
if ($rawFiles.Count -eq 0) { throw '未找到 pSpace 留存文件，请检查任务和目录' }
Get-Content -LiteralPath $rawFiles[0].FullName -Encoding UTF8 -TotalCount 6
```

</TabItem>
</Tabs>

文件头为 `timestamp`、`tagId`、`name`、`value`、`quality`，以制表符分隔。按实际点位 ID、测试时间、值及质量检查样本；时间文本不带偏移，还要记录插件运行主机/JVM 的时区。活跃文件可能没有刷出全部内容，前六行也不一定含刚产生的新值，需要时在受控副本中查找获准标识。不要把整个文件或其他任务的数据粘贴到工单。

pSpace 的 `keep_raw_data_days` 没有对应的自动过期清理保证，不能照搬 MQTT 的按日保留规则。目录要有容量告警和经批准的保留/清理流程；原始留存不是异常归档或数据库备份，也不能证明数据已完整写入目标。

排障结束后关闭留存并重新启动任务，确认不再新增这类文件。清理前保存还需要分析的样本，核对文件归属、时间范围及保留要求，仅清理已确认不再需要的原始数据文件；不要对整个任务目录做递归清理。对自动轮转的实际保留范围要通过文件清单核对，不能只看配置值。

## 6. 变更验收与回退 {#变更验收与回退}

在相近负载和时长下比较调整前后：目标数据完整性、延迟、积压、失败数及主机资源。达到预算但任务无法在源端保留期内追赶，也不算调优成功。

出现延迟恶化、持续资源暂停或目标错误增加时，恢复原设置并验证任务和数据恢复。保留两组指标及配置差异，供进一步容量规划或支持分析。

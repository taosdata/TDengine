---
slug: /data-ingest-and-delivery/migration-and-sync/tmq-sync/
title: "TMQ 持续同步"
description: "TMQ 持续同步"
sidebar_label: 订阅同步
---

import Link from '@docusaurus/Link';

import Tabs from '@theme/Tabs';
import TabItem from '@theme/TabItem';

# TMQ 持续同步 {#tmq-持续同步}

:::info

TMQ 订阅同步持续读取源主题中的数据和元数据，写入目标库，属于日志订阅，不同于查询式迁移、Kafka 接入和专用双活。创建前要准备源主题和目标库、确定起点和消费组，运行后要同时检查消费进度和目标记录；关闭删除选项不能当作可靠的防删边界。

:::

单向同步示例使用两个 TDengine TSDB Enterprise v3.4.3.12 测试库。

操作入口：taosExplorer → 数据写入 → TDengine 数据订阅，或命令行中的 `taosx run`；主题和数据查询在 taosExplorer 的“数据浏览器”或 taos CLI 中执行。

TMQ 是 TDengine 的数据订阅机制。它不是外部 Kafka 接入，也不是专用双活任务；不要用两条普通反向任务构建双活。

本页首次练习只使用独立的测试源和目标，不执行删表或删数据。不能只靠关闭删除选项保证目标不接收删除；生产方案如需阻断删除传播，先确认 [删除传播限制](#tmq-delete-boundary)，不能直接套用本页命令上线。

## 1. 准备源主题与目标库 {#准备源主题与目标库}

由有权限的 TDengine TSDB 管理员在测试环境分别执行。名称已被占用时改用新名称；两端数据库精度保持一致，源端 WAL 保留要覆盖计划停机与追平时间。

源端：

```sql
CREATE DATABASE taosx_sync_src PRECISION 'ms' WAL_RETENTION_PERIOD 86400;
CREATE STABLE taosx_sync_src.meters
  (ts TIMESTAMP, value DOUBLE) TAGS (site VARCHAR(16));
CREATE TABLE taosx_sync_src.meter_1 USING taosx_sync_src.meters TAGS ('lab');
CREATE TOPIC taosx_sync_topic WITH META AS DATABASE taosx_sync_src;
```

目标端：

```sql
CREATE DATABASE taosx_sync_dst PRECISION 'ms';
```

`WAL_RETENTION_PERIOD` 的单位为秒，示例 86400 表示一天，不是建议所有业务都用这个值。按故障恢复时间、追平速度和存储容量选择实际值。主题的 `WITH META` 用于包含结构变更；要复制结构时，不要用只包含查询结果的数据主题代替。主题和订阅权限见 [主题管理](../../06-data-subscription/01-topic.md)。

### 1.1 在界面准备主题 {#在界面准备主题}

已有上面的 SQL 主题时不重复创建。使用图形入口时，由有权限的源管理员执行：

1. 登录 **源集群** 的 taosExplorer，打开 **数据订阅**，点击 **添加新主题**。
2. 选择 **Wizard**，主题名称填 `taosx_sync_topic`，**数据库** 选择 `taosx_sync_src`。下拉框没有这个库时，先确认连接集群、源库准备和账户可见范围，不要改用不相关的库。
3. **类型** 显式选 **数据库**，不要保留超级表或子查询类型。本例复制源库内的结构和数据，不是只选一张超级表。
4. 开启 **同步 Meta**，核对名称、对象和元数据范围后点击 **创建**。按钮不可用时检查必填项和类型，不要靠切换 SQL 模式绕过缺失的准备工作。
5. 回到源主题列表找到这个主题，复制 **DSN**，逐段核对服务器、端口和主题名；同时确认所用身份有订阅权限。不要把源数据库连接串直接当作这个已创建主题的 DSN。

![源端主题向导中的数据库类型与同步 Meta 开关](../assets/topic-create-v34312.webp)

图中只展示类型和元数据选项的位置，**数据库** 仍要选择实际源库；未完成必填项时不能创建。主题创建后仍要执行下文的目标任务和数据验收，不能把配置截图当作同步成功结果。

源主题 DSN 用于目标任务读取源集群，不是目标写入地址。复制结果含有身份信息时按敏感配置保护；跨主机时，不能把源浏览器访问地址或 `localhost` 原样用于另一台 taosX 主机。创建主题是源端变更，要由有权限的管理员执行。

## 2. 创建持续同步任务 {#创建持续同步任务}

### 2.1 用图形界面创建 {#用图形界面创建}

1. 登录 **目标集群** 的 taosExplorer，打开 **数据写入** → **创建新任务**。名称填写 `quickstart_tmq`，类型选择 **TDengine 数据订阅**，目标数据库选择 `taosx_sync_dst`。
2. 在 **连接配置** 的 **Topic DSN** 中粘贴源主题连接。隔离同环境、默认密码未修改的练习可用 `tmq+ws://root:taosdata@127.0.0.1:6041/taosx_sync_topic`。生产换成源端获准身份和源 taosAdapter 地址，不能把库名当作已经创建的主题名。
3. 点击 **检查连通性**。失败时先检查 taosX 实际执行主机到源端的网络、身份和订阅权限，不要靠改主题名或扩大权限绕过。
4. 展开 **订阅设置**，把初始位置显式选为 `earliest`，订阅组 ID 填 `taosx_sync_demo`，客户端 ID 填 `quickstart_tmq_client`，超时填 `0 秒`。界面要求客户端 ID；不要认为源端自动生成的组名能代替这一项。
5. 首次历史加持续练习，开启 **同步已落盘数据**。**同步删表操作** 和 **同步删数据操作** 在界面中初始开启；按批准的复制范围核对，可以请求关闭，但不能把关闭当作目标已有可靠的防删保护。首次练习的源和目标都不执行删除，生产环境的处理方式见本页 [删除传播限制](#tmq-delete-boundary)。
6. **同步高版本数据** 初始关闭；它不是任意版本兼容开关。有跨版本需求时先核对支持组合，不要为解决写入失败盲目开启。
7. 首次 **转换参数** 留空。要改名、添加标签时，按 [对象选择与重命名](03-object-selection-and-renaming.md) 配置并逐条预览、验收；不要复制一套相互冲突的对象定义。
8. 检查 **高级选项**，需要 WebSocket 压缩时在这里设置并确认两端依赖；提交后回到任务列表，确认原任务启动，再执行第 3 节验收。

![目标任务的源 Topic DSN 输入位置](../assets/tmq-2-v34312.webp)

输入框示例中的 `localhost` 不是实际源地址。粘贴后逐段核对协议、源 taosAdapter、主题和身份，并确认执行该任务的 taosX 主机可以访问，不要只在浏览器主机测试。

![TMQ 初始位置 组 客户端 超时 快照及删除选项](../assets/tmq-settings-v34312.webp)

图中展示新建时的初值，不代表所有业务都要保留删除开关，也不证明关闭后可以隔离所有删除。订阅组留空可能产生自动生成的名称，排查位点必须记录实际组名；本例显式填写，便于查询。模板、转换和删除语义在创建前就要确定，不能等数据已经传播后才补审。

### 2.2 用命令行创建同类链路 {#用命令行创建同类链路}

首次练习只选择服务任务或独立 `taosx run` 中的一种，不要用相同消费组同时运行两条链路。以下示例仅用于源和目标为同一隔离集群、taosAdapter 和 `taosx run` 位于同一运行环境、默认 `root` / `taosdata` 未改密的情况；实际部署替换两端身份与地址。命令会持续等待，在前台用 `Ctrl+C` 停止。

<Tabs groupId="operating-system">
<TabItem value="linux" label="Linux">

在可访问两端的 taosX 命令行主机上，用 Bash 执行：

```bash
taosx run -f 'tmq+ws://root:taosdata@127.0.0.1:6041/taosx_sync_topic?group.id=taosx_sync_demo&client.id=quickstart_tmq_client&auto.offset.reset=earliest&experimental.snapshot.enable=true&timeout=never' -t 'taos+ws://root:taosdata@127.0.0.1:6041/taosx_sync_dst'
```

</TabItem>
<TabItem value="windows" label="Windows">

在可访问两端的 taosX 命令行主机上，用 PowerShell 执行；安装路径不同时调整：

```powershell
& 'C:\TDengine\taosx.exe' run -f 'tmq+ws://root:taosdata@127.0.0.1:6041/taosx_sync_topic?group.id=taosx_sync_demo&client.id=quickstart_tmq_client&auto.offset.reset=earliest&experimental.snapshot.enable=true&timeout=never' -t 'taos+ws://root:taosdata@127.0.0.1:6041/taosx_sync_dst'
```

</TabItem>
</Tabs>

:::warning

保留 DSN 外侧引号，避免 shell 解释 `&`；凭据中的保留字符需要 URL 编码。上述 `taosx run` 命令没有指定删除键，直接 DSN 的 `with.meta.delete`、`with.meta.drop` 都按缺省开启处理；这两个缺省值不能从界面初值推断。本例只验证非删除数据，不证明已复制全部结构操作，也不证明具备目标删除隔离。

:::

| 参数 | 本例设置与含义 |
| --- | --- |
| 路径 `taosx_sync_topic` | 源端已创建的主题名，不是目标库名。 |
| `group.id` | 专用于本目标的消费组；多个目标不要无意中共用同一个组，否则可能分摊源分区。 |
| `auto.offset.reset=earliest` | 没有已提交位点时从可读取的最早位置开始；已有位点优先，不表示每次重启全量重读。 |
| `experimental.snapshot.enable=true` | 启用历史快照读取，再持续读取 WAL；仍要检查历史是否在源端保存。 |
| `timeout=never` | 本例没有另设 `max.polling.timeout`，没有新消息时继续等待。不写超时参数时，正式入口通常按 5 秒空闲等待处理，不适合作为持续运行配置。 |
| `with.meta.delete`、`with.meta.drop` | 直接 DSN 缺省都为 `true`，精确的小写 `false` 才请求关闭；空串、`0`、`False` 等非法值会回退为开启。关闭后仍有本页所述的限制，不能据此上线防删方案。 |

并发、提交、进度刷新、超时优先级和生效路径见 [TMQ 同步参数](../09-reference/03-dsn-and-parameters.md#tmq-sync-options)。使用连接器底层扩展参数前，要核实其默认值和适用条件。

首次保留默认写入方式，不要为调优改成 `prefer=interlace`。这个方式有独立的空闲结束规则：没有消息返回且距离最近提交超过内部 5 秒阈值时，可正常结束；无限超时不覆盖它，不能因为这样配置就认为链路会持续等待。

首次使用显式创建的主题，避免把库名、超级表名误填为主题，触发自动主题准备和额外权限要求。

### 2.3 并发与升级 {#并发与升级}

**消费者数量** 是每个 Topic 的读取并发，在源 `FROM` DSN 中使用 `read_concurrency` 或 `num.of.consumers`。省略或设为 `0` 时，按源数据库 vGroup 数除以 4 向上取整，至少启动 1 个 Consumer；显式正整数以源数据库 vGroup 数为上限。

旧版自动模式按每个 vGroup 一个 Consumer 启动。升级后，新规划的多 vGroup 任务会使用较少的源端连接，峰值读取吞吐量可能下降；XNode 子任务直接从已保存配置恢复时，沿用配置中的读取并发。如需重新规划后仍按每个 vGroup 一个 Consumer 读取，显式设为源数据库的 vGroup 数。

**写入线程数** 是每个 Consumer 的写入并发，最小为 `1`。taosExplorer 新建表单填 `1`，留空保存则不写入该参数。源 `FROM` DSN 按 `write_concurrency`、`num.of.writers`、服务进程环境变量 `TMQ_WRITE_CONCURRENCY` 的顺序取首个已设置值；均未设置时用 `1`。仅在交织写入模式，或启用 `enable.concurrent.polling` 且没有转换动作时生效，其他路径每个 Consumer 串行写入。

旧任务保存的 `0` 在下次启动时按 `1` 执行，不再按 CPU 数自动选择。升级后，这类任务的目标端写入连接数和峰值写入吞吐量可能下降；需要多路写入时显式设置所需正整数。调整前保留原配置，调整后结合源位点和目标数据验收，不能只比较连接数。

## 3. 验收首次与持续写入 {#验收首次与持续写入}

启动前后各写入一条测试记录，记录实际写入的时刻和值。在源集群的 taosExplorer“数据浏览器”或 taos CLI 中执行：

```sql
INSERT INTO taosx_sync_src.meter_1 VALUES (NOW, 10.5);
SELECT ts, value, site FROM taosx_sync_src.meter_1 ORDER BY ts;
```

在目标集群的 taosExplorer“数据浏览器”或 taos CLI 中执行：

```sql
DESCRIBE taosx_sync_dst.meters;
SELECT ts, value, site FROM taosx_sync_dst.meter_1 ORDER BY ts;
```

逐条核对源时间戳、数值和标签，再写一个新时间点确认持续复制。不同测试记录使用不同主时间戳，避免覆盖后误判为少行。要验证删除或结构变更时，使用独立测试对象并经授权执行，不要对业务表试验。

## 4. 查看订阅进度 {#查看订阅进度}

### 4.1 查看服务任务的活动与统计 {#查看服务任务的活动与统计}

图形任务提交后，先在目标 taosExplorer 的任务列表中按 `quickstart_tmq` 找到原任务，查看执行状态；展开该行活动信息，检查排队、启动、源连接、目标写入等错误。可用 **查看** 入口打开动态统计，记录任务 ID、运行起点和最近窗口。排队不表示已订阅，累计读取数也不是目标唯一行数。

![任务行展开后的启动 排队与创建活动示例](../../assets/tmq-09.webp)

图中为独立旧任务的活动示例，名称、ID 和时间不属于本页练习，用于定位展开入口和活动信息。活动按发生时间判读，出现启动记录不代表后续一直正常；有错误时记录首个完整错误和相关时间，再检查指标和目标数据。

打开指标后依次检查：

1. 在 **本次运行** 核对 `start_time`，再观察同一次运行的 `messages` 是否增加；没有新消息时数值不增长可以是正常空闲。
2. 结合 `messages_of_meta`、`messages_of_data` 判断消息类别，再检查写入错误和目标。消息数不是表数或业务行数，不能相减计算丢失记录。
3. 在 **同步进度** 中按每个 Topic、vgroup 比较已消费位置和最新位置；快照阶段和 WAL 阶段分别判读。界面未显示或数据未更新时，使用下一节的源端查询，不要因为缺少进度就当作零积压。

字段含义和示意图见 [TMQ 任务统计](../09-reference/06-metrics-and-alerts.md#tmq-任务统计)。统计持续增长时，仍要与第 3 节的目标查询结果对照。

列表无任务时，先确认登录的是目标集群和过滤条件；有任务但统计不更新时，核对任务是否启动、源端是否有新数据、是否实际分配到源分区。先保留错误时间和消息，再按下面的方法到源端查订阅位置，最后查询目标验证。日志和指标的实际获取步骤见 [日志与性能](../08-operations/03-logs-and-performance.md)。

### 4.2 查看源端位点 {#查看源端位点}

在源集群的 taosExplorer“数据浏览器”或 taos CLI 中执行，账户要有系统信息查询权限：

```sql
SELECT topic_name, consumer_group, vgroup_id, consumer_id, `offset`, `rows`
FROM information_schema.ins_subscriptions
WHERE topic_name = 'taosx_sync_topic'
  AND consumer_group = 'taosx_sync_demo';
```

快照阶段位置可能以 `tsdb:` 开头；WAL 阶段显示已消费版本和最新版本。按每个 vgroup 观察位置，不要只看某一行。`rows` 是消费统计，不代表目标成功写入的唯一行数；位点接近也不能代替目标查询。没有结果时，先核对源集群、主题、实际组名和任务是否已订阅，再查权限和日志。

## 5. 故障排查 {#故障排查}

| 症状 | 下一步 |
| --- | --- |
| 主题不存在或无法订阅 | 核对主题实际名称、源地址和订阅权限，不要立刻改成库名绕过。 |
| 新数据有、旧数据少 | 核对首次起点、已有组位点、快照选项和源历史保留范围。 |
| 目标只有部分对象 | 检查主题范围、同组其他消费者和建表权限。 |
| 删除未同步 | 确认主题类型和对应删除选项，不要直接在业务目标试删。 |
| 没有新消息后 `taosx run` 结束 | 核对实际源 DSN 的 `timeout` 和 `max.polling.timeout`，查看是否记录空闲超时；持续运行按本例显式设为无限等待，不要把正常空闲误判为源断线。 |
| 写入增长但进度缺失 | 先到源端查询实际组和各 vgroup 位点，再查查询权限和日志；调整进度刷新不能修复目标写入或缺失历史。 |
| 日志出现 `Consumer all dead` | 周期检查触发这个错误会使本次执行失败；停止或结束阶段的最后检查也可能记录同名错误，但不能据此判定失败。要结合任务状态和前后日志判断。保存主题、实际组和源订阅结果，再查消费者为何退出或失去分配；不要只降低刷新频率掩盖错误，服务是否重试要核对原任务状态。 |
| 停机后出现缺口 | 检查停机加追平的耗时是否超过 WAL 保留；按对象和时间窗口制定补录，不要只换组重跑。 |

其他任务、写入和运行问题见 [按症状排障](../08-operations/06-troubleshooting.md)。

## 6. 停止与恢复 {#停止与恢复}

服务任务停止后，重新启动原任务；CLI 前台使用 `Ctrl+C`，再次执行时保留同一主题和消费组。修改地址、身份或目标前保留实际组名，不要假定重新生成的组名一定与原链路相同。恢复仍受源端可用位点、历史和 WAL 保留限制；写入成功但确认尚未完成时可能重放，必须核对目标结果。

提交计数和消费位置都不能单独证明某个位点已成功保存。并发读取的提交批次按消息而非行计算，空闲提交间隔也不是固定周期；不要只用“已等待一个提交间隔”判断可以停机或删源数据。停止前后保留源位点和目标查询结果，按中断窗口核对结构、时间戳、值和标签。

:::warning

不要删除消费组、主题或本地状态作为日常恢复手段，也不要修改 `auto.offset.reset` 后就认为已有位点会重置。确实需要重建或回补时，先记录原进度和缺口范围，按审批方案隔离执行。

:::

## 7. 限制 {#限制}

### 7.1 多主题与对象名入口 {#多主题与对象名入口}

同一源集群可以在 DSN 路径中用英文逗号列出多个主题，例如 `topic1,topic2`；身份必须能订阅全部主题，恢复时记录同一个组在各主题、各 vgroup 的位置。首次仍使用一个显式主题，确认结构和数据语义后再扩大范围。

订阅同步还支持一条高级路径：把数据库、超级表或子表名称作为源对象，自动准备主题。这会涉及源端主题创建和额外权限，和只读订阅已有主题不同：

| 源 DSN 路径 | 正式运行的对象判定与准备 |
| --- | --- |
| 单个名称 | 优先匹配已存在的主题；没有匹配主题时，再检查是不是数据库。与已有主题同名时，不能只凭名称认定读的是整库。 |
| 数据库名，并设 `use.topic.name` | 使用指定名称准备该库的数据库级 `WITH META` 主题；本选项不支持多对象。 |
| `数据库.表名` | 在没有前述匹配时检查源表；超级表准备带元数据的派生主题，子表或普通表准备查询主题，结构传播范围不同。 |
| 逗号分隔多个名称 | 支持既有主题或数据库的组合，不支持任意多个 `数据库.表名` 的组合。 |

首次仍使用前文明确创建的主题。扩大范围前，由源管理员记录实际对象、主题定义和创建、清理责任，确认身份有相应权限；已有同名主题也要校验定义，不能只核对名称。连通性检查不会代为创建缺失主题，不要把检查失败时“改填数据库名”当作通用修复。源选项和目标表命名的适用条件见 [TMQ 同步参数](../09-reference/03-dsn-and-parameters.md#tmq-sync-options)。

<Link id="tmq-delete-boundary" />

### 7.2 删除传播限制 {#删除传播限制}

**同步删表操作**、**同步删数据操作** 和对应 DSN 键可以表达复制意图，但关闭后不能作为可靠的目标防删边界。v3.4.4.2 已修复任务拆分时把显式 `false` 改回 `true` 的问题；旧版本是否包含此修复需按准确交付版本确认。复合元数据过滤和原始消息写入路径仍有独立限制，不能承诺所有删除都被阻断；只切换写入策略或关闭并发，也不能认定已经规避。

需要目标保留源端已删除数据时，先暂缓上线该生产方案，向技术支持确认准确的 taosX、源目标 TSDB 和配套客户端版本，以及该组合的正式支持或修复结论。确认后，在独立测试库分别验收删表、删数据、结构变更和中断恢复，保留目标结果；没有这个结论和验收证据之前，不要用关闭开关代替方案评审。不要在业务表上测试删除。

普通 TMQ 同步不提供双活防循环复制或自动业务故障切换。持续复制可能传播错误写入和获准的删除，不能替代独立备份。跨版本、跨精度和特殊表类型要按准确的组合验证，不要从本例推断通用支持。

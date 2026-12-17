---
slug: /data-ingest-and-delivery/publishing-and-export/kafka-publishing/
title: "发布到 Kafka"
description: "发布到 Kafka"
sidebar_label: Kafka 发布
---

import Tabs from '@theme/Tabs';
import TabItem from '@theme/TabItem';
import PublishingSourcePreparation from '../_partials/_publishing-source-preparation.mdx';

# 发布到 Kafka {#发布到-kafka}

:::info

Kafka 发布把 TDengine 的订阅数据和所选元数据发到 Kafka，供下游系统消费。验收在消费端核对消息内容；这条链路与 Kafka 数据接入方向相反，SASL 认证通过也不代表有写入权限。

:::

操作入口：taosExplorer → 数据发布 → Kafka，或命令行中的 `taosx run`；源端准备在 taosExplorer 的“数据浏览器”或 taos CLI 中完成，下游验证在 Kafka 消费客户端中完成。

数据方向为 TDengine TMQ → taosX → Kafka。它和 [Kafka](../03-data-ingestion/04-messages/01-kafka.md) 的方向相反：此处 taosX 是 Kafka 生产者，源端消费组是 TDengine 的 TMQ 消费组，不是下游 Kafka 消费组。

## 1. 准备一条最小链路 {#准备一条最小链路}

| 项目 | 所需材料与条件 |
| --- | --- |
| TDengine 源 | taosd、taosAdapter、可用主题、订阅身份和留存范围；首次使用独立测试对象。 |
| taosX | 已确认实际交付版本支持 Kafka 发布；命令或服务实际执行主机可访问源 taosAdapter 和 Kafka 集群。 |
| Kafka 目标 | Broker 列表、预建 Topic、发布 ACL、安全材料；返回的集群地址也可达。 |
| 下游验收 | Kafka 客户端和消费权限，使用独立测试 Topic，先开始消费再写源数据。 |
| 权限边界 | 生产接入不要为了方便测试开启匿名访问或自动管理 Topic；GSSAPI 工具要在实际执行环境可用。 |

<PublishingSourcePreparation />

为 Kafka 发布单独创建一个源主题，在 taosExplorer 的“数据浏览器”或 taos CLI 中执行：

```sql
CREATE TOPIC taosx_out_kafka AS
SELECT ts, tbname, value, site FROM taosx_out_demo.meters;
```

由 Kafka 管理员提前创建专用目标 Topic，例如 `taosx.test.meters`，提供 Broker、认证、TLS 和写入权限。首次操作关闭自动创建 Topic，避免把测试扩大为 Broker 管理变更。实际 taosX 主机要能访问初始 Broker 和 Broker 返回的集群地址。

在验收主机上用已安装的 Kafka 客户端读取专用 Topic，例如在 Linux Bash 中：

```shell
bin/kafka-console-consumer.sh --bootstrap-server <Kafka主机>:9092 --topic taosx.test.meters --from-beginning
```

Windows 使用 Kafka 客户端提供的对应命令，或在 Docker/WSL 的客户端环境中执行；容器地址要按客户端所在环境填写。生产认证要按管理员提供的客户端配置文件传入，不用关闭 SASL 或 TLS 来验收。

## 2. 图形界面最小发布 {#图形界面最小发布}

在左侧 **数据发布** 进入任务列表，点击 **创建新任务**，选择 Kafka。填写能区分源、用途和环境的任务名；不要进入 **数据写入 → Kafka**，后者是相反方向。

![Kafka 发布任务的名称与目标类型](../assets/kafka-publish-1-v34312.webp)

1. 新增 Kafka 数据发布任务，填写源 TMQ DSN，选择数据订阅，首次将起点明确设为 Earliest，使用独立且固定的组名。
2. 填写目标 Kafka Broker、认证和 TLS。开启 SASL 时按管理员给出的机制配置；GSSAPI 还需要服务名、principal、初始化命令和 keytab。
3. 数据 Topic 填 `taosx.test.meters`，先不使用模板或自定义 Key，关闭元数据订阅和自动创建 Topic。
4. 执行连通性检查和预览，检查目标 Topic、消息 Key 和消息体。
5. 提交后启动任务，再在源端写入测试数据并核对下游消息。

:::note

GSSAPI 工具和 keytab 必须在实际执行任务的环境中可用，证书、私钥和敏感文件要限制访问。浏览器能上传文件，不代表 Kerberos 环境已经配置完成。

:::

### 2.1 填写源订阅与开关 {#填写源订阅与开关}

**Topic DSN** 填写源 taosAdapter 的可达地址和前面创建的 `taosx_out_kafka`。本例明确选择 `earliest`、固定消费组、开启数据订阅、关闭元数据订阅；记下实际保存的组名，不能只记住页面上的任务名称。

![Kafka 发布任务的源 TMQ 地址 起点 组及事件开关](../assets/kafka-publish-2-v34312.webp)

| 界面选项 | 对应源 DSN 参数 | 填写与生效条件 |
| --- | --- | --- |
| 起始位置 | `auto.offset.reset` | `earliest` 或 `latest`；有已提交位点时不能靠切换起点强制覆盖原进度。 |
| 消费组 ID | `group.id` | 为本任务固定一个专用组，不和其他下游共享。 |
| 启用数据订阅 | `with.data` | 新建表单初始开启，本例保留；不能和元数据同时关闭。 |
| 启用元数据订阅 | `with.meta` | 新建表单初始关闭，只有源主题提供所需事件且下游能处理时才开启。 |
| TSDB 数据 | `experimental.snapshot.enable` | 新建表单初始开启，影响已落盘数据的读取；不是把源保留期外数据重新找回的开关。 |
| 表删除操作 | `with.meta.drop` | 表单初始开启；只有元数据订阅和源事件满足条件时，才有对应的转发意义。 |
| 数据删除操作 | `with.meta.delete` | 表单初始开启；先明确下游如何应用删除，再启用相关事件。 |

表单控件和手工 DSN 同时出现相同选项时，提交前核对最终值，不保留彼此冲突的设置。查询主题用于本页数据练习；需要结构事件时，要另按源订阅规则准备对应的主题，不能只切换开关。

### 2.2 连接与认证 {#连接与认证}

**Bootstrap Servers** 使用英文逗号分隔 `host:port`。无认证测试保留 SASL 未选、SSL 关闭；生产按 Broker 管理员给出的安全配置填写，不要为了套用练习停用认证。

![Kafka 发布侧 Broker 列表与认证入口](../assets/kafka-publish-3-v34312.webp)

选择 `PLAIN` 或 `SCRAM-SHA-256` 后，填写发布身份的用户名和密码。SASL 身份通过认证，不代表有目标 Topic 的写入权限，仍要核对发布 ACL；PLAIN 不代替 TLS 加密。

![Kafka 发布侧 PLAIN 用户名密码配置](../assets/kafka-publish-plain-v34312.webp)

选择 `GSSAPI` 后，分别准备 Kerberos 服务名、主体 principal、初始化命令和 keytab 文件。命令必须按现场 Kerberos 策略确认，不能把提示文字直接当作可执行的完整配置；所需工具、密钥和可访问的 KDC 都属于实际 taosX 执行环境。

![Kafka 发布侧 GSSAPI 的四项认证材料](../assets/kafka-publish-gssapi-v34312.webp)

启用 **SSL 认证** 后，按管理员要求提供 CA、CA 密码，以及需要的客户端证书和私钥，检查文件匹配、有效期和执行身份可读性。图中同时展开了 GSSAPI 和 SSL，仅展示控件，不表示必须同时选这两种机制。认证材料的主机、权限和保护要求统一见 [TLS、DSN 与敏感文件](../07-deployment-and-security/06-tls-and-secrets.md)。

:::warning

默认连接配置关闭 TLS 端点主机名校验，填 CA 和启用 SSL 不代表已经严格确认 Broker 身份。如果安全规范要求主机名校验，先和安全管理员、技术支持确认满足要求的交付和配置，再用实际 Broker 证书验收。原生扩展还可能覆盖安全设置，连通性成功不能代替安全验收。`ca_password` 实际用于客户端私钥口令，不是 CA 文件的通用解密密码。

:::

![Kafka 发布侧 TLS 文件配置](../assets/kafka-publish-tls-v34312.webp)

### 2.3 设置路由并准备提交 {#设置路由并准备提交}

**数据 Topic** 新建表单预填 `taosx.data.out`，本例明确改为已获准的 `taosx.test.meters`。元数据 Topic、数据 Key、元数据 Key 框中的灰色示例不是已保存值；首次保持 Key 为空，先验收固定 Topic 消息。

![Kafka 发布的数据与元数据 Topic Key 和自动建主题入口](../assets/kafka-publish-4-v34312.webp)

设置完成后，继续核对下面的高级参数和预览，再提交并确认启动；下游验收不能由创建表单截图代替。

## 3. 对应 CLI 示例与必要参数 {#对应-cli-示例与必要参数}

以下隔离测试假定源 taosAdapter 和无认证 Kafka 都能由执行主机的 `127.0.0.1` 访问，测试源使用没有修改过的默认 `root` / `taosdata`。已改密、跨主机或生产环境要替换身份、地址和安全配置，不要为了照抄示例降低认证要求。

<Tabs groupId="operating-system">
<TabItem value="linux" label="Linux">

```bash
taosx run -f 'tmq+ws://root:taosdata@127.0.0.1:6041/taosx_out_kafka?group.id=taosx_out_kafka_demo&auto.offset.reset=earliest&timeout=never&with.data=true&with.meta=false' -t 'kafka://127.0.0.1:9092?data_topic=taosx.test.meters&auto_create_topic=false'
```

</TabItem>
<TabItem value="windows" label="Windows">

```powershell
& 'C:\TDengine\taosx.exe' run -f 'tmq+ws://root:taosdata@127.0.0.1:6041/taosx_out_kafka?group.id=taosx_out_kafka_demo&auto.offset.reset=earliest&timeout=never&with.data=true&with.meta=false' -t 'kafka://127.0.0.1:9092?data_topic=taosx.test.meters&auto_create_topic=false'
```

</TabItem>
</Tabs>

两端都保留引号。命令在容器或 WSL 中执行时，回环地址属于该运行环境；Kafka `advertised.listeners` 仍要返回实际执行环境可达的地址，不能只看初始端口可达。

| 参数 | 含义 |
| --- | --- |
| 源 `group.id` | 本发布任务的 TMQ 消费组，不和其他目标无意共享。 |
| 源 `with.data` / `with.meta` | 控制发布数据或元数据；两者不能同时关闭，位置在源 DSN。 |
| 目标 `data_topic` | 启用数据时必填；CLI 不依赖界面预填的 Topic 默认值。 |
| 目标 `meta_topic` | 元数据 Topic；未指定时回退到数据 Topic，仅发布元数据时必须明确提供。 |
| `data_key` / `meta_key` | 消息 Key 模板；未填写 `meta_key` 时，只有在同时启用数据发布的情况下才回退到 `data_key`。仅元数据模式需要 Key 时，要显式填写 `meta_key`。 |
| `auto_create_topic=false` | 不自动创建目标 Topic；开启前要确认 Kafka 管理权限、分区和副本要求。 |

Topic 和 Key 模板可按源库、表、源主题等变量生成；数据事件和元数据事件可用变量不同，必须分别预览。设置稳定的 Key 可以帮助选择分区，但不保证跨所有源分区、Topic 和事件类型的全局顺序。

目标完整参数和连接认证定义见 [Kafka 发布参数](../09-reference/03-dsn-and-parameters.md#kafka-publish-options)。Kafka 身份通过 `sasl_username`、`sasl_password` 等查询键配置，不要把 `kafka://用户:密码@主机` 的地址用户段当作本入口的 SASL 配置。

### 3.1 路由与自动建 Topic {#路由与自动建-topic}

模板可用 `{database}`、`{tmq_topic}`、`{vgroup_id}`、`{table}`、`{stable}` 等事件实际提供的变量；Topic 可按实际上下文使用 `{offset}`。`${...}` 写法会归一化为 `{...}`。不要把业务列 `value` 或 `site` 自动当作路由变量，先对真实事件预览。

数据消息并不自动提供超级表 `stable` 或标签变量；`table` 也依赖源消息是否带表名。超级表创建等元数据可能只有 `stable` 而没有 `table`，删除事件也有自己的上下文。含未知变量或未闭合大括号的模板会失败；为便于首次定位，先验收固定 Topic，再按事件分别增加路由和 Key。

开启 `auto_create_topic` 后，`auto_create_topic_partitions` 和 `auto_create_topic_replication_factor` 可指定分区和副本，值必须为正数；副本还受可用 Broker 数和集群策略约束。未填写时由 Kafka 端处理默认配置，不要把表单的范围或预填值照搬到 `taosx run` 的目标 DSN 中。生产通常由 Kafka 管理员预建并审核主题。

界面只有开启 **自动创建 Topic** 后才显示 **Topic 分区数** 和 **副本因子**，两项初始为空；表单允许范围分别为 `1`—`1024` 和 `1`—`128`。这是界面输入约束，不表示当前 Kafka 集群有对应的容量，也不代替对 `taosx run` 命令和 Broker 的检查。

![开启自动创建 Topic 后显示分区数和副本因子](../assets/kafka-publish-auto-topic-v34312.webp)

### 3.2 Producer 参数与单位 {#producer-参数与单位}

以下是直接 DSN 目标参数的默认值，不代表 taosExplorer 表单提交的预填值；在界面创建时，核对保存后的实际配置。

![Kafka 发布表单的并发 队列等待 批次和扩展参数](../assets/kafka-publish-5-v34312.webp)

界面新建表单的并发数初值为 `1`、队列超时为 `30000` 毫秒、批次大小为 `1000`、批次超时为 `1000` 毫秒。应与下表的直接 DSN 默认值分开记录；直接 DSN 不经过表单，不能从截图推断省略参数的行为。在界面的 **Kafka 扩展参数** 中，键和值分开填写，例如键 `compression.type`、值 `zstd`，不是在界面里给键名加 `kafka.` 前缀。

| 目标 DSN 参数 | 直接 DSN 默认 | 含义 |
| --- | --- | --- |
| `concurrency` | 可用逻辑并行度，获取失败时为 `5` | 发布并发；不是源分区数，也不是所有入口固定为 `1`。 |
| `queue_timeout` | `2s` | Producer 队列已满时尝试入队的等待预算，不是所有消息送达 Kafka 的统一超时。 |
| `batch_size` | `1000` | 发布批次的消息数量设置，不是字节大小。 |
| `batch_timeout` | `5s` | 发布批次等待设置，和队列满等待不是一回事。 |
| `auto_create_topic` | `false` | 是否尝试创建目标 Topic。 |
| `kafka.原生参数名` | 未设置 | 传入 Producer 原生扩展配置；去掉 `kafka.` 前缀后交给 Kafka 客户端。 |

持续时间支持 `500ms`、`2s` 等带单位写法，裸整数按毫秒解析；建议总是带单位，避免把 `5` 误读成 5 秒。源 DSN 的 `recv_timeout` 默认 `5s`，它是 TMQ 接收等待，不是目标 Producer 超时。

`concurrency` 是每个源主题的工作单元上限，实际不超过该主题的 vgroup 数；多个源主题分别计算，不能用它直接推算全任务连接总数或目标 Kafka 分区数。配置为 `0` 时按 `1` 处理，不表示自动扩展到所有源分区。

`batch_size` 是发送触发阈值，不是严格批次上限：一次源数据块可包含多条消息，加入当前批次后可能超过该值。批次非空且等待到期也会触发，`batch_timeout=0` 不是无限等待。首次先明确选择少量消息和较短的等待时间，完成验收后再按吞吐和延迟调优。

上述发布等待参数不接受 `1m` 或 `1.5s`；读取侧 `batch_timeout` 的纯毫秒值和 `TAOSX_KAFKA_BATCH_TIMEOUT_MS` 覆盖规则也不套用到这里。一次 TMQ 接收等待结束不代表任务应该退出，不能靠缩短 `recv_timeout` 判断全量发布已经完成。

例如目标 DSN 可加入 `&kafka.compression.type=zstd&kafka.acks=all&kafka.linger.ms=100`。原生参数按 Kafka 客户端自身单位解释，不受 taosX 上述时间解析规则统一转换。参数冲突、吞吐和投递语义要单独核对，`acks=all` 也不提供跨 TMQ/Kafka 的原子事务。

发布只按目标 DSN 的 `kafka.` 前缀收集原生扩展，不读取采集端 `KAFKA_CONSUMER_EXTRAS` 作为同一入口，也不把裸 `compression.type` 等键当作等价写法。扩展在连接配置之后应用，可能覆盖 Broker、安全协议、主机名校验等设置；先检查最终配置和敏感信息，不要为了完成测试随意改变安全选项。

### 3.3 保存与预览检查 {#保存与预览检查}

提交前检查源 DSN 和起点、数据/元数据不能同时关闭、启用方向需要的目标 Topic、认证材料和实际授权；连接检查不证明下游能够解析消息。预览的数量和等待时间只控制取样，不是正式任务批次或超时参数。返回 `topic`、`key`、`value` 后逐项检查实际路由和封装；等待后仍无样本时，先确认源有可读记录和预览起点，不要直接改为全量扫描。

在 **连通性检查** 中点击 **检查连通性**，检查源 TMQ 和目标 Kafka；失败时先修复地址、安全材料和权限，不要反复提交或扩大源范围。

![Kafka 发布任务源与目标的连通性检查入口](../assets/kafka-publish-6-v34312.webp)

在 **预览** 设置 **数据条数** 和 **等待时间**。新建表单初值为 `1` 条、`30` 秒，输入范围分别为 `1`—`100` 条、`1`—`300` 秒；达到任一条件就返回，不要求等满整个时长。点击 **预览数据** 后，在结果区逐项核对 `topic`、`key`、`value`；没有样本时保留提示，并按源端新数据、组位点和起点排查。消息内容可能包含业务数据，不要把未脱敏的预览内容直接放进工单。

![Kafka 发布预览的条数与等待时间配置](../assets/kafka-publish-7-v34312.webp)

连通性和配置检查通过后点击 **提交**，回到列表按任务名确认保存结果、实际组和运行状态，需要时启动原任务。随后在源端写入新数据并验收目标 Topic，不能把一次预览当作持续发布成功。

## 4. 验收封装与业务值 {#验收封装与业务值}

在源集群的 taosExplorer“数据浏览器”或 taos CLI 中执行：

```sql
INSERT INTO taosx_out_demo.meter_1 VALUES (NOW, 23.5);
SELECT ts, value, site FROM taosx_out_demo.meter_1 ORDER BY ts;
```

记录实际时间戳，在 Kafka 消费结果中确认对应的数据消息：`type` 为 `data`，`context` 包含源库、源主题、vgroup 和位置，`data.columns` 包含本例投影的业务字段。检查时间、`23.5`、`meter_1` 和 `lab`，再写一条新时间记录确认持续发布。

本例的数据封装形态如下。时间戳和位置只是示例值，验收时要和刚才源查询的实际结果核对，不要求得到相同的数字：

```json
{
  "type": "data",
  "context": {
    "database": "taosx_out_demo",
    "topic": "taosx_out_kafka",
    "vgroupId": 2,
    "offset": 7
  },
  "data": {
    "columns": {
      "ts": 1704067200000,
      "tbname": "meter_1",
      "value": 23.5,
      "site": "lab"
    }
  }
}
```

`data.columns.tbname` 和 `site` 来自本例源主题的显式投影；不要要求每条消息都另外带有 `data.table`、`data.stable` 或 `data.tags`。本例毫秒精度时间要按同一精度和源查询比较。`context.offset` 是源 TMQ 位置，不是 Kafka 消息位置；历史快照中也可能出现负值，不能只凭负值判定失败。

元数据消息的 `type` 为 `meta`，包含事件及其内容；它不是本例的列数据消息。下游必须按实际消息契约处理，不能直接复用 MQTT 的 `data`/`offset` 解析器。

## 5. 故障排查 {#故障排查}

| 症状 | 下一步 |
| --- | --- |
| 连通性失败 | 从 taosX 主机查 Broker 返回地址、SASL、证书和写入 ACL。 |
| Topic 不存在 | 确认实际目标名，交给管理员创建，或按授权配置自动创建；不要默认扩大权限。 |
| 数据有、元数据无 | 查源主题是否包含元数据、源开关和独立元数据 Topic。 |
| 预览正常，下游无消息 | 查任务启动状态、源端新数据、TMQ 组位点、目标实际 Topic 和下游订阅配置。 |
| 有消息但业务处理失败 | 对照封装、字段类型、Key 和下游处理日志，不能只看 Kafka 消费计数。 |
| `render Kafka topic or key template failed` | 查具体未知变量或大括号错误；先用固定 Topic/Key 验收，再按数据和各类元数据分别核对，不能假定所有事件都有 `table` 或 `stable`。 |
| `failed to enqueue Kafka message` 或 `failed to deliver Kafka message` | 区分 Producer 入队失败和 Broker 投递失败，保存完整客户端错误，检查实际 Topic、大小、ACL、队列和客户端投递设置；不能只把 `queue_timeout` 调大。 |
| `failed to commit TMQ offset after Kafka delivery` | 这批数据可能已经到达 Kafka，先保留原来的源主题/组，检查位点和下游业务记录；修复源端连接后核对重放，不要先换组或清理目标。 |

用 [日志与性能](../08-operations/03-logs-and-performance.md) 获取实际日志；源位点查询方法见 [TMQ 持续同步](../04-migration-and-sync/02-tmq-sync.md)。监控中没有当前任务的样本时，先确认上报目标和运行起点。

其他任务、写入和运行问题见 [按症状排障](../08-operations/06-troubleshooting.md)。

## 6. 停止与恢复 {#停止与恢复}

服务任务在列表停止、启动原任务，CLI 前台使用 `Ctrl+C`。保留源主题和组名，恢复后核对每个源分区和下游业务记录。发布在 Kafka 投递成功后提交对应 TMQ 位点，但两者不是跨系统事务；提交前故障可能重放。不要据此承诺端到端恰好一次。

本发布路径强制关闭源 TMQ 自动提交，再在 Kafka 投递完成后提交对应位点；不要通过设置 `enable.auto.commit=true` 改变这个约定，也不套用普通同步的提交批次选项。下游业务仍要按自身幂等规则处理重复，源保留窗口不足造成的缺口不能由目标发布配置找回。

## 7. 限制 {#限制}

发布的输出封装不能替代原始 TDengine 备份。能否用元数据消息重建目标，取决于下游实现和已支持事件；开启发布开关不保证能恢复全库。大规模发布前要验证下游吞吐、Topic 规划和源端留存。

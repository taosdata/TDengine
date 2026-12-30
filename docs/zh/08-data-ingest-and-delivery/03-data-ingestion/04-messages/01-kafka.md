---
slug: /data-ingest-and-delivery/data-ingestion/messages/kafka/
title: "Kafka"
description: "Kafka"
sidebar_label: Kafka
---

import Link from '@docusaurus/Link';

import KafkaTestEnvironment from '../../_partials/_kafka-test-environment.mdx';
import KafkaTargetPreparation from '../../_partials/_kafka-target-preparation.mdx';
import KafkaFirstMessage from '../../_partials/_kafka-first-message.mdx';
import KafkaSecondMessage from '../../_partials/_kafka-second-message.mdx';
import Tabs from '@theme/Tabs';
import TabItem from '@theme/TabItem';

<!-- autocorrect-disable -->

<!-- markdownlint-configure-file {"MD051": {"ignored_pattern": "^(认证与证书|主题-客户端与消费位置)$"}} -->

<!-- autocorrect-enable -->

# Kafka {#kafka}

Kafka 接入会读取并解析主题消息，再写入 TDengine。本页用一条温度消息演示配置和验收，重点说明消费位置。界面能连接 Broker，不代表采集主机也能连接。快速体验可参考 [从 Kafka 写入第一条数据](../../02-quick-start/01-kafka.md)。

操作入口：taosExplorer → 数据写入 → 创建新任务 → Kafka；建库建表和入库查询在 taosExplorer 的“数据浏览器”或 taos CLI 中执行。首次使用先按 [登录 taosExplorer](../../07-deployment-and-security/01-preflight-and-installation.md#explorer-login) 打开实际部署地址。

数据方向为 Kafka → taosX → TDengine；使用代理时由所选 taosX-Agent 读取 Kafka。浏览器能访问 Broker，不代表采集主机也能访问。向 Kafka 发布 TDengine 数据是另一项任务，见 [发布到 Kafka](../../05-publishing-and-export/02-kafka-publishing.md)。

## 1. 前置条件 {#前置条件}

| 检查项 | 需要准备的内容 | 通过条件 |
| --- | --- | --- |
| TDengine 环境 | 集群、taosExplorer 和 taosX 已运行，至少一个 Xnode 在线。 | 可登录 taosExplorer，在 taosExplorer 的“数据浏览器”或 taos CLI 中执行 `SHOW XNODES;` 可见在线节点。 |
| 执行位置 | 直连时使用 taosX 主机；代理模式先完成 [Agent 部署与维护](../../07-deployment-and-security/03-agent-deployment.md)。 | 能确定实际读取主机，代理模式下所选代理在线。 |
| Kafka 地址 | 同一集群的一组 Broker 主机与端口，以及它们公告的地址。 | 从实际读取主机能解析并访问初始 Broker 和集群返回的 Broker 地址。 |
| 主题与权限 | 专用测试主题、读取权限和消费组所需权限；发送测试消息还需主题写入权限。 | Kafka 管理员确认对象存在、可读，生产者能够发送。 |
| 认证与加密 | SASL 机制及对应身份；需要 TLS 时准备 CA 和按需使用的客户端证书、私钥。 | 材料与 Broker 配置一致，采集进程可以使用，不能靠关闭认证绕过检查。 |
| 消费组 | 新的专用消费组，不能未经确认加入生产组。 | 不与现有业务消费者意外分摊分区，记录实际保存的组名。 |
| 目标模型 | 测试库、超级表、目标写入权限，以及策略需要的建表权限。 | 可以查询表结构，任务身份有所需权限。 |

:::note

通用端口方向与检查方法见 [安装与部署前检查](../../07-deployment-and-security/01-preflight-and-installation.md)。TCP 连通只是网络检查，不证明 Kafka 认证和主题授权成功。

:::

<Link id="kafka-test-environment" />

<!-- autocorrect-disable -->

### 1.1 用 Docker 准备测试 Kafka（可选） {#用-docker-准备测试-kafka可选}

<!-- autocorrect-enable -->

<KafkaTestEnvironment />

### 1.2 准备目标库和超级表 {#准备目标库和超级表}

<KafkaTargetPreparation />

:::tip

下面使用主题和数据库 `taosx_quickstart`。如果改用现有 Kafka 或其他目标库，统一替换配置、发送命令和查询，不要只修改其中一处。要在图形界面中准备目标对象时，按 [创建目标库和超级表](../03-processing-and-modeling/04-modeling-and-mapping.md#create-target-in-ui) 操作；两种准备方式任选其一。

:::

## 2. 创建任务并完成最小接入 {#创建任务并完成最小接入}

### 2.1 新增数据源 {#新增数据源}

在 **数据写入** 页面点击 **创建新任务**。

![数据写入页面的创建新任务按钮](../../assets/create-task-v34312.webp)

名称填写 `quickstart_kafka`，类型选择 **Kafka**，目标数据库选择 `taosx_quickstart`。直接读取时不选代理；需要代理时选择已通过前置检查的 taosX-Agent。

![Kafka 任务 quickstart_kafka 及目标数据库 taosx_quickstart 的完成态配置](../../assets/kafka-basic-v34312.webp)

### 2.2 连接 Kafka {#连接-kafka}

在 **bootstrap-server** 字段中填写 `主机:端口`。taosX 与上述 Docker 环境位于同一台主机时，填写 `localhost:19092`；多 Broker 用英文逗号分隔，例如 `broker1:9092,broker2:9092`，必须属于同一集群。不要在该字段填写完整 DSN。

![Kafka 任务 quickstart_kafka 的 bootstrap-server 配置及连通性结果](../../assets/kafka-connection-verified-v34312.webp)

隔离 Docker 环境不启用 SASL/SSL；接入已有 Kafka 时，按 [认证与证书](#认证与证书) 准备，不要为了照搬练习关闭生产认证。

### 2.3 配置采集 {#配置采集}

1. 主题填写 `taosx_quickstart`，客户端 ID 填写便于识别的名称，例如 `quickstart_client_01`。
2. 消费者组 ID 填写新的专用名称，例如 `quickstart_kafka_01`。显式输入的 Client ID 和组名原样保存；客户端自动生成的初始建议值可以修改，当前入口没有追加任务 ID 的开关。排查时仍要核对保存值，不要根据客户端 ID 推断消费组。
3. **Offset** 显式选择 `Earliest`；超时时间显式设为 `0 ms`，用于持续等待消息；字符编码选择 `UTF_8`。
4. 点击 **检查连通性**，应提示数据源可用。失败时先按本页的故障排查，不要继续提交。

![Kafka 已填写采集配置及连通性成功提示](../../assets/kafka-collection-verified-v34312.webp)

<Link id="kafka-parse-map" />

### 2.4 解析和映射测试消息 {#解析和映射测试消息}

展开 **Payload 转换**，在消息体输入框中填入以下 JSON；也可按 [Kafka 文件样例](../03-processing-and-modeling/01-samples-and-preview.md#kafka-sample-file) 上传逐行 JSON 文件，或在主题中已有获准样例时点击 **从服务器检索**。先用一条样例，避免误把预览范围当作正式消费范围。

```json
{"device":"d001","ts":1795132800000,"temperature":23.5}
```

![Kafka 温度消息样例 JSON 解析及规则块配置](../../assets/kafka-payload-v34312.webp)

1. 在 **解析** 中选择 `json`，点击该阶段的预览图标。应识别出一行，包含 `device`、`ts`、`temperature`；确认 `ts`、温度为数值，设备为字符串。无列或出现乱码时先修正消息体和编码，不继续配置目标。
2. 在 **规则块** 中保留一条规则，**匹配表达式** 保持 `true`。本例所有消息结构相同；主题有多种结构时，按下节分别配置匹配条件。
3. 本例不增加 **从列中提取或拆分** 和 **过滤**。实际需要时再按 [提取、拆分、过滤与转换](../03-processing-and-modeling/03-extract-filter-transform.md) 增加规则，并用应保留和应排除的样例分别预览。
4. 在 **映射** 中选择目标超级表 `temperatures`，子表模板填写 `t_{device}`。将源 `ts` 按毫秒映射到主时间戳列、源 `temperature` 映射到 `DOUBLE` 数据列、源 `device` 映射到标签。
5. 点击映射预览，应生成 `t_d001`，温度为 `23.5`、设备为 `d001`，时间与下文的毫秒值对应。出现空值或目标类型不符时，先回查前一阶段结果，不要用默认零值或当前时间替代。

上图使用同一温度样例完成 JSON 解析；下图展示其目标映射。先完成目标库选择和解析预览，超级表才可选。`ts` 显示为 `TIMESTAMP(ms)`，`temperature` 与 `device` 分别映射到同名列和标签：

![温度样例完成态映射 temperatures 子表模板及三项业务字段](../../assets/kafka-temperature-mapping-verified-v34312.webp)

![温度样例映射预览生成 t_d001 及对应时间温度和设备](../../assets/kafka-temperature-preview-verified-v34312.webp)

预览图的 `2026-11-20T08:00:00+08:00` 与 `2026-11-20T00:00:00Z` 是同一时刻。模板兼容写法和其他映射规则见 [最小映射与表达式](../03-processing-and-modeling/04-modeling-and-mapping.md#minimal-mapping)。

`1795132800000` 表示 `2026-11-20T00:00:00Z`。实际写入前确认该时刻在目标库保留期内；不在时，使用保留期内的毫秒值，并同步修改样例、发送命令和查询。时间文本的显示受客户端时区影响，不改变这个整数代表的时刻。

按第 3 节确认高级选项和异常策略，再点击 **提交**。回到任务列表查找 `quickstart_kafka`，确认已启动；未启动时启动原任务，不要重复创建。展开任务活动查看错误和执行说明。**填写预览样例不代表向 Kafka 发送消息。**

<KafkaFirstMessage />

## 3. 上线前逐项确认配置 {#上线前逐项确认配置}

### 3.1 认证与证书 {#认证与证书}

由 Kafka 管理员提供机制、身份及授权范围。SASL 负责身份认证，TLS 负责传输加密；使用 SASL 不代表连接已加密。

| 认证机制 | 界面填写内容 | 检查重点 |
| --- | --- | --- |
| `PLAIN` | 用户名、密码。 | 身份要有主题和消费组权限；生产传输保护按 Broker 要求配置。 |
| `SCRAM-SHA-256` | 用户名、密码。 | 与 Kafka 管理员配置的机制一致，不与其他 SCRAM 机制混用。 |
| `GSSAPI` | Kerberos 服务名、认证主体、可选初始化命令、密钥表文件。 | 采集环境还需要相应 Kerberos 客户端、域配置、DNS 和时间同步。 |

<details>
<summary>查看用户名密码认证的界面位置</summary>

![Kafka PLAIN 用户名密码配置](../../assets/kafka-plain-v34312.webp)

![Kafka SCRAM SHA256 用户名密码配置](../../assets/kafka-scram-v34312.webp)

</details>

GSSAPI 的四项材料分别是：

| 项 | 含义与提供方 |
| --- | --- |
| Kerberos 服务名 | Kafka 服务对应的 Kerberos 服务名，通常为 `kafka`，由 Kafka 管理员确认。 |
| Kerberos 认证主体 | 被授权访问 Kafka 的主体，不是 TDengine 用户；按管理员给出的完整名称填写。 |
| Kerberos 初始化命令 | 需要定制时才填写，由管理员审核；命令在实际读取环境执行。 |
| Kerberos 密钥表 | 与主体对应的 keytab，使用界面文件入口提供，按敏感文件管理。 |

![Kafka GSSAPI 四项配置的位置](../../assets/kafka-gssapi-v34312.webp)

先让 Kafka 管理员在实际读取主机验证同一身份可以消费专用测试主题，再测试 taosX。出现 `Server ... not found in Kerberos database` 时核对 Broker 公告主机名、DNS 与服务主体的对应关系；`krb5.conf` 中的反向解析策略由 Kerberos 管理员决定，不要把修改 `rdns` 当作所有环境的通用修复。

<Link id="gssapi-check" />

#### 3.1.1 用独立客户端核对 GSSAPI {#用独立客户端核对-gssapi}

这一步用于把 Kafka/Kerberos 环境问题与 taosX 配置问题分开。由管理员准备支持 GSSAPI 的 [kcat](https://github.com/edenhill/kcat) 和 Kerberos 客户端、受限权限的 keytab，以及专用测试主题和测试消费组；普通 kcat 安装包不一定有相同的认证能力。以下命令仅供获准测试使用，不要在生产消费组中试验；kcat 验证通过也不代表 taosX 已经入库。

<Tabs groupId="operating-system">
<TabItem value="linux" label="Linux">

在实际读取 Kafka 的 Linux taosX 或 taosX-Agent 主机执行。Kerberos 客户端尚未安装时，由主机管理员按发行版和软件源安装：Debian/Ubuntu 常用包为 `krb5-user`，RHEL 系列常用包为 `krb5-workstation`；不要只装在浏览器主机上。确认 `/etc/krb5.conf`、DNS、时间同步及运行身份对 keytab 的读取权限，禁止将 keytab 复制到普通共享目录。

下面假设测试主题已有一条脱敏消息。先替换变量为管理员给出的值，keytab 路径属于这台 Linux 主机，主体要包含实际 Realm：

```bash
kafka_broker='broker.example.com:9092'
kafka_topic='taosx_gssapi_test'
kafka_group='taosx_gssapi_check_01'
kafka_principal='taosx-reader@EXAMPLE.COM'
kafka_keytab='/etc/taos/credentials/taosx-reader.keytab'

kinit -t "$kafka_keytab" -k "$kafka_principal"
klist -s

kcat -b "$kafka_broker" -G "$kafka_group" "$kafka_topic" -c 1 \
  -X security.protocol=SASL_SSL \
  -X sasl.mechanism=GSSAPI \
  -X sasl.kerberos.service.name=kafka \
  -X sasl.kerberos.principal="$kafka_principal" \
  -X sasl.kerberos.keytab="$kafka_keytab" \
  -X ssl.ca.location=/etc/taos/credentials/kafka-ca.pem \
  -X auto.offset.reset=earliest \
  -X enable.auto.commit=false \
  -X allow.auto.create.topics=false
```

本例使用 `SASL_SSL`，CA 文件也要由管理员提供，并存在于实际执行主机。源监听仅提供 `SASL_PLAINTEXT` 时，由管理员确认是否允许无 TLS 的测试，再修改 `security.protocol` 并去掉 CA 项；不要为了照搬命令修改生产 Broker 的安全配置。服务名不是 `kafka` 时同步替换。kcat 的 `sasl.kerberos.*` 是该工具的配置名，不能直接当作 taosX 的 DSN 键。

`-G` 后是专用组名和主题，`-c 1` 表示收到一条消息后退出；无消息时可能持续等待，可用 `Ctrl+C` 停止。命令关闭自动提交和自动建主题，但仍会加入测试组并读取消息，要先获得相应授权。使用新测试组避免已有位点使 `earliest` 不生效；停止后不要直接把测试组改成生产组继续尝试。

</TabItem>
<TabItem value="windows" label="Windows">

在实际读取的 Windows taosX 或 taosX-Agent 主机，由管理员确认交付的 Kafka 客户端是否支持 GSSAPI，并使用与采集进程一致的身份、Kerberos 环境和文件权限验证。Linux 的 `/etc/krb5.conf`、密钥表路径和命令不能直接当作 Windows 配置。

在 WSL 中运行 Linux kcat 只验证 WSL 的网络和认证环境；它不能证明 Windows 服务中的 taosX 已有相同依赖。Windows GSSAPI 的依赖和初始化命令要先按实际发行包确认，不要因为表单有这个选项就认为部署已经完成。

</TabItem>
</Tabs>

Linux 示例先执行 `kinit`，再用 `klist -s` 检查当前票据缓存中是否有有效票据；后者退出码为 0 才通过这项预检，它通常不输出票据内容。`kinit` 会创建或更新票据，不是只读检查，应由管理员在获准环境、以实际采集身份和一致的 Kerberos 环境执行；需要隔离缓存时按主机安全规范配置，不要污染其他业务的票据。预检通过后，kcat 仍使用命令中显式给出的主体和 keytab 独立验证，不能把其中一个成功当成另一个也已通过。

收到一条消息后，确认主题和内容是否为测试样本，再用相同主体和材料配置 taosX，并按本页验收入库。失败时按以下顺序处理，不要反复更改目标模型：

| 现象 | 下一步 |
| --- | --- |
| 客户端提示不支持 GSSAPI | 核对 kcat/librdkafka 的构建能力及 Kerberos 依赖，先解决客户端环境。 |
| 主体或 keytab 认证失败 | 由 Kerberos 管理员核对主体、密钥表、文件权限和票据，不向工单附 keytab。 |
| 找不到 Kafka 服务主体 | 核对连接主机名、Broker 公告地址、服务名与 SPN 的对应关系；按域策略处理 DNS 和反向解析。 |
| Topic 或 Group 授权失败 | 由 Kafka 管理员核对测试主题及专用组权限；认证成功不代表已获消费授权。 |
| 无错误但一直等消息 | 确认测试主题实际有消息、测试组的位点和分区分配；无消息等待不能直接判断认证失败。 |

启用 SSL 时，按源端要求上传受信任 CA；双向 TLS 还需客户端证书与私钥。界面 **CA 密码** 所对应的 `ca_password` 实际用于客户端私钥口令，不是 CA 文件的通用解密密码；仅在源端要求配置私钥口令时填写。

Kafka 读取入口的 TLS 主机名校验限制及 GSSAPI 文件路径规则见 [DSN 与连接器参数](../../09-reference/03-dsn-and-parameters.md)。有严格端点身份校验要求时先确认交付方案，不以连接成功替代安全验收。

![Kafka SSL 证书和私钥配置入口](../../assets/kafka-ssl-v34312.webp)

上传入口、`taosx run` 的文件路径和远端主机目录不是同一概念。文件必须由实际读取环境按该入口的规则使用；不要把浏览器主机上的路径当成 Agent 路径，不要在工单中上传私钥或 keytab。敏感文件管理见 [TLS、DSN 与敏感文件](../../07-deployment-and-security/06-tls-and-secrets.md)。

<!-- autocorrect-disable -->

### 3.2 主题 客户端与消费位置 {#主题-客户端与消费位置}

<!-- autocorrect-enable -->

| 项 | 含义与配置要求 |
| --- | --- |
| 主题 | 可填写一个或多个主题，多个主题用逗号分隔；它们必须属于所配置的 Kafka 集群，并使用兼容的解析规则。 |
| Client ID | 标识 Kafka 客户端，便于源端识别和排查。**Client ID 相同，并不是实现分区负载均衡的条件。** |
| 消费者组 ID | 同组消费者分配订阅分区，通常不会各自得到全部消息；需要独立完整读取时使用不同组。显式填写专用组名，查询位点时用任务实际使用的完整组名；不要根据客户端 ID 或假定前缀推算。 |
| `Earliest` | 在需要初始或回退位置时，从仍保留的最早位置开始；不保证覆盖已提交的原组位点。 |
| `Latest` | 在需要初始或回退位置时，从最新位置开始；新组可能跳过创建前已有消息。 |
| 超时时间 | 无消息等待超时可结束采集；`0 ms` 表示持续等待。有限等待不代表“历史已经读完”，也不是目标连接超时。 |
| 获取数据等待 | 控制 Kafka 获取请求等待，与无消息退出超时不同。直接 DSN 的 `fetch_max_wait_time` 未设置时为 `500 ms`；显式设置时使用带单位的值，如 `100ms`，不要把界面取值和直接 DSN 的默认值混用。 |
| 字符编码 | 与实际消息体一致，可用 `UTF_8`、`GBK`、`GB18030`、`BIG5`。本节的示例显式选择 `UTF_8`，先用真实样例检查乱码。 |

界面的 Offset 提供 `Earliest` 和 `Latest`，不支持按时间选择起点。获取数据等待参数用直接 DSN 的 `fetch_max_wait_time` 配置，界面没有同名输入框。

界面的 Offset 初始值与直接 DSN 省略 `fallback_offset` 的行为不同，使用直接 DSN 时同样显式指定所需位置。修改 Offset 不代表重置 Kafka 已提交位点；不要靠删除生产组或改组名做未经审批的历史重放。

### 3.2.1 多实例分摊分区的验收示例 {#多实例分摊分区的验收示例}

假设专用测试主题有 **12 个分区**，部署方案已经要求三个采集实例加入同一个专用消费组，每个实例的 `read_concurrency=4`。三个实例最多创建 12 个读取消费者，由 Kafka 在同组内分配分区；Client ID 可使用不同的可识别名称，它不参与这项分摊。不要为了“高可用”另建三个不同消费组，那样每组都可能读取完整主题，目标会出现重复写入。

| 验收时点 | 操作与预期 |
| --- | --- |
| 三个实例稳定运行 | 用 Kafka 管理员工具查看实际组的分区分配，12 个分区都应有同组消费者；核对任务日志和目标数据，不能只看三个进程都在线。 |
| 停止其中一个实例 | 在获准测试中停止一个实例，等待再均衡；其分区应由同组存活实例接管，继续发送带唯一标识的测试消息并核对目标。 |
| 恢复该实例 | 观察再次分配和积压变化，按消息标识、业务主键和时间窗口检查缺失与重复，不承诺故障切换恰好一次。 |

如果主题只有 2 个分区，即使每个实例把读取并发设为 4，也不会得到 12 个可分配分区。`read_concurrency` 只限制本任务创建的读取实例数，同组其他消费者仍会参与分配；总并发超过分区数时，多出的消费者可能没有分区。测试要记录主题实际分区数、完整组名、分配结果和停止时刻，不能用相同 Client ID、目标行数增加或任务状态正常代替这些证据。

### 3.3 多种消息结构 {#多种消息结构}

一个主题内存在多种结构时，先统一完成消息体解析，再按结构添加规则块：

1. 为每种结构准备正常、缺字段和不匹配的脱敏样例。
2. 每块填写用于识别该结构的 **匹配表达式**；默认 `true` 表示直接匹配，不要不加检查就用于所有不同结构。
3. 在块内设置所需的提取、过滤及目标映射，逐块预览。块可增删，配置总量按 [约束与边界](#kafka-boundaries) 的字节上限控制，不按固定规则条数计算。
4. 向真实测试主题发送各类样例，核对每类的目标表、记录数和值；同时检查样例是否被多个规则意外处理。

下图为新建表单中的公共解析和单个规则块，底部为 **新增规则块** 入口；需要处理多种结构时，从该入口逐块添加并分别预览。

![Kafka 公共解析 单个规则块及新增规则块入口](../../assets/kafka-rules-legacy.webp)

文件输入见 [Kafka 文件样例](../03-processing-and-modeling/01-samples-and-preview.md#kafka-sample-file)，JSON 对象与数组见 [消息解析](../03-processing-and-modeling/02-parsing.md#parse)，拆分步骤见 [提取与拆分](../03-processing-and-modeling/03-extract-filter-transform.md#extract-split)，过滤条件见 [过滤记录](../03-processing-and-modeling/03-extract-filter-transform.md#filter)，模型与表达式见 [目标映射](../03-processing-and-modeling/04-modeling-and-mapping.md#minimal-mapping)。

### 3.4 高级选项与写入异常策略 {#高级选项与写入异常策略}

最小链路通过前不增加并发或批量。读取并发、批次、写入队列等按 [调优与资源控制](../../08-operations/05-tuning-and-resources.md) 在同负载下逐项调整，不要把其他连接器的默认值套到 Kafka 上。

![Kafka 高级选项中的批次 读写并发和健康监测设置](../../assets/kafka-advanced-v34312.webp)

新建界面的 **最大读取并发数** 初值为 `0`，由采集器确定；**批次大小** 为 `1000`。**写入并发数量** 是独立选项，不是 Kafka 分区数，也不是同一消费组中的消费者数量。首次配置时保留初值，记录每次变更前后的吞吐、延迟和源目标负载；健康阈值的实际判断和指标获取按运维章节核对，不要把它当成数据完整性保证。

使用直接 DSN 时，读取并发与批处理分别为 `read_concurrency`、`batch_size` 和 `batch_timeout`，参数的零值、单位、默认及环境覆盖规则集中见 [Kafka 读取参数](../../09-reference/03-dsn-and-parameters.md#kafka-read-options)。其中 `batch_timeout` 使用整数毫秒，不写 `500ms`；它不是 `timeout` 或 Broker 获取等待的别名。只调整当前入口中已经确认生效的项，不要把所有其他源可接受的共享键都套给 Kafka。

提交前展开 **异常处理策略**，检查“解析错误”（默认归档；可选归档、丢弃、报错），并逐项确认表不存在、时间戳空值、超长字段及目标连接异常的处理。归档是异常数据留存，不是自动重放；丢弃的数据不会因任务仍在运行而自动补回。完整定义及查看方法分别见 [写入错误与异常数据](../03-processing-and-modeling/05-write-errors.md) 和 [日志与性能](../../08-operations/03-logs-and-performance.md)。允许自动建表或扩列时，要先取得相应权限和模型变更许可。

Kafka 消息消费位置与目标异常策略要分别检查：归档或丢弃后的消息不能假定会由原任务自动重放。首次保留 `ts` 的毫秒语义，不要用“使用当前时间”掩盖源字段缺失；对每种消息结构分别预览后再保存。

<Link id="逐项选择异常动作" />
<Link id="缓存与归档的保留设置" />
<Link id="保存后怎样验收" />

## 4. 验收 {#验收}

在 taosExplorer 的“数据浏览器”或 taos CLI 中执行：

```sql
SELECT ts, temperature, device FROM taosx_quickstart.t_d001
WHERE ts = 1795132800000;
```

预期返回一行，温度为 `23.5`、设备标签为 `d001`。无表或无记录时，先按下一节分层检查，不要用任务状态代替入库结论。

<KafkaSecondMessage />

使用现有 Kafka 时，用原生产者发送第二条样例。然后在 taosExplorer 的“数据浏览器”或 taos CLI 中执行：

```sql
SELECT ts, temperature, device FROM taosx_quickstart.t_d001
WHERE ts IN (1795132800000, 1795132801000)
ORDER BY ts;
```

预期返回两行，温度依次为 `23.5`、`24.5`，设备标签都是 `d001`。同主键重复写入不一定增加目标唯一行数；读取消息数、累计写入数和唯一行数不是同一口径。

生产环境的小范围验收还要覆盖实际多个分区、每种消息结构、迟到数据和所需认证。按 [Kafka 消费组位置与 Lag](../../08-operations/03-logs-and-performance.md#kafka-consumer-group) 的只读命令查看各分区已提交位置、日志末尾位置及组成员；Lag 持续增长时结合日志和指标定位读取、处理或写入积压，仅确认 Lag 为零还不够，还要确认数据是否都已正确落库。

## 5. 故障排查 {#故障排查}

| 现象 | 检查顺序与下一步 |
| --- | --- |
| 连接检查失败 | 在实际 taosX 或代理主机核对初始地址、端口和认证；检查源端是否记录拒绝，不只从浏览器主机测端口。 |
| 初始连接成功后持续连接失败 | 检查 Kafka 公告的全部 Broker 地址、DNS、证书主机名及网络路径；修改初始地址不能解决不可达的公告地址。 |
| SASL 或 Kerberos 认证失败 | 核对机制、源端主体、主题与组权限；GSSAPI 再查密钥表、服务名、域配置和时间，不要重建 TDengine 用户来代替源认证。 |
| 有预览但没有目标记录 | 确认消息实际发送到所订阅主题，再查实际消费组的分区分配、Offset 及各结构的匹配和过滤规则。 |
| 仅部分消息入库 | 检查同组其他消费者、各结构匹配与过滤结果，按分区和样例查目标；不能只扩大并发。 |
| 只能收到新消息 | 核对实际组已有位点及源保留期；先制定重放范围和目标去重规则，不直接重置生产位置。 |

其他任务、写入和运行问题见 [按症状排障](../../08-operations/06-troubleshooting.md)。

## 6. 停止与恢复 {#停止与恢复}

在列表停止原任务，记录实际消费组、主题、目标表、最后验收时间和分区位置。需要维护时保留原任务配置，消息应仍在 Kafka 保留期内；不要用复制任务、换组或删除缓存代替恢复。

停机期间发送一条带新时间戳的消息，确认目标尚未新增该记录；随后启动原任务并查询目标，确认停机期间的消息已被补读，再核对完整停机窗口。位点提交与目标确认之间中断可能导致重读；源消息已经过期时不能依赖 taosX 补齐。计划启停、断点和补读按 [重启、断点与存储转发](../../08-operations/04-restart-and-recovery.md) 单独验收。

下图展示恢复采集并补读第三条消息后的查询结果：`d001` 的温度依次为 `23.5`、`24.5`、`25.5`，毫秒时间戳相邻增加 `1000`。图中的三行包含停机期间发送的第三条；第 4 节只发前两条时，应得到两行。

![原 Kafka 任务恢复后补读第三条温度消息的实际查询结果](../../assets/kafka-target-three-rows-verified-v34312.webp)

<Link id="kafka-boundaries" />

## 7. 限制 {#限制}

配置和维护任务时，要先确认以下约束。配置被接受、预览成功或任务正在运行，都不能替代目标数据验收。

| 操作或配置 | 边界与用户操作 |
| --- | --- |
| 选择目标超级表 | 先选择目标数据库，填写消息样例并执行解析预览。解析成功前，超级表选择和后续处理控件可能处于禁用状态；先检查解析结果，不要重复创建目标表。 |
| 上传 JSON 消息样例 | 需要替换时先点击 **清空**，再按 [Kafka 文件样例](../03-processing-and-modeling/01-samples-and-preview.md#kafka-sample-file) 上传并执行解析预览；文件组织方式和追加行为在那里统一说明。 |
| 获取与预览样例 | 界面示例数据行数上限初值为 `5`，最高为 `100`，这不是正式任务的消费条数上限。服务器检索、手工输入和文件上传都只用于配置和预览；预览不向目标库写入数据，也不替代正式消费验收。 |
| 增加规则或样例 | 限制按序列化后的配置字节数计算，不能换算成固定规则条数。任务解析配置上限为 `960 KiB`（`983040` 字节）；这个配置还包含界面保存的样例及预览设置。派生作业配置另有 `1 MiB`（`1048576` 字节）总量限制。达到上限时精简非必要样例和重复配置；需要拆分任务时重新确认消费组和读取范围，以免意外分摊消息或重复写入。 |
| 提高读取并发 | 正数 `read_concurrency` 不超过订阅主题的分区总数，`0` 或省略时由采集器按分区总数确定。一个分区不能靠提高该值获得多个并行读取实例；写入并发是另一项设置。 |
| 使用 Offset 与消费组 | 当前界面只有 `Earliest`、`Latest`，没有 `ByTime` 控件。修改回退位置不重置已有组位点；同组消费者会参与分区分配。具体含义见 [主题 客户端与消费位置](#主题-客户端与消费位置)。 |
| 判断是否追平 | 位点默认每 `5000 ms` 自动提交，实际配置可以覆盖这个间隔。短暂出现“目标已有记录、已提交位点尚未推进”时，等待提交后复查；Lag 为零仍要核对目标表、时间和值。归档或丢弃后的消息也不能假定会自动重放。 |
| 配置认证 | 当前界面列出 `PLAIN`、`SCRAM-SHA-256`、`GSSAPI`；直接 DSN 接受机制字符串，不代表当前界面提供这个选项。GSSAPI 初始化会在实际读取环境通过 `bash -c` 执行命令，要确认运行身份能使用所需的 bash、Kerberos 客户端和文件。TLS 端点校验及私钥口令的实现限制见 [连接器参数](../../09-reference/03-dsn-and-parameters.md#kafka-read-options)，不要用无认证的练习代替认证验收。 |

本页是 Kafka 接入操作指南。连接与消费参数的类型、直接 DSN 默认值、单位及生效条件集中在 [连接器参数](../../09-reference/03-dsn-and-parameters.md#kafka-read-options) 中。不要把界面名称直接当作 DSN 参数名；通用解析、映射和写入设置仍按各自章节配置。

本节的示例只覆盖单节点、无认证、单主题和一种 JSON 结构。生产上线前，要按实际拓扑、认证方式、分区和消息结构完成接入验收，并验证所需的高可用及恢复场景。

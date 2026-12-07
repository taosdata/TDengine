---
slug: /data-ingest-and-delivery/data-ingestion/messages/mqtt/
title: "MQTT"
description: "MQTT"
sidebar_label: MQTT
---

import Link from '@docusaurus/Link';

import Tabs from '@theme/Tabs';
import TabItem from '@theme/TabItem';

<!-- markdownlint-configure-file {"MD051": {"ignored_pattern": "^等待队列与文件用途$"}} -->

# MQTT {#mqtt}

:::info

MQTT 接入从 Broker 读取消息并写入 TDengine。本页以 JSON 负载为例，说明连接、解析、映射和入库验收。Sparkplug B 的二进制负载应使用 [Sparkplug B](04-sparkplug-b.md)，不能当 JSON 解码。

:::

操作入口：taosExplorer → 数据写入 → MQTT；SQL 在 taosExplorer 的“数据浏览器”或 taos CLI 中执行。

## 1. 前置条件 {#前置条件}

| 项目 | 前置条件 | 验证位置 |
| --- | --- | --- |
| Broker | 实际主机、端口、`3.1.1` 或 `5.0` 协议、允许的主题与 QoS | 实际读取主机为 taosX 或所选 taosX-Agent，不要只从浏览器测试。 |
| 认证与 TLS | 订阅身份、CA；双向认证另需客户端证书和私钥 | 源端管理员批准对应订阅 ACL，核对证书主机名和有效期。 |
| 测试消息 | 允许发布的独立主题及两条可辨认 JSON | 如 `taosx/test/temperature`，不要向生产设备控制主题发布。 |
| 客户端身份 | 采集与测试发布分别使用唯一 Client ID | 不与其他客户端复用，记录界面实际生成的标识。 |
| 目标集群 | 独立库、超级表及建表/写入权限 | 有权限的 TDengine TSDB 管理员准备，实际写入使用获准身份。 |

本页读取外部 Broker。客户端连接 TDengine Bnode 的 MQTT 订阅是另一项功能，不能直接套用本页的 QoS、认证和保留保证。如果 Broker 为 Bnode，要另按其文档核对支持范围。

由有权限的 TDengine TSDB 管理员在 taosExplorer 的“数据浏览器”或 taos CLI 中创建测试对象；同名对象已存在时换名，不覆盖业务库：

```sql
CREATE DATABASE mqtt_demo PRECISION 'ms';
CREATE STABLE mqtt_demo.temperatures (ts TIMESTAMP, temperature DOUBLE)
TAGS (device VARCHAR(32));
```

## 2. 最小配置 {#最小配置}

1. 在数据写入页面点击 **新增数据源**，名称填写 `mqtt_temperature_demo`，类型选择 **MQTT**，目标数据库选择 `mqtt_demo`，按实际部署选择代理，再填写 Broker 主机与端口。已有同名任务时另取可辨认名称，后续按该名称查找任务。
2. 协议选择与服务端匹配的 `3.1.1` 或 `5.0`，填写独立客户端 ID，按生产要求配置用户、密码及 TLS 校验。单向认证准备 CA，双向认证还需客户端证书和私钥。
3. 订阅填写 `taosx/test/temperature::0`，这里 `::0` 是该主题的 QoS；先订阅一个精确主题，不使用覆盖全部业务的通配符。消息压缩与编码与生产者保持一致。
4. 填写样例 `{"device":"d001","ts":1795132800000,"temperature":23.5}`，选择 JSON 解析。不加过滤，超级表选 `temperatures`、子表模板 `t_{device}`，时间按毫秒，温度为数值，设备为标签。
5. 连通性与预览确认后提交、启动任务，再由已获授权的发布客户端向实际主题发送样例。

`1795132800000` 为 `2026-11-20T00:00:00Z`。要换成保留期内的时间时，同步修改实际消息和下方查询。

### 2.1 逐项配置连接与订阅 {#逐项配置连接与订阅}

在 **Broker 地址** 中分别填写 MQTT 地址和端口；需要多个入口时点击 **新增 Broker**。地址属于实际读取主机可访问的网络，不填写浏览器专用地址或完整 DSN。

![MQTT Broker 地址和端口的独立输入位置](../../assets/mqtt-brokers-v34312.webp)

展开 **连接配置**，确认协议、客户端 ID、保活时间和清除会话。下图为新建表单，协议为 `3.1.1`、保活时间为 `60` 秒，清除会话开启；已有任务以实际保存值为准。保活不是采样周期，也不是历史补读时长。客户端 ID 必须在相同 Broker 上唯一，不要根据其他版本的前缀规则推算实际 ID。

![MQTT 协议 客户端 ID 保活时间与清除会话](../../assets/mqtt-connection-v34312.webp)

展开 **认证配置**，填写 Broker 用户和密码，按源端要求选择 TLS 模式。下图未配置 TLS，不是生产环境的安全推荐；需要 TLS 时按管理员提供的 CA 和客户端身份材料配置后再检查连通性。

![MQTT 用户 密码和 TLS 模式的配置位置](../../assets/mqtt-auth-v34312.webp)

<details>
<summary>查看单向与双向 TLS 校验的材料入口</summary>

选择 **单向校验** 后提供受信任 CA，用于校验服务端证书。选择 **双向校验** 时，还需提供客户端证书及匹配私钥。用户名密码与证书属于不同认证材料，按源端策略配套填写。

![MQTT 单向 TLS 校验的 CA 上传入口](../../assets/mqtt-server-tls-v34312.webp)

![MQTT 双向 TLS 校验的 CA 客户端证书与私钥入口](../../assets/mqtt-mutual-tls-v34312.webp)

</details>

:::note

**TLS 校验** 选择 **不开启** 时，客户端先尝试 TCP，失败后尝试不校验服务端证书的 TLS，不要把这个选项理解成“始终使用明文”或“已严格校验证书”。生产 TLS 连接显式提供受信任 CA。直接使用 DSN 时的连接与证书条件见 [MQTT 读取参数](../../09-reference/03-dsn-and-parameters.md#mqtt-read-options)。

:::

展开 **采集配置**，先填写一个精确主题和它的 QoS，再按消息生产方式选择压缩与编码。不要同时增加共享订阅、主题提取和过滤，避免首次失败时无法区分原因。

![MQTT 订阅主题 QoS 主题解析 压缩与字符编码](../../assets/mqtt-collection-v34312.webp)

### 2.2 完成消息解析与目标映射 {#完成消息解析与目标映射}

本节继续使用前文 `mqtt_demo.temperatures` 与温度 JSON。

<Link id="取得并解析样例" />
<Link id="按需提取拆分和过滤" />
<Link id="映射到目标并检查结果" />

1. 在 **Payload 转换** 中选择 `json` 并预览，确认 `device` 为字符串，`ts`、`temperature` 为数值。页面有规则块时，单一结构保留一块，匹配表达式为 `true`；本例不加提取、拆分或过滤。
2. 在已选目标库中选择 `temperatures`，子表模板填 `t_{device}`；源 `ts` 按毫秒映射为主时间戳，`temperature` 映射为 `DOUBLE` 数据列，`device` 映射为标签。
3. 映射预览应生成 `t_d001`、温度 `23.5`、标签 `d001`，时间与样例一致。出现空值或类型错误时先修正规则；预览不会发布消息或写入目标，提交并启动后再发送真实消息验收。

样例输入方式见 [样例与预览](../03-processing-and-modeling/01-samples-and-preview.md)，需要扩展规则时再查 [提取、拆分、过滤与转换](../03-processing-and-modeling/03-extract-filter-transform.md) 和 [目标映射](../03-processing-and-modeling/04-modeling-and-mapping.md#minimal-mapping)。

### 2.3 JSON 深度与数组边界 {#json-depth-and-arrays}

解析全部字段并配置 `depth` 时，JSON 解析器会按指定深度递归展开嵌套对象，并使用下划线连接字段名。例如，`depth` 设置为 `10` 时，以下数据可以解析为 1 行，并生成值为 `42` 的 `payload_device_sensor_value` 字段：

```json
{"payload":{"device":{"sensor":{"value":42}}}}
```

对象中的数组会作为该字段的值保留，不会继续展开数组内的对象。例如：

```json
{"payload":{"device":{"id":7},"items":[{"reading":{"value":42}}]}}
```

以上数据可以解析为 1 行，生成值为 `7` 的 `payload_device_id` 字段；`payload_items` 字段的值为 `[{"reading":{"value":42}}]`，不会生成 `payload_items_reading_value` 字段。

JSONArray 的非空元素必须是 JSONObject，`null` 元素会被跳过。例如，以下数据可以解析为 2 行，`payload_device_id` 字段的值分别为 `7` 和 `8`：

```json
[{"payload":{"device":{"id":7}}},null,{"payload":{"device":{"id":8}}}]
```

JSONArray 中混入标量时无法解析。例如，以下数据会返回 `UnsupportedJsonValue(5)` 错误：

```json
[{"id":1},5]
```

## 3. 会话与主题配置 {#会话与主题配置}

| 设置 | 需要确认的含义 |
| --- | --- |
| Client ID | 界面可能添加前缀或任务标识，记录实际 ID；冲突可能导致连接被其他客户端顶掉。 |
| Clean Session | 影响会话保留，不能只改这个开关就承诺停机期间所有消息都能补回；还要看 Broker 持久化、QoS 等条件。 |
| 订阅 QoS | 是订阅交付条件，不是端到端写库无重复保证。 |
| 主题解析 | 可把主题各层提取为字段，与消息体字段分别检查；`_` 表示忽略该层。 |
| 压缩与字符编码 | 设置错误可能导致解析失败或乱码，先用一条真实消息验证。 |

MQTT 5.0 关闭清除会话时，客户端请求的会话过期时间为 60 秒，还要核对 Broker 接受的实际值和持久化策略。它不是任意时长的停机补读保证。恢复演练时记录断开与重连时刻、Client ID、服务端会话状态，并用可辨认的消息核对缺口和重复。

### 3.1 MQTT 5 属性与共享订阅 {#mqtt-5-属性与共享订阅}

协议为 `5.0` 时，**连接用户属性** 随连接发送，**订阅用户属性** 随订阅发送，都是 Broker 解释的键值属性，不是入库列，也不保证通用 Broker 都支持相同的业务含义。DSN 分别使用 `connect_user_properties` 和 `subscribe_user_properties`，键值格式如 `key1=value1,key2=value2`；凭据类属性要脱敏，不要在截图里展示。

![MQTT 5 连接用户属性的输入位置](../../assets/mqtt-v5-connection-v34312.webp)

![MQTT 5 订阅属性及特定 Broker 初始位置入口](../../assets/mqtt-v5-collection-v34312.webp)

订阅格式为 `主题::QoS`，QoS 可为 `0`、`1`、`2`，最终行为由 Broker 能力和授权决定。共享订阅示例为 `$share/taosx_demo/taosx/test/temperature::0`：`$share` 是固定前缀，`taosx_demo` 为组名，后面为实际主题。共享订阅会在同组客户端之间分发消息，不会让每个任务都拿到全量数据。使用前确认 Broker、协议和业务意图，不要直接用于需要完整复制的测试。

订阅初始位置是特定 Broker（如 Bnode）提供的语义，不是普通 MQTT Broker 的 Kafka 式消费位点，不能对所有服务器设置后承诺重放。

### 3.2 主题层级解析 {#主题层级解析}

假设订阅 `plant/+/temperature::0`，主题解析规则为 `_/device/_`，实际消息主题 `plant/d001/temperature` 会提取 `device=d001`。`_` 忽略对应层级，不是通配符；订阅中的 `+` 才用于匹配单层主题。消息体字段与主题变量同名时，先查看真实预览，不要未经核对就依赖某一方覆盖。

压缩按生产者选择 `none`、`gzip`、`snappy`、`lz4` 或 `zstd`；编码支持 `UTF_8`、`GBK`、`GB18030`、`BIG5`。先用一条真实消息检查解压、解码和 JSON 结构，再配置共享的 [解析（JSON、Regex、UDT）](../03-processing-and-modeling/02-parsing.md)、[提取、拆分、过滤与转换](../03-processing-and-modeling/03-extract-filter-transform.md) 和 [目标表建模与字段映射](../03-processing-and-modeling/04-modeling-and-mapping.md)。

需要根据消息中的指标名生成宽表列时，按 [动态列名与宽表映射](../03-processing-and-modeling/04-modeling-and-mapping.md#动态列名与宽表映射) 配置和验收；本页最小温度练习保持固定 `temperature` 列，不同时启用动态模型。

### 3.3 消息级采集时间 {#mqtt-message-timestamp}

按 [v3.4.4.2 发布记录](../../../17-release-history/01-notes/3.4.4.2.md)，MQTT 5.0 发布消息可携带唯一的 `Timestamp` 用户属性，提供东八区（UTC+8）采集时间。属性名区分大小写，值按 `yyyy-MM-dd HH:mm:ss:SSS` 解析，例如 `2026-10-20 13:46:30:103`；解析结果作为源数据的 `ts`，映射选用该字段作为主时间列时才写入目标。

该属性属于每条发布消息，不能用 **连接用户属性** 或 **订阅用户属性** 代替。属性缺失、值非法或超出纳秒时间戳范围、同一消息出现多个 `Timestamp` 时，回退到消息接收时间；MQTT 3.1.1 仍使用接收时间。旧版本是否包含该项变更，须按实际交付版本确认。

## 4. 发布本例测试消息 {#发布本例测试消息}

先确认任务已建立订阅，再发送。以下命令要求发布主机已安装 Mosquitto 命令行客户端且 `mosquitto_pub` 可用，只用于管理员批准的、允许无认证明文访问的隔离 Broker。示例主机 `127.0.0.1` 表示发布进程所在主机；Broker 在其他主机时替换为实际地址。生产 Broker 按管理员要求配置 TLS 和身份，不要为了执行示例关闭认证。

<Tabs groupId="operating-system">
<TabItem value="linux" label="Linux">

在发布主机的 Linux Bash 中执行：

```bash
set -e
broker_host=127.0.0.1
mosquitto_pub -h "$broker_host" -p 1883 -V mqttv311 \
  -t 'taosx/test/temperature' -q 0 \
  -m '{"device":"d001","ts":1795132800000,"temperature":23.5}'
mosquitto_pub -h "$broker_host" -p 1883 -V mqttv311 \
  -t 'taosx/test/temperature' -q 0 \
  -m '{"device":"d001","ts":1795132801000,"temperature":24.5}'
```

</TabItem>
<TabItem value="windows" label="Windows">

在发布主机的 Windows PowerShell 中执行：

```powershell
$brokerHost = '127.0.0.1'
$firstMessage = '{"device":"d001","ts":1795132800000,"temperature":23.5}'
$secondMessage = '{"device":"d001","ts":1795132801000,"temperature":24.5}'
$firstMessage | mosquitto_pub -h $brokerHost -p 1883 -V mqttv311 -t 'taosx/test/temperature' -q 0 -s
if ($LASTEXITCODE -ne 0) { throw '第一条消息发布失败。' }
$secondMessage | mosquitto_pub -h $brokerHost -p 1883 -V mqttv311 -t 'taosx/test/temperature' -q 0 -s
if ($LASTEXITCODE -ne 0) { throw '第二条消息发布失败。' }
```

`-s` 从标准输入读取消息，避免 PowerShell 对 JSON 内引号的原生命令参数处理差异。本例内容都是 ASCII。

</TabItem>
</Tabs>

Windows 和 Linux 命令中 `-p` 为 Broker 端口，`-V mqttv311` 是测试发布客户端协议，`-t` 为主题，`-q 0` 为发布 QoS；任务使用 MQTT 5 时，不要求所有发布客户端也使用同版协议，是否允许由 Broker 决定。端口或主题不同则同步修改任务和发布命令。

## 5. 高级选项与写入异常策略 {#高级选项与写入异常策略}

提交前展开 **高级选项**，分别记录批次、写入并发和健康监测配置；不要把批次大小当作 MQTT QoS 或 Broker 消息保留设置。

![MQTT 高级选项中的等待队列 批处理 实时缓存与原始留存](../../assets/mqtt-advanced-v34312.webp)

| 配置 | 新建表单初值 |
| --- | --- |
| 处理中批次上限 | `100` 批，至少为 `1`。 |
| 批次大小 | `1000` 条消息。 |
| 批次延时 | `500` 毫秒。 |
| 写入并发与健康监测 | 记录本任务表单值；已有任务以实际保存值为准。 |

批次发送时机、并发及调参验收见 [消息批处理](../../08-operations/05-tuning-and-resources.md#message-batch-settings)，健康字段见 [健康监测配置](../../08-operations/02-health-and-no-data.md#健康监测配置)。

### 5.1 等待队列与文件用途 {#等待队列与文件用途}

| MQTT 专有设置 | 配置与生效条件 | 操作检查 |
| --- | --- | --- |
| 消息等待队列大小 | 新建表单为 `50000` 条消息；尚未开启实时缓存时，队列满会丢弃新到的消息。 | 不要把 `0` 当作不限容量，也不靠减少队列清理积压。比较接收、丢弃及写入计数的变化，并核对目标样例。 |
| 缓存实时数据 | 默认关闭；开启后才使用 **缓存数据存储目录** 保存待处理数据。 | 先确认实际采集主机上的目录、服务账户权限、空间和中断预算。恢复依赖缓存仍可读、目标仍可写，不要自行移动在线文件。 |
| 保存原始数据 | 默认关闭；开启后配置 **最大保留天数** 和 **原始数据存储目录**。 | 用一条获准消息确认文件持续更新；关闭并重启任务后检查不再新增。留存文件可能包含业务数据，按授权保管。 |

源端会话、采集端实时缓存、taosX-Agent 存储转发和下面的目标写入缓存是不同机制。原始消息留存用于复核输入，不是自动补写队列；等待队列和原始留存各自也可能丢弃数据。即使选择缓存，也不能保证 QoS 0 消息、从未接收的数据或已被清理的文件可以恢复。目录查询、容量估算及 MQTT 留存参数的逐项方法见 [原始数据留存](../../08-operations/05-tuning-and-resources.md#配置查看与清理原始数据留存)。

上述默认值按新建界面说明。使用命令行时，保活时间、读取批次等待等参数有自己的默认值和单位，按 [MQTT 读取参数](../../09-reference/03-dsn-and-parameters.md#mqtt-read-options) 配置。服务任务的实时磁盘缓存依赖任务上下文；独立运行 `taosx run` 时，相同的 DSN 开关不能说明有磁盘恢复能力。

<Link id="逐项选择异常动作" />
<Link id="缓存与归档的保留设置" />
<Link id="保存后怎样验收" />

目标异常动作、默认值及缓存和归档配置见 [写入异常](../03-processing-and-modeling/05-write-errors.md#按错误选择写入异常策略)。归档获取方法见 [日志与性能](../../08-operations/03-logs-and-performance.md)，会话与中断恢复见 [重启、断点与存储转发](../../08-operations/04-restart-and-recovery.md)。

## 6. 验收 {#验收}

在 taosExplorer 的“数据浏览器”或 taos CLI 中执行：

```sql
SELECT ts, temperature, device FROM mqtt_demo.t_d001
WHERE ts = 1795132800000;
```

应查到 `23.5` 和 `d001`。再发送新时间戳数据确认持续写入。Broker 显示客户端在线、发布客户端报告成功，都不能代替目标表查询。

使用上面的两条消息时，继续查询 `WHERE ts IN (1795132800000, 1795132801000) ORDER BY ts`，预期值分别为 `23.5`、`24.5`。如果替换了保留期内的时间戳，样例、实际消息和查询条件要同步修改。

## 7. 故障排查 {#故障排查}

| 现象 | 检查与处理 |
| --- | --- |
| 反复连接断开 | 检查实际 Client ID 冲突和 Keep Alive 配置。 |
| 在线但无消息 | 确认订阅主题、发布主题、ACL 和共享订阅分配；检查消息是否只在订阅建立之前发送过。 |
| 解析失败 | 检查负载是否 JSON、是否压缩、字符编码及字段名。 |

其他任务、写入和运行问题见 [按症状排障](../../08-operations/06-troubleshooting.md)。

## 8. 停止与恢复 {#停止与恢复}

停止原任务，保留实际 Client ID、会话设置和映射。重新启动后用新消息核对结果；历史补读取决于 Broker 会话及保留能力，不按 Kafka 消费组的方式处理。需要代理链路缓存时，另见 [重启、断点与存储转发](../../08-operations/04-restart-and-recovery.md)，它不保护尚未采集到的数据。

## 9. 限制 {#限制}

不支持 MQTT 3.1 legacy 协议。保留消息、持久会话、共享订阅和 QoS 要分别测试，不能靠一次普通发布测试推断。不要为了连接成功关闭生产 TLS 校验。

本页的会话与留存配置不能作为完整 Broker 或目标数据库备份；其保护范围见 [等待队列与文件用途](#等待队列与文件用途)。

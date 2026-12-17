---
slug: /data-ingest-and-delivery/data-ingestion/messages/sparkplug-b/
title: "Sparkplug B"
description: "Sparkplug B"
sidebar_label: Sparkplug B
---

import Link from '@docusaurus/Link';

# Sparkplug B {#sparkplug-b}

:::info

Sparkplug B 接入在 MQTT 之上按协议解码节点、设备和 metric 数据，再写入 TDengine。普通 MQTT JSON 样例不能代替源端信息，缺少 Birth 时不能靠猜测把 alias 当成业务名称。

:::

操作入口：taosExplorer → 数据写入 → SparkplugB。

Sparkplug B 运行在 MQTT 之上，但负载按协议定义的格式编码，并包含节点、设备和 metric 信息。它归入消息队列接入，工业场景可从本页进入。普通 MQTT JSON 教程不能替代本页的 Birth 和别名检查。

## 1. 准备一个设备 {#准备一个设备}

由源端管理员提供 Broker、认证、Group ID、一个节点及设备标识、消息类型和可观测的 metric。确认 taosX 或 Agent 主机能连接 Broker，并有所需的订阅权限。由有权限的 TDengine TSDB 管理员准备独立测试库，记录目标库名称。

| 项目 | 前置条件 |
| --- | --- |
| 源系统 | 已有按 Sparkplug B 规范发布的节点/设备，知道实际 Group、节点和设备 ID；普通 MQTT JSON 生产者不能直接代替。 |
| 执行主机 | taosX 或所选 taosX-Agent 能访问实际 Broker，证书和私钥由执行身份读取。 |
| 权限 | 订阅所选消息类型；仅启用 REBIRTH 时另需相应发布权限和源端操作授权。 |
| 模型 | 确定时间、metric 名称、数据类型、设备粒度和目标建表范围；自动模板建表要有目标结构权限。 |
| 验收 | 有一个可安全改变的测试 metric，源端管理员可提供 Birth 及后续数据消息作为对照。 |

## 2. 配置并启动 {#配置并启动}

1. 新增 SparkplugB 数据源，选择测试目标库和实际使用的代理。填写 Brokers、协议、唯一客户端标识、Keep Alive 和认证/TLS 材料，执行连通性检查。
2. Group ID 填源端实际分组。节点条目直接填写节点 ID，设备条目按 `节点ID/设备ID` 填写；首次只选择一个对象。
3. 选择与测试对象对应的消息类型：例如节点使用 NBIRTH/NDATA，设备使用 DBIRTH/DDATA。不要只订阅数据变化却忽略初始化所需信息。
4. 从服务器检索真实样例。检查 metric 名称、类型和值，按预览配置目标超级表、子表、时间列、值列与标签，记录实际名称后提交、启动。

在 **任务名称** 中填写可识别的名称，例如 `sparkplug_demo`，**数据源类型** 选择 **SparkplugB**。**代理** 只在通过 taosX-Agent 采集时选择；没有代理时由 taosX 主机连接源端。目标数据库由有权限的 TDengine TSDB 管理员预先准备，或通过 **创建数据库** 创建；不要把 Group ID 填到数据库字段。

下图填写任务名 `sparkplug_demo`，选择已有测试库 `taosx_quickstart`，用于本页的离线配置演示；尚未提交任务。正式采集时改选为该任务准备的独立目标库。

![Sparkplug B 任务名称 类型 代理与目标数据库](../../assets/sparkplug-basic-v34312.webp)

检索样例为协议解码后的数据，不是原始 protobuf 字节。JSON 解析用于 metadata/properties 等字段，但这不代表整条原始 MQTT 负载可以直接交给普通 JSON 解析器。

![Sparkplug B 的 Broker 协议 客户端和 TLS 配置位置](../../assets/sparkplug-connection-v34312.webp)

连接完成后展开 **订阅配置**，填写 Group、节点/设备和消息类型。将下发 REBIRTH 保持为已获源端授权的选择，不要为了让检索返回样例就直接启用。

![Sparkplug B 分组 节点设备 消息类型与 REBIRTH 选项](../../assets/sparkplug-subscription-v34312.webp)

### 2.1 连接与订阅字段 {#连接与订阅字段}

| 字段 | 填写方法 |
| --- | --- |
| Brokers | 实际地址与端口，多项用逗号分隔；`localhost` 是执行采集的主机，不是浏览器。多 Broker 中的同一业务流也需防止重复订阅。 |
| MQTT 协议 | 新建表单初值为 `5.0`，按 Broker 与设备配置选择并记录；直接 DSN 必须显式提供协议版本。 |
| 客户端 ID | 在相同 Broker 上保持唯一，避免另一实例登录挤掉原连接。 |
| Keep Alive | 连接保活间隔，单位为秒，新建表单初值 `60`；直接 DSN 未指定时为 `5`，最小为 `5`。它既不是点采样周期，也不是历史回填范围。 |
| 用户与密码 | Broker 身份，不是 TDengine 登录账户。 |
| TLS 校验 | 单向认证提供服务端 CA；双向认证还需客户端证书及匹配私钥。按实际端口和信任配置检查，不要在排障时关闭证书校验。 |
| Group ID | 源 Sparkplug 分组标识，不是 MQTT 客户端标识或数据库消费组。 |
| 节点/设备列表 | 逗号分隔；节点为 `node1`，设备为 `node1/device1`，逐项核对实际大小写。 |
| 消息类型 | 逗号分隔，支持 `NBIRTH`、`NDEATH`、`NDATA`、`NCMD`、`DBIRTH`、`DDEATH`、`DDATA`、`DCMD`、`STATE`。 |

`NBIRTH`、`NDEATH`、`NDATA`、`NCMD` 匹配节点条目，设备消息匹配设备条目。订阅 `NCMD`/`DCMD` 与主动向节点发送命令是不同操作，不要因为允许读取命令消息就认为已经获得设备控制授权。

第一次核对订阅关系时，可用下面这个小范围示例：Group 为 `factory_a`，节点为 `edge_01`，设备为 `device_01`，**节点/设备列表** 填 `edge_01,edge_01/device_01`，**消息类型** 填 `NBIRTH,DBIRTH,NDATA,DDATA`。这些名称只用来展示填写关系，要替换成源端管理员提供的真实标识。

| 消息类型 | 应核对的源主题 |
| --- | --- |
| `NBIRTH` | `spBv1.0/factory_a/NBIRTH/edge_01` |
| `DBIRTH` | `spBv1.0/factory_a/DBIRTH/edge_01/device_01` |
| `NDATA` | `spBv1.0/factory_a/NDATA/edge_01` |
| `DDATA` | `spBv1.0/factory_a/DDATA/edge_01/device_01` |

只填 `edge_01` 却只选 `DDATA` 不会生成对应设备订阅。节点/设备列表未设置或全为空白时，会按选定消息类型扩展到组内 `#` 范围；这可能超出首次验收对象，要显式限定。只填逗号等没有有效条目的列表同样没有订阅，不代表留空；逗号之间各标识不要带多余空格。消息类型缺失或全空会报错，类型必须大写，连接成功也不能代替订阅范围检查。

完整类型、默认、空值及文件配置规则见 [Sparkplug B 读取参数](../../09-reference/03-dsn-and-parameters.md#sparkplugb-read-options)。本入口固定使用 Clean Session / Clean Start 和订阅 QoS `1`，不能添加普通 MQTT 的 `clean_session=false` 来获得持久会话；多 Broker 是并行连接，不是自动主备切换列表。

**TLS 校验** 选择 **不开启** 时，先尝试 TCP，失败后会尝试不校验服务端证书的 TLS。生产连接要显式配置受信任 CA，不要把这个选项当作严格身份校验；单向、双向认证分别按上表准备材料。

### 2.2 检索并检查样例 {#检索并检查样例}

1. 展开 **Payload 转换**。有已授权的测试节点时，点击 **从服务器检索**；也可在消息体输入框粘贴已取得的解码样例，或点击 **上传文件** 提供样例文件。手工样例只用于配置，不会向 Broker 发布消息，也不能证明真实订阅成功。
2. **示例数据行数上限** 初值为 `5`，页面允许调整到最多 `100`。这只限制配置预览，不是正式任务仅接入这些行。如果新数据尚未到达，由源端管理员按授权发送 Birth 和测试数据，不要反复向生产节点触发 REBIRTH。
3. 点击解析处的放大镜图标，检查 **预览解析结果**。先确认 `group_id`、`message_type`、`edge_node_id`、`device_id`，再检查 `name`、`alias`、`timestamp`、`datatype_str` 和 `value`。节点消息没有设备 ID，不要为凑齐字段写入虚构的设备名。

**从服务器检索** 会建立真实订阅，不是离线预览。连通性检查与取样使用独立客户端标识，分别以 `_taosx_validate_spb_`、`_taosx_sample_spb_` 开头，并包含配置的 Client ID 和随机后缀；Broker 的客户端标识规则及 ACL 必须允许这些测试身份。正式采集身份可连接，不代表检索身份必然有权订阅。

启用 **下发 REBIRTH 命令** 时，检索样例也可能向已指定节点发送初始请求，并在无法解析 alias 名称时再次请求。点击检索前同样要获得源端控制授权；只想检查配置时，保持关闭并粘贴已取得的解码样例，不要把反复检索当作没有副作用的操作。

![Sparkplug B 样例输入 检索 解析 规则与映射入口](../../assets/sparkplug-payload-v34312.webp)

以下解析、转换、过滤和映射图使用同一组固定的离线配置样例，按 `DBIRTH` 解码后的字段组织：`namespace=spBv1.0`、`group_id=factory_a`、`edge_node_id=edge_01`、`device_id=device_01`、`payload_seq=1`。这些图只验证配置预览，不代表已完成真实 Broker 订阅、原始 protobuf 解码或目标入库。

| metric 名称 | alias | datatype_str | value |
| --- | --- | --- | --- |
| `counter8` | `1` | `Int8` | `-8` |
| `counter16` | `2` | `Int16` | `-46` |
| `active` | `3` | `Boolean` | `true` |

解析预览分两页显示，第一张核对身份和类型，第二张按相同行序核对时间和值：

![Sparkplug B 固定 DBIRTH 样例的三行身份与类型](../../assets/sparkplug-parse-identity-v34312.webp)

![Sparkplug B 同三行样例的完整时间和值](../../assets/sparkplug-parse-values-v34312.webp)

三行的 `timestamp` 均为 `1795132800000` 毫秒，对应图中的 `2026-11-20T08:00:00+08:00`。实际解码结果中的 `payload_ts` 是负载时间，`timestamp` 是 metric 时间；本组图未展示 `payload_ts`。选主时间戳前检查实际值是否存在、时区显示和目标保留期，不要把序号 `payload_seq` 当时间。

metadata 和 properties 可包含 JSON 字符串，需要其中的属性时再配置 JSON 提取；不需要时保留原字段。解析参数和规则增删方法见 [解析（JSON、Regex、UDT）](../03-processing-and-modeling/02-parsing.md) 和 [提取、拆分、过滤与转换](../03-processing-and-modeling/03-extract-filter-transform.md)。

### 2.3 metric 类型与目标模板 {#metric-类型与目标模板}

如果使用按类型创建超级表的模板，在 **从列中提取或拆分** 点击 **新增提取/拆分**，源列选 `datatype_str`，规则选 `convert`，输出新字段 `name` 填 `td_datatype`，`rule` 填入以下 JSON：

```json
{
  "Int8": "TINYINT",
  "UInt8": "TINYINT UNSIGNED",
  "Int16": "SMALLINT",
  "UInt16": "SMALLINT UNSIGNED",
  "Int32": "INT",
  "UInt32": "INT UNSIGNED",
  "Int64": "BIGINT",
  "UInt64": "BIGINT UNSIGNED",
  "Float": "FLOAT",
  "Double": "DOUBLE",
  "Boolean": "BOOL",
  "String": "VARCHAR(128)",
  "DateTime": "TIMESTAMP"
}
```

类型名区分大小写，浮点双精度的源值为 `Double`，不是目标类型拼写 `DOUBLE`。这只是常见标量的示例对照，不表示覆盖协议所有数组或复杂类型；不匹配的类型先另行建模，不要设置统一的默认数值类型来掩盖差异。`String` 的目标长度 `128` 也只是本例，要根据实际数据确定。

点击该规则的放大镜图标，预期保留原来的 `datatype_str` 并新增 `td_datatype`。本组样例中，`Int8`、`Int16`、`Boolean` 分别对应 `TINYINT`、`SMALLINT`、`BOOL`，值仍为 `-8`、`-46`、`true`；图中未覆盖其他类型。对照源值检查每个实际出现的类型；没有对应项时先修正规则或限定采集范围，再继续建表。新增、删除规则后重新检查后续模板是否仍引用正确字段。

![Sparkplug B 同三行样例转换后的值 源类型与目标类型](../../assets/sparkplug-convert-preview-v34312.webp)

### 2.4 可选过滤 {#可选过滤}

仅在业务确实需要排除某类 metric 时添加过滤。例如点击 **新增过滤**，填写 `datatype_str != "Int8"`，排除 `Int8` 数据；这不会把这些数据转换成其他类型。点击放大镜预览，确认不再出现 `Int8`，其他所需类型仍保留。

![Sparkplug B 按类型排除 Int8 的过滤条件](../../assets/sparkplug-filter-config-v34312.webp)

本组样例过滤后仅保留 `counter16` 和 `active`，`payload_seq` 仍为 `1`，时间不变，值仍分别为 `-46` 和 `true`。预览分两页核对：

![Sparkplug B 过滤后保留 counter16 和 active 的身份与时间](../../assets/sparkplug-filter-identity-v34312.webp)

![Sparkplug B 过滤后保留的值与类型](../../assets/sparkplug-filter-values-v34312.webp)

不需要过滤时保持为空，或删除该规则后重新预览。以下映射示例未排除 `Int8`；正式任务是否过滤由业务范围决定，不要为了与截图一致随意排除数据。

### 2.5 配置动态表映射 {#配置动态表映射}

已有固定模型时，在 **目标超级表** 选择实际对象；按 metric 类型分别建表时，通过 **创建超级表** 旁的下拉入口选择 **创建模板**。先确认目标建表和加列权限，再配置：

| 配置项 | 示例及检查 |
| --- | --- |
| 超级表名称 | `spb_${group_id}_${datatype_str}`，按分组和源类型区分；预览展开后的名称。 |
| 数据列 | `ts` 为 `TIMESTAMP`，`value` 的类型使用 `${td_datatype}`；确认每行都能得到合法目标类型。 |
| 标签 | `edge_node_id`、`device_id` 使用能容纳真实标识的字符串类型；图例为 `VARCHAR(20)`，不是所有现场都够用的长度。 |
| 子表名称 | `spb_${group_id}_${datatype_str}_${edge_node_id}_${device_id}_${name}`；节点、设备及 metric 组合要能区分，并检查空设备 ID、非法字符和长度。 |
| 时间与值 | `ts` 映射 `timestamp`，`value` 映射 `value`，标签映射对应标识字段；metric 时间缺失时先按源约定处理，不默认用负载时间或系统时间替换。 |

![Sparkplug B 按分组和类型创建超级表模板](../../assets/sparkplug-template-v34312.webp)

![Sparkplug B 子表名称模板及时间 值和标签映射](../../assets/sparkplug-mapping-v34312.webp)

点击映射处的放大镜图标，核对每组的 `SuperTableName`、`SubTableName`、`ts`、`value` 及标签。下图仍使用第 2.2 节的同组离线样例，在移除上述可选过滤后预览，因此包含 `Int8`。三组子表名末尾分别为 `counter8`、`counter16`、`active`，值为 `-8`、`-46`、`true`，时间与解析预览相同。如果正式配置保留了排除 `Int8` 的规则，当前映射预览中就不该出现它。

![Sparkplug B 同组样例完整超级表 子表名及映射结果](../../assets/sparkplug-mapping-preview-v34312.webp)

模板可能自动创建缺失表或列，先在小范围核对生成结构与权限，再扩大到其他设备。`mapping` 的 **默认值** 用于经过确认的缺失值处理，不能用固定默认值合并不同设备或掩盖缺少 Birth 的名称。映射、默认值及异常动作的完整说明见 [目标表建模与字段映射](../03-processing-and-modeling/04-modeling-and-mapping.md) 和 [写入错误与异常数据](../03-processing-and-modeling/05-write-errors.md)。

完成预览后检查下面的高级和异常配置，点击 **提交**，回到任务列表找到刚创建的名称和 ID，确认启动并检查运行状态。任务列表、查看、编辑、复制及停止操作见 [日常操作](../../08-operations/01-daily-operations.md)；预览成功不能代替目标查询。

## 3. Birth 与 REBIRTH {#birth-与-rebirth}

设备可能在 Birth 消息中建立 metric 名称与 alias 的对应关系，之后的数据消息只携带 alias。只看到数据消息却缺少 Birth 时，不能靠猜测把 alias 当成业务名称。

:::warning

只有未知 alias、没有可用 metric 名称的消息可能被跳过；后续取得 Birth 不会自动重放已经错过的数据。先取得对应节点/设备的 Birth，再由源端发送获准的新值，并在目标逐项核对名称与值。目标写入异常归档不能代替这一步，因为问题发生在源消息解码阶段。

:::

即使 alias 已经在 Birth 中建立，后续 `NDATA` 或 `DDATA` 仍要携带可解码的 `datatype` 和 `value`。DATA 缺少 `datatype` 时不会沿用 Birth 中的类型，`value` 也不会保留；只看到 Birth 预览成功不能证明后续数据完整写入。验收时至少分别检查一条带名称的 DATA、一条仅带 alias 的 DATA，以及类型、时间和值；发现缺少类型时先修正源消息，不要用目标默认值补齐。

**下发 REBIRTH 命令** 可请求节点重新报告信息，但这是向源端发送控制消息。启用前取得源端管理员同意，确认发布权限和现场影响；不要为了取得样例在生产节点反复触发。如果设备不用 alias，也要确认实际消息包含所需名称。

## 4. 高级选项与写入异常策略 {#高级选项与写入异常策略}

检查 **高级选项** 中的批次、写入并发与健康配置，再展开 **异常处理策略**。允许自动建表或加列前，先核对 Birth 中的 metric 类型、目标模板和权限；不能用自动扩列掩盖同名 metric 的类型冲突。目标缓存也不能替代 Birth/alias 状态或 Broker 会话恢复，异常后仍要按设备检查后续数据能否正确解码。

![Sparkplug B 的批处理 写入并发和健康监测设置](../../assets/sparkplug-advanced-v34312.webp)

| 配置 | 新建表单初值 |
| --- | --- |
| 处理中批次上限 | `100` 批，至少为 `1`。 |
| 批次大小 | `1000` 条消息。 |
| 批次延时 | `500` 毫秒。 |
| 写入并发与健康监测 | 记录本任务表单值；已有任务以实际保存值为准。 |

批次发送时机、并发及调参验收见 [消息批处理](../../08-operations/05-tuning-and-resources.md#message-batch-settings)，健康字段见 [健康监测配置](../../08-operations/02-health-and-no-data.md#健康监测配置)。

本入口的高级选项不提供 MQTT 任务的 **消息等待队列大小**、**缓存实时数据** 和 **保存原始数据** 开关。不要因为两者都使用 MQTT 协议，就按普通 MQTT 页面寻找相同控件或承诺相同留存能力。目标写入异常中可选的缓存另按 [写入错误与异常数据](../03-processing-and-modeling/05-write-errors.md) 配置。

<Link id="逐项选择异常动作" />
<Link id="缓存与归档的保留设置" />
<Link id="保存后怎样验收" />

具体归档操作见 [日志与性能](../../08-operations/03-logs-and-performance.md)。

## 5. 验收 {#验收}

请管理员改变一个允许测试的 metric，记录时间、值、Group、节点和设备。在 taosExplorer 的“数据浏览器”或 taos CLI 中对实际生成的子表查询最新记录，核对这些标识及数值，而不只查消息总数。

## 6. 故障排查 {#故障排查}

| 现象 | 检查方向 |
| --- | --- |
| Broker 在线但无设备数据 | 检查 Group、节点/设备列表与消息类型是否匹配。 |
| 连通性成功但检索无数据或被拒绝 | 核对取样客户端标识的 ACL，再核对上表主题及源端是否已发送对应 Birth/新值；只含逗号的列表或节点/设备类型不配套时不会生成预期订阅。 |
| alias 无法对应名称 | 检查是否取得 Birth，以及重连后的映射是否重新建立；按授权决定是否请求 REBIRTH。 |
| 类型或表名不符 | 检查解码后的类型、目标映射与实际展开表名，不用所有 metric 共用一种类型。 |

其他任务、写入和运行问题见 [按症状排障](../../08-operations/06-troubleshooting.md)。

## 7. 停止、恢复与限制 {#停止恢复与限制}

停止原任务后保留配置，恢复时同时验证 Birth/alias 与新值。MQTT 重连不自动证明指标映射完整，也不能补回源端未保留的全部历史变化。多设备、多 Broker、状态消息和控制消息在扩大范围前分别测试；本页不把 REBIRTH 当成没有副作用的常规查询。

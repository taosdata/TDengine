---
slug: /data-ingest-and-delivery/data-ingestion/messages/pulsar/
title: "Pulsar"
description: "Pulsar"
sidebar_label: Pulsar
---

import Link from '@docusaurus/Link';

# Pulsar {#pulsar}

:::info

Apache Pulsar 与涂鸦 Pulsar 的消息接入在认证、订阅和取样方式上不同。按所用平台选择对应分支，消费者名称不能代替订阅名称，涂鸦的从服务器检索可能占用正式订阅。

:::

操作入口：taosExplorer → 数据写入 → Pulsar 或 Pulsar-Tuya；SQL 在 taosExplorer 的“数据浏览器”或 taos CLI 中执行。

Apache Pulsar 和涂鸦 Pulsar 分别使用对应连接器。实际读取由 taosX 或所选 taosX-Agent 执行，该主机必须能访问 Broker，并能使用所需的认证文件。

## 1. 准备订阅与测试数据 {#准备订阅与测试数据}

由 Pulsar 管理员提供 Broker 地址、完整主题名、读取权限和认证方式。Apache Pulsar 主题可形如 `persistent://public/default/taosx_test`，必须替换为实际租户、命名空间与主题。使用独立测试订阅，避免影响生产订阅。

| 项目 | 前置条件 |
| --- | --- |
| 源端网络 | taosX 或所选 taosX-Agent 能访问 Broker 及服务端返回的实际连接地址；TLS 端口与普通端口按源端提供值区分。 |
| 源端权限 | 有目标主题消费及所用订阅的权限；测试使用专用订阅，不与业务消费者争用。 |
| 认证材料 | 取得与源配置一致的用户名密码、JWT、客户端证书/私钥或定制认证名及数据，不混填不同分支。 |
| 目标权限 | TDengine 管理员已准备独立测试库、超级表及写入身份。 |
| 消息与验收 | 源端管理员能够向专用主题发送可识别测试消息，并记录实际发布时间和内容。 |

由有权限的 TDengine TSDB 管理员创建测试库及超级表：

```sql
CREATE DATABASE pulsar_demo PRECISION 'ms';
CREATE STABLE pulsar_demo.temperatures (ts TIMESTAMP, temperature DOUBLE)
TAGS (device VARCHAR(32));
```

## 2. Apache Pulsar 最小接入 {#apache-pulsar-最小接入}

1. 在 **数据写入** 页面点击 **创建新任务**，名称填 `pulsar_demo_reader`，类型选 **Pulsar**，目标库选 `pulsar_demo`。需要代理时选择已部署且在线的 taosX-Agent；尚未部署时先按 [Agent 部署与维护](../../07-deployment-and-security/03-agent-deployment.md) 准备，浏览器能访问 Broker，不代表代理也能访问。
2. 填写管理员提供的 Broker 地址，按服务端选择 Basic Auth、JWT、mTLS 或 Custom Authentication；源端确实未启用认证时不填写认证信息。不要把 JWT Token 当用户名密码使用，也不要为了测试擅自关闭源端认证。
3. 填写完整主题、专用消费者名称和订阅名称。首次测试显式选 `Earliest`，字符编码与生产者一致，再检查连通性。
4. 在消息体填入 `{"device":"d001","ts":1795132800000,"temperature":23.5}`，用 JSON 解析。目标选 `temperatures`，子表模板 `t_{device}`，`ts` 按毫秒映射，温度映射为数值，设备映射为标签，然后检查映射预览。
5. 提交后回到任务列表，按 `pulsar_demo_reader` 查找并确认任务已启动，再由生产者向实际主题发送相同消息。消息时间为 `2026-11-20T00:00:00Z`，如已超出目标保留期，消息和查询同时改用保留期内的时间。

### 2.1 认证分支 {#认证分支}

只填写源端实际采用的一种认证方式；连接失败时，不要轮流尝试不相关的凭据。证书材料属于实际执行读取的主机，界面上传与 `taosx run` DSN 中的本地文件引用也需分别核对。

| 方式 | 必须取得的材料 | 检查重点 |
| --- | --- | --- |
| Basic Auth | 用户名和密码 | 对应连接参数 `ba_username`、`ba_password`；不是 TDengine 登录身份。 |
| JWT | 完整 Token | 对应 `jwt_token`；检查有效期、签发范围和订阅权限，不填进用户名框。 |
| mTLS | 客户端证书和匹配私钥 | 对应 `cert`、`cert_key`；连接端口和证书信任按 Broker 配置，不能只提供 CA 就代替客户端身份。 |
| Custom Authentication | 源端规定的认证名、认证数据、是否 TLS | 对应 `custom_auth_name`、`custom_auth_data`、`custom_is_ssl`；格式由源端认证机制规定，不要拿任意 JSON 当作通用格式。 |

Broker Server 先填写一个实际可达的入口，例如 `pulsar-host:6650`；这只是连接入口，不保证服务端返回的全部 Broker 地址也都可达。不要靠关闭证书验证来排除 TLS 错误。

![Apache Pulsar Broker Server 的配置位置](../../assets/pulsar-connection-v34312.webp)

<details>
<summary>查看四种认证方式的配置位置</summary>

选择 **Basic-Auth** 后填写源端用户名和密码。

![Pulsar Basic Auth 的用户名与密码](../../assets/pulsar-basic-auth-v34312.webp)

选择 **JWT** 后填写完整 Token。

![Pulsar JWT Token 输入位置](../../assets/pulsar-jwt-v34312.webp)

选择 **mTLS** 后分别提供客户端证书和匹配私钥，不要把私钥当作 CA 上传。

![Pulsar mTLS 的客户端证书与私钥入口](../../assets/pulsar-mtls-v34312.webp)

选择 **Custom Authentication** 后填写源端规定的方法名称、认证数据及是否使用 SSL。

![Pulsar 自定义认证方法 数据及 SSL 选项](../../assets/pulsar-custom-authentication-v34312.webp)

</details>

### 2.2 采集选项 {#采集选项}

| 选项 | 填写方式与行为 |
| --- | --- |
| 主题 | 完整 Topic，多项用逗号分隔；例如 `persistent://public/default/tp1,persistent://public/default/tp2`。主题必须属于已授权范围。 |
| 消费者名称 | 便于识别运行实例，不是消费进度本身；填写如 `taosx_demo_reader`。记录实际保存后的名称，不要根据旧图的 `taosx` 前缀或任务 ID 开关推算。直接 DSN 使用填写的完整名称。 |
| 订阅名称 | 填写源端批准的专用订阅，如 `taosx_demo_sub`，用于关联消费状态；重启与接管保持原订阅，改名可能重新读取或跳过已有数据。 |
| Initial Position | `Earliest` 或 `Latest`，未指定时为 `Earliest`；不强制重置已有订阅位置。 |
| 超时时间 | 页面单位为毫秒；显式 `0` 持续等待，无消息时的有限超时可能结束任务，不是目标写入超时。 |
| 字符编码 | 与生产者一致，可选 `UTF_8`、`GBK`、`GB18030`、`BIG5`；首次显式选 `UTF_8` 并检查实际中文样例。 |

下图按本页示例填写主题 `persistent://public/default/taosx_test`、消费者 `taosx_demo_reader` 和订阅 `taosx_demo_sub`，超时为 `0` 毫秒、起点为 `Earliest`、编码为 `UTF_8`。这些是配置示例；实际使用时替换为源端批准的对象，再检查连通性和消息入库。

![Pulsar 示例主题 消费者 订阅 起点及超时配置](../../assets/pulsar-collection-v34312.webp)

采集使用 **Failover** 订阅模式：多个消费者使用同一主题和订阅时，可能由一个活动消费者读取、其他消费者待命；它们不会各自得到一份完整的独立数据流。练习使用独立订阅；需要两项业务分别完整读取时，由源端管理员分配各自订阅，并确认主题保留和权限。

完成 **检查连通性** 后仍需发送实际消息并查询目标记录。连通性成功只说明检查路径成功，不能证明正式订阅已经消费、消息已解析或数据已写入。

Apache Pulsar 的 **从服务器检索** 使用独立的样例订阅，正常完成后取消该样例订阅；源端账户还需有相应权限。涂鸦样例的订阅行为不同，见下节，不要把 Apache 的样例隔离方式套用到涂鸦。

### 2.3 完成消息解析与目标映射 {#完成消息解析与目标映射}

继续使用前文的 `pulsar_demo.temperatures` 与温度 JSON，完成下面的解析和映射步骤。

<Link id="取得并解析样例" />
<Link id="按需提取拆分和过滤" />
<Link id="映射到目标并检查结果" />

1. 在 **Payload 转换** 中选择 `json` 并预览，确认 `device` 为字符串，`ts`、`temperature` 为数值。页面有规则块时，单一结构保留一块，匹配表达式为 `true`；本例不加提取、拆分或过滤。
2. 在已选目标库中选择 `temperatures`，子表模板填 `t_{device}`；源 `ts` 按毫秒映射为主时间戳，`temperature` 映射为 `DOUBLE` 数据列，`device` 映射为标签。
3. 映射预览应生成 `t_d001`、温度 `23.5`、标签 `d001`，时间与样例一致。出现空值或类型错误时先修正规则；预览不会发布消息或写入目标，提交并启动后再发送真实消息验收。

样例输入方式见 [样例与预览](../03-processing-and-modeling/01-samples-and-preview.md)，需要扩展规则时再查 [提取、拆分、过滤与转换](../03-processing-and-modeling/03-extract-filter-transform.md) 和 [目标映射](../03-processing-and-modeling/04-modeling-and-mapping.md#minimal-mapping)。

多主题消息结构不同时，按 [解析（JSON、Regex、UDT）](../03-processing-and-modeling/02-parsing.md) 分别配置匹配规则，并为每种结构准备样例；一条主题样例不能验收全部主题。

## 3. 涂鸦接入 {#涂鸦接入}

在 **数据写入** 页面创建任务，名称可填 `tuya_demo_reader`，类型选择 **Pulsar-Tuya**，选择管理员准备的目标数据库和实际采集代理。填写平台提供的 Broker、Access Id、Access Key 与执行环境；主题、消费者及订阅标识由涂鸦接入配置生成，不能照搬上面 Apache Pulsar 的主题和订阅设置。

执行环境选择平台实际环境：生产为 `prod`、测试为 `test`，两者使用不同事件主题。凭据和 Broker 必须来自同一区域及同一项目。凭据有效不代表项目已开通消息订阅，需要由涂鸦管理员确认设备与订阅范围。不要手工填写 Apache 的消费者、订阅和 Topic 来覆盖平台生成的值。

| 自动生成项 | 规则 | 运维检查 |
| --- | --- | --- |
| 消费者名称 | `taosx-{Access Id}` | 不用任务显示名称代替这个标识。 |
| 订阅名称 | `{Access Id}-sub` | 同一身份创建多个任务可能共用这个订阅，不代表每个任务都有独立的数据副本。 |
| 生产主题 | `{Access Id}/out/event` | 对应 `prod`，确认平台已开通生产设备事件。 |
| 测试主题 | `{Access Id}/out/event-test` | 对应 `test`，不能用测试环境消息证明生产主题可读。 |

上表中的花括号表示需替换为平台提供的 Access Id，不要在界面中填写花括号文本。涂鸦连接使用 TLS，但不严格验证服务端证书和主机名；生产规范要求严格身份校验时，先向技术支持确认满足要求的交付方案，连接成功也不能视为安全验收通过。

![涂鸦 Access Id Access Key 和执行环境的配置位置](../../assets/tuya-auth-v34312.webp)

![涂鸦采集只需设置超时 起点与编码](../../assets/tuya-collection-v34312.webp)

选择初始位置及编码，检查连通性后，使用真实涂鸦消息作为样例配置 JSON 解析和映射。涂鸦消息结构由实际产品决定，不要假定它含有上面测试 JSON 的字段。先选一条可辨认的设备事件，记录消息时间与设备标识，再提交并验证对应的目标记录。

:::warning

**涂鸦的“从服务器检索”会使用上述自动生成的正式订阅，并确认取到的样例消息。** 它可能与同一订阅的运行消费者竞争，取样本身也不会把消息写入目标表。首次建模优先把平台管理员提供的获准、脱敏样例填入 **消息体**，不要在生产订阅上反复取样。如果确实需要从服务器取样，先与源端管理员确认测试身份、事件和订阅影响，记录被取样的事件；正式任务启动后再发送一条新事件验收入库，不要假定已确认的样例一定会重新投递。

:::

涂鸦任务同样按上面的解析、提取、过滤和映射顺序操作，但每一步使用实际设备事件字段。先与源端管理员确认事件时间的单位、设备标识及业务值，再由 TDengine 管理员准备相应目标表；不要因温度示例表已存在就把任意事件填入该表。提交后回到任务列表检查实际任务状态，并用记录的设备和事件时间查询对应目标记录。

## 4. 高级选项与写入异常策略 {#高级选项与写入异常策略}

Apache Pulsar 与涂鸦任务都应在提交前检查本任务的 **高级选项** 和 **异常处理策略**。读取批次、并发及健康监测按当前表单逐项记录，不套用 Kafka 初值。认证失败发生在源端，不能用目标连接异常的缓存策略解决；消息已归档或丢弃后，也不能假定原订阅自动再次投递。涂鸦任务需用实际设备事件核对解析失败和字段缺失，不用 Apache 练习的成功样例替代。

展开 **高级选项**，先保留初值完成少量写入，确有积压或延迟时，每次只调整一项，并记录前后指标和目标数据。下面是新建表单的显示值；编辑已有任务以保存后的值为准，不能用表单初值覆盖原策略。

![Pulsar 的读取并发 批次 写入和健康选项](../../assets/pulsar-advanced-review-v34312.webp)

| 选项 | 新建表单与使用方法 |
| --- | --- |
| 最大读取并发数 | 初值 `0`，按展开后的主题分区数配置。此项不是所有情况下的硬上限：正值较小时，仍至少按分区数创建消费者；增加消费者可能只是增加 Failover 待命实例。 |
| 批次大小 | 初值 `1000`，作为读取消息的发送阈值，不是目标唯一行数或单批硬上限。解析拆分、过滤和主键覆盖都会影响目标行数。 |
| 写入并发数量 | 初始留空，先使用自动配置。它属于目标写入侧，不要把源 DSN 的同名共享字段当成必然对应的界面设置。 |
| 健康监测时段 | 显示 `0` 秒；按 [健康判断与无数据定位](../../08-operations/02-health-and-no-data.md) 区分监测窗口、任务管理状态与实际数据。 |
| Busy 状态阈值 | 显示 `100%`；出现 Busy 后先按 [日志与性能](../../08-operations/03-logs-and-performance.md) 找到源端读取、处理或目标写入的瓶颈，再决定调优。 |
| 写入队列长度 | 初值 `1000`，不是消息原文的字节容量。增加前确认执行主机内存及目标吞吐，不能用大队列代替处理持续积压。 |
| 写入错误阈值 | 显示 `10`；检查实际错误与健康说明，不要把这个数值理解成“第十条失败必然停止”，也不要以为所有失败都已完整归档。 |

直接 DSN 还可设置读取批次等待 `batch_timeout`，未设置时为 `1000` 毫秒，与无消息超时 `timeout` 不同，也不是 MQTT 的默认值。各项的类型、默认值、生效条件和认证参数见 [Pulsar 参数](../../09-reference/03-dsn-and-parameters.md#pulsar-read-options)。

<Link id="逐项选择异常动作" />
<Link id="缓存与归档的保留设置" />
<Link id="保存后怎样验收" />

归档读取和补录边界见 [写入错误与异常数据](../03-processing-and-modeling/05-write-errors.md)，调优步骤见 [调优与资源控制](../../08-operations/05-tuning-and-resources.md)。

## 5. 关键配置与验收 {#关键配置与验收}

订阅名称决定恢复时关联的消费状态，消费者名称不能代替订阅名称。核对实际保存的名称，不要只记录未加工的输入。`Initial Position` 的 `Earliest`/`Latest` 不能理解成每次重启都会重新定位已有订阅。

对 Apache Pulsar 的上述示例，在 taosExplorer 的“数据浏览器”或 taos CLI 中执行：

```sql
SELECT ts, temperature, device FROM pulsar_demo.t_d001
WHERE ts = 1795132800000;
```

确认温度为 `23.5`、设备标签为 `d001`，且时间与样例一致，再发送带新时间戳的消息检查持续入库。涂鸦任务按实际映射的表、列和事件时间查询，不要使用与消息结构不对应的样例查询。

## 6. 故障排查 {#故障排查}

| 现象 | 处理方向 |
| --- | --- |
| Broker 可达但认证失败 | 核对所选认证类型、Token 或证书；涂鸦再检查环境和 Access 凭据是否成套。 |
| 取不到消息 | 检查完整主题名、读取权限、实际订阅及源端保留，不要只看消费者名称；再检查同主题、同订阅是否已有其他 Failover 活动消费者。不要删订阅或跳到末尾排障。 |
| 长时间运行后正常结束 | 核对是否设置正值无消息超时，以及日志是否出现 `Pulsar task timeout`；持续采集需要持续等待时使用 `0`，再检查结束前消息是否入库。不要一律判断为认证故障。 |
| 涂鸦认证成功但事件解密失败 | 核对 Access Id、Access Key、项目和消息环境，使用该项目真实设备事件；重新取得样例并确认业务字段，不要用普通 Apache 测试 JSON 代替平台事件。 |

其他任务、写入和运行问题见 [按症状排障](../../08-operations/06-troubleshooting.md)。

## 7. 停止、恢复与限制 {#停止恢复与限制}

停止原任务时保留订阅、配置和目标映射；恢复后按原订阅核对停机前后的数据。不要随意删除订阅来获取旧消息。源端保留、确认进度与中断重读需要分别核对，不保证所有停机数据均可补读。

直接 DSN 的 `seek_to_end=true` 在 Apache Pulsar 中会取消原订阅并重新建立 Latest 消费者，可能跳过未消费数据并影响共用订阅的其他业务，不要用于正常恢复或“先看到新数据”的排障。涂鸦不支持用该参数重置订阅；正常接入时不要设置该参数。

恢复验收至少核对三组消息：停机前最后一条、停机期间源端仍保留的一条、恢复后新发的一条，逐条比较设备标识、事件时间与业务值。仅看到任务正在运行或确认计数增加，不能说明停机窗口内的数据完整；源端未保留的消息，要由源端管理员提供另行补录方案。

TLS、定制认证和生产消息结构要分别验收。更多排查方法见 [首次接入无数据](../../02-quick-start/05-no-data.md)。

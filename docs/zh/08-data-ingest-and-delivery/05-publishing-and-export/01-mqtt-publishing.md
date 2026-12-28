---
slug: /data-ingest-and-delivery/publishing-and-export/mqtt-publishing/
title: "发布到 MQTT"
description: "发布到 MQTT"
sidebar_label: MQTT 发布
---

import Tabs from '@theme/Tabs';
import TabItem from '@theme/TabItem';
import PublishingSourcePreparation from '../_partials/_publishing-source-preparation.mdx';

# 发布到 MQTT {#发布到-mqtt}

:::info

MQTT 发布将 TDengine 的 TMQ 订阅数据发送到 MQTT Broker，供下游订阅者接收。验收时，要确认订阅端能收到并解析业务字段；Broker 连通或任务状态正常都不代表验收完成。应先启动订阅客户端，再向源端写入数据。

:::

操作入口：在能连接源 TDengine 和目标 MQTT Broker 的命令行主机执行 `taosx run`；源端准备在 taosExplorer 的“数据浏览器”或 taos CLI 中完成，下游验收在 MQTT 订阅客户端中完成。

数据方向为 TDengine TMQ → taosX → MQTT Broker。从 MQTT 采集数据时，按 [MQTT](../03-data-ingestion/04-messages/03-mqtt.md) 操作。

## 1. 准备源数据与下游订阅 {#准备源数据与下游订阅}

<PublishingSourcePreparation />

为发布任务建立独立的源主题，在 taosExplorer 的“数据浏览器”或 taos CLI 中执行：

```sql
CREATE TOPIC taosx_out_mqtt AS
SELECT ts, tbname, value, site FROM taosx_out_demo.meters;
```

源账户需要订阅权限，目标 MQTT 账户需要有专用测试 Topic 的发布权限；验收账户需要订阅权限。由 Broker 管理员提供地址、协议版本、TLS 和认证要求。

:::warning

首次练习使用管理员批准的隔离 TCP Broker。生产 Broker 要求 TLS 时，先与技术支持确认实际交付包的发布能力和部署方式；不能把 MQTT 读取方向的 `ca`、`cert`、`cert_key` 直接当作可生效的发布设置，也不要为了完成练习关闭生产端的安全要求。

:::

先启动订阅客户端。例如已安装 Mosquitto 客户端时，在能访问 Broker 的验收主机执行：

```shell
mosquitto_sub -h <MQTT主机> -p 1883 -t taosx/test/meters -V mqttv5 -q 1 -v
```

这条命令只用于示范不启用 TLS 的隔离测试 Broker。生产环境按 Broker 要求增加认证和 TLS，不关闭证书校验；不要把口令留在共享的命令记录中。订阅客户端可在 Windows 或 Linux 主机上运行，必须实际安装对应工具。

## 2. 启动最小发布 {#启动最小发布}

在 taosX 命令行主机上执行，并替换为实际身份和地址：

以下可复制的练习命令仅限独立测试环境：源 taosAdapter 和 MQTT Broker 都在命令执行主机上，源默认测试账户为 `root` / `taosdata` 且未改密，Broker 明确允许无认证连接。生产环境改用获准的身份、实际地址和安全材料，不把默认账户作为部署要求。

<Tabs groupId="operating-system">
<TabItem value="linux" label="Linux">

在 Bash 中执行：

```bash
taosx run -f 'tmq+ws://root:taosdata@127.0.0.1:6041/taosx_out_mqtt?group.id=taosx_out_mqtt_demo&auto.offset.reset=earliest&timeout=never' -t 'mqtt://127.0.0.1:1883?topic=taosx/test/meters&qos=1&version=5.0&client_id=taosx-publish-demo&read_concurrency=1'
```

</TabItem>
<TabItem value="windows" label="Windows">

在 PowerShell 中执行：

```powershell
& 'C:\TDengine\taosx.exe' run -f 'tmq+ws://root:taosdata@127.0.0.1:6041/taosx_out_mqtt?group.id=taosx_out_mqtt_demo&auto.offset.reset=earliest&timeout=never' -t 'mqtt://127.0.0.1:1883?topic=taosx/test/meters&qos=1&version=5.0&client_id=taosx-publish-demo&read_concurrency=1'
```

</TabItem>
</Tabs>

保留 DSN 外侧引号，密码含特殊字符时做 URL 编码，并遵守 [TLS、DSN 与敏感文件](../07-deployment-and-security/06-tls-and-secrets.md) 中的保护要求。`127.0.0.1` 仅指执行该命令的进程所在环境；在容器或 WSL 中执行时，它不自动代表 Windows 宿主机。

| 参数 | 含义 |
| --- | --- |
| 源路径 `taosx_out_mqtt` | TDengine 主题，不是 MQTT Topic。 |
| `group.id` | 固定为专用消费组；无意共享会让多个消费者分摊源分区。 |
| `auto.offset.reset=earliest` | 没有已提交位点时的起点；不强制覆盖原组进度。 |
| 目标 `topic` | MQTT 发布主题，本例固定为 `taosx/test/meters`。 |
| `version=5.0` | MQTT 协议版本，必须与 Broker 一致；还支持 3.1.1。 |
| `client_id` | MQTT 客户端标识，避免与其他在线客户端冲突。 |
| `qos=1` | MQTT 至少一次投递级别；不代表整个数据链路恰好一次。 |
| 目标 `read_concurrency=1` | 本例只建一个发布连接，使 Client ID 与填写值一致；不是源 TMQ 的分区数。 |

目标 `read_concurrency` 未填时按执行环境的可用并行度确定发布连接数；并发大于 `1` 时，各连接会在配置的 Client ID 后追加随机后缀。Broker 按完整 Client ID 授权时，先确认允许的实际标识；不要把它当作采集任务的读取并发，也不填写 `0`。调大前，在固定负载下检查连接数、下游顺序和业务结果，不能只看发送计数。默认值、单位、会话和证书条件统一见 [MQTT 发布参数](../09-reference/03-dsn-and-parameters.md#mqtt-publish-options)。

### 2.1 检查源订阅范围 {#检查源订阅范围}

需要追读已落盘记录时，核对源 DSN 的 `experimental.snapshot.enable` 和源保留范围；只设置 `earliest` 不代表已经选中全部历史数据。`client.id` 是可选的 TMQ 客户端标识，和目标 MQTT 的 `client_id` 是两个不同的字段。快照、主题、起点和已提交位点的主要规则见 [TMQ 持续同步](../04-migration-and-sync/02-tmq-sync.md)。

MQTT 目标的 `version` 和 `client_id` 必须明确填写，`topic` 必填；未填写 `qos` 时默认为 `0`，本例主动使用 `1`。协议版本使用 `3.1.1` 或 `5.0`；不要把 Broker 的产品版本数字当作协议版本，也不要把 MQTT 3.1 当作本页支持的独立协议模式。

## 3. 发送一条源记录并验收消息 {#发送一条源记录并验收消息}

在源集群的 taosExplorer“数据浏览器”或 taos CLI 中执行：

```sql
INSERT INTO taosx_out_demo.meter_1 VALUES (NOW, 23.5);
SELECT ts, value, site FROM taosx_out_demo.meter_1 ORDER BY ts;
```

记录实际主时间戳，在订阅客户端查找对应的消息。数据消息包含 `data` 和 `offset`；`data` 中应有查询投影的 `ts`、`tbname`、`value`、`site`，值为 `23.5`、`meter_1`、`lab`；`offset` 包含源库、TMQ 主题、vgroup 和位置。时间要和源记录对应，不要只比较接收时间。

也可以用 MQTTX 图形客户端：创建连接，填写同一 Broker 的实际主机、端口、协议和认证，使用另一个唯一的 Client ID；连接成功后订阅 `taosx/test/meters`，再写源记录。在收到的消息详情中检查上述字段和值。MQTTX 的订阅 Client ID 不要复用 taosX 的发布 Client ID，否则可能相互断开对方连接。

以下只示意本页记录的 JSON 封装；`ts`、`vgroupId` 和 `offset` 按实际结果核对，不要期待和示意数字一致：

```json
{"data":{"ts":1795132800000,"tbname":"meter_1","value":23.5,"site":"lab"},"offset":{"database":"taosx_out_demo","topic":"taosx_out_mqtt","vgroupId":2,"offset":8}}
```

:::note

再写入新时间点和新数值，确认持续发布。Broker 连接成功或 taosX 状态正常，都不能替代下游收到并能解析业务字段的验收。订阅者晚于发布启动时，不要假定 Broker 会为它保留所有历史消息。

:::

发布不设置 Retain，后来才订阅的客户端不能依赖保留消息取得此前记录；要先订阅，再写入新时间数据验收。Broker 自身的持久会话配置和 Retain 是两种不同的机制，不能相互替代。

## 4. 元数据与动态 Topic {#元数据与动态-topic}

需要发布结构等元数据时，源主题必须包含所需元数据，并在源 DSN 中选择对应的发布选项；本例查询主题只用于数据验证。目标 `meta_topic` 可单独指定，未指定时回退到数据 Topic。元数据和数据的消息格式不同，下游要明确区分。

动态 Topic 支持源库、源主题、vgroup 和表名等变量，但不同事件提供的变量并不相同。模板引用不存在的变量可能导致当前消息被丢弃；先用实际数据和元数据预览验证，不能把查询投影中的每个字段都当成路由变量。

| 模板变量 | 可用场景 | 示例 |
| --- | --- | --- |
| `{database}`、`{tmq_topic}`、`{vgroup_id}` | 源上下文，数据和元数据 | `taosx/{database}/{tmq_topic}`。 |
| `{stable}` | 含超级表信息的元数据事件 | 不要假定所有数据消息都有该变量。 |
| `{table}` | 含表信息的数据，或建表/改表/删表事件 | 普通表和子表按实际事件分别验证。 |

`meta_topic` 未填写时回退到 `topic`，但共用 Topic 不会自动统一消息结构。需要源端元数据的任务要使用包含该信息的主题和 `with.meta` 等源选项；`with.meta.delete`、`with.meta.drop` 分别影响数据删除、表删除事件，先明确下游如何处理，不能只打开开关就认为已经有完整的恢复能力。

## 5. 故障排查 {#故障排查}

| 症状 | 下一步 |
| --- | --- |
| 发布连接失败 | 从 taosX 主机核对 Broker 网络、协议、TLS、认证和 Topic 发布 ACL。 |
| 订阅者没有消息 | 先确认订阅者已启动且 Topic 一致，再查源端新写入、源主题范围、消费组和 taosX 日志。 |
| 客户端反复掉线 | 查 MQTT Client ID 是否重复、认证或证书是否失效。 |
| 新增多个连接后被拒绝 | 核对 `read_concurrency`、Broker 连接限额和追加后缀的实际 Client ID 授权；先按本页单连接例验证。 |
| 固定 Topic 正常，模板 Topic 少消息 | 查模板缺失变量与实际生成名称，先回到受控固定 Topic 验证。 |
| 下游解析失败 | 对照 `data`/`offset` 消息封装和实际类型，不直接按原始 SQL 行文本解析。 |

其他任务、写入和运行问题见 [按症状排障](../08-operations/06-troubleshooting.md)。

## 6. 停止与恢复 {#停止与恢复}

前台按 `Ctrl+C` 停止。继续时保留同一个源主题和消费组，核对原来的可读范围和新消息；不要只修改起点参数就假定能重读所有历史。

MQTT 发布的 TMQ 源使用自动提交，源位点推进不代表 Broker 或业务订阅者已经确认处理。MQTT QoS 不能把两个环节变成同一事务；故障后既要检查重复，也要检查缺口。下游需要适合业务的幂等处理，缺失数据要按源端仍保留的范围制定补发方案，不能只用已推进的位点判断发布是否完整。

`clean_session=false` 也不提供完整恢复保证。MQTT 5.0 下，它请求的会话过期时间为 `60` 秒，实际取决于 Broker；并发大于 `1` 时 Client ID 带随机后缀，重启后只看配置值相同，不能认定会继续原会话。恢复仍要按源范围和下游数据核对，不要靠更换消费组或只改会话开关跳过验收。

## 7. 限制 {#限制}

MQTT 发布不能替代完整数据库备份，下游也不保证能自动还原所有结构变化。消费组、源 WAL、Broker 会话和下游持久化各有边界，需要分别规划和演练。

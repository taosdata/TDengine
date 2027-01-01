---
slug: /data-ingest-and-delivery/quick-start/opc-ua/
title: "从 OPC UA 采集第一个点"
description: "从 OPC UA 采集第一个点"
sidebar_label: OPC UA 采集
---

# 从 OPC UA 采集第一个点 {#从-opc-ua-采集第一个点}

本节的示例轮询一个允许改值的 OPC UA 数值点，先确认当前值入库，再修改点值，核对新值和源时间戳。示例使用 `Double` 类型和毫秒精度目标库；验收通过后，再按完整指南增加点位。

操作入口：taosExplorer → 数据写入；准备和验收 SQL 在目标集群的“数据浏览器”或 taos CLI 中执行。

数据从 OPC UA Server 写入 TDengine，实际采集由 taosX 或任务选择的 taosX-Agent 执行。采集主机需要匹配版本的 OPC 连接器插件，执行身份需要源端浏览和读取权限；另需任务管理权限，以及目标端的建表和写入权限。

## 1. 前置条件 {#前置条件}

### 1.1 确认采集主机与测试点 {#确认采集主机与测试点}

请 OPC UA 管理员提供端点地址、安全模式、安全策略、身份认证方式，以及一个可读、允许改值且提供源时间戳的 `Double` 测试点。记录完整 NodeId、当前值和源时间戳；没有改值权限时，请管理员配合验收。

:::warning

只修改已获授权的测试点，不要修改生产业务点，也不要为完成测试而降低生产服务端的安全策略。

:::

后文以 `ns=2;s=Demo/Temperature` 说明配置。它不是 OPC UA Server 的默认点位；使用其他点位时，同步替换命名空间、节点筛选条件和验收表名。

在实际采集主机上确认插件已安装，并检查到 OPC UA Server 的连通性。浏览器能访问 taosExplorer，不能证明采集主机的插件和网络可用。安全模式为 `Sign` 或 `SignAndEncrypt` 时，提前准备客户端证书和私钥，并让 OPC UA Server 信任该证书。

### 1.2 准备目标数据库 {#准备目标数据库}

由有权限的 TDengine TSDB 管理员创建独立测试库，或使用已有的独立测试库。如果同名库已存在且不用于本次测试，换用新名称并同步修改后续配置：

```sql
CREATE DATABASE taosx_opc_demo PRECISION 'ms';
```

## 2. 最小配置与启动 {#最小配置与启动}

1. 在 **数据写入** 页面点击 **+新增数据源**。名称填写 `quickstart_opcua`，类型选择 **OPC UA**，目标数据库选择 `taosx_opc_demo`。
2. 需要代理时，选择已上线且能访问 OPC UA Server 的 taosX-Agent。**OPC UA 服务地址** 按 `主机:端口/路径` 填写：从管理员提供的 `opc.tcp://` 端点中去掉协议前缀，保留实际端口和路径。按源端要求配置安全模式、安全策略和身份认证，点击 **连通性检查**。
3. **点位集** 选择 **选择数据点位**。按测试点选择命名空间，并填写节点 ID 表达式。对于 `ns=2;s=Demo/Temperature`，命名空间选择 `2`，表达式填写 `^ns=2;s=Demo/Temperature$`。点击 **查看点位列表**，确认只匹配这个点，类型为 `Double`。
4. 超级表名填写 `quick_opc_{type}`，表名称填写 `t_{ns}_{id#/_}`，值列名称填写 `val`，值变换留空。时间戳列选择 `original_ts`（源端原始时间戳），时间戳列名填写 `ts`。
5. **采集模式** 显式选择 `observe`，采集间隔填写 `5` 秒。检查其他高级选项，本次不启用自动新增点位或告警与事件模式。
6. 提交并确认任务启动。保持测试点可读，记录一轮采集前后的源值和源时间戳。

测试点不是 `Double` 时，按实际类型调整映射和验收，不能将字符串点直接套入本节的数值示例。不要使用会纳入全部生产点位的宽泛筛选规则。

## 3. 本例必须明确的配置 {#本例必须明确的配置}

服务地址从实际采集主机的角度填写。`127.0.0.1` 或 `localhost` 指 taosX 或所选 taosX-Agent 所在主机；OPC UA Server 在另一台主机时，填写该主机可访问的服务端地址。

`observe` 按间隔读取当前值，`subscribe` 按服务端数据变化上报。本节显式选择 `5` 秒轮询，这个值不是默认采集间隔。

`{type}` 按值类型展开，`Double` 对应超级表 `quick_opc_double`；本节 NodeId 的子表为 `t_2_Demo_Temperature`。点名或命名空间不同时，以预览和目标表列表中的实际名称为准。

`original_ts` 使用源时间戳作为目标主键。源时间戳缺失时会使用回退时间，不能据此判定源值刚刚更新；规则见 [普通点值的时间解释](../08-operations/05-tuning-and-resources.md#查看-opc-普通点值留存)。本节要求测试点提供源时间戳，按目标库的毫秒精度比较，不要求保留毫秒以下部分。

安全连接、点位筛选和映射规则见 [OPC UA](../03-data-ingestion/06-industrial/opc/opc-ua/index.md)。[OPC UA 告警与事件](../03-data-ingestion/06-industrial/opc/opc-ua/06-alarms-and-events.md) 使用不同模型，不适用本节的点值验收。

## 4. 验收 {#验收}

### 4.1 核对首次采集

等待至少一个采集间隔和批次发送时间，在目标集群的“数据浏览器”或 taos CLI 中执行：

```sql
SELECT ts, CAST(ts AS BIGINT) AS ts_ms, val
FROM taosx_opc_demo.`t_2_Demo_Temperature`
ORDER BY ts DESC LIMIT 10;
```

子表名含大写字母，保留反引号并使用实际生成的表名。查询结果至少有一条记录，其 `val` 与源端读值一致，`ts_ms` 与源时间戳换算后的毫秒值一致。使用时间字符串比较时，先统一源端和查询客户端的时区。

### 4.2 修改测试点并再次核对

请 OPC UA 管理员将测试点改为可识别的新值，例如 `26.5`，确认源端读取正常且源时间戳已更新。记录新值和时间戳，等待至少一个采集间隔和批次发送时间，再执行上述查询。

新记录的值和源时间戳都与这次修改对应，才算通过。只出现新值、但时间不符合预期时，继续检查时间戳配置和源端读值。

:::note

使用 `original_ts` 时，多轮轮询如果仍取得同一源时间戳，目标行数不一定增加。不能把“每五秒增加一行”作为成功条件。

:::

查不到记录时，先按 [首次接入无数据](05-no-data.md) 检查。完整配置和限制见 [OPC UA](../03-data-ingestion/06-industrial/opc/opc-ua/index.md)；停止与恢复见 [重启、断点与存储转发](../08-operations/04-restart-and-recovery.md)，其他症状见 [按症状排障](../08-operations/06-troubleshooting.md)。

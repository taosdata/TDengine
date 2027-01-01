---
slug: /data-ingest-and-delivery/data-ingestion/industrial/opc-ua/ignition/
title: "接入 Ignition OPC UA Server"
description: "接入 Ignition OPC UA Server"
sidebar_label: Ignition
---

# 接入 Ignition OPC UA Server {#接入-ignition-opc-ua-server}

:::info

接入 Ignition 的 OPC UA Server，重点在 Gateway 端：监听地址要能被采集主机访问，安全策略、用户源和 Tag Provider 权限要与 taosX 一致。客户端证书首次提交后处于隔离状态，需管理员核对后 Trust，再读取测试点并验收。

:::

操作入口：Ignition Gateway 管理界面；taosExplorer → 数据写入 → OPC UA。

先确认 Ignition 的端点发布、证书信任和源端授权，再按 [OPC UA](index.md) 准备目标库、配置点位模型、验收入库。证书准备见 [OPC UA 客户端证书](01-certificates.md)。

## 1. 源端准备 {#源端准备}

由 Ignition 管理员在 Gateway 的 **Config → Connections → OPC → OPC UA Server Settings** 核对以下设置。修改监听、策略或权限前，先确认影响和维护窗口，不要为接入测试直接改生产配置。

| 项目 | 需要确认的值 | 判断方法 |
| --- | --- | --- |
| Bind Port | 现场实际端口；常见示例为 `62541` | 和提供给采集主机的端点一致，不要用 Gateway HTTP 管理端口代替。 |
| Bind Addresses | 允许采集主机访问的网络接口 | 只监听 `localhost` 时远端无法连接；优先绑定必要的接口，不要求一律开放 `0.0.0.0`。 |
| Endpoint Addresses | 采集主机能解析和访问的地址 | 不要向远端客户端发布只有 Server 自己能访问的 `localhost`。 |
| Security Policies / Security Mode | 两端都支持、且安全策略允许的组合 | 例如现场启用 `Basic256Sha256` 和 `SignAndEncrypt` 时，taosExplorer 选同样的组合。 |
| User Source | 包含实际接入用户的用户源 | `default` 和 `opcua-module` 是不同的用户源，不能只看用户名相同就认为账户有效。 |
| Permissions / Tag Provider 权限 | 实际用户或角色的浏览、读取和订阅权限 | 普通采集不要因为旧示例勾选了全部权限而申请 Write 或 Call 权限。 |

请管理员提供一个允许读取的测试点，给出类型、值和时间，防火墙只允许所需的采集主机访问端点。TCP 可达后，还要完成下面的证书和用户授权检查。

### 1.1 对照源端配置位置 {#对照源端配置位置}

下图为 Ignition v8.3.4 界面示意，显示 **General Settings** 中监听、发布地址和安全策略的位置。图中的主机名、地址和用户源是示例，不要直接复制到现场；其他 Ignition 版本以其管理菜单为准。

![Ignition 的监听接口与端点发布地址位置](../../../../../assets/opcua-ignition-01.webp)

只在 `localhost` 上监听时，跨主机采集无法连接。请管理员在 **Bind Addresses** 中配置获准的接口，在 **Endpoint Addresses** 中添加实际采集主机能访问的地址，再按现场变更流程保存。需要确认监听结果时，由源管理员在 Ignition Windows 主机的 PowerShell 中执行下面的只读命令；端口改成现场实际值：

```powershell
Get-NetTCPConnection -LocalPort 62541 -State Listen | Select-Object LocalAddress,LocalPort,OwningProcess
```

`LocalAddress` 为 `127.0.0.1` 或 `::1` 时，只允许该主机访问；绑定实际网卡地址时，只接受对应接口的连接。`0.0.0.0` 或 `::` 表示监听所有对应的 IP 接口，仍然要靠防火墙和授权限制访问。没有结果时检查服务和端口；有监听结果也不能证明远端防火墙已经放通。

![Ignition 中安全策略安全模式与用户源的配置位置](../../../../../assets/opcua-ignition-05.webp)

上图选中 `Basic256Sha256`、`SignAndEncrypt`，并使用 `default` 用户源，只说明该组合的配置位置；实际账户属于其他已配置用户源时，用对应的用户源。进入 **Permissions** 和 **Default Tag Provider Permissions**，分别审核浏览、读取和订阅需要的权限，不要按旧示例无条件授予 Write、Call 或所有角色权限。

## 2. 安全连接与信任 {#安全连接与信任}

1. 准备带正确应用 URI 的客户端证书和私钥。在 taosExplorer 填写 Ignition 的 `主机:端口/路径`，模式和策略与源端一致，上传安全通道证书和私钥。
2. **认证** 单独选择源端允许的方式。用户名密码必须来自已选的 User Source；使用证书用户身份时，还要有源端的对应映射，不能把通道证书自动当成用户授权。
3. 第一次检查连接后，请管理员进入 **Config → Connections → OPC → Security → Server**，在 **Quarantined Certificates** 中找到刚提交的证书。
4. 管理员核对指纹、主体、SAN 和有效期后执行 **Trust**，确认证书移到 **Trusted Certificates**。不要批量信任所有隔离证书。
5. 再次检查连接，浏览并只选择一个测试点，启动后核对目标点值和源时间。证书已经信任但用户无权读点时，继续检查用户源和 Tag Provider 权限。

:::warning

如果现场已经批准隔离的匿名测试，可以选择该端点允许的匿名身份；匿名身份仍然可以使用加密通道。不要把“匿名”一概理解成“没有加密”，也不要为排错关闭生产端点的安全设置。

:::

## 3. 按症状检查 {#按症状检查}

| 症状 | 下一步 |
| --- | --- |
| 跨主机超时 | 检查监听接口、发布地址、DNS 和防火墙方向，再查实际采集主机，不是浏览器主机。 |
| `StatusBadIdentityTokenInvalid` | 检查端点允许的用户令牌类型和所选认证方式，不要盲目改成匿名。 |
| `StatusBadUserAccessDenied` | 检查用户是否存在于所选用户源，并检查角色和点读取权限；不要无条件更换 User Source。 |
| `StatusBadCertificateUriInvalid` | 返回证书页检查 SAN URI，重新签发后重新审核信任。 |
| `StatusBadSecurityChecksFailed` | 对照策略、模式、信任、证书有效期和系统时钟。 |

验收要同时保留实际端点、安全组合、授权身份、命中点数和目标端的新记录；不要只保存一张“连通性检查成功”的截图。服务端变更的回退由 Ignition 管理员按原配置执行，taosX 任务恢复后再核对点表和新值。

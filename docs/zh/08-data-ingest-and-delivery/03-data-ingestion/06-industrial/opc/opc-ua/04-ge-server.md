---
slug: /data-ingest-and-delivery/data-ingestion/industrial/opc-ua/ge-server/
title: "接入 GE CSS OPC UA Server"
description: "接入 GE CSS OPC UA Server"
sidebar_label: GE 服务端
---

# 接入 GE CSS OPC UA Server {#接入-ge-css-opc-ua-server}

GE CSS OPC UA Server 接入的重点在源端：管理员要提供端点、实际启用的模式和策略、只读账户和测试点，并批准客户端证书、关联有读权限的用户。通道建好后仍要单独验证用户认证和读值，旧示例算法不能当作现场基线。

操作入口：GE OPC UA Server 主机的配置工具；taosExplorer → 数据写入 → OPC UA。

:::note

配置 GE 接入时，分别核对安全通道证书、证书关联的源端用户和 OPC UA 用户认证方式。通道签名加密不代表已经取得用户读取权限；认证页也不是再次上传安全通道证书的地方。

:::

## 1. 准备材料 {#准备材料}

请 GE 管理员提供端点路径，如 `源主机:端口/GeCssOpcUaServer`，允许的安全模式、策略、用户认证方式、只读账户和一个测试点。按 [OPC UA 客户端证书](01-certificates.md) 生成 PEM 证书和私钥，记录 SHA1 指纹，作为厂商配置中的证书标识。

:::warning

旧部署示例使用 `SignAndEncrypt + Basic128Rsa15`，但这不是所有 GE 版本的默认或推荐安全基线。必须和管理员确认现场启用、且经安全策略批准的算法；不要为匹配示例而在生产端点启用较弱的策略。

:::

## 2. 配置并批准证书 {#配置并批准证书}

1. 在 taosExplorer 创建 OPC UA 任务，填入实际 `主机:端口/路径`，选择源端实际启用的模式和策略。
2. **连接配置** 的安全证书和私钥分别上传客户端 PEM 证书和配对的私钥；不要用下载的 Server 证书代替。
3. **认证** 选择端点允许的 Anonymous、Username 或 Certificates。只在源端明确允许匿名时才选 Anonymous；Certificates 需要源端单独启用的用户证书身份及白名单，不要因为用了加密通道就默认选它。
4. 检查连接。如果证书未获信任，请管理员在 GE Server 配置的 **Security Certificate / User Association** 中添加或选择这个客户端证书。
5. **Certificate Identifier** 使用实际证书 SHA1 指纹，按界面格式去掉冒号；**Privileges User Name** 关联有必需读权限的 GE 用户，不要直接照抄管理员账户。
6. 审核保存后重新检查连接，浏览一个已授权点。后续建模、启动和新值核对按 [OPC UA](index.md) 完成。

## 3. 故障排查 {#故障排查}

| 现象 | 检查 |
| --- | --- |
| `read header failed: EOF` | 只表示连接被关闭；结合 Server 日志检查证书信任、用户关联、策略和网络，不要把所有的 EOF 都当成证书问题。 |
| `StatusBadSecurityChecksFailed` | 模式、策略、证书和私钥是否匹配，证书是否被批准；不要直接改用旧示例中的算法。 |
| `StatusBadCertificateUriInvalid` | SAN 中的应用 URI 是否为 `urn:taosx-opc:client`。 |
| 通道成功但用户认证失败 | 用户认证页和源端允许的方式是否一致，是否把通道证书错当成了用户身份。 |
| 能浏览但读值失败 | 证书关联用户和实际认证用户的读取权限、测试点状态和质量。 |

证书更新后要重新核对指纹和用户关联，只在 taosExplorer 替换文件不够。维护后验收源值、源时间和目标端的新记录；保留现用证书的受控副本和原关联配置，私钥不要附进工单。

其他任务、写入和运行问题见 [按症状排障](../../../../08-operations/06-troubleshooting.md)。

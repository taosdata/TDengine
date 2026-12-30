---
slug: /data-ingest-and-delivery/deployment-and-security/tls-and-secrets/
title: "TLS、DSN 与敏感文件"
description: "TLS、DSN 与敏感文件"
sidebar_label: TLS 与敏感文件
---

# TLS、DSN 与敏感文件 {#tlsdsn-与敏感文件}

:::info

本页说明 TLS、文件权限和 DSN 保护的作用、边界，以及各条链路的配置位置和验收点。配置时要沿实际连接方向逐段核对，不能只改浏览器地址，也不能靠忽略证书校验通过验收。

:::

操作入口：taosX、taosExplorer、taosAdapter、taosd 与 Agent 所在主机的配置和证书管理。

TLS 保护传输，文件权限保护主机中的秘密，DSN 保护减少特定管理输出和运行下发中的敏感值暴露。三者作用不同，不表示所有配置和备份已加密存储。

## 1. 逐跳配置，不只改浏览器地址 {#逐跳配置不只改浏览器地址}

| 链路 | 配置位置 | 验收 |
| --- | --- | --- |
| 浏览器 → Explorer | Explorer HTTPS 与证书 | 浏览器按受信任名称访问，无证书错误 |
| Explorer → taosX HTTP | taosX `[serve]` 的 `ssl_cert`、`ssl_key`、`ssl_ca`，及 Explorer 后端地址 | 从调用方验证证书链和实际 API 连接 |
| `xnoded` → taosX gRPC | Xnode 注册 URL 使用 `https://`；taosX gRPC 证书；`xnoded` 的 `--rpc-ca-cert` 或 `XNODED_RPC_CA_CERT` | 从实际管理守护进程验证证书链、访问名称和任务下发；不受信任的服务端证书或名称不匹配必须失败 |
| Agent → taosX gRPC | taosX 的 `grpc_ssl_cert`、`grpc_ssl_key`、`grpc_ssl_ca`；Agent HTTPS 端点和 CA | 从 Agent 主机验证连接，代理和任务均正常 |
| taosX → taosAdapter | 目标 DSN 使用实际启用 TLS 的 `taos+wss://` 端点 | 任务成功读写，并核对数据 |
| 外部源 → 采集进程 | 对应连接器的安全设置 | 按源协议核对认证、服务器身份和实际采集 |

不要给所有源套用同一个 `tls.enabled` 字段；Kafka、MQTT、OPC UA 等安全机制及参数不同。OPC UA 的证书信任和消息安全，并不等于把端点换成 HTTPS 就行。

`xnoded` 按 Xnode 注册 URL 连接 taosX gRPC。`taosx-host:6055` 这类无协议地址会补为 `http://`，不启用 TLS；使用 TLS 时注册为 `https://taosx-host:6055`，并配置管理端信任 CA。当前实现中，仅改为 HTTPS 但未配置 `--rpc-ca-cert` 或 `XNODED_RPC_CA_CERT` 时，连接虽加密却不校验服务端证书，不能据此通过安全验收。

受管 `xnoded` 继承启动它的 `taosd` 进程环境。在可能运行该守护进程的主机上，通过 `taosd` 的实际服务或容器环境设置 `XNODED_RPC_CA_CERT=/etc/taos/certs/ca.pem`，确保服务账户可读取文件；不要把它写成 `taos.cfg` 字段。独立启动守护进程时使用 `--rpc-ca-cert /etc/taos/certs/ca.pem`。新增或更改 `taosd` 启动环境后，须在维护窗口重启对应 `taosd` 服务或容器，确认新启动的 `xnoded` 继承该设置；仅执行 `RESTART XNODE` 不会刷新已运行的 `taosd` 环境。随后验收注册、任务下发及不受信任的服务端证书/名称不匹配的拒绝行为。Agent 的 CA 配置不会替代这条管理链路的配置。

## 2. taosX 证书片段 {#taosx-证书片段}

以下为 Linux taosX 主机的配置示意，文件由安全管理员提供，必须替换实际路径。Windows 使用该服务可读取的绝对路径，例如 TOML 字面量字符串 `'C:\TDengine\certs\server.pem'`。gRPC 未单独指定证书时可复用 HTTP 证书配置，独立指定时必须核对两套证书。

```toml
[serve]
ssl_cert = "/etc/taos/certs/server.pem"
ssl_key = "/etc/taos/certs/server-key.pem"
ssl_ca = "/etc/taos/certs/ca.pem"
grpc_ssl_cert = "/etc/taos/certs/grpc.pem"
grpc_ssl_key = "/etc/taos/certs/grpc-key.pem"
grpc_ssl_ca = "/etc/taos/certs/ca.pem"
```

:::warning

证书名称必须匹配客户端访问的 DNS 名称，服务身份可读私钥，调用方信任签发链。变更前保存原配置、安排中断窗口；按部署方式重启需要应用变更的组件，再依次查 TLS、身份连接和业务样本。不要用忽略证书校验或退回明文的方式让验收通过。完整链路说明见 [传输安全](../../11-security-guide/02-full-trace-transport.md)。

:::

## 3. DSN 和文件中的秘密 {#dsn-和文件中的秘密}

DSN 可能包含用户名、密码、Token 和证书材料。URL 编码只解决语法歧义，不是加密。终端历史、进程命令行、服务定义、任务导出和日志都可能暴露它们；把密码先放环境变量再拼入命令行，也不消除进程参数泄露风险。

连接器支持 `@文件` 时，按该字段的确切规则使用，不能假定所有 DSN 值均支持。文件路径以实际读取该字段的进程所在主机为准；Agent 场景尤其要核对采集主机和数据目录。例如 Kafka keytab 的文件解析规则和通用 CA 文件规则不同，见 [Kafka](../03-data-ingestion/04-messages/01-kafka.md)。

备份链、持久化队列、归档和原始留存可能含业务数据，任务导出及身份迁移文件可能含凭据。按数据敏感级别控制目录 ACL、复制渠道和保留，诊断文件也必须遵守这些要求。

## 4. Xnode DSN 保护的部署边界 {#xnode-dsn-保护的部署边界}

Linux 支持通过共享 RSA-2048 密钥保护指定管理输出与运行时下发；Windows 上仅 TDengine 企业版支持同一机制，Windows 社区版不支持开启保护。配置方式为 taosd 设置 `xnodeDsnProtection`、`xnodeDsnPublicKeyFile`、`xnodedDsnPrivateKeyFile`，Explorer 设置 `xnode_dsn_private_key_file`，taosX 在 `[serve]` 设置同名私钥路径。

公钥部署到可能运行 mnode 的节点；同一私钥必须部署到需要读取它的 Explorer、管理守护进程和 taosX 主机，各自主机路径可以不同，内容必须一致。它不会自动复制，不改变服务器中 DSN 的存储方式。私钥为 PKCS#8 PEM，公钥为 SubjectPublicKeyInfo PEM；完整生成、分发和回退见 [Xnode DSN 保护](../../11-security-guide/08-security-hardening.md#xnode-dsn-protection)。

启用、替换密钥或回退必须在统一维护窗口协调相关组件版本与重启，不支持热加载、部分实例轮换或混合版本运行。Windows 上仅可在 TDengine 企业版中启用该功能；Windows 社区版开启保护会返回 `TSDB_CODE_NOT_SUPPORTED_IN_WINDOWS`。不要照抄 Linux 密钥部署来绕过平台或版本限制。

启用后检查 `SHOW XNODE TASKS;`、`SHOW XNODE JOBS;` 输出中的敏感值是否已脱敏，并验收实际任务。输出中的 `******` 不是可直接用于命令行认证的真实密码；管理修改中的掩码可以表示保留原值，不能当作通用的秘密恢复方法。普通任务导出也可能保留这些掩码，导入和复制创建新任务时不能据此恢复凭证。真实凭证须另外受控备份，恢复前补齐；不要关闭保护来获取秘密。操作要求见 [导出与导入任务](../08-operations/01-daily-operations.md#导出与导入任务)。

## 5. 故障排查 {#故障排查}

S3 转储和恢复的证书身份校验边界见运维指南的 [数据备份和恢复](../../12-operations-and-tooling/02-operations/10-backup.md)。不要把这处 taosX 服务端证书配置当作 S3 客户端身份校验的保证。

TLS 失败先查访问名称、有效期、证书链和服务读取权限；代理端点协议与监听不一致时修正配置，不能只重试 Token。DSN 保护失败先检查全部实例版本、密钥内容与路径、服务是否重启；保留错误且不输出私钥。需要支持时按 [诊断包与工单](../08-operations/09-diagnostics.md) 提供必要材料。

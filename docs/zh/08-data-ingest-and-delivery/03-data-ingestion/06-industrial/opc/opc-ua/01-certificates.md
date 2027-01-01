---
slug: /data-ingest-and-delivery/data-ingestion/industrial/opc-ua/certificates/
title: "OPC UA 客户端证书"
description: "OPC UA 客户端证书"
sidebar_label: 客户端证书
---

import Tabs from '@theme/Tabs';
import TabItem from '@theme/TabItem';

# OPC UA 客户端证书 {#opc-ua-客户端证书}

OPC UA 的 `Sign` 或 `SignAndEncrypt` 通道要准备客户端证书和配对私钥，并由 Server 管理员批准信任。证书 SAN 要包含 `URI:urn:taosx-opc:client`，上传后先查连通性，通道证书不能代替用户授权。

操作入口：证书准备主机的 PowerShell 或 Bash；taosExplorer → 数据写入 → OPC UA → 连接配置；OPC UA Server 的证书信任管理页面。

:::info

安全模式为 `Sign` 或 `SignAndEncrypt` 时，需要客户端证书和配对的私钥，并由 Server 管理员信任证书。安全通道证书用于建立签名或加密通道，用户认证决定访问身份，两者需要分别配置。

:::

## 1. 前置条件 {#前置条件}

- 准备 OpenSSL 命令行工具，执行 `openssl version` 确认可用。Windows 也可以使用 Git for Windows 自带的 `C:\Program Files\Git\usr\bin\openssl.exe`。
- 证书和私钥使用 PEM 格式。从 Server 下载的服务端证书、DER 文件或 PKCS#12 文件，不能直接填入客户端证书字段。
- 客户端应用 URI 为 `urn:taosx-opc:client`，证书的 Subject Alternative Name（SAN）必须包含 `URI:urn:taosx-opc:client`。
- 由安全管理员确认算法、有效期、签发机构和私钥保管方式。以下自签名、365 天示例用于隔离联调；生产环境按组织的证书策略签发，不要把这个示例有效期当作产品要求。

## 2. 生成证书与私钥 {#生成证书与私钥}

:::tip

证书可以在独立的准备主机上生成，不用在 taosX 主机上操作。以下命令会创建新目录，目录已存在就停止，避免覆盖正在使用的私钥。生成的私钥没有设置口令，只允许相关管理员访问，并通过受保护的渠道上传。

:::

<Tabs groupId="operating-system">
<TabItem value="linux" label="Linux">

在 Bash 中执行。`umask 077` 使新文件只对当前账户开放；不要在共享目录保存私钥。

```bash
set -e
umask 077
certificate_directory="$HOME/taosx-opcua-certificate"
mkdir "$certificate_directory"
cat > "$certificate_directory/client.cnf" <<'EOF'
[req]
distinguished_name = req_dn
x509_extensions = v3_ext
prompt = no
[req_dn]
CN = taosx-opc-client
O = TDengine
[v3_ext]
basicConstraints = CA:FALSE
keyUsage = digitalSignature, nonRepudiation, keyEncipherment, dataEncipherment
extendedKeyUsage = clientAuth, serverAuth
subjectAltName = URI:urn:taosx-opc:client
EOF
openssl req -x509 -newkey rsa:2048 -nodes -days 365 \
  -config "$certificate_directory/client.cnf" \
  -out "$certificate_directory/client_cert.pem" \
  -keyout "$certificate_directory/client_key.pem"
openssl x509 -in "$certificate_directory/client_cert.pem" -noout -subject -dates -ext subjectAltName
openssl x509 -in "$certificate_directory/client_cert.pem" -noout -fingerprint -sha1
```

</TabItem>
<TabItem value="windows" label="Windows">

在 PowerShell 中执行；如果 OpenSSL 不在 PATH，把 `$opensslCommand` 改为实际可执行文件路径。

```powershell
$opensslCommand = 'C:\Program Files\Git\usr\bin\openssl.exe'
$certificateDirectory = Join-Path $HOME 'taosx-opcua-certificate'
if (Test-Path -LiteralPath $certificateDirectory) { throw '目录已存在，请选择新的证书目录。' }
New-Item -ItemType Directory -Path $certificateDirectory -ErrorAction Stop | Out-Null
$configuration = @'
[req]
distinguished_name = req_dn
x509_extensions = v3_ext
prompt = no
[req_dn]
CN = taosx-opc-client
O = TDengine
[v3_ext]
basicConstraints = CA:FALSE
keyUsage = digitalSignature, nonRepudiation, keyEncipherment, dataEncipherment
extendedKeyUsage = clientAuth, serverAuth
subjectAltName = URI:urn:taosx-opc:client
'@
$configurationFile = Join-Path $certificateDirectory 'client.cnf'
$certificateFile = Join-Path $certificateDirectory 'client_cert.pem'
$privateKeyFile = Join-Path $certificateDirectory 'client_key.pem'
Set-Content -LiteralPath $configurationFile -Value $configuration -Encoding ascii
& $opensslCommand req -x509 -newkey rsa:2048 -nodes -days 365 -config $configurationFile -out $certificateFile -keyout $privateKeyFile
if ($LASTEXITCODE -ne 0) { throw '证书生成失败，不要上传不完整文件。' }
& $opensslCommand x509 -in $certificateFile -noout -subject -dates -ext subjectAltName
& $opensslCommand x509 -in $certificateFile -noout -fingerprint -sha1
```

如果使用 `cmd.exe`，先按上面的 PowerShell 步骤生成 `client.cnf`，再在证书目录中运行 `openssl req -x509 -newkey rsa:2048 -nodes -days 365 -config client.cnf -out client_cert.pem -keyout client_key.pem`。不要同时在两个终端向相同文件生成证书。

</TabItem>
<TabItem value="macos" label="macOS">

使用支持 `x509 -ext` 的 OpenSSL，执行 Linux 页签中的 Bash 命令。这里只在 macOS 上准备证书，不代表可以在 macOS 上运行所有工业采集插件。如果系统自带工具不接受选项，先确认用的是 OpenSSL，不是其他兼容工具。

</TabItem>
</Tabs>

检查输出中是否包含 `URI:urn:taosx-opc:client`，并确认当前时间在证书有效期内。SHA1 指纹只用于某些厂商界面识别和绑定证书，不代表推荐使用 SHA1 签名算法。

## 3. 上传并完成信任 {#上传并完成信任}

1. 在 OPC UA 任务的 **连接配置** 中，将 `client_cert.pem` 上传到 **安全通信证书**，`client_key.pem` 上传到 **安全通信私钥**。英文界面分别是 **Secure Channel Certificate** 和 **Certificate's Private Key**。
2. 按 Server 端点设置一致的安全模式和安全策略；再单独选择匿名、用户名密码或用户证书认证。只有源端明确允许匿名时才选择匿名。
3. 执行一次连通性检查。新证书尚未被信任时，Server 可能拒绝连接；只看第一次失败不能认定证书无效。
4. 请 Server 管理员核对主体、SAN、指纹和有效期，按 [接入 Ignition OPC UA Server](03-ignition.md) 或 [接入 GE CSS OPC UA Server](04-ge-server.md) 的流程批准客户端证书，并完成必要的用户关联。
5. 再次检查连通性，浏览一个已授权的测试点并启动小范围采集，核对目标值和源时间。连通性通过不能代替读值和写入验收。

### 3.1 CLI 的证书文件与用户身份 {#cli-的证书文件与用户身份}

用 `taosx run` 接入时，通信证书和密钥使用 `certificate`、`private_key`，用户证书和密钥使用 `auth_certificate`、`auth_private_key`。每个文件用 `@` 加实际采集主机上的受控绝对路径；路径按 DSN 规则编码，完整 DSN 另加 shell 引号。文件存在还要验证 PEM 能加载、私钥配对、应用 URI、有效期和源端信任，不要把浏览器主机上的路径当成远程 Agent 的文件。

用户证书认证时，不要同时填写 DSN 用户名密码，用户证书和私钥必须成对提供。直接把 PEM 原文放进用户证书字段，不能保证选中用户证书身份；CLI 优先使用上面的 `@文件路径`，不要把 Base64、普通文件名或服务端证书当成同一载体。匿名端点连接成功后，用户证书身份还要单独验证授权。完整参数和入口差异见 [OPC UA 连接参数](../../../../09-reference/03-dsn-and-parameters.md#opcua-connection-options)。

## 4. 故障排查与更新 {#故障排查与更新}

| 现象 | 检查及处理 |
| --- | --- |
| `StatusBadCertificateUriInvalid` | 检查 SAN 的 URI，不要只改证书主题 CN；重新签发后重新信任。 |
| PEM 或私钥加载失败 | 确认上传的是 PEM 和匹配私钥，不是服务端证书、DER 文件或另一套证书的私钥。 |
| `StatusBadSecurityChecksFailed` | 逐项检查模式、策略、证书信任、有效期和主机时钟；不要关闭生产安全策略绕过。 |
| 通道成功但访问被拒 | 继续查用户认证方式、源端账户和点权限，反复更换通道证书解决不了所有权限问题。 |

证书更新会改变需要信任的身份材料。维护前保留现用配置，先批准新证书，再按维护计划更新任务并验收；回退时用原证书和原私钥的配对副本。私钥不要进入截图、日志、工单附件或版本库。

其他任务、写入和运行问题见 [按症状排障](../../../../08-operations/06-troubleshooting.md)。

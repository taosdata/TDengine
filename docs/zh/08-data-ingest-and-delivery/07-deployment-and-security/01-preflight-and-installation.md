---
slug: /data-ingest-and-delivery/deployment-and-security/preflight-and-installation/
title: "安装与部署前检查"
description: "安装与部署前检查"
sidebar_label: 安装与部署
---

import Link from '@docusaurus/Link';

import Tabs from '@theme/Tabs';
import TabItem from '@theme/TabItem';

# 安装与部署前检查 {#安装与部署前检查}

:::info

本页说明在目标主机上手动准备、安装和验收 taosX，不是通过 Apex 安装工具完成的自动安装流程。分别核对安装包、依赖、检查项和验收位置。端口测试要在真实发起连接的主机做；TCP 连通只证明连接建立，不代表任务和目标数据已验收。

:::

操作入口：部署主机的 PowerShell 或 Bash、服务管理器；TDengine 企业版安装包与 taosX-Agent 独立安装包。

taosExplorer 提供图形入口，taosX 执行数据任务，taosd 保存业务数据及任务元数据，taosAdapter 提供 WebSocket/REST 访问，taosKeeper 汇集监控。部署代理后，源读取、插件和源端证书通常位于代理主机，而不是浏览器主机。

## 1. 核对软件、账户和路径 {#核对软件账户和路径}

| 检查项 | 部署前必须明确 |
| --- | --- |
| 版本与发行包 | 选择已确认支持所需功能且匹配平台、架构的企业版交付，并记录实际版本；代理使用与 taosX 相同版本；连接器依赖另按 [兼容性矩阵](../09-reference/07-compatibility.md) 核对 |
| 主机清单 | 管理集群、taosX、代理、源、目标、监控集群及浏览器的实际位置 |
| 身份与授权 | 操作系统服务账户、Xnode 管理身份、代理 Token、源读取和目标写入账户分别记录 |
| 插件与运行时 | 由实际采集主机提供匹配插件及依赖；换一台 Linux taosX 主机也消除不了 PI、OPC DA 等平台限制 |
| 磁盘与权限 | 数据、日志、缓存、原始留存及备份目录按用途规划；服务账户能按需读写，空间有监控 |
| 时钟与名称解析 | 主机时钟同步，源目标名称从实际执行环境可解析，证书中的名称与访问地址一致 |

:::note

安装按 [TDengine 部署](../../12-operations-and-tooling/02-operations/03-deployment/index.md) 与发行包说明执行。Agent 按 [Agent 部署与维护](03-agent-deployment.md) 单独安装。检查已有服务时，不要重复安装，也不要并行启动第二个 `taosx serve`。

:::

## 2. 按连接方向检查端口 {#按连接方向检查端口}

下表是常用默认值，不是“全部对公网开放”的防火墙清单。更改监听、代理或 TLS 后以实际部署为准；源端端口按对应连接器指南确认。

| 发起端 → 接收端 | 默认端口或范围 | 类型与使用条件 |
| --- | --- | --- |
| 浏览器 → taosExplorer | TCP 6060 | Web 入口，HTTP 或部署的 HTTPS |
| taosExplorer → taosX | TCP 6050 | taosX HTTP API；只允许所需管理来源 |
| Xnode 管理连接、Agent → taosX | TCP 6055 | gRPC；所有需要接管的 taosX 都必须可达 |
| taosX/CLI → taosAdapter | TCP 6041 | 选择 WebSocket/WSS DSN 时使用 |
| 原生客户端、管理连接 → taosd | TCP 6030 | 原生连接；集群跨节点部署另遵循 TDengine 网络要求，不把此行当作完整集群端口表 |
| taosX 等上报方 → taosKeeper | TCP 6043 | 启用监控上报时需要；taosKeeper 还需连接其目标 taosAdapter |
| Agent 发起管理连接 | 配置范围限于 49152–65535；未配置时由系统分配 | 客户端源端口，不是 Agent 对外监听端口或全部数据连接范围；状态防火墙允许已建立连接返回，不把整个范围做公网入站映射 |
| 同一采集主机中的连接器通信 | 回环动态端口 | 部分插件通过 `127.0.0.1` 的动态端口做 IPC，不跨主机开放，也不用固定业务端口替代 |

Agent 的源端口范围由 `[client_port_range]` 配置，启用条件和端点地址限制见 [Agent 专用配置](../09-reference/02-configuration.md#agent-专用配置)；这不能代表所有源协议的端口需求。例如 OPC DA 的 DCOM 网络与身份要求仍需单独规划。taosX 未显式配置监听时可能同时监听 IPv4 和 IPv6 全接口，限制暴露范围的方法见 [服务监听与线程](../09-reference/02-configuration.md#serve-config)。

## 3. 从正确的主机测试 {#从正确的主机测试}

在实际发起连接的主机测试，先用一个已知目标检查，再对第 2 节中实际用到的每条连接重复测试。以下示例在 taosX-Agent 主机测试到 taosX 的 gRPC；将 `taosx-host` 和端口替换为已批准的实际值。

<Tabs groupId="operating-system">
<TabItem value="linux" label="Linux">

在代理 Linux 主机的 Bash 中执行，需要 `nc` 可用：

```bash
nc -z -v -w 5 taosx-host 6055
```

`-z` 仅探测连接而不发送业务数据，`-v` 显示结果，`-w 5` 设置工具的等待上限为 5 秒。检查命令的成功提示和退出码；出现拒绝、解析失败或超时分别定位，不能把所有非零退出码都解释为网络超时。缺少工具时按主机管理规范安装或使用获准的同类探测，不直接变更业务服务。

</TabItem>
<TabItem value="windows" label="Windows">

在代理 Windows 主机的 PowerShell 中执行：

```powershell
Test-NetConnection -ComputerName 'taosx-host' -Port 6055
```

查看 `TcpTestSucceeded`，`True` 表示此 TCP 连接建立成功；`False` 时保留解析地址、源地址与错误信息再定位。权限不足时请系统管理员协助，不要用关闭防火墙代替检查规则。

</TabItem>
</Tabs>

分别从 Explorer、代理、CLI 和监控上报方测试各自需要的链路。TCP 失败时依次查名称解析、服务监听、路由和防火墙；TCP 成功只证明连接建立，不证明 TLS、Token、源权限或数据交付正常。

## 4. 安装后验收 {#安装后验收}

在实际 taosX 主机按所在平台检查服务，再按 [配置文件](../09-reference/02-configuration.md) 核对版本和真实配置路径。以下假定安装包创建的服务名为 `taosx`；自定义部署使用已记录的实际服务，不凭名称相似重启其他服务。

<Tabs groupId="operating-system">
<TabItem value="linux" label="Linux">

```bash
systemctl status taosx --no-pager
systemctl show taosx -p User -p ExecStart -p ActiveState
```

核对 `active (running)`、执行文件和身份；系统服务 `User` 未配置时通常以 root 运行。服务单元不存在时先检查安装和自定义启动方式，缺少默认服务名，不代表进程没有运行。

</TabItem>
<TabItem value="windows" label="Windows">

```powershell
Get-Service -Name taosx
Get-CimInstance Win32_Service -Filter "Name='taosx'" |
  Select-Object Name,State,StartName,PathName
```

核对 `Running`、实际运行账户及启动路径。只看 PATH 中另一份 `taosx.exe` 的版本，不能证明服务用的就是这个文件。

</TabItem>
</Tabs>

权限不足请服务管理员处理，不临时把所有目录设为所有人可写。上述命令只读检查，不会启动或重启服务。

先 [Xnode 注册与维护](02-xnode-registration.md)，按需 [Agent 部署与维护](03-agent-deployment.md)，再选择 [从 Kafka 写入第一条数据](../02-quick-start/01-kafka.md)、[从 OPC UA 采集第一个点](../02-quick-start/02-opc-ua.md) 或实际连接器的一条已知样本，核对目标表、时间、值和标签。最后检查监控仍有新样本，并确认日志和磁盘路径符合规划；这些步骤全部通过才完成部署验收。

<Link id="explorer-login" />

### 4.1 登录 taosExplorer 并进入数据写入 {#登录-taosexplorer-并进入数据写入}

1. 向部署管理员取得 taosExplorer 的实际浏览器地址。默认 HTTP 端口为 `6060`，例如 `http://taosexplorer-host:6060`；启用 HTTPS、反向代理或自定义端口时使用实际地址。`taosexplorer-host` 是占位主机名，不能直接照抄。
2. 打开登录页，使用目标集群中获授权的 TDengine 账户登录。仅在未修改默认密码的隔离测试环境中，用户名为 `root`、密码为 `taosdata`；已修改密码或生产环境使用管理员提供的身份，不更改账户来套用示例。
3. 登录后进入 **数据写入**，点击 **创建新任务**。看不到入口或目标库时，先核对所连集群、版本和账户权限；Xnode 在线情况按 [Xnode 注册与维护](02-xnode-registration.md#注册前确认) 检查。

### 4.2 创建业务任务前检查清单 {#创建业务任务前检查清单}

- [ ] 集群、taosX、taosExplorer 的版本与服务对象已核对，目标 Xnode 在线。
- [ ] 已选择直连或代理；直连时实际 taosX 主机到源端网络及身份可用。
- [ ] 使用代理时，代理到每个所需 taosX 及源端的连接均已检查，向导显示代理正常。
- [ ] 源端插件、运行时、证书和必要文件由实际采集身份读取。
- [ ] 已有目标数据库、测试对象及获准的建表/写入范围，时间精度和保留期合适。
- [ ] 已准备一个可独立核对的源样本和目标验收查询，没有用在线状态代替数据验收。

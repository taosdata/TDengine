---
slug: /data-ingest-and-delivery/deployment-and-security/agent-deployment/
title: "Agent 部署与维护"
description: "Agent 部署与维护"
sidebar_label: 代理管理
---

import Tabs from '@theme/Tabs';
import TabItem from '@theme/TabItem';

# Agent 部署与维护 {#agent-部署与维护}

:::info

本页面向源系统只能从另一台主机访问、连接器依赖需要安装在源端附近的情况，说明 taosX-Agent 的创建、安装和分层验收。代理在线只证明管理连接建立，源端读取和目标入库要单独验收。

:::

操作入口：taosExplorer → 数据写入 → 代理；采集主机的 `agent.toml` 和服务管理。

taosX-Agent 部署在能访问源系统的环境，把采集数据交付给 taosX。能否使用代理、需要哪些插件和运行时，必须按连接器确认；不能因为源端网络隔离，就假定任意协议都能走代理。

## 1. 前置条件 {#前置条件}

代理可以安装在数据源主机，也可以安装在同一网络内能访问源的其他主机；源主机不必因此安装完整 TDengine。taosX 已能直接访问源，依赖也齐全时，不必额外部署代理。

| 检查项 | 通过条件 |
| --- | --- |
| 产品版本 | taosX-Agent 与连接的 taosX 使用相同版本；下载包匹配代理主机平台和架构。 |
| 主机与依赖 | 代理主机装有连接器所需的插件和运行时，详见 [连接器选择矩阵](../03-data-ingestion/01-connector-matrix.md)。PI 和 OPC DA 使用 Windows 采集主机，不提供 Linux 直接采集的对应步骤。 |
| 两段网络 | 代理 → 源端实际端口，以及代理 → 每个预期 taosX 的 gRPC 端口（默认 `6055`）可达。 |
| 账户与权限 | 安装、编辑受控配置及启动服务的账户已授权；代理服务身份可以读取源数据、插件和必要文件。 |
| 目录与现有服务 | 已记录配置、日志、缓存目录及现有服务；不覆盖仍在使用的配置或启动第二个相同实例。 |
| 管理入口 | 能登录 taosExplorer 并创建代理；目标 Xnode 在线。 |

端口方向及自定义值见 [安装与部署前检查](01-preflight-and-installation.md)。Token 是代理连接 taosX 的凭据，不是源数据库密码，也不授予源数据读取权限。

## 2. 创建代理身份 {#创建代理身份}

1. 在浏览器打开 taosExplorer，进入 **数据写入**，打开 **代理** 标签页并点击 **+创建新的代理**。
2. 在 **下载/安装** 步骤点击 Windows 或 Linux 下载链接，获取与代理主机匹配的 taosX-Agent 安装包；下载后将安装包传到实际代理主机，按下方平台说明完成安装。也可从 [TDengine 下载中心](https://taosdata.com/downloads) 获取匹配包。
3. 回到向导点击 **下一步**，填写能识别采集位置的唯一名称，再继续生成认证 Token。
4. 保存向导提供的 `endpoint` 和 `token` 到代理主机的受控配置，具体操作见下一节。Token 丢失不能从原创建向导找回，按代理管理流程重新创建；不要为找回 Token 导出含秘密的诊断材料。
5. 多节点时确认生成的端点覆盖所有预期 Xnode。以后新增节点不会自动写回已有 `agent.toml`，需要计划更新。

浏览器下载的位置不代表服务的安装位置。`endpoint` 要能从代理主机访问；除非 taosX 与代理确实在同一主机上，否则不能照抄 `localhost:6055`。

:::warning

在同一浏览器会话中连续创建多个代理时，每次都核对向导当前显示的 `endpoint`，不要假定它一定恢复为集群默认值。为另一工厂或采集主机复制配置前，确认该主机能访问所有列出的端点，并使用本次创建生成的 Token；不能沿用上一代理的认证值。

:::

代理名称用于在任务中选择代理。为不同工厂或采集主机使用可区分的名称；向导生成 Token 后立即保存，不在截图、工单或公开文档中展示实际值。

### 2.1 安装并核对版本 {#安装并核对版本}

<Tabs groupId="operating-system">
<TabItem value="linux" label="Linux">

在获准安装的 Linux 代理主机将下载包解压到独立目录，进入包含 `install.sh` 的解压目录，审核包内安装说明后执行：

```bash
sudo ./install.sh
taosx-agent -V
```

第一条命令会安装组件并可能改变服务状态，应在批准的维护窗口执行。第二条输出应与所连接 taosX 的实际交付版本一致，并确认该交付支持所需采集能力；版本号可能没有 `v` 前缀。命令找不到时检查安装日志及实际程序位置，不直接启动解压目录中的第二份代理进程。

</TabItem>
<TabItem value="windows" label="Windows">

在获准安装的 Windows 代理主机双击下载的安装包，按安装向导完成安装。默认安装位置为 `C:\TDengine`；采用其他路径时，后续命令也使用实际位置。重新打开 PowerShell，在启动采集前检查程序版本：

```powershell
& 'C:\TDengine\taosx-agent.exe' -V
```

输出应与所连接 taosX 的实际交付版本一致，并确认该交付支持所需采集能力；版本号可能没有 `v` 前缀。文件不存在时检查安装目录，不从其他版本的目录复制单个程序替代安装。使用完整路径不依赖 `PATH`；需要直接运行 `taosx-agent` 时，再由部署人员确认实际安装目录已加入 `PATH`。

</TabItem>
</Tabs>

版本命令执行成功后，还要确认服务使用的是这份程序、Token 有效、源端可读取，再配置并做分层验收。

## 3. 最小配置与启动 {#最小配置与启动}

先记录原配置。以下片段合并到代理主机的 `agent.toml`，不要用片段覆盖整个文件；替换实际端点和 Token。TLS 环境使用 `https://` 并配置受信任 CA，见 [TLS、DSN 与敏感文件](06-tls-and-secrets.md)。

```toml
endpoint = "http://taosx-host:6055"
token = "REPLACE_WITH_AGENT_TOKEN"
instanceId = 1
keep_online = true
```

`instanceId` 在同一主机上的实例间唯一，不是 SQL Agent ID；最小示例保持 `keep_online = true`。其他取值、CA 和客户端端口范围的生效条件见 [Agent 专用配置](../09-reference/02-configuration.md#agent-专用配置)。文件权限与服务账户权限都应按最小范围设置，保持在线不保证源数据不会丢失。

<Tabs groupId="operating-system">
<TabItem value="linux" label="Linux">

在 **Linux 代理主机** 操作，要求包内安装步骤已完成，系统使用 systemd，执行账户有执行这些步骤所需的 `sudo` 权限。默认配置路径为 `/etc/taos/agent.toml`；用已安装的编辑器写入向导提供的值并保存：

```bash
sudo vi /etc/taos/agent.toml
systemctl show taosx-agent -p User -p ExecStart -p ActiveState
```

第二条命令用于核对服务身份、启动命令和状态；系统级服务未设置 `User` 时默认由 root 运行。找不到单元时先检查安装，不自行创建与安装包冲突的服务。Linux 代理可用于符合条件的连接器，但不能在此主机加载 PI AF SDK 或 Windows DCOM 采集 OPC DA。

取得服务负责人批准、确认允许首次启动后执行：

```bash
sudo systemctl start taosx-agent
systemctl status taosx-agent --no-pager
```

预期显示 `active (running)`。失败时查看代理实际日志，以及 `journalctl -u taosx-agent -n 50 --no-pager` 中的服务启动信息；服务日志不一定包含全部应用日志。

</TabItem>
<TabItem value="windows" label="Windows">

在 **Windows 代理主机** 操作，不是在运行浏览器的其他主机操作。默认配置路径为 `C:\TDengine\cfg\agent.toml`；使用自定义安装目录时按实际服务配置定位。在管理员 PowerShell 中打开文件，将向导提供的值写入并保存：

```powershell
notepad 'C:\TDengine\cfg\agent.toml'
Get-CimInstance Win32_Service -Filter "Name='taosx-agent'" | Select-Object Name,State,StartName,PathName
```

第二条命令用于核对服务状态、运行账户和启动命令。找不到服务时先检查安装是否完成；已运行的服务不会因保存文件就必然采用新值，先确认维护窗口，不额外启动一个前台进程。

取得服务负责人批准、确认允许首次启动后执行：

```powershell
Start-Service -Name taosx-agent
Get-Service -Name taosx-agent
```

预期状态为 `Running`。启动失败时查看 Windows 服务错误和代理日志，不要用重复安装或重新生成 Token 的办法代替定位问题。

</TabItem>
</Tabs>

服务已运行且需要变更端点或 Token 时，先按维护计划记录绑定任务和中断范围，再安排对应服务重启，不在创建向导中反复点击启动。

## 4. 分层验收 {#分层验收}

1. 按上一节确认服务在预期主机运行，配置来自正确文件，身份符合源端授权。
2. 回到 taosExplorer 向导，点击 **下一步**，再点击 **检查代理是否连接正常**；显示 **正常** 后点击 **完成**。在 taosExplorer 的“数据浏览器”或 taos CLI 中执行 `SHOW XNODE AGENTS;`，核对名称及在线状态；代理在线只证明管理连接已建立。
3. 创建或选择一项测试任务，在“代理”选项中选择该代理。确认插件、源端认证和文件可由代理服务账户读取。
4. 用已知源记录核对目标时间、值、标签和实际表名，继续观察多次变化；如果任务失败，收集代理与 taosX 同时段日志。
5. 启用存储转发的场景另按 [重启、断点与存储转发](../08-operations/04-restart-and-recovery.md) 验证断连窗口。未演练前，不能将在线状态视为补发已通过验收。

## 5. 缓存、交付窗口与维护 {#缓存交付窗口与维护}

内存缓存与已发送未确认的交付窗口分别限制数据流，不等于持久化存储转发或进程内存上限。容量、字节窗口和超时的默认值及单位统一见 [Agent 专用配置](../09-reference/02-configuration.md#agent-专用配置)。

交付变量配置在代理服务环境中，不写成 TOML 字段；变更须按维护计划重启对应服务，终端设置不会自动影响已启动的服务。达到窗口上限会暂停发送，单批超限不会自动拆批；日志验收和 systemd 配置步骤见 [交付窗口与超时](../../12-operations-and-tooling/03-components/07-taosx-agent/01-configuration.md#交付窗口与超时)。进程资源预算另见 [调优与资源控制](../08-operations/05-tuning-and-resources.md)。

维护前记录代理绑定任务、最后数据边界、缓存目录和版本。保留配置与持久化目录，升级或回退时 taosX 和所有连接代理同步到相同版本；不要用清空缓存的办法解决协议不兼容。恢复后依次验收代理、任务和数据窗口。

## 6. 故障排查 {#故障排查}

| 现象 | 下一步 |
| --- | --- |
| 不能上线 | 从代理主机测每个 gRPC 端点，再查 TLS、Token 和协议版本 |
| 在线但源读取失败 | 查代理服务身份、源网络、插件及源读取权限，不重复更换 Agent Token |
| 时断时连 | 关联两端日志及网络，确认 `keep_online` 和端点可达；不要只靠延长超时掩盖写入故障 |
| 重连后数据不全 | 区分未采到、未确认重发和源端过保留期，按中断窗口核对目标 |

Agent 不提供自己的 `/metrics` 浏览入口，也不导出 taosX 的 `resource_*` 字典；监控查看方法见 [日志与性能](../08-operations/03-logs-and-performance.md)。

## 7. 修改任务还是维护代理 {#修改任务还是维护代理}

| 变更 | 操作位置与注意事项 |
| --- | --- |
| 修改采集间隔、点表或映射，启停任务 | 在 taosExplorer 中操作具体任务，保存后按连接器步骤验收；不因改点位重新安装代理或生成新安装包。 |
| 更换代理端点或 Token | 在实际代理主机修改 `agent.toml`，记录受影响任务并安排维护窗口；变更后重新验收上线与源目标数据。 |
| 升级代理、修改服务身份或缓存配置 | 按维护计划操作代理服务，保留配置和持久化目录；改身份后重新核对源权限和文件读取权限。 |

需要暂停采集时优先停止对应的任务；停止整个代理会影响其承载的其他任务。恢复时使用原配置和原任务，核对中断窗口；代理重连不保证所有源都能补回未采到的数据。

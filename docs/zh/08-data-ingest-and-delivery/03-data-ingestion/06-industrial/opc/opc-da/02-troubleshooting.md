---
slug: /data-ingest-and-delivery/data-ingestion/industrial/opc-da/troubleshooting/
title: "OPC DA 连接排查"
description: "OPC DA 连接排查"
sidebar_label: 连接排查
---

# OPC DA 连接排查 {#opc-da-连接排查}

OPC DA 连接排查需要在能访问源端的实际 Windows 采集主机上进行，根据错误码、实际注册的 ProgID 和运行身份，区分注册、位数、COM/DCOM 权限和会话问题。恢复后要用同一服务身份读测试点并核对目标入库，不能凭一个错误码下结论。

操作入口：实际采集 Windows 主机的 PowerShell、Windows 服务和事件查看器；taosExplorer 的 OPC-DA 连通性检查及任务日志。

:::tip

先记录错误全文、发生步骤、实际 Windows 主机、服务身份、Server 地址和 ProgID、插件版本。浏览器能连通，不代表采集主机能访问 COM；交互用户测试成功，也不代表服务身份有同样的权限。常规日志的获取方法统一见 [日志与性能](../../../../08-operations/03-logs-and-performance.md)。

:::

## 1. 判断故障层 {#判断故障层}

| 现象或错误 | 先检查 | 不能直接由此得出的结论 |
| --- | --- | --- |
| `0x800401F3` / Invalid class string | 服务地址解析、实际注册 ProgID、部署位置 | 不能把它等同于 `REGDB_E_CLASSNOTREG`，也不能把所有 ProgID 都改成空格分隔。 |
| `0x80040154` / Class not registered | 组件是否注册、注册视图、客户端与服务端位数/厂商支持方式 | 不能只看安装目录存在，就认定注册正确。 |
| `0x80070057` / The parameter is incorrect | 配置、Server 兼容性、服务身份与会话差异 | 不能只凭错误码就断言是 Session 0。 |
| `0x800706BA` / RPC 服务器不可用 | OPC DA 服务状态、RPC 端点映射器和协商的动态端口、跨网段双向访问策略 | 能访问端点映射器不代表后续 RPC 调用能成功。 |
| `0x80080005` / Server execution failed | Server 启动状态、启动/激活/访问权限及 Windows 事件日志 | 不能一律靠改成管理员或停服务来解决。 |
| 可以连接但无点值 | Item ID、读取权限、质量、点表启用和目标映射 | 连接成功不代表采集和入库成功。 |

如果同一台 Windows 采集主机上的多个客户端都报 `0x800706BA`，请网络管理员按两端 IP 地址和报错时间查看防火墙或网闸日志，检查跨网段访问策略是否只放通了一个方向。调整策略后，用原服务账号重新检查连通性并读取测试点。

## 2. 核对实际注册名与位数 {#核对实际注册名与位数}

请 Server 管理员用厂商 OPC 客户端查看实际注册的 ProgID。`Matrikon.OPC.Simulation.1` 这类包含句点的名称是合法的；个别厂商显示名中有空格，但这不构成所有 ProgID 的命名规则。要严格复制已注册的名称，不要从显示名自行拼接。

在采集 Windows 主机上运行只读检查，路径按实际 OPC 插件位置调整：

```powershell
$pluginPath = 'C:\TDengine\plugins\opc\taosx-opc.exe'
$pluginBytes = [System.IO.File]::ReadAllBytes($pluginPath)
$headerOffset = [BitConverter]::ToInt32($pluginBytes, 0x3C)
$machineType = [BitConverter]::ToUInt16($pluginBytes, $headerOffset + 4)
switch ($machineType) {
    0x14c { 'OPC plugin: x86' }
    0x8664 { 'OPC plugin: x64' }
    default { '无法按 x86/x64 识别，请核对所用发行包。' }
}
Get-CimInstance Win32_Service -Filter "Name='taosx-agent'" |
    Select-Object Name, State, StartName, PathName
```

命令输出显示插件架构和服务身份；厂商 COM 的注册、服务端形式和支持架构，仍要由管理员检查。不要在生产主机上随意重新注册 DLL 或替换不同位数的插件。

<!-- autocorrect-disable -->

## 3. 区分身份 权限与交互会话 {#区分身份-权限与交互会话}

<!-- autocorrect-enable -->

1. 对照 Agent 服务的 `StartName` 和交互测试用户，核对 COM/DCOM 的启动、激活、访问权限以及文件/配置访问权。
2. 查看同一时段的 Windows 应用程序和系统事件，核对 Server 是否启动失败、拒绝身份或依赖交互桌面。
3. 如果需要比较前台运行，安排在维护窗口或独立验证 Agent 上执行。先记录关联任务、配置、原服务身份和恢复方式，停止既有实例后再运行单一前台实例。前台验证通过后，继续比较身份、环境变量、目录和会话，确定与后台服务的差异。
4. 前台验证结束后先退出前台进程，再恢复原服务或经审核的新部署方式，确认代理上线、原任务恢复和目标端有新值。禁止两个 Agent 用同一配置同时运行。

部分旧 Server 依赖交互会话，可以由 Windows 管理员评估使用任务计划程序：使用专用账户、登录触发、**只在用户登录时运行**，程序填实际的 `taosx-agent.exe`，起始目录填安装目录，配置文件路径要明确。这个方案依赖用户登录，注销或重启后未登录会影响采集，不能当作无条件高可用方案。

:::warning

常规后台服务优先按厂商支持的方式配置最小权限账户。不要为了排障启用 Everyone 全权限、开放全部端口或“允许服务与桌面交互”。需要变更身份、停服务或修改任务计划时，由现场管理员审批后执行，不要直接照抄命令，影响其他接入任务。

:::

## 4. 问答：DCOM 标识错误 0x8000401A {#dcom-identity-error-8000401a}

**为什么连接时报错 `0x8000401A` 或“The server process could not be started because the configured identity is incorrect”？**

这个 COM 错误表示 Windows 无法按当前配置的身份启动 COM Server。OPC DA 连接时，OPC 客户端会调用 OPC Automation 接口，再由 COM/DCOM 激活已注册的 OPC Server。HRESULT 可能经 OPC Automation Wrapper 返回，随后由 taosX OPC 插件记录；这句错误描述是 Windows COM 的系统消息，不代表 Wrapper 自身配置了错误的运行身份。请检查 OPC Server 的 DCOM 标识、账号凭据和权限，以及 Server 是否依赖交互会话。仅凭错误码无法确定具体是哪一种条件导致启动失败。

**修改 OPC Server 的标识能否解决此错误？**

如果 WinCC OPC DA Server 的 DCOM 标识设为 **The interactive user**，建议在 Windows 管理员和 OPC Server 厂商的指导下，评估改为 **The launching user** 或 **This user**。这些选项会改变 Server 的运行身份，可能减少对当前交互会话的依赖；是否适用取决于 WinCC 版本、账号权限和运行要求。修改前记录原设置并安排维护窗口，修改后使用 taosX-Agent 服务身份验证连接与采集，并准备回退方案。

运行 `dcomcnfg`，依次打开 **Component Services > Computers > My Computer > DCOM Config**，右键单击已注册的 WinCC OPC Server（例如 `OPCServer.WinCC.1`），选择 **Properties**，再打开 **Identity**：

- **The interactive user**：Server 以当前已登录的交互用户身份运行，激活可能依赖可用的交互会话。
- **The launching user**：Server 以发起激活的客户端进程身份运行。请确认该账号具有所需的启动、激活、访问、文件和 WinCC 权限。
- **This user**：Server 固定以 DCOM 中配置的账号和密码运行。请使用获批的专用账号，只授予厂商要求的权限；账号密码变更时也要更新 DCOM 中保存的凭据。

修改前记录原设置并安排维护窗口。每次只修改一个选项；修改后使用 taosX-Agent 服务身份验证连接和数据采集，并保留回退方式。仅用交互用户验证成功，不能代表服务上下文也正常。

## 5. 恢复后验收 {#恢复后验收}

连通性检查通过后，用同一个实际服务身份读取一个测试 Item ID，再启动原任务。在目标库检查最新的源时间、点值和质量；原点和新增点都要验证。如果仍然失败，提交错误全文、脱敏配置、运行身份、插件架构和对应的 Windows 事件，诊断材料的整理见 [诊断包与工单](../../../../08-operations/09-diagnostics.md)。

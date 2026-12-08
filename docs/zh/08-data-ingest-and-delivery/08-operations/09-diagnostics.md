---
slug: /data-ingest-and-delivery/operations/diagnostics/
title: "诊断包与工单"
description: "诊断包与工单"
sidebar_label: 诊断工单
---

import Tabs from '@theme/Tabs';
import TabItem from '@theme/TabItem';

# 诊断包与工单 {#诊断包与工单}

:::info

本页说明如何为技术支持或故障交接整理诊断材料，包括问题说明、材料收集、制作脱敏副本和打包。taosX 不会自动生成诊断包，现场原件与对外提交副本要分开保存，提交前要逐类抽查并搜索凭据。

:::

操作入口：taosExplorer 任务信息、实际执行主机的日志与配置；SQL 查询在 taosExplorer 的“数据浏览器”或 taos CLI 中执行。

在材料中区分已确认的影响和待核查问题，写明各项检查的结果。

## 1. 问题说明 {#问题说明}

说明预期行为、实际症状、首次出现时间与时区、受影响任务和数据范围。给出最近一次正常时间、是否持续复现，以及故障前是否发生升级、配置修改、换节点、网络或权限变更。

区分已确认的数据缺失、延迟、重复和没有核实的影响。不要只写“没有数据”，要写明在哪个目标库、哪张表、哪个时间段查不到哪条源端记录。

## 2. 按顺序整理诊断目录 {#按顺序整理诊断目录}

1. 按下方平台说明选择独立、访问受控的诊断目录，不放进任务缓存、断点或业务备份目录。路径和事件编号按实际替换。
2. 创建问题说明，记录故障时间及时区、任务 ID、当前影响和最近变更，再按下表收集材料。先保全日志和源端保留期较短的证据，不等待全部材料齐全才开始。
3. 从实际 taosX 主机、代理主机及必要的源目标主机分别收集同一时段材料，文件名注明主机和组件，避免不同节点同名文件互相覆盖。
4. 现场恢复原件与对外提交副本分开保存。对外副本完成脱敏后，再按支持渠道要求打包或上传，不自动上传全部业务数据。

<Tabs groupId="operating-system">
<TabItem value="linux" label="Linux">

### 2.1 在 Linux 主机准备诊断目录 {#在-linux-主机准备诊断目录}

在负责整理材料的 Linux 主机执行以下 Bash 命令。示例放在当前操作账户的主目录，不要求修改 taosX 服务目录的权限：

```bash
diagnostic_root="$HOME/taosx-diagnostics"
(
  umask 077
  mkdir -p -- "$diagnostic_root/case-001"
)
ls -ld -- "$diagnostic_root" "$diagnostic_root/case-001"
```

`case-001` 按事件编号替换；该事件目录应为本次新建的独立目录，不与旧工单混用。`umask 077` 在子 shell 中使新目录仅允许所属账户访问，不影响当前会话后续命令，也不会收紧既有目录权限；`ls -ld` 用于检查所属账户和权限。发现目录已有其他人可访问时，先按主机安全流程选择合适目录，不直接修改生产配置、日志或缓存目录权限。

该目录用于整理对外提交副本，现场原件保存在另一个受控位置。复制或由编辑工具生成材料后，还要检查各文件权限和脱敏情况，不能只依赖创建目录时的 `umask`。服务日志无权读取时请授权管理员提取；只收集故障窗口相关文件，不递归复制整个 `/etc/taos` 或 `/var/lib/taos`。日志检索、进程和磁盘检查分别参阅 [日志与性能](03-logs-and-performance.md)、[调优与资源控制](05-tuning-and-resources.md)。

</TabItem>
<TabItem value="windows" label="Windows">

在负责整理材料的 Windows 主机的 PowerShell 中执行。示例使用当前账户的用户目录，执行前按事件编号替换 `case-001`：

```powershell
$diagnosticRoot = Join-Path $env:USERPROFILE 'taosx-diagnostics'
$caseDir = Join-Path $diagnosticRoot 'case-001'
if (Test-Path -LiteralPath $caseDir) { throw '事件目录已存在 请使用新的事件编号' }
New-Item -ItemType Directory -Path $caseDir -ErrorAction Stop | Out-Null
Get-Acl -LiteralPath $caseDir | Format-List Owner,AccessToString
```

核对目录所属账户和访问列表，仅允许获准人员读取诊断材料。账户主目录合规，不能自动证明其子目录也符合组织的权限要求；发现权限过宽时由主机管理员按安全流程选择受控位置。不要修改生产日志或缓存目录的权限来收集材料。保存文件后继续核对来源与脱敏情况。

</TabItem>
</Tabs>

## 3. 收集必要材料 {#收集必要材料}

| 材料 | 需要包含的内容 |
| --- | --- |
| 版本与部署 | taosX、服务端、taosExplorer、代理及插件版本；操作系统、部署方式和服务身份类型 |
| 拓扑与任务 | 源目标类型、实际执行主机、Xnode、代理、任务及子任务 ID；故障涉及的连接方向 |
| 状态 | 在 taosExplorer 的“数据浏览器”或 taos CLI 中执行 `SHOW XNODES`、`SHOW XNODE TASKS`、`SHOW XNODE JOBS`，使用代理时补 `SHOW XNODE AGENTS`；保留相关结果及采集时间 |
| 日志 | 按 [日志与性能](03-logs-and-performance.md) 找实际目录及轮转文件，收集出错前后连续时段，覆盖 taosX、相关代理与连接器；必要时补充目标端或源端日志 |
| 配置 | 相关配置段、脱敏的任务定义、解析与映射；同时注明配置修改及进程重启时间 |
| 指标与资源 | 按 [日志与性能](03-logs-and-performance.md) 保存故障窗口的 SQL 结果或 Grafana 曲线，包含任务/实例筛选和运行起点；附同期主机资源，注明监控缺失 |
| 数据核对 | 少量脱敏输入、目标查询和结果、源端数量口径、对象及时间边界 |
| 恢复材料信息 | 是否启用存储转发、缓存目录及大小、源端保留期、备份或导出文件的时间与版本 |

保留原始错误码、日志关键字、时间戳、字段名及数据类型，便于关联。源端历史记录与目标查询要使用相同对象和时间语义。文件大时，优先提供明确故障窗口，注明完整材料保留在哪里。

需要查看归档样本时使用 [日志与性能](03-logs-and-performance.md) 中的 `taosx archive` 命令；不要把该工具误认为一键诊断包生成器或数据恢复命令。

建议按以下名称组织文件，使支持人员可以从问题说明找到证据：

```text
case-001/
  issue.txt
  versions.txt
  topology.txt
  task-status.txt
  metrics/
  logs/
  config-redacted/
  samples-redacted/
  manifest.txt
```

该目录结构供人工整理时参考，taosX 不会自动按此格式生成诊断包。`manifest.txt` 列出每个文件的来源主机、组件、时间范围、时区及脱敏情况；大文件未附带时，注明现场保留位置和大小。

### 3.1 缺少监控或归档时的替代材料 {#缺少监控或归档时的替代材料}

没有提前启用监控时，不编造故障历史曲线：提供现有日志、任务状态、源目标样本及当前主机资源，注明采集时间晚于故障时间。没有异常归档时，说明策略、目录核查结果及是否可能已轮转，不把“无归档”解释为“无失败”。必要时在隔离或小范围任务中受控复现，再按相同口径补采证据。

## 4. 脱敏检查 {#脱敏检查}

备份恢复故障补充机制、初始点与目标点、文件相对清单、布局标记是否存在、复制校验、恢复目标和少量数据差异；不默认附完整备份链。TLS 或 DSN 保护故障补充证书有效期、错误及配置路径，不附私钥。参数来源不清时按 [配置文件](../09-reference/02-configuration.md) 记录有效启动入口与覆盖关系，不直接外发完整服务环境。

在保留现场原件后，制作对外提交副本。检查任务导出 JSON、SQL 输出、DSN、配置、日志、截图和数据样本，替换密码、token、认证头及连接字符串内凭据。Agent 查询结果可能包含 token，不要直接粘贴全部输出。

:::warning

证书私钥、keytab 和未脱敏的凭据文件不要加入普通诊断包。保留相关配置键名和依赖类型，用统一占位符替换敏感值；地址需要脱敏时保持同一主机在各材料中的对应关系。业务值要用可解释且能复现类型问题的脱敏样本。

:::

不要删除用于关联的任务 ID、时区、错误码、时间单位和字段类型。诊断副本与恢复原件分开保存，避免因脱敏而破坏后续恢复能力。

提交前打开每类文件抽查，全文搜索密码字段、`token`、`Authorization`、DSN 中的用户名密码等敏感内容，并人工复核；搜索未命中不能证明已完全脱敏。如果异常依赖具体业务值，先与支持人员约定安全渠道及最小样本，不直接上传完整归档、数据库或缓存目录。

## 5. 工单内容模板 {#工单内容模板}

```text
问题：
预期行为与实际行为：
首次发生时间与时区／最近正常时间：
受影响任务、Xnode、代理及源目标：
各组件版本与操作系统：
数据影响范围及确认依据：
故障前的变更：
已执行的检查、操作及结果：
当前任务状态与完整错误：
复现步骤或最小样本：
附件清单及各自覆盖时段：
当前恢复条件（源端保留期、缓存、备份）：
```

按实际支持渠道提交，并提供可联系的现场负责人。对已删除的任务、清理过的文件或无法补回的日志，要直接注明，避免把缺少证据当作组件没有报错。

发送前最后确认：附件可打开、故障时段有覆盖、任务和主机对应一致、已执行操作写清结果、敏感信息已处理。以下命令只打包已经检查的提交副本，不自动收集配置、日志或业务文件。

<Tabs groupId="operating-system">
<TabItem value="linux" label="Linux">

### 5.1 Linux 下打包已脱敏的提交副本 {#linux-下打包已脱敏的提交副本}

确认前述 `case-001` 中仅包含已检查的对外提交副本，没有指向原始敏感材料的符号链接，也未混入私钥、keytab、恢复原件或运行中的缓存。然后使用 `tar` 打包；示例输出文件位于事件目录外，避免把压缩包自身加入包中：

```bash
diagnostic_root="$HOME/taosx-diagnostics"
(
  umask 077
  tar -czf "$diagnostic_root/case-001.tar.gz" -C "$diagnostic_root" case-001
)
tar -tzf "$diagnostic_root/case-001.tar.gz"
```

`-c` 创建归档，`-z` 使用 gzip 压缩，`-f` 后接输出文件；`-C` 先切换到材料的父目录，使包内路径以 `case-001/` 开头。第二条 `tar` 命令用 `-t` 列出包内文件，不执行解包。示例需要安装 `tar` 和 gzip 支持；同名压缩包会被覆盖，重做材料时换用新事件名或新文件名以保留旧结果。

只有创建和清单检查都成功、文件清单符合预期后才提交；遇到权限、空间不足或文件在读取时改变的告警，先处理材料来源，不发送不完整的包。清单检查不代替逐类打开材料及脱敏复核。`.tar.gz` 与 ZIP 一样不是加密格式，仍要通过授权渠道传输。

</TabItem>
<TabItem value="windows" label="Windows">

在整理材料的 Windows 主机执行，要求前文的事件目录已存在且仅包含已脱敏提交副本。确认没有指向原始敏感材料的目录联接或符号链接，再在同一 PowerShell 会话中打包：

```powershell
$packageFile = Join-Path $diagnosticRoot 'case-001.zip'
if (Test-Path -LiteralPath $packageFile) { throw '压缩包已存在 请使用新的文件名' }
Compress-Archive -LiteralPath $caseDir -DestinationPath $packageFile -ErrorAction Stop
Get-Item -LiteralPath $packageFile | Select-Object FullName,Length,LastWriteTime
```

在文件管理器中打开生成的 ZIP，核对包内事件目录和 `manifest.txt`，抽查各类文件可读取。`Compress-Archive` 对隐藏文件及大文件存在限制；要逐项对照清单，不能只凭压缩包存在判断材料完整。命令报错或清单不符时保留原目录，先调整提交范围或采用组织批准的打包工具，不交付部分生成的包。

</TabItem>
</Tabs>

压缩不代表加密。无论使用 ZIP 还是 `.tar.gz`，都要通过授权渠道传输并按要求控制访问；包内清单、实际文件和脱敏结果确认一致后再提交。

## 6. 提交后留存材料 {#提交后留存材料}

保留现场原件、诊断副本、提交时间、后续操作记录及每次验证结果。处理期间新增变更时补充时间线，避免不同配置和不同运行批次的材料混在一起。

问题解决后，核对受影响时间段和新数据，记录根因、修复动作、未补齐范围及后续预防措施。确认恢复和材料保留要求后，再处理诊断文件和临时日志设置。

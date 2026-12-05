---
slug: /data-ingest-and-delivery/deployment-and-security/license-and-version/
title: "许可与版本"
description: "许可与版本"
sidebar_label: 许可版本
---

import Tabs from '@theme/Tabs';
import TabItem from '@theme/TabItem';

# 许可与版本 {#许可与版本}

本页说明如何分别核对组件版本、企业版身份、功能许可、连接器额度和插件可用性，以及如何处理许可错误与升级。许可范围要按实际授权项判断。

操作入口：各组件版本命令；目标及源集群的许可查询；采用 License Center 时使用 CLS 管理端。

:::note

能够打开 taosExplorer 或在目录中找到插件，不能说明所需许可已经生效。

:::

## 1. 核对运行版本 {#核对运行版本}

<Tabs groupId="operating-system">
<TabItem value="linux" label="Linux">

在各组件安装主机的 Linux Bash 中执行：

```bash
taosx --version
taosx-agent --version
taos -V
```

</TabItem>
<TabItem value="windows" label="Windows">

在各组件安装主机的 Windows PowerShell 中执行：

```powershell
& 'C:\TDengine\taosx.exe' --version
& 'C:\TDengine\taosx-agent.exe' --version
& 'C:\TDengine\taos.exe' -V
```

</TabItem>
</Tabs>

仅在安装了对应组件的主机执行；没有 Agent 文件不代表 taosX 本身不可用。存在多个安装目录时，以服务实际启动的可执行文件为准，不要只看 PATH。

连接实际源、目标或管理集群后，在 taosExplorer 的“数据浏览器”或 taos CLI 中执行：

```sql
SELECT SERVER_VERSION();
SHOW GRANTS;
SHOW GRANTS FULL;
```

`SERVER_VERSION()` 返回的是该连接的服务端版本，不是客户端版本。保存许可项名称、到期与额度信息，按实际输出字段判读；权限不足请有权限的 TDengine TSDB 管理员查询，不把查询失败当成“无许可”。

## 2. 按任务检查许可范围 {#按任务检查许可范围}

| 场景 | 检查重点 |
| --- | --- |
| 外部数据接入 | 实际连接器授权、有效期及额度；目标企业版状态与源端依赖另查 |
| TDengine 迁移与 TMQ 同步 | 源目标版本及各模式要求；不同同步模式检查的不是同一个授权项 |
| 专用双活 | 双方的 `active_active` 等对应授权及版本条件；两条普通同步不能代替双活许可 |
| 备份恢复 | 企业版与所用机制的许可、源订阅条件；拥有备份文件不代表目标任意版本均能恢复 |

到期或授权不支持时可能出现 `License error`、`expired` 或连接器不受许可支持等错误。此类错误需核对正确集群、授权项和有效期，不能靠自动重试修复。额度超限的具体项、计量对象和限制表现以许可查询、任务完整错误及正式授权约定为准，不统一承诺“所有任务立即停止”或“已有任务永远不受影响”。

## 3. 使用 CLS 的环境 {#使用-cls-的环境}

按 [License Center](../../12-operations-and-tooling/03-components/09-license-center/index.md) 核对许可证、槽位和实例绑定。CLS 管理端可查看已接入集群和授权用量；许可证总额度与槽位额度是不同层级，某个槽位有空余，不代表任何集群都能使用。

:::warning

CLS 没有内置高可用或自动故障切换。CLS 失联后的可运行时长取决于版本和许可证类型，应按现场版本及许可条件核对。续期、调整额度或离线导入后，应复查实例实际授权并用原失败的小范围任务验证，不能只看管理端提交成功就结束。

:::

## 4. 异常处置与升级 {#异常处置与升级}

记录组件版本、集群身份、授权项、剩余额度或到期信息、完整错误及受影响任务；通过受控渠道联系许可管理员或技术支持，不附许可证秘密。更新前保存现状，更新后重查同一连接和任务。

taosX 与全部连接的 Agent 应升级到相同版本。跨版本源目标、插件和运行方式另见 [兼容性矩阵](../09-reference/07-compatibility.md)；维护步骤见 [升级、回退与验收](../08-operations/08-upgrade-and-rollback.md)。版本匹配是前提，仍必须核对实际业务数据。

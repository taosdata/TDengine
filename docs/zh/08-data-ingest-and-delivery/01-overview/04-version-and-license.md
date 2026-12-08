---
slug: /data-ingest-and-delivery/overview/version-and-license/
title: "版本、许可与支持范围"
description: "版本、许可与支持范围"
sidebar_label: 版本与许可
---

import Tabs from '@theme/Tabs';
import TabItem from '@theme/TabItem';

# 版本、许可与支持范围 {#版本许可与支持范围}

:::info

功能能否在当前部署中使用，以实际执行节点的软件、授权和运行环境为准。连接器和原生客户端都要在实际执行主机上确认。

:::

操作入口：在各组件所在主机查看版本；在 taosExplorer 的“数据浏览器”或 taos CLI 中查看服务端版本和 Xnode 状态；许可证由集群管理员检查。

本手册描述企业版 taosX 的使用方式。

## 1. 记录版本组合 {#记录版本组合}

<Tabs groupId="operating-system">
<TabItem value="linux" label="Linux">

在 taosX 所在 Linux 主机的 Bash 中执行：

```bash
taosx --version
taos -V
```

</TabItem>
<TabItem value="windows" label="Windows">

在 Windows 主机的 PowerShell 中执行；以下命令使用默认安装路径，实际安装位置不同时请替换：

```powershell
& 'C:\TDengine\taosx.exe' --version
& 'C:\TDengine\taos.exe' -V
```

</TabItem>
</Tabs>

再连接实际目标集群，在 taosExplorer 的“数据浏览器”或 taos CLI 中执行：

```sql
SELECT SERVER_VERSION();
SHOW XNODES;
```

分别记录服务端、taosX、taosExplorer、taosX-Agent 和所需插件版本。PATH 中的工具版本可能不是系统服务正在使用的版本，同时还要检查服务的启动路径。只用 `taos -V` 判断不了远端集群版本。

## 2. 检查许可证 {#检查许可证}

由集群管理员确认许可覆盖所需组件和连接器，以及授权有效期和额度。使用许可证中心时，参阅 [许可证中心](../../12-operations-and-tooling/03-components/09-license-center/index.md) 的授权与用量页面。

:::note

遇到授权拒绝、到期或超限提示，先记录完整提示、目标集群、组件版本和触发提示的操作，再交给许可证管理员检查。不同许可证类型的到期和宽限行为可能不同，不能因为数据库还能查询，就认为接入功能也仍在有效授权内。不要用修改主机时间或重建任务的办法规避授权问题。

:::

## 3. 检查运行依赖 {#检查运行依赖}

| 情况 | 上线前检查 |
| --- | --- |
| 提示缺少连接器插件 | 在实际 taosX 或 Agent 主机上检查对应插件和匹配版本，不要在浏览器主机上检查。 |
| OPC DA 或 PI | 确认使用 Windows 采集主机；分别检查 COM/DCOM 或 PI AF Client、服务身份和源端权限。 |
| Oracle 等依赖原生客户端的来源 | 确认实际读取主机能加载所需客户端库，位数和运行环境匹配。 |
| 源端升级 | 用少量有代表性的数据重新验证连接、读取、类型和时间戳，不要只重做端口测试。 |
| taosX 或 Agent 升级 | 确认插件和任务状态兼容，升级后验收数据；见 [升级、回退与验收](../08-operations/08-upgrade-and-rollback.md)。 |

## 4. 使用边界 {#使用边界}

按 [连接器选择矩阵](../03-data-ingestion/01-connector-matrix.md) 查找支持的来源，并检查实际源版本和操作系统是否满足执行条件。跨 TDengine 版本迁移、告警事件、第三方 SDK 和特殊数据类型，要按具体指南确认。

DM8 接入要先确认配套交付，准备、条件式配置和验收见 [达梦 DM8](../03-data-ingestion/05-databases/04-dm8.md)。文件导入和备份恢复也不能因为文件扩展名相同，就当作可以互换。

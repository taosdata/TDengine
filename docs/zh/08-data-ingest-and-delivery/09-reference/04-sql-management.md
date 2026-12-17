---
slug: /data-ingest-and-delivery/reference/sql-management/
title: "SQL 管理"
description: "SQL 管理"
sidebar_label: 管理语句
---

# SQL 管理 {#sql-管理}

Xnode 的常用查询语句、变更语句和只读巡检起点按任务列出。SQL 执行成功只表示管理请求被处理，不代表数据已追平。

操作入口：taosExplorer 的“数据浏览器”或 taos CLI。管理集群与源、目标集群可能不同，执行前先确认连接对象。

完整语法、输出和权限要求见 [数据接入 Xnode SQL](../../05-tdengine-sql/08-cluster-management/02-xnode.md)，以该文档为准。

## 1. 按任务查语句 {#按任务查语句}

| 要做什么 | 语句族或查询 | 先读 |
| --- | --- | --- |
| 查看执行节点 | `SHOW XNODES` | [Xnode 注册与维护](../07-deployment-and-security/02-xnode-registration.md) |
| 注册、改认证、注销节点 | `CREATE XNODE`、`ALTER XNODE`、`DROP XNODE` | 注册归属、认证用途与维护风险 |
| 排空节点、调整执行位置 | `DRAIN XNODE`、`REBALANCE XNODE JOB`、`REBALANCE XNODE JOBS` | [多节点接管与维护](../07-deployment-and-security/04-multi-node-maintenance.md)，不自动复制文件和缓存 |
| 查看任务与子任务 | `SHOW XNODE TASKS`、`SHOW XNODE JOBS` | [日常操作](../08-operations/01-daily-operations.md) |
| 创建、启动、停止、修改、删除任务 | Xnode SQL 手册中的对应任务语句 | 普通任务与双活任务的管理区别；先保存定义与数据边界 |
| 查看与维护代理 | `SHOW XNODE AGENTS` 及对应创建、修改、删除语句 | [Agent 部署与维护](../07-deployment-and-security/03-agent-deployment.md) |
| 重启管理守护进程 | `RESTART XNODE` | 需要 `NODE ALTER`，不重启远端 taosX |
| 查看许可 | `SHOW GRANTS`、`SHOW GRANTS FULL` | [许可与版本](../07-deployment-and-security/07-license-and-version.md) |

## 2. 只读巡检起点 {#只读巡检起点}

在 taosExplorer 的“数据浏览器”或 taos CLI 中执行：

```sql
SELECT SERVER_VERSION();
SHOW XNODES;
SHOW XNODE TASKS;
SHOW XNODE JOBS;
SHOW XNODE AGENTS;
```

记录对象 ID、状态、执行节点和完整原因，不能只统计行数。返回零行时，先确认集群和权限，不要立即判定任务丢失。任务运行中仍要按目标库、真实表名和固定时间窗口核对数据。

## 3. 权限与变更边界 {#权限与变更边界}

查看操作、节点管理、任务管理和业务库写入所需的权限并不相同。授权要求见 [全链路认证](../../11-security-guide/01-full-trace-auth.md)，使用服务的实际身份进行验证，不要为执行一条只读语句就把身份统一提升为管理员。

:::warning

启停、修改、排空、删除和更换管理认证前先记录原定义与执行位置，明确中断、源保留期、缓存和回退路径。SQL 执行成功只表示管理请求通过了处理，并不自动证明数据已追平。双活删除等带异步状态的操作按 [灾备与双活](../04-migration-and-sync/06-disaster-recovery-and-dual-active.md) 专页验收。

:::

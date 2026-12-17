---
slug: /data-ingest-and-delivery/migration-and-sync/
title: "迁移与同步"
description: "迁移与同步"
sidebar_label: 迁移与同步
---

# 迁移与同步 {#迁移与同步}

:::info

本章覆盖 TDengine 集群之间的查询迁移、TMQ 同步、对象与重命名、边云网闸、切换核对和灾备双活。阅读顺序是先确定迁移对象和时间窗口，再看持续同步，最后处理切换和部署问题；版本与结构兼容性要先用小范围对象验证。

:::

操作入口：taosExplorer 中的 TDengine 查询、TDengine 数据订阅入口，或 `taosx run`；双活任务在 taosExplorer 的“数据浏览器”或 taos CLI 中用 Xnode SQL 管理。

| 页面 | 要完成的任务 |
| --- | --- |
| [TDengine 查询迁移](01-query-migration.md) | 迁移确定的对象和时间窗口，核对模式和版本边界。 |
| [TMQ 持续同步](02-tmq-sync.md) | 配置订阅起点、消费组、快照和持续写入。 |
| [对象选择与重命名](03-object-selection-and-renaming.md) | 明确对象集合，保持超级表和子表关系。 |
| [边云与网闸](04-edge-cloud-and-diode.md) | 选择执行位置和传输方向，区分网络复制和文件摆渡。 |
| [核对与业务切换](05-validation-and-cutover.md) | 检查结构、时间、数量和值，制定切换和回退条件。 |
| [灾备与双活](06-disaster-recovery-and-dual-active.md) | 部署复制任务，检查进度、WAL 留存和故障边界。 |

:::note

单向 TMQ 同步、专用双活复制、Xnode 任务接管和数据库备份解决的是不同问题。不要把两条普通反向同步任务当作双活，也不要把持续复制当作防误删备份。首次练习可以从 [用 CLI 迁移一个时间段](../02-quick-start/04-cli-migration.md) 开始。

:::

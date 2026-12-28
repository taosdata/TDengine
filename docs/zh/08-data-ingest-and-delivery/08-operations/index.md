---
slug: /data-ingest-and-delivery/operations/
title: "任务运维与排障"
description: "任务运维与排障"
sidebar_label: 运维排障
---

# 任务运维与排障 {#任务运维与排障}

:::info

本章覆盖任务运行期的日常操作、健康判断、日志与性能、重启恢复、调优、按症状排障、错误码、升级回退和诊断交接，是值班巡检与故障处置的入口。平时巡检从第 01 页开始；出现故障后，从第 06 页的入口表开始；需要提交支持工单时，按第 09 页整理材料。

:::

操作入口：taosExplorer（含任务管理和“数据浏览器”）、taos CLI、执行节点和代理主机的日志与服务管理；监控集群及 Grafana。

:::tip

先记录对象、位置和故障时间，再沿“服务 → 任务 → 源读取 → 处理写入 → 目标数据”取证。不要因为任务正在运行就认定数据完整，也不要把重启、换消费组或删除缓存作为默认排障步骤。

:::

- [日常操作](01-daily-operations.md)：巡检、启停、变更和任务导入导出。
- [健康判断与无数据定位](02-health-and-no-data.md)：分层检查和可辨认样本验证。
- [日志与性能](03-logs-and-performance.md)：查看日志路径、Grafana/SQL 指标和异常归档。
- [重启、断点与存储转发](04-restart-and-recovery.md)：保全进度、缓存和中断窗口。
- [调优与资源控制](05-tuning-and-resources.md)：基线、参数变更、资源预算和原始留存。
- [按症状排障](06-troubleshooting.md)：从可观察现象入手，按顺序检查。
- [错误码与日志关键字](07-errors-and-keywords.md)：定位日志、判断方向并验证修复。
- [升级、回退与验收](08-upgrade-and-rollback.md)：维护前准备、版本核对和数据验收。
- [诊断包与工单](09-diagnostics.md)：人工收集、脱敏、打包和交付前检查。

首次部署见 [部署与安全](../07-deployment-and-security/index.md)；数据库恢复见 [备份与恢复](../06-backup-and-restore/index.md)；语法和指标口径见 [技术参考](../09-reference/index.md)。

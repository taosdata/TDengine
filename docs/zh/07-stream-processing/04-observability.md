---
sidebar_label: 可观测性与故障诊断
title: 可观测性与故障诊断
description: 使用系统视图查看流式计算的延迟、吞吐、历史计算和重算进度
unlisted: true
sidebar_class_name: hidden
---

本页列出原章节对应的新位置。你可以从[流计算首页](index.md)浏览全章，也可以直接选择下列主题。

[运行指标](operations/metrics.md) · [故障诊断](operations/troubleshooting.md) · [手动重算](operations/manual-recalculation.md)

## 查看流的总体状态

[运行指标](operations/metrics.md#查看流的总体状态)

## 下钻到任务

[运行指标](operations/metrics.md#下钻到任务)

## 分析流任务内存

[运行指标](operations/metrics.md#分析流任务内存)

## 查看历史计算进度

[运行指标](operations/metrics.md#查看历史计算进度)

## 查看手动重算

[手动重算](operations/manual-recalculation.md#查看手动重算)

## 理解 `NULL` 和零值

[运行指标](operations/metrics.md#理解-null-和零值)

## 触发表已删除

如果 `SHOW STREAMS` 或 `information_schema.ins_streams` 中的 `status` 为 `Failed`，且 `message` 包含 `Stream trigger table was dropped`，请核对消息中的表名和流定义中的触发表。停止期间删除触发表，流保持 `Stopped`，不新增删表错误。执行 `START STREAM` 后，流在恢复读取时检查原表，请再次查询 `status` 和 `message`。

同名重建的表具有新的 UID，原流不会自动绑定新表。请先用 `SHOW CREATE STREAM` 保存流定义，确认新表结构、输出表和历史补算范围，再用 `DROP STREAM` 删除旧流并按保存的定义重新建流。

## 常见诊断顺序

[故障诊断](operations/troubleshooting.md)

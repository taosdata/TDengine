---
sidebar_label: 建流语法
title: 建流语法
description: 流式计算 CREATE/SHOW/启停语法与参数说明
toc_max_heading_level: 4
unlisted: true
sidebar_class_name: hidden
---

本页列出原章节对应的新位置。你可以从[流计算首页](index.md)浏览全章，也可以直接选择下列主题。

[完整建流语法 CREATE STREAM](reference/create-stream.md) · [STREAM_OPTIONS 选项索引](reference/stream-options.md) · [流管理命令](reference/management-commands.md)

## 创建流式计算

[完整建流语法 CREATE STREAM](reference/create-stream.md)

## TIME_ALIGN 触发源

[虚拟表与时间对齐](sources/time-align.md)

## 流式计算的触发方式

[触发方式对照](triggers/comparison.md)

## 触发类型

[触发方式对照](triggers/comparison.md)

## 定时触发

[定时触发 PERIOD](triggers/period.md)

## 滑动触发

[滑动触发 SLIDING](triggers/sliding.md)

## 时间窗口触发

[时间窗口 INTERVAL](triggers/interval.md)

## 按列选择触发数据源

[虚拟子表中哪些写入能推进窗口](sources/trigger-source.md#source-columns)

## 会话窗口触发

[会话窗口 SESSION](triggers/session.md)

## 状态窗口触发

[状态窗口 STATE_WINDOW](triggers/state.md)

## 事件窗口触发

[事件窗口 EVENT_WINDOW](triggers/event.md)

## TRUE_FOR 配置示例

[事件窗口 EVENT_WINDOW](triggers/event.md#true_for-配置示例)

## 事件窗口触发（支持开始事件树）

[事件窗口 EVENT_WINDOW](triggers/event.md#事件窗口触发支持开始事件树)

## 计数窗口触发

[计数窗口 COUNT_WINDOW](triggers/count.md)

## 嵌套窗口触发

[嵌套窗口 WINDOW](triggers/nested.md)

## 触发动作

[触发方式对照](triggers/comparison.md)

## 触发表与分组

[触发分组与层级汇总](sources/grouping.md)

## 触发表

[触发源与预过滤](sources/trigger-source.md)

## 触发分组

[触发分组与层级汇总](sources/grouping.md#触发分组)

## 流式计算的结果输出

[结果表与输出子表](results/output-tables.md)

## 流式计算的计算任务

[计算查询与数据范围](results/calculation.md)

## 占位符

[触发占位符](results/placeholders.md)

## 流式计算的控制选项

[STREAM_OPTIONS 选项索引](reference/stream-options.md)

## 时间配置

[触发事件与时机](processing/trigger-events.md)

## 流式计算的通知机制

[事件通知](results/notifications.md)

## 通知持久化

[保存和查询通知](results/notification-persistence.md)

## 根级字段说明

[通知消息格式](results/notification-payload.md#根级字段说明)

## stream 对象的字段说明

[通知消息格式](results/notification-payload.md#stream-对象的字段说明)

## event 对象的字段说明

[通知消息格式](results/notification-payload.md#event-对象的字段说明)

## 通用字段

[通知消息格式](results/notification-payload.md#通用字段)

## 定时触发相关字段

[通知消息格式](results/notification-payload.md#定时触发相关字段)

## 滑动触发（Sliding）相关字段

[通知消息格式](results/notification-payload.md#滑动触发sliding相关字段)

## 时间窗口（Interval）相关字段

[通知消息格式](results/notification-payload.md#时间窗口interval相关字段)

## 状态窗口相关字段

[通知消息格式](results/notification-payload.md#状态窗口相关字段)

## 会话窗口相关字段

[通知消息格式](results/notification-payload.md#会话窗口相关字段)

## 事件窗口相关字段

[通知消息格式](results/notification-payload.md#事件窗口相关字段)

## 计数窗口相关字段

[通知消息格式](results/notification-payload.md#计数窗口相关字段)

## 空闲触发相关字段

[通知消息格式](results/notification-payload.md#空闲触发相关字段)

## 预览流的输出列

[流管理命令](reference/management-commands.md#预览流的输出列)

## 已绑定输出子表的过期结果

[输出库的保留期与过期结果](results/output-tables.md#expired-results)

## 删除流式计算

[流管理命令](reference/management-commands.md#删除流式计算)

## 查看流式计算

[流管理命令](reference/management-commands.md#查看流式计算)

## 查看流信息

[流管理命令](reference/management-commands.md#查看流信息)

## 查看流任务

[流管理命令](reference/management-commands.md#查看流任务)

## 操作流式计算

[流的生命周期](operations/lifecycle.md#操作流式计算)

## 启动操作

[流的生命周期](operations/lifecycle.md#启动操作)

## 停止操作

[流的生命周期](operations/lifecycle.md#停止操作)

## 重载流计算计划

[重载流计算计划](operations/reload.md)

## 执行重载

[重载单条流](operations/reload.md#run) · [按库重载](operations/reload.md#batch)

## 查看进度和结果

[查看事务和批次结果](operations/reload.md#progress)

## 取消重载和处理回滚

[取消重载和处理回滚](operations/reload.md#cancel)

## 流式计算里使用外部源（类似联邦查询）

[外部数据源](sources/external-sources.md)

## 使用 InfluxDB 1.8 作为触发源

[外部数据源](sources/external-sources.md#使用-influxdb-18-作为触发源)

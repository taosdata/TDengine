---
sidebar_label: 异常恢复
title: 异常恢复
description: 终止异常连接、查询与事务，以及重置客户端缓存
---

在复杂应用场景中，连接或查询任务可能进入错误状态，或耗时过长无法结束。此时可用下列语句终止对应连接或任务，使系统恢复正常。

## 终止连接

```sql
KILL CONNECTION conn_id;
```

`conn_id` 可通过 [`SHOW CONNECTIONS`](../09-system-info/03-show.md#show-connections) 获取。

## 终止查询

```sql
KILL QUERY 'kill_id';
```

`kill_id` 可通过 [`SHOW QUERIES`](../09-system-info/03-show.md#show-queries) 获取。

## 终止事务

```sql
KILL TRANSACTION trans_id;
```

`trans_id` 可通过 [`SHOW TRANSACTIONS`](../09-system-info/03-show.md#show-transactions) 获取。

取消流重载前，请确认事务阶段和 `killable` 列。要取消整个批次，请使用父事务 ID。若单流事务已进入确认旧触发器恢复的阶段，此命令可能使流停在旧计划上。详见[重载流计算计划](../../07-stream-processing/06-operations/04-reload.md#cancel)。

## 重置客户端缓存

```sql
RESET QUERY CACHE;
```

多客户端环境下若出现元数据不同步，可用本命令强制清空客户端缓存；之后客户端会从服务端拉取最新元数据。

## 共享存储迁移

```sql
SSMIGRATE DATABASE db_name;
```

将指定数据库的数据迁移到共享存储。执行该语句需满足以下全部条件：

- 配置项 [`ssEnabled`](../../12-operations-and-tooling/03-components/01-taosd.md#ssenabled) 已开启（默认关闭）；
- 部署持有共享存储企业授权；
- 执行用户具备数据库的 [`SSMIGRATE`](../07-user-and-privilege/02-grant.md#对象类型与权限类型对应关系) 权限（仅 `SYSDBA` 默认持有）。

迁移任务的进度可通过 [`SHOW SSMIGRATES`](../09-system-info/03-show.md#show-ssmigrates) 查看，也可通过 `KILL SSMIGRATE` 终止。

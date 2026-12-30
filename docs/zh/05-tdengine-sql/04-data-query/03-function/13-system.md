---
sidebar_label: 系统与元信息函数
title: 系统与元信息函数
description: 系统与元信息函数的语法与使用说明
toc_max_heading_level: 4
---

## 系统与元信息函数

### 数据库环境信息

#### CLIENT_VERSION

```sql
SELECT CLIENT_VERSION();
```

**函数分类**：标量函数。

**说明**：返回客户端版本。

#### CURRENT_USER

```sql
SELECT CURRENT_USER();
```

**函数分类**：标量函数。

**说明**：获取当前用户。

#### DATABASE

```sql
SELECT DATABASE();
```

**函数分类**：标量函数。

**说明**：返回当前登录的数据库。如果登录时未指定默认数据库，且未使用 `USE` 切换数据库，则返回 `NULL`。

#### SERVER_VERSION

```sql
SELECT SERVER_VERSION();
```

**函数分类**：标量函数。

**说明**：返回服务端版本。

### 系统控制与状态

#### SERVER_STATUS

```sql
SELECT SERVER_STATUS();
```

**函数分类**：标量函数。

**说明**：检测服务端是否所有 dnode 都在线；若是则返回成功，否则返回无法建立连接的错误。查询集群状态时推荐使用 `SHOW CLUSTER ALIVE`。与 `SELECT SERVER_STATUS()` 不同，当集群中部分节点不可用时，它不会返回错误，而是返回不同状态码，详见 [SHOW CLUSTER ALIVE](../../09-system-info/03-show.md#show-cluster-alive)。

#### SLEEP

```sql
SELECT SLEEP(seconds);
```

**函数分类**：标量函数。

**说明**：暂停执行指定的秒数。在表查询中，`SLEEP` 对每行各求值一次，总等待时间等于各行 duration 之和。

**参数**

- `seconds`：DOUBLE - 休眠的秒数（支持小数，如 0.5）；负数或 NULL 跳过休眠并返回 0；非数值类型报类型不匹配错误

**返回值**：INT - 正常结束或参数为负数/NULL 时返回 0

**示例**

```sql
-- 休眠 2 秒
SELECT SLEEP(2);

-- 休眠 500 毫秒
SELECT SLEEP(0.5);

-- 负数参数立即返回 0
SELECT SLEEP(-1);

-- NULL 参数立即返回 0
SELECT SLEEP(NULL);

-- 表查询中对每行各求值一次，此例总等待约 N 秒（N = 行数）
SELECT
  SLEEP(1),
  col1
FROM table1;
```

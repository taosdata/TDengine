---
sidebar_label: MySQL
title: MySQL
description: 将 TDengine 订阅结果发布到 MySQL
toc_max_heading_level: 4
---

TDengine 可以将订阅 SQL 的结果持续发布到 MySQL 的一张表。taosX 根据这条 SQL 创建 TMQ 查询主题，按主键批量写入目标表，写入成功后才提交消费进度。

> **注意：本功能仅适用于 TDengine 企业版。**

## 准备环境

- 确认 `taosd` 和 `taosAdapter` 正常运行，并已安装支持数据发布的 taosX。
- 确认目标 MySQL 版本为 5.6、5.7、8.0 及以上，目标数据库已存在。taosX 不负责创建数据库。
- 源数据库的 `WAL_RETENTION_PERIOD` 必须大于 0；源用户须有创建主题和订阅的权限。目标用户须有写入目标表的权限；启用自动建表时，还须有建表权限。
- 不支持通过 agent 或 via 执行。

## 准备数据

在 `taos` 命令行或 taosExplorer 中执行以下 SQL，创建示例超级表并写入一行数据。使用 `taos` 命令行时，将每条 SQL 合并为一行后执行。不需要手工创建主题。

```sql
CREATE DATABASE IF NOT EXISTS dataout_mysql_demo
  VGROUPS 1
  WAL_RETENTION_PERIOD 3600;

CREATE STABLE IF NOT EXISTS dataout_mysql_demo.meters (
  ts      TIMESTAMP,
  current FLOAT,
  voltage INT
) TAGS (
  device VARCHAR(16)
);

INSERT INTO dataout_mysql_demo.meter01
USING dataout_mysql_demo.meters
TAGS ('meter01')
VALUES (NOW, 10.5, 220);
```

## 创建 MySQL 数据发布任务

在 taosExplorer 中打开**数据发布**，单击**创建新任务**，填写任务名称，并将数据目标类型选为 **MySQL**。

### TDengine 数据订阅配置

![TDengine 数据订阅配置](../../assets/no-code-delivery-mysql-subscription.webp)

- **TDengine 连接地址**：例如 `tmq+ws://root:taosdata@localhost:6041/dataout_mysql_demo`，路径中的数据库为订阅 SQL 的默认库。
- **订阅 SQL**：单条 `SELECT` 查询。规则以 TDengine 查询主题为准：只查询单个表、子表或超级表，可以投影列、标签、`tbname`、标量函数并带 `WHERE`；不支持聚合、窗口、JOIN、子查询、`UNION`、`DISTINCT`、`GROUP BY`、`ORDER BY`、`LIMIT` 和虚拟表。
- **起始位置**：`earliest` 包含历史数据，`latest` 只订阅新增数据。该选项只在消费组首次消费时生效。
- **消费组 ID**：未指定时自动使用任务主题名。修改后相当于换一个新的消费组，会重新读取数据。
- **TSDB 数据**：启用后同时订阅持久化的 TSDB 数据，而不只是 WAL 数据。它与“起始位置”配合，决定首次启动时读取的数据范围。

| 起始位置 | TSDB 数据 | 首次启动时读取的数据                                     |
| -------- | --------- | -------------------------------------------------------- |
| earliest | 开启      | 先读取 TSDB 中已持久化的全部历史数据，再切换到 WAL 读新数据 |
| earliest | 关闭      | 只从 WAL 中最早仍保留的位置开始读取                       |
| latest   | 任意      | 只读取任务启动后新写入的数据                             |

本示例的订阅 SQL 为 `SELECT ts, device, current, voltage FROM dataout_mysql_demo.meters`。关于查询主题和消费进度，见[数据订阅](../../06-data-subscription/index.md)。

### 连接与认证

在**连接配置**中填写服务地址、端口（默认 `3306`）和已存在的数据库（如 `rdb_out`）。在**认证**中填写目标数据库用户和密码。

![MySQL 连接选项](../../assets/no-code-delivery-mysql-options.webp)

- **SSL 模式**：选择 `DISABLED`、`PREFERRED` 或 `REQUIRED`，与 MySQL 服务的 TLS 配置保持一致。

### 目标表配置

![MySQL 的目标表和联合主键配置](../../assets/no-code-delivery-mysql-target.webp)

- **目标表**：填写目标表名，如 `meters_out`。
- **自动建表**：启用时，表不存在则由 taosX 创建；表已存在时，taosX 只检查兼容性，不修改表结构。
- **存储引擎**：已有目标表必须使用 InnoDB 等支持事务的存储引擎。taosX 不接受使用 MyISAM 等非事务存储引擎的表。
- **主键**：单击**获取结果列**，从订阅 SQL 的结果列中勾选主键，最多 16 列。界面默认选择第一个可用作主键的列。本示例选择 `ts` 和 `device` 作为联合主键，每个子表应使用不同的 `device` 值。如果只选择 `ts`，不同子表在同一时刻的数据可能互相覆盖。使用短标签 `device` 而不是 `tbname`，可满足 taosX 对 MySQL 5.6 的 767 字节主键长度限制。
- **时间戳存储方式**：选择“自动”时，毫秒和微秒精度使用日期时间类型，纳秒精度使用 `BIGINT`；选择 `BIGINT` 时，一律保存原始整数。
- **已有表的时间戳列**：自动模式下，应使用 `DATETIME` 接收毫秒或微秒时间戳，不能使用 `TIMESTAMP`，以免 MySQL 按会话时区再次转换写入值。
- **时区**：将时间戳转换为日期时间值时使用的时区。留空则使用 taosX 所在主机的本地时区。

### 高级选项

- **批次大小**：每个批次最多写入的行数，默认 1000。
- **批次超时 (ms)**：批次写入前的最长等待时间，默认 1000。
- **写入超时**、**最大重试时间**：可通过 DSN 参数配置，默认分别为 60 秒和 180 秒。

### 连通性检查与预览

1. 单击**检查连通性**，检查订阅 SQL 的结果列、主键及目标表。此检查不创建主题；查询主题的限制在完整预览或任务启动时校验。
2. 设置预览的数据条数和等待时间，单击**预览数据**。达到其中任一条件时返回。可查看样本、建表语句（需要建表时）和写入语句模板。预览不会写入目标数据库，也不会改变任务的消费进度。
3. 确认无误后单击**提交**，在数据发布任务列表中查看任务状态。

![MySQL 数据发布预览](../../assets/no-code-delivery-mysql-preview.webp)

## DSN 示例

```text
FROM 'tmq+ws://root:password@localhost:6041/dataout_mysql_demo?query=SELECT%20ts,%20device,%20current,%20voltage%20FROM%20dataout_mysql_demo.meters&auto.offset.reset=earliest'
TO 'mysql://writer:password@localhost:3306/rdb_out?table=meters_out&primary_key=ts,device'
```

以下是目标端 DSN 的发布参数：

| 参数 | 说明 | 默认 |
| --- | --- | --- |
| `table` | 目标表名，必填 | — |
| `primary_key` | 主键列名，多列用逗号分隔，必填 | — |
| `create_table` | 目标表不存在时是否自动创建 | `true` |
| `timestamp_type` | `auto` 或 `bigint` | `auto` |
| `time_zone` | `local`、IANA 名称或 `+08:00` 形式的偏移 | `local` |
| `batch_size` | 每批最大行数 | `1000` |
| `batch_timeout` | 攒批最长等待时间，如 `1000`、`500ms`、`2s` | `1s` |
| `write_timeout` | 单批写入超时 | `60s` |
| `max_retry_time` | 单批可恢复错误的累计重试时间，不得超过 240 秒 | `180s` |

## 类型映射

自动建表时，TDengine 结果列按以下规则映射：

| TDengine 类型 | MySQL 类型 |
| --- | --- |
| `TIMESTAMP`（ms、us） | `DATETIME(3)` / `DATETIME(6)` |
| `TIMESTAMP`（ns） | `BIGINT` |
| `BOOL` | `TINYINT(1)` |
| `TINYINT` | `TINYINT` |
| `SMALLINT` / `INT` / `BIGINT` | 同名 |
| `TINYINT UNSIGNED` | `TINYINT UNSIGNED` |
| `SMALLINT UNSIGNED` | `SMALLINT UNSIGNED` |
| `INT UNSIGNED` | `INT UNSIGNED` |
| `BIGINT UNSIGNED` | `BIGINT UNSIGNED` |
| `FLOAT` / `DOUBLE` | `FLOAT` / `DOUBLE` |
| `VARCHAR` / `NCHAR` | `VARCHAR(n)` 或 `TEXT` |
| `VARBINARY` / `GEOMETRY` | `VARBINARY(n)` 或 `BLOB` |
| `BLOB` | `LONGBLOB` |
| `JSON`（仅标签） | `JSON` |
| `DECIMAL` / `DECIMAL64` | 不支持 |

## 写入语义

- **幂等写入**：按主键执行 UPSERT，主键已存在则更新，不存在则插入。任务重启、网络中断或重复投递都不会产生重复行，也不会因主键冲突中断任务。
- **全列写入**：每行的所有结果列都会写入目标表，包括值为 `NULL` 的列。TDengine 中某列为 `NULL`，目标表中对应列也写为 `NULL`。
- **同一批内的重复主键**：只保留最后一次写入的值。
- **删除不同步**：TDengine 中删除的数据不会从目标表中删除。
- **标签取值**：以消费时 TDengine 中的标签为准。

## 限制

- 只支持一条订阅 SQL 和一个目标表。修改 SQL、目标表、主键、时间戳存储方式和时区需要新建任务。
- 一个目标表只能由一个任务写入，且不应有其他写入者。
- MySQL 目标表不能有除主键外的其他唯一索引。
- 目标表必须有一个与配置主键完全一致的主键或唯一约束。
- 不支持输出 DECIMAL 类型。可以在订阅 SQL 中用 `CAST(col AS VARCHAR(64))` 转换后输出，该方式保留精确的十进制文本。
- MySQL 无法存储 `NaN` 和 `±Inf`，这类值写为 `NULL` 并计入指标。
- 任务停止或积压的时间超过源库 WAL 保留期时，这段数据会被跳过。taosX 能检测到时会在任务活动中告警；修改消费组 ID 后重启可全量重新同步。
- 主题的列结构在创建时固定，源表新增的列不会同步。

## 性能与可观测性

任务指标包含已读取消息数、已写入行数、写入批次数、重试次数、写入错误数、最近一次写入耗时、写为 `NULL` 的 `NaN`/`Inf` 个数、WAL 数据缺口次数，以及按 vgroup 的消费进度。

写入吞吐主要受目标库规格和行宽影响，可通过调整批次大小和批次超时改善。

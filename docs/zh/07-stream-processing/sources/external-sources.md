---
title: "外部数据源"
sidebar_position: 4
toc_max_heading_level: 4
---

外部表在流中可以有两种用途。在触发方式后写 `FROM`，由外部表的新读数触发计算。在 `AS SELECT` 中查询外部表，则由计算查询决定何时读取哪些数据。例如，本地设备停机时可以查询外部系统中该设备的工单。按设备和时间限制查询范围，避免每次触发都拉取全部工单。

## 直接用外部表触发 {#external-trigger}

先按 [联邦查询的准备步骤](../../05-tdengine-sql/04-data-query/06-federated-query.md#使用前准备) 在客户端和服务端启用 `federatedQueryEnable`，创建外部数据源。单独查询外部表需要可用的 qnode。确认能查到目标表和时间列后，再按下表检查触发条件。

| 数据源 | 触发分组和时间列要求 |
| --- | --- |
| MySQL、PostgreSQL、Oracle、SQL Server | 表必须有可识别的主时间戳列，不支持 `PARTITION BY`。SQL Server 的 `datetime2`、`datetimeoffset` 用作该列时，小数秒精度最多为 6 位，省略精度时默认的 7 位不符合要求。 |
| InfluxDB 3.x、InfluxDB 1.8 | 可以按 `tbname` 或标签分组。`PARTITION BY tbname` 按完整标签组合区分序列。不能在分组表达式中对 `tbname` 套用函数。 |

InfluxDB 3.x 的 `%%tbname` 使用所有标签拼出的标识，超出表名长度时使用哈希值。标签名超过 64 个字符或标签值超过 256 个字符会报错，需修正后重新建流。

外部触发表不支持 `FILL_HISTORY`、`FILL_HISTORY_FIRST` 或手动重算。不要依赖 `EXPIRED_TIME`、`IGNORE_DISORDER` 或 `DELETE_RECALC` 处理远端表的变更。若业务需要补历史或追溯更正，可先把数据写入本地表，再以本地表触发。

外部连接中断时，先检查连通性和流的运行状态。计划删除或改变外部表结构时，先保存建流语句，确认哪些流受影响。需要重建时，先移除相关流，完成表结构变更后再按新结构建流。

### 使用 InfluxDB 1.8 作为触发源

从 `v3.4.3.12` 开始，流式计算支持 InfluxDB OSS 1.8 外部源。创建外部源时需在 `OPTIONS` 中显式配置 `version = '1.8'`，并使用 HTTP 协议和可选 retention policy。外部源创建方式及参数示例请参阅 [InfluxDB 外部源](../../05-tdengine-sql/04-data-query/06-federated-query.md#influxdb-参数)。

在 `FROM` 后使用 `<external_source>.<database>.<measurement>`，不写保留策略名。假设 TDengine 中已有纳秒精度的数据库 `stream_db`，已配置的外部源 `influx18_prod` 可以访问 `telegraf` 中的 `meters`，其中 `voltage` 是数值字段。

```sql
CREATE STREAM stream_db.influx18_high_voltage
  INTERVAL(1m)
  FROM influx18_prod.telegraf.meters
  STREAM_OPTIONS(PRE_FILTER(voltage > 220))
  INTO stream_db.influx18_result
  AS
    SELECT
      _twstart AS ts,
      COUNT(*) AS cnt,
      AVG(voltage) AS avg_voltage
    FROM %%trows;
```

**这里的结果库需要纳秒精度。** InfluxDB 1.8 的 `_twstart` 为纳秒时间戳，可以直接作为结果表的第一列。将它除以 1000000 再 `CAST` 为 `TIMESTAMP` 只改变数值，首列仍是纳秒精度，写入毫秒库时会在建流阶段被拒绝。跨库写入前可用 [DESCRIBE CREATE STREAM](../reference/management-commands.md) 核对结果首列的 `precision`，本例应为 `9`。

本例统计所有序列中电压大于 220 V 的读数。假设一分钟内依次收到 215、225、235 V，下一分钟又收到 230 V。前一分钟只有 225 和 235 V 通过过滤，`cnt` 为 2，`avg_voltage` 为 230 V。若下一分钟只有 215 V 的读数，该行同样会被过滤，不能推动上一分钟关窗。

InfluxDB 1.8 的每个 series 会作为独立子表身份参与流式计算。`PARTITION BY` 决定触发分组：未指定时，同一 measurement 使用一个分组；`PARTITION BY tbname` 时，每个 series 独立分组；也可以按 measurement tag 或 tag 子集分组。需要固定到具体 series 时，可以创建 InfluxDB SERIES 虚拟表并从该虚拟表建流，详见 [InfluxDB SERIES 列引用](../../05-tdengine-sql/04-data-query/06-federated-query.md#influxdb-series-列引用)。

`PRE_FILTER` 只过滤触发输入。显式查询外部表时，需在计算查询中另写 `WHERE`。新增标签键后，流可以刷新序列标识。InfluxDB 1.8 在建流时会检查以下过滤条件。

| 条件 | 可用写法 | 会被拒绝的写法 |
| --- | --- | --- |
| 普通字段 | 使用 `=`、`!=`、`>`、`>=`、`<`、`<=` 比较，可用 `AND`、`OR` 组合 | 比较两列时任一侧为标签，如 `host != zone` |
| 标签 | 与字符串常量比较，如 `host = 'unit1'` 或 `host != 'unit2'` | 与数字比较，如 `host = 1`，或使用大小比较 |
| 时间列 | 与常量比较，多个时间限制用 `AND` 连接 | 使用 `!=`、与另一列比较，或把时间条件放在 `OR` 分支中 |

[查看完整建流语法](../reference/create-stream.md)

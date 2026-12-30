---
title: "流管理命令"
toc_max_heading_level: 4
---

按操作选择命令。方括号表示可选项，执行时请去掉方括号并替换参数名。

| 要做什么 | 命令或查询 |
| --- | --- |
| 建流前核对输出列 | [DESCRIBE CREATE STREAM](#预览流的输出列) |
| 查看已有流、找回建流语句 | [SHOW STREAMS 和 SHOW CREATE STREAM](#查看流信息) |
| 查哪项任务报错、运行在哪个节点 | [ins_stream_tasks](#查看流任务) |
| 暂停或恢复处理 | [STOP STREAM 和 START STREAM](../06-operations/02-lifecycle.md) |
| 升级后重载一条流或一个库的计算计划 | [RELOAD STREAM 和 RELOAD STREAMS IN](../06-operations/04-reload.md) |
| 修正某段时间的结果或补发通知 | [RECALCULATE STREAM](../06-operations/03-manual-recalculation.md)、[本次重算的通知设置](../06-operations/03-manual-recalculation.md#notify-history) |
| 永久停止这条流，保留已有结果 | [DROP STREAM](#删除流式计算) |

## 预览流的输出列

在完整的 `CREATE STREAM` 语句前加上 `DESCRIBE`，可以在建流前查看计算查询的输出列。预览仅读取编译所需的元数据，按当前用户的权限校验流定义，并检查已有目标表的兼容性。编译失败时会返回与实际建流相同的编译错误。要创建流、处理数据和发送配置的通知，请单独执行 `CREATE STREAM`。

预览会检查结果首列的[时间精度](../04-results/03-output-tables.md#timestamp-precision)是否与输出库一致。对于 [NOTIFY_PERSIST](../04-results/06-notification-persistence.md)，预览只校验通知库名的格式。服务端在实际建流时才检查库是否存在、当前用户是否有该库的 `USE` 权限。

对于 `FILE(...)` 数据源，预览根据声明的列结构推导输出列，最多可声明 4096 列。执行 `CREATE STREAM` 时才会打开 CSV 文件并校验数据行。

例如，毫秒精度的数据库 `db` 中已有源表 `src(ts TIMESTAMP, v INT)`。以下语句预览每分钟的窗口起点和记录数，目标表为待创建的 `db.dst`。

```sql
DESCRIBE CREATE STREAM db.s INTERVAL(1m) FROM db.src
INTO db.dst (ts, samples)
AS SELECT _twstart AS window_start, _twrownum AS sample_count;
```

| field | type | length | precision | scale | is_timestamp |
| --- | --- | --- | --- | --- | --- |
| window_start | TIMESTAMP | 8 | 3 | NULL | true |
| sample_count | BIGINT | 8 | NULL | NULL | false |

结果按 `SELECT` 列表的顺序，每个可见输出列占一行。示例中的 `field` 取查询别名 `window_start` 和 `sample_count`；`INTO` 中的 `ts` 和 `samples` 用于绑定目标列。合法的纯通知流省略 `AS` 查询时，结果保留以下六个字段，行数为零。

| 字段 | 类型 | 含义 |
| --- | --- | --- |
| `field` | VARCHAR | 查询输出列的别名或引擎推导的列名。 |
| `type` | VARCHAR | SQL 基本类型名，例如 `TIMESTAMP` 或 `DECIMAL`。 |
| `length` | INT | 与表的 `DESCRIBE` 使用相同单位。定长类型按字节计，`VARCHAR` 和 `VARBINARY` 按最大内容字节数计，`NCHAR` 按字符数计。 |
| `precision` | INT | `DECIMAL(p,s)` 的总位数 `p`。时间戳返回小数秒位数，毫秒、微秒、纳秒分别为 3、6、9。其他类型返回 `NULL`。 |
| `scale` | INT | `DECIMAL(p,s)` 的小数位数 `s`，可以为 0。其他类型返回 `NULL`。 |
| `is_timestamp` | BOOL | 该列的类型为 `TIMESTAMP` 时为 `true`，适用于任意位置的输出列。 |

预览可使用已有流名。即使指定 `IF NOT EXISTS`，也会完整校验当前提交的定义。

## 删除流式计算

`DROP STREAM` 删除流定义并停止处理，保留结果表和已写入的数据。之后不能用 `START STREAM` 恢复这条流。如需保留定义和进度，请用 [STOP STREAM](../06-operations/02-lifecycle.md)。

使用 [NOTIFY_PERSIST](../04-results/06-notification-persistence.md#retention) 的流被删除后，通知子表和已有通知也会保留。重建同名流后，按新的流 ID 查询新通知。

```sql
DROP STREAM [IF EXISTS] [db_name.]stream_name [, [db_name.]stream_name] ...;
```

## 查看流式计算

### 查看流信息

查看当前数据库或指定数据库下的流。可用 `LIKE` 对流名模糊匹配。完整语法见 [SHOW STREAMS](../../05-tdengine-sql/09-system-info/03-show.md#show-streams)。

```sql
SHOW [db_name.]STREAMS [LIKE 'pattern'];
```

查看指定流的创建语句（自 `v3.4.1.13`）：

```sql
SHOW CREATE STREAM [db_name.]stream_name;
```

例如，在创建 [电机电流报表](../index.md) 的数据库里，先列出名称以 `motor` 开头的流，再查看其中一条流的完整定义。

```sql
SHOW STREAMS LIKE 'motor%';
SHOW CREATE STREAM motor_current_1m;
```

要核对该流创建时的时区和每周起始日，查询 [`INS_STREAMS`](../../05-tdengine-sql/09-system-info/01-meta.md#ins_streams)：

```sql
SELECT
  stream_name,
  `timezone`,
  `first_day_of_week`,
  `sql`
FROM information_schema.ins_streams
WHERE db_name = DATABASE() AND stream_name = 'motor_current_1m';
```

`v3.4.3` 及之后创建的用户流，`sql` 含完整的 `CONFIG`，`timezone` 和 `first_day_of_week` 为创建时保存的值。升级前已经存在的用户流这两列为 `NULL`，`sql` 仍是原来的 `CREATE STREAM`，运行时仍可能随当时环境变化。`CREATE TSMA` 对象这两列也可以是 `NULL`，但 `sql` 为 `CREATE TSMA`，不要把它当成升级前遗留的用户流。

重算相关记录见 [`INS_STREAM_RECALCULATES`](../../05-tdengine-sql/09-system-info/01-meta.md#ins_stream_recalculates)。

### 查看流任务

一条流由多个任务共同执行。不同数据库可以有同名流，先按当前数据库和流名找到 `stream_id`，再查 [`INS_STREAM_TASKS`](../../05-tdengine-sql/09-system-info/01-meta.md#ins_stream_tasks)。

```sql
SELECT task_id, type, node_type, node_id, status, last_update, message
FROM information_schema.ins_stream_tasks
WHERE stream_id = (
  SELECT stream_id FROM information_schema.ins_streams
  WHERE db_name = DATABASE() AND stream_name = 'motor_current_1m'
)
ORDER BY type, task_id;
```

先看 `status` 和 `message`，用 `node_type`、`node_id` 找到对应节点，再看 `last_update` 确认状态更新时间。要判断哪一步处理变慢，参见 [运行指标](../06-operations/06-metrics.md)。

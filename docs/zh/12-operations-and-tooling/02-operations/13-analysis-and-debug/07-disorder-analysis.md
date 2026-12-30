---
title: 乱序数据分析与排查
sidebar_label: 乱序排查
description: 记录数据到达服务端的时间，查找乱序写入的子表和数据行，分析到达延迟并识别历史补录数据
---

同一张子表的数据如果没有按时间戳升序到达服务端，就会产生乱序。严重的乱序会影响写入和查询性能。本文介绍如何查看哪些子表存在乱序、乱序了多少行、晚到了多久，以及如何进一步判断原因。

排查依靠表选项 `RECORD_RECV_TIME`。启用后，服务端为每行数据记录接收时间，可通过伪列 `_recv_time` 查询。该功能从 v3.4.5.0 开始支持，排查步骤如下：

1. [启用接收时间记录](#启用接收时间记录)，等待业务写入一段时间。
2. [查找乱序数据](#查找乱序数据)，确定乱序的子表和数据行。
3. [分析乱序原因](#分析乱序原因)，区分传输延迟和历史补录。
4. [关闭接收时间记录](#关闭接收时间记录)。

:::caution
启用后，每行数据增加 8 字节，写入时也有额外的处理开销。请只对需要排查的表启用，排查结束后及时关闭。
:::

## 采集时间与接收时间

例如，设备在 10:00 采集了一条数据，因断网缓存在本地，10:30 才传到服务端。这条数据有两个时间：

| 列 | 含义 | 示例值 |
| --- | --- | --- |
| `ts` | 主键时间戳，由写入端指定，通常是采集时间 | 10:00 |
| `_recv_time` | 接收时间，由服务端在收到写入请求时记录 | 10:30 |

如果 10:00 之后采集的数据已经先行到达，这条数据就是乱序数据。将数据按 `_recv_time` 排序，再观察 `ts` 是否递增，即可发现乱序。

## 启用接收时间记录

`RECORD_RECV_TIME` 默认为 `0`，表示关闭；设为 `1` 表示启用。超级表和普通表均可设置，子表随超级表生效，不能单独设置。虚拟表和系统表不支持该选项。

### 为已有表启用

对超级表启用，其全部子表同时生效：

```sql
ALTER STABLE meters RECORD_RECV_TIME 1;
```

普通表使用 `ALTER TABLE`：

```sql
ALTER TABLE dev_status RECORD_RECV_TIME 1;
```

只有启用之后写入的数据才有接收时间，此前写入的数据 `_recv_time` 为 `NULL`。

### 建表时启用

以下语句创建超级表 `meters` 和子表 `d1001`，后文的示例均使用这两张表：

```sql
CREATE STABLE meters (
  ts      TIMESTAMP,
  current FLOAT,
  voltage INT
) TAGS (
  location BINARY(32)
) RECORD_RECV_TIME 1;

CREATE TABLE d1001
  USING meters
  TAGS ('Beijing');
```

### 确认已启用

```sql
SHOW CREATE STABLE meters;
```

返回的建表语句中包含 `RECORD_RECV_TIME 1`，表示已启用。普通表使用 `SHOW CREATE TABLE` 查看。

`SELECT *` 和 `DESCRIBE` 不显示 `_recv_time`，查询时需要写出列名。完整的语法说明参见 [数据表](../../../05-tdengine-sql/02-ddl/02-table.md#记录接收时间)、[超级表](../../../05-tdengine-sql/02-ddl/03-stable.md#记录接收时间) 和 [伪列](../../../05-tdengine-sql/04-data-query/01-query.md#伪列)。

## 查找乱序数据

先准备一组包含乱序的数据。依次执行以下三条语句，每条间隔约一秒。第三条数据的采集时间早于第二条，却更晚到达：

```sql
INSERT INTO d1001
VALUES (NOW() - 2h, 10.1, 220);

INSERT INTO d1001
VALUES (NOW() - 1s, 10.2, 221);

INSERT INTO d1001
VALUES (NOW() - 2m, 10.3, 222);
```

### 查看数据的到达顺序

按接收时间排序，查看子表最近 5 分钟收到的数据：

```sql
SELECT
  ts,
  _recv_time,
  voltage
FROM d1001
WHERE _recv_time >= NOW() - 5m
ORDER BY _recv_time, ts;
```

结果中 `voltage` 依次为 220、221、222。最后一行的 `ts` 比上一行小，说明这一行是乱序数据。这种方法适合查看单张子表的少量数据。

### 统计各子表的乱序行数

以下查询统计最近一小时收到的数据，列出每张子表的总行数、乱序行数和最大落后时间，乱序最多的子表排在最前：

```sql
SELECT
  tb,
  COUNT(*) AS row_count,
  SUM(
    CASE
      WHEN ts_val < max_val THEN 1
      ELSE 0
    END) AS disorder_count,
  MAX(max_val - ts_val) AS max_behind
FROM (
  SELECT
    tb,
    ts_val,
    MAX(ts_val) OVER(PARTITION BY tb ORDER BY recv_time, ts_val ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW) AS max_val
  FROM (
    SELECT
      tbname AS tb,
      CAST(ts AS BIGINT) AS ts_val,
      _recv_time AS recv_time
    FROM meters
    WHERE _recv_time >= NOW() - 1h
  )
)
GROUP BY tb
ORDER BY disorder_count DESC;
```

查询按到达顺序逐行比较：如果某行的时间戳小于此前已到达数据的最大时间戳，就计为一行乱序。结果各列的含义如下：

| 列 | 含义 |
| --- | --- |
| `tb` | 子表名 |
| `row_count` | 统计时段内收到的行数 |
| `disorder_count` | 乱序行数，为 0 表示未发现乱序 |
| `max_behind` | 乱序数据落后的最大时长，单位与数据库的时间精度一致，默认为毫秒 |

对于上面的示例数据，`d1001` 的 `row_count` 为 3，`disorder_count` 为 1。

### 列出乱序的数据行

找到乱序的子表后，用以下查询列出具体的数据行：

```sql
SELECT
  ts,
  recv_time,
  voltage,
  max_val - ts_val AS behind
FROM (
  SELECT
    ts,
    ts_val,
    recv_time,
    voltage,
    MAX(ts_val) OVER(ORDER BY recv_time, ts_val ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW) AS max_val
  FROM (
    SELECT
      ts,
      CAST(ts AS BIGINT) AS ts_val,
      _recv_time AS recv_time,
      voltage
    FROM d1001
    WHERE _recv_time >= NOW() - 1h
  )
)
WHERE ts_val < max_val
ORDER BY recv_time, ts;
```

示例数据只返回 `voltage` 为 222 的一行，`behind` 约为 118000，即比已到达的最新数据落后约 118 秒。

### 解读统计结果

- **同一批写入的数据**：同一写入请求中的所有行接收时间相同，上述查询将它们视为有序，因此不能发现一批数据内部的乱序。
- **接收时间的精度**：接收时间精确到毫秒。同一毫秒内到达的不同请求，也无法区分先后。
- **重复写入的数据**：主键相同的数据再次写入后，`_recv_time` 更新为最近一次的接收时间，不保留首次到达的时间。
- **跨度很大的历史数据**：TDengine 按数据库参数 `DURATION` 将数据分段存储，只有同一时间段内未按顺序写入才会形成存储上的乱序。补录很早以前的数据也会计入 `disorder_count`，但不一定影响性能，参见 [常见问题](../../../16-faq/01-faq.md#数据写入)。

## 分析乱序原因

乱序通常来自两种情况：数据在传输途中延迟，或者写入了历史数据。

### 查看到达延迟

以下查询统计超级表最近一小时内采集并到达的数据，按分钟列出行数和平均延迟：

```sql
SELECT
  TIMETRUNCATE(_recv_time, 1m) AS recv_minute,
  COUNT(*) AS row_count,
  AVG(TIMEDIFF(_recv_time, ts, 1a)) AS avg_delay_ms
FROM meters
WHERE ts >= NOW() - 1h
  AND _recv_time >= NOW() - 1h
GROUP BY recv_minute
ORDER BY recv_minute;
```

`TIMEDIFF(_recv_time, ts, 1a)` 返回接收时间与采集时间相差的毫秒数。查询同时限定了 `ts` 和 `_recv_time`，避免补录的历史数据拉高平均值。

如果平均延迟在某些时段明显升高，可检查对应时段的设备网络、消息队列积压和写入程序。延迟包含设备缓存、排队和网络传输的时间，不能直接视为数据库写入慢。如果延迟为负数，请检查设备与服务端的时钟是否同步。

### 查看延迟分布

以下查询按延迟大小分段统计行数，可根据设备的上报周期调整分段：

```sql
SELECT
  CASE
    WHEN TIMEDIFF(_recv_time, ts, 1a) < 0 THEN 'negative'
    WHEN TIMEDIFF(_recv_time, ts, 1a) < 1000 THEN '[0, 1s)'
    WHEN TIMEDIFF(_recv_time, ts, 1a) < 60000 THEN '[1s, 60s)'
    ELSE '>= 60s'
  END AS delay_range,
  COUNT(*) AS row_count
FROM meters
WHERE _recv_time >= NOW() - 1h
GROUP BY delay_range;
```

如果大部分数据延迟很小，只有少量数据延迟很大，通常是个别设备断网重传或历史补录。

### 查找历史补录数据

以下查询列出最近 5 分钟收到、但采集时间在一小时以前的数据：

```sql
SELECT
  tbname,
  ts,
  _recv_time,
  voltage
FROM meters
WHERE _recv_time >= NOW() - 5m
  AND ts < NOW() - 1h
ORDER BY _recv_time DESC;
```

写入示例数据后立即执行，返回 `voltage` 为 220 的一行。这类数据可能来自补录任务，也可能来自长时间离线的设备，请结合任务日志和设备状态确认。

确认原因后，可参考 [高效写入](../../../10-developer-guide/05-high-throughput.md#key-factors) 调整写入程序，尽量让同一子表的数据由同一个线程或消费者按时间顺序写入。

## 减少查询开销

`_recv_time` 不是主键时间戳。只按 `_recv_time` 过滤时，即使只查最近 5 分钟收到的数据，也可能扫描表中的全部历史数据。数据量较大时，可以采取以下方法：

- 先查询个别子表，不直接查询整张超级表。
- 同时限定 `ts` 的范围。例如，只检查最近一天采集的数据时，增加条件 `ts >= NOW() - 1d`。

:::note
限定 `ts` 后，采集时间更早的数据不会出现在结果中。查找历史补录数据时，请相应放宽 `ts` 的范围。
:::

## 关闭接收时间记录

排查结束后，将选项设为 `0`：

```sql
ALTER STABLE meters RECORD_RECV_TIME 0;
```

普通表使用 `ALTER TABLE`：

```sql
ALTER TABLE dev_status RECORD_RECV_TIME 0;
```

关闭后，查询 `_recv_time` 会报错，新写入的数据不再记录接收时间。已记录的接收时间占用的空间不会立即释放，在后续企业版数据重整（compact）时回收。

:::warning
关闭后不要依赖重新启用来找回以前的接收时间。如需保留，请在关闭前导出查询结果。
:::

## 常见问题

| 现象 | 原因与处理 |
| --- | --- |
| 查询 `_recv_time` 报错 | 该表未启用 `RECORD_RECV_TIME`，用 `SHOW CREATE STABLE` 或 `SHOW CREATE TABLE` 确认 |
| 部分数据的 `_recv_time` 为 `NULL` | 数据在启用之前或关闭期间写入，不会补记接收时间 |
| 对子表设置 `RECORD_RECV_TIME` 报错 | 子表不能单独设置，请对所属超级表设置 |
| 刚收到的数据查询不到 | `_recv_time` 不包含副本同步和写入存储的耗时，不表示数据此时已可查询 |

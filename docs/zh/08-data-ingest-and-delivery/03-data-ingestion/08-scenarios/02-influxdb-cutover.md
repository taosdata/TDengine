---
slug: /data-ingest-and-delivery/data-ingestion/scenarios/influxdb-cutover/
title: "InfluxDB 1.x 业务切换"
description: "InfluxDB 1.x 业务切换"
sidebar_label: InfluxDB 切换
---

import Tabs from '@theme/Tabs';
import TabItem from '@theme/TabItem';

# InfluxDB 1.x 业务切换 {#influxdb-1x-业务切换}

:::note

InfluxDB 1.x 业务迁移到 TDengine 时，先保护增量、回灌历史并追平校验，再灰度切换查询。`T0` 是划分历史和增量的业务时刻，不是创建任务的时刻；企业版任务与 taosAdapter 默认子表命名不同，混用会形成两组表。

:::

操作入口：taosExplorer 的 InfluxDB 接入、应用写入配置和目标查询；切换源端和应用由授权人员执行。

taosX 不会自动把所有 InfluxQL 查询改写成 TDengine SQL。

## 1. 确定迁移路径与前提 {#确定迁移路径与前提}

推荐顺序是：盘点和试迁移 → 从边界 `T0` 开始保护增量 → 回灌历史 → 追平和校验 → 灰度切换查询 → 观察并下线旧链路。`T0` 是划分历史和增量的业务时刻，不是点击创建任务的时刻。

| 目标形态 | 历史迁移 | 新增数据写入 | 与本页的关系 |
| --- | --- | --- | --- |
| TDengine TSDB Enterprise | taosExplorer 的 InfluxDB 接入任务，由 taosX 读取；可选代理 | 应用双写、采集器双输出，或经验证的持续读取任务；应用可经 taosAdapter 写入 Line Protocol | 本页的主路径；具体接入字段见 [InfluxDB](../05-databases/08-influxdb.md) |
| TDengine TSDB-OSS | 源端导出 Line Protocol，经自建 taosAdapter 分批导入 | 自建 taosAdapter 的 InfluxDB v1 写入端点 | taosX 不主动读取，采用下文开源版分支 |
| TDengine Cloud | Cloud InfluxDB 数据源和连接代理 | Cloud Line Protocol 端点与 Cloud Token | 独立的云服务入口，采用 [Cloud InfluxDB 数据源](https://docs.taosdata.com/cloud/data-in/ds/influx/) 的版本和配置 |

三种形态共用盘点、模型确认和业务验收的原则，但认证、部署和读取方式不同。不要把 Cloud Token 填进自建 TDengine 的身份，也不要把 taosAdapter 当成会主动读取源 InfluxDB 的迁移程序。

### 1.1 源端盘点 {#源端盘点}

请源端管理员和应用负责人共同填写迁移清单，保存关键报表和告警查询的原始结果。

| 项目 | 需要记录的内容 |
| --- | --- |
| 数据范围 | 数据库、保留策略、Measurement、最早和最新时刻、历史量、每日增量及 `T0` |
| 数据模型 | tag/field、实际类型、空值、tag 基数，以及同名 field 是否有冲突类型 |
| 时间语义 | 写入精度、时区、乱序和迟到范围；窗口统一采用 UTC 左闭右开范围 |
| 写入链路 | 应用和采集器、批量和重试、持久化队列、认证、双写可行性 |
| 查询链路 | InfluxQL、报表、告警、API、最新值和缺失窗口处理方式 |
| 源端出口 | 能否访问查询接口、能否直接导出 Line Protocol，或需要服务商的迁出工具 |
| 实施条件 | 实际读取主机、源和目标的最小权限身份、可用空间、日志和失败批次的保留位置、回退负责人 |

先选一个 Measurement 的短窗口，样本要包含实际使用的 tag、数值和字符串 field、空值以及高精度时间戳。网络检查在 taosX 或所选的 taosX-Agent 主机上执行，浏览器所在主机能连接，不能代替这项检查。

### 1.2 目标端准备 {#目标端准备}

由有权限的 TDengine TSDB 管理员在 taosExplorer 的“数据浏览器”或 taos CLI 中创建独立的纳秒精度库。同名库已存在时另选名称，不要覆盖现有库：

```sql
CREATE DATABASE migration_db PRECISION 'ns';
```

迁移身份和应用身份分别授权；确认保留期能容纳历史范围。预留源文件、失败批次、任务状态和校验结果所需的空间。在独立测试库完成一次历史、增量、查询和回退检查后，才能扩大到业务范围。

## 2. 确认历史与实时模型一致 {#确认历史与实时模型一致}

使用 taosAdapter 的 Line Protocol 入口时，默认模型如下。这个表不是所有 taosX 导入方式的统一默认值。

| Line Protocol 内容 | 目标模型 |
| --- | --- |
| Measurement | 超级表名 |
| tag key/value | 标签列，tag 值按 `NCHAR` 处理 |
| field key/value | 普通列，按后缀或引号确定类型 |
| timestamp | 时间戳主键，未另配名称时为 `_ts` |
| Measurement 与 tag set | 子表；未指定子表名时，按名称和排序后的标签计算散列名 |

例如：

```text
cpu,host=server01,region=cn-beijing usage=42.5,load=2i,status="ok" 1795132800000000000
```

这一行表示 UTC `2026-11-20T00:00:00Z`，`usage` 是浮点值，`load` 是整数，`status` 是字符串。日期不在测试库保留期内时，换用保留期内的时刻，并同步调整后文的查询。

:::warning
taosX 的 InfluxDB 任务和 taosAdapter 的 Line Protocol 写入，默认子表命名不一定相同。例如 InfluxDB 任务可以按 Measurement 和排序后的标签值拼接名称，而无模式写入默认使用散列名。直接混用可能形成两组表；即使两边都能写入，也不表示历史与实时已经接续。先对同一个 tag set 分别试写，确认实际表名、主键名和精度、字段、标签类型；按已确认的命名和映射方案统一后，再执行双写。
:::

在 taosExplorer 的“数据浏览器”或 taos CLI 中执行下面的结构检查，并记录实际生成的子表名：

```sql
SHOW migration_db.STABLES;
SHOW migration_db.TABLES;
DESCRIBE migration_db.cpu;
SHOW CREATE STABLE migration_db.cpu;
```

没有生成 `cpu` 时，先查实际 Measurement 和任务范围，不要为了让查询成功而额外创建同名异构表。普通列和标签的类型冲突需要明确转换或拆分，不能靠自动加列解决；无模式写入可以加列，但不会自动删除已有列。未提供的字段可能产生 `NULL`，名称大小写和点号归一化要保持一致。行与标签总长度等限制统一见 [无模式写入](../../../10-developer-guide/04-schemaless.md)。

## 3. 从 T0 开始保护增量 {#从-t0-开始保护增量}

历史导出或一次有界读取，不能代替迁移期间的新增数据保护。由应用负责人选择一条可观测的增量路径：

- **应用双写**：分别记录两端的确认、失败和重试，未确认数据进入持久化队列。一次调用成功，不能代表两端都成功。
- **采集器双输出**：分别观察两路输出的延迟和失败；确认一端阻塞时，另一端的数据不会被悄悄丢弃。
- **持续读取**：使用不设置结束时间的 InfluxDB 接入任务。按源端的迟到范围设置延迟，核对已经越过读取游标的历史修改；不能宣称会自动回查所有迟到记录。

记录 `T0` 的时区和精度、链路启动状态，以及第一条两端都能核对的记录。业务清单以 `T0` 划分历史和增量，但实际读取的结束边界要按源模式核对；出现重叠时，记录去重和同主键更新策略，不能只凭时间框填写相邻就认为两个任务的范围互斥。保护链路没有验收前，不要启动长时间的全量回灌。

## 4. 回灌历史 {#回灌历史}

### 4.1 企业版主路径 {#企业版主路径}

按 [InfluxDB](../05-databases/08-influxdb.md) 创建任务并完成前置条件：选择目标库、源 1.x 认证、代理和源对象，检查连接并获取 Schema。先只选一个 Measurement，明确起止时刻和页面时区，用较小的单次分钟窗口读取；结束时间不要超过约定的历史边界。

:::warning

1.x 普通 tag set 模式包含结束时刻，历史任务设置 `end=T0` 会再次读取恰好位于 `T0` 的记录；要把它登记为与增量重叠的边界样本，并验证两个入口的模型、同主键写入和重试处理，不能称为完全互斥。1.x scan 模式的结束边界不同，验收方法见 [InfluxDB 窗口验收](../05-databases/08-influxdb.md#验收)。不要为了消除重叠就随意把终点减一秒，这可能漏掉纳秒精度的记录。

:::

提交后分别观察任务活动、错误、读取进度和目标端的实际数据。读取耗时或源负载过高时，先减小窗口，再评估并发，不要直接复制更多任务。按 Measurement 和时间范围建立清单，每个窗口记录源端数量、目标数量、抽样值、失败批次和确认人。恢复原任务后重新核对中断的窗口；不能因为有进度文件就认为全部窗口完整。

### 4.2 开源版导出分支 {#开源版导出分支}

源端有本地数据目录时，使用与源 InfluxDB 版本匹配的导出工具，先验证一个小窗口。托管服务不提供数据目录时，使用服务商批准的迁出方式，例如 [阿里云 TSDB for InfluxDB 迁出说明](https://help.aliyun.com/zh/document_detail/2972630.html) 中的备份、中继恢复和 Line Protocol 导出流程。服务商的端口、权限和资源要求以服务商文档为准，不要当成 taosX 的依赖。

按 Measurement 和时间窗口拆分文件，保留源件和范围；通过 taosAdapter 分批导入，记录每批的确认情况和失败原因。多行请求可能部分成功，不要因为一次失败就重放所有已确认的批次。修复后只重试已核实的失败范围，并保持增量保护运行。接口参数见 [InfluxDB v1 数据写入](../../../12-operations-and-tooling/03-components/03-taosadapter/01-data-ingestion.md#influxdb-v1-数据写入)。

### 4.3 Cloud 分支 {#cloud-分支}

Cloud 的代理要部署在能访问源 InfluxDB 的网络中，选择纳秒目标库和源只读身份，再按 [InfluxDB 数据源](https://docs.taosdata.com/cloud/data-in/ds/influx/) 配置对象、时间、读取窗口和延迟。Cloud 写入使用独立端点和 Cloud Token，详见 [Cloud Line Protocol](https://docs.taosdata.com/cloud/data-in/dca/schemaless-influxdb/)。Token 通过密钥管理或运行时注入提供，不要放进源码或日志；自建系统不使用这套凭据。

## 5. 验证应用写入入口 {#验证应用写入入口}

下面的练习只适用于独立测试环境，并要求 taosAdapter 与执行命令的进程位于同一主机运行环境：端口为 `6041`，目标库 `migration_db` 已经创建，默认演示账户仍为 `root/taosdata`。生产环境必须替换为实际的 HTTPS 地址和最小权限凭据；Windows、WSL 和容器之间不能照抄 `localhost`。

自建 taosAdapter 的认证入口如下。本页的双平台练习使用 Basic，不要求先创建 Token；其他方式按实际交付和身份策略选择，不要在同一个请求中混用多个入口。

| 认证方式 | 使用位置 | 注意事项 |
| --- | --- | --- |
| TDengine 用户名与密码 | `Authorization: Basic ...`，或客户端的 Basic 选项 | 不是源 InfluxDB 的身份；Basic 编码不是加密，生产环境要使用 HTTPS。 |
| URL 用户名与密码 | 查询参数 `u`、`p` | 使用实际的 TDengine 身份并按 URL 规则正确编码；可能泄露到代理访问日志，不作为新应用的首选。 |
| TDengine Bearer Token | 企业版在 `Authorization: Bearer <token>` 传递 | 由 TDengine TSDB 管理员按 [身份认证](../../../11-security-guide/01-full-trace-auth.md) 管理，不是 InfluxDB Token，也不是 Cloud 查询参数 `token`。使用这个入口时，URL 中不要带 `token` 参数，否则不会走 Bearer 解析分支。 |

<Tabs groupId="operating-system">
<TabItem value="linux" label="Linux">

在应用测试 Linux 主机的 Bash 中执行；示例使用支持 `--fail-with-body` 的 curl v7.76 或更新版本，HTTP 出错时返回非零退出码并保留响应内容：

```bash
curl --fail-with-body --request POST \
  'http://localhost:6041/influxdb/v1/write?db=migration_db&precision=ns' \
  --user 'root:taosdata' \
  --data-binary 'cpu,host=server01,region=cn-beijing usage=42.5,load=2i,status="ok" 1795132800000000000'
```

</TabItem>
<TabItem value="windows" label="Windows">

在应用测试 Windows 主机的 PowerShell 中执行。用 PowerShell 的 HTTP 请求直接传行文本，避免不同版本调用原生命令时丢失字段中的双引号：

```powershell
$basicAuth = [Convert]::ToBase64String([Text.Encoding]::UTF8.GetBytes('root:taosdata'))
$line = 'cpu,host=server01,region=cn-beijing usage=42.5,load=2i,status="ok" 1795132800000000000'
$response = Invoke-WebRequest -UseBasicParsing -Method Post `
  -Uri 'http://localhost:6041/influxdb/v1/write?db=migration_db&precision=ns' `
  -Headers @{ Authorization = "Basic $basicAuth" } -Body $line
$response.StatusCode
```

</TabItem>
</Tabs>

HTTP 成功后，仍要在 taosExplorer 的“数据浏览器”或 taos CLI 中检查数据。下面的查询假定实际主键名为 `_ts`，字段类型与上文一致；试迁移已经生成其他主键名时，按真实结构替换，不要另造第二个模型：

```sql
SELECT tbname, _ts, usage, load, status, host, region
FROM migration_db.cpu
WHERE _ts = '2026-11-20T00:00:00.000000000Z'
  AND host = 'server01' AND region = 'cn-beijing';
```

期望看到这个时刻、`42.5`、`2`、`ok` 和对应标签。再比较历史试迁移行的 `tbname`：相同设备的数据如果分属不同子表，先修正命名方案，不要扩大双写。这一步只验证应用到目标的写入入口，不证明源 InfluxDB 的历史已经迁完。

## 6. 改造并回归查询 {#改造并回归查询}

taosX 不改写应用查询。由应用负责人把原来的 InfluxQL 和 TDengine SQL 成对保存，用同一窗口的数据逐项比较。下面的例子使用独立的 `migration_query_demo.cpu`、主键 `_ts`、UTC；在对应产品的查询客户端中执行，不要把 InfluxQL 直接交给 taos CLI。

| 查询意图 | TDengine 写法与检查点 |
| --- | --- |
| 时间与 tag 筛选 | `WHERE _ts >= ... AND _ts < ... AND host = 'server01'`，统一精度和边界 |
| `MEAN`、`MAX`、`COUNT` | `AVG`、`MAX`、`COUNT`，对齐空值和计数对象 |
| `GROUP BY time(1m)` | `INTERVAL(1m)`，检查窗口边界 |
| 按 tag 分组 | 按语义选择 `PARTITION BY` 或 `GROUP BY`，不能只替换关键字 |
| 最新值 | `LAST(expr)` 是最后非空值，`LAST_ROW(*)` 是最新一整行 |
| 缺失窗口 | `FILL(NULL/PREV/LINEAR)`，分别验证空缺、前值和插值的含义 |

### 6.1 准备两端相同的小样本 {#准备两端相同的小样本}

本节另外使用 `migration_query_demo`，不向前文的迁移库追加试验数据。先确认两端同名库都没有用于业务，并由获授权的管理员创建。以下命令在源 InfluxDB 1.x 的 `influx` shell 中执行，数字时间戳的单位为纳秒：

```text
CREATE DATABASE migration_query_demo
USE migration_query_demo
INSERT cpu,host=server01,region=cn-beijing usage=42.5,load=2i,status="ok" 1795132800000000000
INSERT cpu,host=server01,region=cn-beijing usage=57.5,load=4i,status="ok" 1795132830000000000
INSERT cpu,host=server01,region=cn-beijing usage=70.0,load=3i,status="ok" 1795132920000000000
INSERT cpu,host=server01,region=cn-beijing load=5i,status="idle" 1795132980000000000
INSERT cpu,host=server02,region=cn-shanghai usage=20.0,load=1i,status="ok" 1795132815000000000
INSERT cpu,host=server02,region=cn-shanghai usage=30.0,load=2i,status="ok" 1795132920000000000
```

目标端在 taosExplorer 的“数据浏览器”或 taos CLI 中执行同一数据集的显式建模和写入。这个查询回归样本不能代替历史迁移或 Line Protocol 自动建模的验收：

```sql
CREATE DATABASE migration_query_demo PRECISION 'ns';
CREATE STABLE migration_query_demo.cpu
  (_ts TIMESTAMP, usage DOUBLE, load BIGINT, status NCHAR(16))
  TAGS (host NCHAR(32), region NCHAR(32));
INSERT INTO migration_query_demo.cpu_server01 USING migration_query_demo.cpu
  TAGS ('server01', 'cn-beijing') VALUES
  ('2026-11-20T00:00:00Z', 42.5, 2, 'ok')
  ('2026-11-20T00:00:30Z', 57.5, 4, 'ok')
  ('2026-11-20T00:02:00Z', 70.0, 3, 'ok')
  ('2026-11-20T00:03:00Z', NULL, 5, 'idle');
INSERT INTO migration_query_demo.cpu_server02 USING migration_query_demo.cpu
  TAGS ('server02', 'cn-shanghai') VALUES
  ('2026-11-20T00:00:15Z', 20.0, 1, 'ok')
  ('2026-11-20T00:02:00Z', 30.0, 2, 'ok');
```

源端每次查询前保持 `USE migration_query_demo`。两端先查六条原始记录和 tag，确认 `server01` 在 00:01 没有记录、00:03 只缺 `usage`，再执行后面的对照。目标库的保留期要覆盖样本日期；更换日期时，同时修改纳秒值、UTC 字面量和全部查询边界。

### 6.2 时间窗口与标签 {#时间窗口与标签}

源 InfluxQL：

```sql
SELECT MEAN("usage") FROM "cpu"
WHERE time >= '2026-11-20T00:00:00Z' AND time < '2026-11-20T00:02:00Z'
  AND "host" = 'server01'
GROUP BY time(1m), "host"
```

目标 SQL，在 taosExplorer 的“数据浏览器”或 taos CLI 中执行：

```sql
SELECT _wstart AS window_start, host, AVG(usage) AS avg_usage
FROM migration_query_demo.cpu
WHERE _ts >= '2026-11-20T00:00:00Z' AND _ts < '2026-11-20T00:02:00Z'
  AND host = 'server01'
PARTITION BY host INTERVAL(1m);
```

比较窗口起点和平均值；00:00 窗口的 `server01` 平均值应为 `50`，00:01 没有有效样本。默认的缺口显示可能不同，不能把空窗口的行数当作原始样本数。

### 6.3 按标签或逐表聚合 {#按标签或逐表聚合}

源 InfluxQL，按 `region` 分组：

```sql
SELECT MAX("usage"), COUNT("usage") FROM "cpu"
WHERE time >= '2026-11-20T00:00:00Z' AND time < '2026-11-21T00:00:00Z'
GROUP BY "region"
```

目标 SQL：

```sql
SELECT region, MAX(usage) AS max_usage, COUNT(usage) AS sample_count
FROM migration_query_demo.cpu
WHERE _ts >= '2026-11-20T00:00:00Z' AND _ts < '2026-11-21T00:00:00Z'
PARTITION BY region;
```

源 InfluxQL 按完整 tag set 分组，与本例中每个 tag set 对应一个子表的模型比较：

```sql
SELECT MEAN("usage") FROM "cpu"
WHERE time >= '2026-11-20T00:00:00Z' AND time < '2026-11-20T01:00:00Z'
GROUP BY time(1h), "host", "region"
```

目标端按 `PARTITION BY tbname` 逐表统计。用 `host/region` 对照真实子表，不要求两端的分组名称相同；只有确认一个完整 tag set 恰好对应一张目标子表时，才有这种对应关系：

```sql
SELECT tbname, _wstart AS window_start, AVG(usage) AS avg_usage
FROM migration_query_demo.cpu
WHERE _ts >= '2026-11-20T00:00:00Z' AND _ts < '2026-11-20T01:00:00Z'
PARTITION BY tbname INTERVAL(1h);
```

### 6.4 最新值与最新完整行 {#最新值与最新完整行}

源 InfluxQL 分别查询最新记录和最后非空值；本例中 `server01` 只对应一个 tag set：

```sql
SELECT * FROM "cpu" WHERE "host" = 'server01' ORDER BY time DESC LIMIT 1
SELECT LAST("usage") FROM "cpu" WHERE "host" = 'server01'
```

目标 SQL：

```sql
SELECT LAST_ROW(*) FROM migration_query_demo.cpu WHERE host = 'server01';
SELECT LAST(usage) FROM migration_query_demo.cpu WHERE host = 'server01';
```

用本例检查：最新的整行在 00:03，`usage` 为空；`LAST(usage)` 是 00:02 的 `70`。需要同一时刻的完整记录时，不能把各列的最后非空值拼成“最新行”。

### 6.5 最近原始记录 {#最近原始记录}

源 InfluxQL：

```sql
SELECT "usage", "load" FROM "cpu"
WHERE "host" = 'server01' ORDER BY time DESC LIMIT 10
```

目标 SQL：

```sql
SELECT _ts, usage, load FROM migration_query_demo.cpu
WHERE host = 'server01' ORDER BY _ts DESC LIMIT 10;
```

检查排序和并列时间戳；加入 `PARTITION BY` 后，`LIMIT` 按分区限制结果，不再表示“全局前十条”。

### 6.6 窗口缺失值 {#窗口缺失值}

源 InfluxQL：

```sql
SELECT MEAN("usage") FROM "cpu"
WHERE time >= '2026-11-20T00:00:00Z' AND time < '2026-11-20T01:00:00Z'
  AND "host" = 'server01'
GROUP BY time(1m) fill(previous)
```

目标 SQL，使用同一小时窗口和缺口样本：

```sql
SELECT _wstart AS window_start, AVG(usage) AS avg_usage
FROM migration_query_demo.cpu
WHERE _ts >= '2026-11-20T00:00:00Z' AND _ts < '2026-11-20T01:00:00Z'
  AND host = 'server01'
INTERVAL(1m) FILL(PREV);
```

前值填充和线性插值会改变看板和下游计算，不能只因为名称相同就认为完全等价。完整语义统一见 [数据查询](../../../05-tdengine-sql/04-data-query/01-query.md) 和 [函数](../../../05-tdengine-sql/04-data-query/03-function/index.mdx)。

## 7. 追平与业务切换 {#追平与业务切换}

| 验收项 | 检查与通过条件 |
| --- | --- |
| 时间边界 | 按 Measurement/tag set 比较窗口的最早、最晚时刻，覆盖 `T0` 和最后的切换窗口 |
| 数量 | 在相同窗口、相同字段、相同去重口径下比较；全库总数相近不足以通过 |
| 内容与模型 | 时间精度、值、tag、空值、类型、子表归属都一致 |
| 聚合与查询 | 对照 `COUNT/MIN/MAX/AVG`、最新值、缺失窗口、报表和告警 |
| 写入质量 | 两端的确认、失败重试和未确认队列都能解释清楚；延迟达到预先约定的业务阈值 |
| 回退材料 | 旧系统仍可用，目标端独有数据有保全方式，负责人和执行窗口已经确认 |

由授权人员按顺序完成：

1. 确认历史窗口清单没有未处理差异，增量已经追平到记录的时刻。
2. 按切换方案冻结旧写入或停止旧入口，并记录最后一条已确认的数据；不要同时停止还需要补发的保护链路。
3. 等待双写队列或持续任务完成最后一个窗口，核对迟到和失败批次。
4. 完成最后窗口的数据校验，把少量读请求灰度切换为 TDengine SQL。
5. 比较趋势、聚合、时区和告警，稳定后再扩大；保留观察期和旧链路。
6. 业务验收后另行批准下线源端，不要因为迁移任务完成就自动停库。

## 8. 故障排查与回退 {#故障排查与回退}

| 现象 | 检查顺序与下一步 |
| --- | --- |
| 历史正确但最近数据缺失 | 查 `T0`、增量首条确认、失败队列、源保留和迟到窗口，再确定可补的范围 |
| 双写产生两组表 | 比较两个入口的表名、标签和主键，停止扩大范围；未经审批，不要合表或删表 |
| 源端查询负载过高 | 缩小单次窗口，检查并发和读取耗时，保留未完成窗口的清单 |
| 字段类型冲突 | 保留失败批次，检查源端类型分布和目标结构；确认转换后只重试受影响的范围 |
| 点数相近但看板不同 | 查精度、空值、聚合分组、窗口、时区和最新值语义 |
| 切换后只写新系统 | 先保护目标端独有的数据，评估补回旧系统或维持新写旧读；不能直接指回旧库就称为零损失 |

出现关键差异，或延迟超出约定阈值时，停止扩大切换范围，由负责人按已批准的方案回退读写。保留两端系统、原始文件、失败批次、日志和校验结果；重新追平和验收后再开始下一轮，不要用删除目标库来掩盖问题。

## 9. 稳定后的扩展 {#稳定后的扩展}

原业务切换完成后，再分别评估预计算、下游消费和组合查询，不要和基础切换同时上线。下面保留同一 CPU 场景的三个独立示例；它们不是 taosX 自动执行的迁移步骤。由有权限的 TDengine TSDB 管理员在 taosExplorer 的“数据浏览器”或 taos CLI 中执行前，先确认使用独立测试库、真实表结构以及尚未使用的对象名，并批准新建对象的资源和维护范围。不要把三段 SQL 不经审核就整批投入业务库。

<details>
<summary>按分钟预计算 CPU 平均值</summary>

前提是 `migration_db.cpu` 的主时间戳和 `usage` 已按前文验收，集群的流式计算部署和权限符合 [流式计算](../../../07-stream-processing/index.md) 的要求。下面创建持续计算的流和结果表，按一分钟窗口汇总这个超级表的 CPU 值；因为没有按 host 分组，不能把结果解释为每台主机各自的平均值。

```sql
CREATE STREAM migration_db.cpu_usage_1m_stream
  INTERVAL(1m) SLIDING(1m)
  FROM migration_db.cpu
  INTO migration_db.cpu_usage_1m
  AS
    SELECT _twstart AS ts, AVG(usage) AS avg_usage
    FROM %%trows;
```

按流式计算文档检查流状态、触发窗口和实际结果对象；再用同一个完整窗口对源表执行 `AVG(usage)`，核对窗口起点和平均值。创建成功不能证明已有历史全部回算，也不能证明新窗口已经完成；等待并验证获准测试数据的实际触发结果。停用、删除和结果保留由这条流的独立维护计划处理。

</details>

<details>
<summary>将 CPU 记录提供给下游订阅</summary>

前提是源库的 WAL 保留和下游消费计划已经确认，`migration_db.cpu` 有 `_ts`、`usage`、`status`，主题名尚未被使用。在 taosExplorer 的“数据浏览器”或 taos CLI 中创建查询主题：

```sql
CREATE TOPIC cpu_realtime_topic AS
SELECT tbname, _ts, usage, status FROM migration_db.cpu;
```

这条 SQL 只创建主题，不会自动启动消费者，也不会把数据发送到任意下游。按 [数据订阅](../../../06-data-subscription/index.md) 配置消费者和独立消费组，用一条已知的新记录核对表名、时刻、值、状态和提交位置。查询主题不支持聚合和时间窗口；需要订阅分钟聚合结果时，先用流式计算落表，再为实际结果表创建相应的主题，不要把上面的 `AVG` 直接用于主题查询。

</details>

<details>
<summary>组合 CPU 和环境指标查询</summary>

前提是同一设备的实际 CPU 子表和环境子表已经存在。下面的例子假定分别为 `migration_db.cpu_server01`（`usage DOUBLE`）和 `migration_db.env_server01`（`temperature FLOAT`），时间精度和业务时间含义一致。前文的无模式写入可能生成散列子表名，因此先用 `SHOW migration_db.TABLES`、`DESCRIBE` 核对并替换两处真实来源，不要直接照抄不存在的表。

```sql
CREATE VTABLE migration_db.device_overview (
    ts TIMESTAMP,
    cpu_usage DOUBLE FROM migration_db.cpu_server01.usage,
    temperature FLOAT FROM migration_db.env_server01.temperature
);
SELECT ts, cpu_usage, temperature
FROM migration_db.device_overview ORDER BY ts DESC LIMIT 10;
```

虚拟表不另存数据，按来源时间戳组合查询结果。分别用两个源在同一时刻和只有一个源存在的时刻验收：前者可以组合出值，后者缺失的列为 `NULL`，不会自动插值，也不会把最近值填到另一个源的时刻。来源物理表和列的权限、类型、维护约束及完整语法见 [虚拟表](../../../05-tdengine-sql/02-ddl/04-virtualtable.md)。

</details>

三类扩展都要各自建立功能测试、性能基线和停用/回退计划，不要用迁移验收通过代替扩展验收，也不要通过删除原始迁移数据来清理试验结果。

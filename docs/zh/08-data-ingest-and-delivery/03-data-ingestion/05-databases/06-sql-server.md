---
slug: /data-ingest-and-delivery/data-ingestion/databases/sql-server/
title: "SQL Server"
description: "SQL Server"
sidebar_label: SQL Server
---

import Link from '@docusaurus/Link';

# SQL Server {#sql-server}

:::info

SQL Server 接入用 SQL 时间窗口读取源表，最容易混淆的是行版本 timestamp：它只是版本号，不能当业务时间。日期列还要和带偏移或无时区占位符配对，类型选错会得到空窗口或时间错位。

:::

操作入口：taosExplorer → 数据写入 → Microsoft SQL Server。

实际读取由 taosX 或所选 Agent 主机执行，需要源表读取权限和符合源端策略的加密连接。

## 1. 前置条件 {#前置条件}

由 DBA 提供实际主机、端口、数据库、身份和证书配置，确认服务支持所需的 TLS。源端测试表假定为 `dbo.readings`，有 `ts`、`device`、`temperature`。确认 `ts` 类型；注意 SQL Server 的 `timestamp` 是行版本值，不是业务时间列。

| 前置条件 | 确认方法 |
| --- | --- |
| 网络与执行主机 | 从实际 taosX 或 Agent 主机检查源地址和端口，常用端口是 1433；命名实例按实际配置来，不要用默认端口推断能否连通。 |
| 身份与对象 | 本入口使用 SQL Server 用户名/密码认证，账号要能连接指定数据库并读取测试表/视图；不要把 Windows 集成认证或 Kerberos 当作本入口的能力。 |
| TLS | DBA 提供加密要求和可信 CA；材料放在实际读取主机上，不在浏览器主机上。 |
| 数据与目标 | 已提交的有界窗口、源时间类型、目标精度和目标写入权限都要齐备。 |

由有权限的 TDengine TSDB 管理员在 taosExplorer 的“数据浏览器”或 taos CLI 中准备：

```sql
CREATE DATABASE mssql_demo PRECISION 'ms';
CREATE STABLE mssql_demo.temperatures (ts TIMESTAMP, temperature DOUBLE)
TAGS (device VARCHAR(32));
```

## 2. 最小配置 {#最小配置}

1. 新增 Microsoft SQL Server 数据源，选择 `mssql_demo` 和要用的代理，填写连接和认证。
2. 按源端要求配置加密和 CA，检查连通性。**信任证书** 开关会改变证书验证，不要把打开这个开关当成通用的排障办法。
3. 选择已知有数据的一分钟窗口，显式配置开始、结束和时区。对 `datetime2`/`datetimeoffset`，按其语义使用 `${start}`/`${end}`；`datetime`/`smalldatetime` 使用对应的无时区占位符，例如：

```sql
SELECT ts, device, temperature FROM dbo.readings
WHERE ts >= ${start_no_tz} AND ts < ${end_no_tz} ORDER BY ts;
```

4. 从服务器获取样例，确认时间和值的类型。目标选 `temperatures`，子表模板 `t_{device}`，时间、温度、设备分别映射，预览后提交、启动。

<details>
<summary>查看源连接与查询配置位置</summary>

**连接配置** 中的数据库是 `dbo.readings` 所属的源数据库，`dbo` 是 SQL schema；实例名在下一节的连接选项里填。使用命名实例时，由 DBA 确认实际端口，不要只沿用图中提示的 `1433`。

![SQL Server 源服务地址 端口和数据库](../../../assets/mssql-02.webp)

**认证** 使用获准的 SQL Server 用户和密码，与 TDengine 的目标身份分开。Windows 主机即使已经登录域账号，本入口也不会自动切换为集成认证。

![SQL Server 源用户名与密码](../../../assets/mssql-03.webp)

**SQL 查询** 依次填写子表查询（需要时）、SQL 模板、起止时间、间隔和延迟。模板占位符要和源时间类型配套；灰色示例不是已配置的查询。首次要显式填结束时间，避免无意中变成持续任务。

![SQL Server SQL 模板 时间边界及窗口配置](../../../assets/mssql-05.webp)

</details>

### 2.1 样例与映射操作 {#样例与映射操作}

本例映射 `ts`、`device`、`temperature`；时间必须来自业务日期列，不能使用 `timestamp`/`rowversion`。数值类型以源表定义和识别结果为准。

样例检索、可选处理和预览步骤见 [关系库样例映射](01-relational-rules.md#sample-mapping-workflow)。目标选 `temperatures`，子表模板 `t_{device}`，温度映射为 `DOUBLE`，设备映射为标签；预览应生成 `t_d001`。

按 [v3.4.4.2 发布记录](../../../17-release-history/01-notes/3.4.4.2.md)，taosExplorer 为 SQL Server 同步任务创建超级表时，会按查询元数据预填目标字段类型、长度和 `DECIMAL(p,s)` 精度与小数位，不再统一使用 `VARCHAR(128)`。预填仍需逐列确认；长度未知或无上限的字段要手工确定类型和容量，建表后用 `DESCRIBE` 与源定义核对。旧版本是否包含该项变更，须按实际交付版本确认。

<details>
<summary>查看识别列与预览结果</summary>

下面的独立多列示例左侧是识别列和目标规则，右侧标题为 **预览解析结果**，显示的是源列的处理结果。它用来核对列名、值和类型，不能证明目标数据已经入库，也代替不了最终的子表、时间和标签映射预览。

![SQL Server 多列识别 目标配置和解析结果预览](../../../assets/mssql-01.webp)

图中的 `test_mssql_001` 和多种整数列不属于本页的温度练习；按实际源列验证数值范围和空值，再回到 `temperatures` 完成目标预览、提交和 SQL 验收。不要把列名里的 `uint` 等字样当作源类型的依据，要以源表定义和识别结果为准。

</details>

## 3. 关键差异 {#关键差异}

| 连接选项 | 含义与注意事项 |
| --- | --- |
| 应用名称 | 在源端标识连接的用途，不决定目标表名。 |
| 实例名称 | 指 SQL Server 实例，不是数据库名称；本入口仍要填写实例实际监听的主机和端口。 |
| 加密级别 | 支持 `Off`、`On`、`NotSupported`、`Required`；按源端策略明确选择，不要把默认的 `NotSupported` 当作安全部署的推荐值。 |
| 信任证书 | 开启但没提供 CA 时，会跳过通常的服务器证书信任检查；只能在明确的安全方案下使用，不要为了连通就打开。 |
| CA | 为证书验证提供可信材料；它和“忽略证书验证”不是一回事，配置后仍要验证实际的 TLS 行为。 |
| 子表字段与窗口 | 按 [关系库共同规则](01-relational-rules.md) 处理，不是 MongoDB 的逗号分隔字段列表；时间占位符要成对使用。 |

本入口填写实例名不会自动启用 SQL Browser 发现，Windows 读取主机也不能省掉实例的实际端口。请 SQL Server 管理员提供实例对应的主机、TCP 监听端口和数据库名，从实际读取主机检查；仅知道实例名，或 SQL Browser 服务可达，都不能证明连接端点可用。

![SQL Server 实例 应用名称 加密和证书配置位置](../../assets/sqlserver-options-v34312.webp)

新建界面的 **加密** 初值是 `Off`；直接连接参数省略加密选项时，默认值与此不同。使用界面时显式选择符合源端要求的级别，不要把表单的初值当作所有入口的统一默认值。

`${start}`/`${end}` 展开成带偏移的日期时间字符串，`${start_no_tz}`/`${end_no_tz}` 不带偏移，`${start_date}`/`${end_date}` 只有日期。`datetime2` 本身不保存时区，仍要确认源数据采用的时间约定；不要因为这个类型可以参与转换就认为它带时区。查询间隔的界面初值是 1 天，延迟是 0 秒，首次测试要主动缩小窗口；样例初值是 5 行、30 秒超时，不是全窗口的校验。

时间占位符使用窗口边界在任务时区下的本地时间，日期时间精确到秒，taosX 已添加引号。任务时区的来源、带偏移占位符触发的范围校验及源类型读出规则见 [时间与时区](01-relational-rules.md#time-and-time-zone)。查询间隔只切分窗口，延迟安全水位和约每秒检查的持续读取规则见 [查询间隔与延迟](01-relational-rules.md#查询间隔与延迟)。时间类型选错或发生隐式转换，可能导致空窗口或时间错位，不能凭“查询执行成功”判断结果正确。

:::warning

直接配置的类型、默认值和生效条件见 [SQL Server 读取参数](../../09-reference/03-dsn-and-parameters.md#mssql-read-options)。`encryption` 区分大小写，未知值会回退到 `NotSupported`，不会统一报错；`trust_cert=true` 且没有提供 CA 时会跳过通常的服务器证书校验，提供了 CA 则走自定义 CA 路径，关闭这个开关时填写的 CA 不生效。生产配置要分别验收加密和身份校验，不能因为拼写被接受或连通成功就省掉。

:::

SQL Server 持续查询使用固定的 10 秒最小窗口，没有 `live_sync_min_window` 查询键，不要照搬 MySQL 或 PostgreSQL 的同名参数。任务时区不会自动设置源会话时区；查询必须返回单个结果集，各列使用唯一、非空的别名。保存前先检查结果集数量和列名，避免到取样时才发现问题。

## 4. 高级选项与写入异常策略 {#高级选项与写入异常策略}

提交前展开 **高级选项**，先记录读取并发、批次和健康监测的初值，再以相同负载下的基线为依据逐项调优。处理异常前，先分清是源端查询失败还是目标写入失败：下面的策略不会修复 SQL Server 的身份认证或查询错误。时间列、NULL 和数值边界先用实际样例预览；`timestamp`/`rowversion` 不能因为名称相似就拿来做日期时间映射。

读取并发和输出批次的直接 DSN 默认值、零值和适用范围统一见 [查询源高级参数](../../09-reference/03-dsn-and-parameters.md#shared-query-options)。这个源会先收集一次 SQL 查询的全部结果，再拆分输出批次；减小批次不能限制整次查询的内存占用。如果大窗口让内存持续增长，先缩小查询时间范围，同时观察源查询、执行主机内存和目标结果。

<Link id="逐项选择异常动作" />
<Link id="缓存与归档的保留设置" />
<Link id="保存后怎样验收" />

异常归档的查询和补录边界见 [写入错误与异常数据](../03-processing-and-modeling/05-write-errors.md)。

## 5. 验收 {#验收}

在 taosExplorer 的“数据浏览器”或 taos CLI 中查询实际目标子表，例如 `SELECT ts, temperature, device FROM mssql_demo.t_d001 ORDER BY ts LIMIT 20;`，与源端同窗口比对。源时间类型本身精度较低时，不要解释成目标端丢失了原本不存在的精度。

## 6. 故障排查 {#故障排查}

| 现象 | 检查 |
| --- | --- |
| 实例无法定位 | 请源管理员确认实例的实际 TCP 端口，从读取主机检查；填写实例名代替不了端点和自动发现。 |
| TLS 失败 | 检查源端协议、证书链、主机名和客户端配置，不要直接关闭验证。 |
| 时间条件报错或无数据 | 检查是否误用了行版本 `timestamp`，或占位符与日期列类型不匹配。 |

其他任务、写入和运行问题见 [按症状排障](../../08-operations/06-troubleshooting.md)。

## 7. 停止、恢复与限制 {#停止恢复与限制}

停止原任务并记录窗口，恢复后核对未完成的范围。任务不会自动迁移存储过程、SQL Server 登录或业务索引，也不保证捕获所有历史修改和删除。

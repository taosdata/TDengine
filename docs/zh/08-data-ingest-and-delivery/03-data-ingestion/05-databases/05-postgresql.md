---
slug: /data-ingest-and-delivery/data-ingestion/databases/postgresql/
title: "PostgreSQL"
description: "PostgreSQL"
sidebar_label: PostgreSQL
---

import Link from '@docusaurus/Link';

# PostgreSQL {#postgresql}

:::info

PostgreSQL 接入用 SQL 时间窗口读取源表，schema 写在 SQL 对象名里，不是数据库名称。最关键的边界是带时区与不带时区的 timestamp 语义不同；验收时先在源客户端复核同一窗口，再比对目标子表。

:::

操作入口：taosExplorer → 数据写入 → PostgreSQL。

taosX 或所选 Agent 是读取主机，需要数据库和所选 schema/表的访问权限。认证账号和源对象由 PostgreSQL 管理员提供。

## 1. 准备小范围数据 {#准备小范围数据}

本例源表是 `public.readings`，字段为 `ts`、`device`、`temperature`。确认 `ts` 是带时区还是不带时区的时间列，记录一个已知有数据的一分钟窗口。由有权限的 TDengine TSDB 管理员在 taosExplorer 的“数据浏览器”或 taos CLI 中创建：

```sql
CREATE DATABASE postgres_demo PRECISION 'ms';
CREATE STABLE postgres_demo.temperatures (ts TIMESTAMP, temperature DOUBLE)
TAGS (device VARCHAR(32));
```

| 前置条件 | 确认方法 |
| --- | --- |
| 执行位置与网络 | 从实际 taosX 或 Agent 主机检查源地址和端口，常用端口是 5432；服务端的认证规则要允许该主机和身份连接。 |
| 源权限 | 账号要有数据库 CONNECT、目标 schema 的 USAGE 和表 SELECT 权限；分表时还要能执行对应的 DISTINCT 查询。 |
| TLS | 按服务策略准备 CA，必要时准备客户端证书和私钥；文件放在读取主机，服务身份要能访问。 |
| 时间及目标 | 确认源列类型、会话时区和目标精度，取得目标写入权限，记录已提交的测试窗口。 |

## 2. 配置与启动 {#配置与启动}

1. 新增 PostgreSQL 数据源，目标库选 `postgres_demo`，填写实际主机、端口、数据库、用户和密码，按需选代理。
2. 按源端要求配置 SSL 模式；应用名称用于源端识别连接，可以填容易追踪的名称。检查连通性。
3. 填写 SQL 模板和明确的起止时间、时区；对象名称不同则替换：

```sql
SELECT ts, device, temperature FROM public.readings
WHERE ts >= ${start} AND ts < ${end} ORDER BY ts;
```

4. 获取样例，检查时间值和类型。目标选 `temperatures`，子表模板 `t_{device}`，映射时间、温度和设备标签，预览后提交、启动。

<details>
<summary>查看源端连接与认证位置</summary>

在 **连接配置** 中填写 PostgreSQL 主机、实际监听端口和源数据库。`public` 这类 schema 名放在 SQL 的对象名里；目标 `postgres_demo` 在任务基本信息中选择，代替不了源数据库。图中的灰色地址和端口是格式提示。

![PostgreSQL 源端地址 端口及数据库](../../../assets/postgres-02.webp)

在 **认证** 中填写源端只读账号和密码，确认权限覆盖查询用到的 schema 和表，再按下一节选择连接选项并检查连通性。

![PostgreSQL 源端用户和密码](../../../assets/postgres-03.webp)

</details>

### 2.1 样例与映射操作 {#样例与映射操作}

本例映射 `ts`、`device`、`temperature`；先根据源列是否带时区核对时间，不套用消息源的毫秒整数设置。多列模型另检查定点精度和全部结果列。

样例检索、可选处理和预览步骤见 [关系库样例映射](01-relational-rules.md#sample-mapping-workflow)。目标选 `temperatures`，子表模板 `t_{device}`，温度映射为 `DOUBLE`，设备映射为标签；预览应生成 `t_d001`。

<details>
<summary>查看多列映射与结果</summary>

下面的独立示例使用超级表 `pg_all`，左侧配置源列映射，右侧显示多行目标预览。时间列选的是源 `ttimezone`，数值列包括 `sint`、`iint`、`bint`、`ddecimal` 等；这些名称属于示例源表，不是本页温度练习必需的列。

![PostgreSQL 已配置的多列映射及目标结果预览](../../../assets/postgres-01.webp)

在实际任务中逐列对照类型、空值和代表值，重点检查定点小数精度和源时间的时区。横向查看全部结果列，再恢复本页 `ts`、`device`、`temperature` 的配置；不要因为预览里出现了数值，就认定所有列类型和整个窗口都已验收。

</details>

## 3. 时间与查询范围 {#时间与查询范围}

| 连接项 | 配置说明 |
| --- | --- |
| 服务地址、端口、数据库、用户和密码 | 填源服务和已授权的身份；schema 在 SQL 中限定，如 `public.readings`，不是数据库名称。 |
| 应用名称 | 用于在源端识别本任务的连接，例如 `taosx_postgres_demo`；不参与目标子表命名。 |
| SSL 模式 | 界面提供 `DISABLE`、`ALLOW`、`PREFER`、`REQUIRE`。`DISABLE` 和 `ALLOW` 都不尝试 TLS；`PREFER` 优先 TLS，但允许回退明文；`REQUIRE` 要求 TLS，但不等于严格校验服务器身份。初值为 `PREFER`，生产环境按源端安全策略显式选择。 |
| CA 与客户端证书 | 需要证书或严格校验时，先确认下面说的 DSN 入口和材料；界面没有对应的文件上传项，不要把 `REQUIRE` 等同于服务器身份已验证。 |

![PostgreSQL 应用名称与 SSL 模式的配置位置](../../assets/postgres-options-v34312.webp)

直接源 DSN 的 `ssl_mode` 还支持 `VERIFY_CA` 和 `VERIFY_FULL`，前者校验证书信任链，后者进一步校验服务器主机名；这两项不在上面的界面下拉框中。`ssl_ca` 用于这两种模式，客户端身份的 `ssl_client_cert`、`ssl_client_key` 用于 `VERIFY_FULL` 分支，都是实际读取主机上可访问的文件路径。采用这个入口前，由管理员确认完整的查询、映射和证书配置；不要以为把文件参数加到其他模式上就启用了双向认证，也不要为了迁就界面选项而关闭源端校验。

:::warning

`timestamp with time zone` 列使用 `${start}`/`${end}`；`${start_no_tz}`/`${end_no_tz}` 仅用于按任务时区本地时间存储的 `timestamp without time zone`。taosX 使用 PostgreSQL 连接的默认会话时区。在源客户端用同一范围复核，不要只看目标显示的时间判断偏移。

:::

下图在填写前将页面时区设为 `UTC`，使用 `2026-11-20 00:00:00` 至 `00:01:00` 的一分钟窗口、`1 小时`查询间隔和 `0 秒`延迟。实际操作时替换为已在源端确认有数据的窗口，并核对源列的时区语义。

![PostgreSQL UTC 一分钟窗口及一小时查询间隔](../../assets/postgres-query-v34312.webp)

SQL 模板是单行输入框，下图为同一输入框向右滚动后的末尾，完整语句见第 2 节：

![PostgreSQL 同一 SQL 模板的时间边界及排序条件](../../assets/postgres-query-sql-end-v34312.webp)

对按任务时区本地时间存储的无时区列，可把示例条件改为 `ts >= ${start_no_tz} AND ts < ${end_no_tz}`；带偏移和无偏移字面量均按秒展开，taosX 已添加引号。具体展开见 [时间占位符](01-relational-rules.md#时间占位符)，任务时区的来源及模板条件下的偏移范围见 [时间与时区](01-relational-rules.md#time-and-time-zone)。页面选择的时间配置不代表源连接会话已被自动调整；源 SQL 中还有隐式类型转换时，尤其要由源端管理员确认。

查询间隔、延迟和设备分表见 [关系库共同规则](01-relational-rules.md)。先用有界窗口，之后再配置持续查询；源端晚到的历史数据要单独评估。

直接源 DSN 的类型、默认值、TLS 文件生效条件和最小实时窗口见 [PostgreSQL 读取参数](../../09-reference/03-dsn-and-parameters.md#postgres-read-options)。连接器会把连接的应用名转成小写；任务的固定偏移时区只用于窗口和模板，不会自动修改源会话的 `TimeZone`。需要检查会话或源类型转换时，由管理员在源客户端按实际连接设置核对，不要用切换目标显示时区来代替这项核对。

界面的查询间隔初值是 1 天，延迟是 0 秒；练习时主动设定小窗口。样例初始上限 5 行、请求超时 30 秒，样例可用只说明这一次试读成功。完成样例、映射和目标预览后，再启动任务，用完整窗口的结果验收。

### 3.1 查询源为 BIGINT 毫秒时间时 {#查询源为-bigint-毫秒时间时}

部分源表不用日期类型，而用 `epoch_ms BIGINT` 保存 Unix 毫秒时间。此时不能让源列与日期占位符直接比较；在 SQL 中先把任务窗口换成同一单位的整数。任务按 UTC 配置、源会话时区已由管理员确认，并按整天窗口读取时，可写：

```sql
SELECT epoch_ms, device, temperature FROM public.readings_epoch
WHERE epoch_ms >= EXTRACT(EPOCH FROM TIMESTAMP ${start_date})::bigint * 1000
  AND epoch_ms < EXTRACT(EPOCH FROM TIMESTAMP ${end_date})::bigint * 1000
ORDER BY epoch_ms;
```

`${start_date}` 和 `${end_date}` 要成对使用；它们展开为该任务时区下的日期，不带当天时分秒。因此这段示例适合明确按整天切分的窗口，不能把任意分钟窗口缩成日期后当成精确边界。需要保留时分秒时，改用本节前面与源类型匹配的时间占位符，并在源客户端检查实际表达式。

`EXTRACT(EPOCH ...)` 得到秒，乘 `1000` 后与毫秒列比较；源列是秒或微秒时不能照乘。先在 PostgreSQL 客户端记录窗口起止值对应的预期毫秒整数，再用同一条 SQL 复核行数，最后把 `epoch_ms` 按毫秒映射为目标时间戳，比较目标的行数和时间边界。

## 4. 高级选项与写入异常策略 {#高级选项与写入异常策略}

先展开 **高级选项**，记录读取并发、批次、健康监测和队列配置；建立小窗口基线后，再逐项调整。然后检查 **异常处理策略**，重点是空时间、数值转换和字符串长度。允许自动变更结构，不代表 PostgreSQL 的约束、索引或事务语义会迁入目标；归档或丢弃也可能让目标行数少于源查询结果。

直接 DSN 的默认、零值及实际支持项见 [查询源高级参数](../../09-reference/03-dsn-and-parameters.md#shared-query-options)。同名控件不代表同样生效，先核对实际提交配置。

<Link id="逐项选择异常动作" />
<Link id="缓存与归档的保留设置" />
<Link id="保存后怎样验收" />

实际归档的查看和补录方法见 [写入错误与异常数据](../03-processing-and-modeling/05-write-errors.md)，调优见 [调优与资源控制](../../08-operations/05-tuning-and-resources.md)。

## 5. 验收 {#验收}

在 taosExplorer 的“数据浏览器”或 taos CLI 中执行 `SELECT ts, temperature, device FROM postgres_demo.t_d001 ORDER BY ts LIMIT 20;`，示例里的 `d001` 替换为实际设备对应的子表。比较源端相同窗口的时间、数值、空值和设备。

## 6. 故障排查 {#故障排查}

| 现象 | 检查 |
| --- | --- |
| 连接或 SSL 失败 | 从读取主机检查地址、认证规则和 SSL 要求，不要为了连通而降低服务端策略。 |
| 表不存在或无权限 | 核对数据库、schema、大小写和账号权限，不要依赖不同的搜索路径。 |
| 数据差固定小时数 | 检查源列类型、连接会话和任务时区，再比较同一时刻。 |

其他任务、写入和运行问题见 [按症状排障](../../08-operations/06-troubleshooting.md)。

## 7. 停止、恢复与限制 {#停止恢复与限制}

保留原任务和已验收的窗口，启动原任务后核对中断的范围。窗口查询不会自动迁移 PostgreSQL 的约束、索引、函数或全部历史修改；扩大迁移范围前，先对特殊类型和精度单独试验。

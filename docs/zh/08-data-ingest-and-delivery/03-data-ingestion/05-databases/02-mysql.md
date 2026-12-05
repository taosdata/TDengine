---
slug: /data-ingest-and-delivery/data-ingestion/databases/mysql/
title: "MySQL"
description: "MySQL"
sidebar_label: MySQL
---

import Link from '@docusaurus/Link';

# MySQL {#mysql}

:::info

MySQL 接入用 SQL 时间窗口读取历史或持续数据，支持直连和经 taosX-Agent 代理。需要特别注意连接选项：字符集和 SSL 模式会改变查询与会话语义，不要为通过连通性检查关闭生产 TLS 或修改全局 SQL 模式。

:::

操作入口：taosExplorer → 数据写入 → 创建新任务 → MySQL；源端准备在 MySQL 客户端完成，目标准备和验收在 taosExplorer 的“数据浏览器”或 taos CLI 中执行。

实际读取主机是 taosX 或所选 Agent 主机，需要源表读取权限；目标准备由有权限的 TDengine TSDB 管理员完成。

## 1. 前置条件与测试对象 {#前置条件与测试对象}

请源端管理员提供主机、端口、数据库和只读账号，并确认测试表 `readings` 有 `ts`、`device`、`temperature` 三列，且某个一分钟窗口内有可查询的记录。名称不同时替换下文。再确认 `ts` 的时间类型和时区、字符集和服务端 TLS 要求。

| 前置条件 | 确认方法 |
| --- | --- |
| 读取主机 | 选 Agent 时，从 Agent 主机检查到源地址的连接；未选时从 taosX 主机检查。浏览器主机能连接，也不能代替这一项。 |
| 源对象及身份 | 管理员提供实际端口，常用端口是 3306；账号能连接指定数据库，能 SELECT 测试表，也能执行设备 DISTINCT 查询。 |
| TLS 材料 | 按源端策略准备 CA，必要时准备客户端证书和私钥；实际读取服务的运行身份要能读取这些文件。 |
| 目标及窗口 | 管理员提供目标写入权限；记录源表列类型、已提交的测试范围和同窗口代表值。 |

### 1.1 可选的源端样本 {#可选的源端样本}

已有测试表和已知数据时跳过本步骤。需要单独练习时，由 MySQL 管理员在获准的测试数据库中执行以下 SQL；同名表已存在时另换名称，不要覆盖现有表。

```sql
CREATE TABLE taosx_mysql_readings (
  ts DATETIME(3) NOT NULL,
  device VARCHAR(32) NOT NULL,
  temperature DOUBLE
);
INSERT INTO taosx_mysql_readings VALUES
  ('2026-11-20 00:00:00.000', 'd001', 23.5),
  ('2026-11-20 00:00:30.000', 'd001', 24.5),
  ('2026-11-20 00:01:00.000', 'd001', 25.5);
SELECT ts, device, temperature FROM taosx_mysql_readings
WHERE ts >= '2026-11-20 00:00:00' AND ts < '2026-11-20 00:01:00'
ORDER BY ts;
```

预期返回两行，温度依次为 `23.5`、`24.5`；结束边界的 `25.5` 不在窗口内。本例约定这些不带时区的日期表示 UTC，任务的时间选择和映射也要采用同一约定；已有源表用其他时区时，先由源端管理员确认转换方式。日期不在目标保留期内时，源样本、任务窗口和验收条件要一起调整。下文源表使用 `taosx_mysql_readings`；改用已有表时，统一替换配置和查询中的表名。

### 1.2 准备目标结构 {#准备目标结构}

由有权限的 TDengine TSDB 管理员在 taosExplorer 的“数据浏览器”或 taos CLI 中创建独立目标对象，同名对象存在时换名：

```sql
CREATE DATABASE mysql_demo PRECISION 'ms';
CREATE STABLE mysql_demo.temperatures (ts TIMESTAMP, temperature DOUBLE)
TAGS (device VARCHAR(32));
```

## 2. 配置与启动 {#配置与启动}

### 2.1 创建任务并填写基本信息 {#创建任务并填写基本信息}

登录目标集群的 taosExplorer，打开 **数据写入**，点击 **创建新任务**。任务名称填写 `quickstart_mysql`，**数据源类型** 选择 **MySQL**，**目标数据库** 选择 `mysql_demo`。

![MySQL 任务名称 类型 代理及目标数据库](../../assets/mysql-basic-v34312.webp)

直接读取源库时不选代理；经代理读取时，选择已上线且能访问源 MySQL 的 taosX-Agent。需要新代理时先完成 [Agent 部署与维护](../../07-deployment-and-security/03-agent-deployment.md)，不要默认未配置的代理已经能够读取源库。目标库没有出现在列表时，先检查连接的集群、库是否已创建、账户权限是否足够。

### 2.2 填写连接与认证 {#填写连接与认证}

在 **连接配置** 中填写 MySQL 的 **服务地址**、**服务端口** 和 **数据库**。这里的数据库是源表所在的 MySQL 库，不是目标 `mysql_demo`；源库确实同名时才这么填。地址要能从实际读取主机访问；界面里的 `127.0.0.1` 只在源 MySQL 与读取进程位于同一运行环境时适用。

![MySQL 源端地址 端口和数据库](../../assets/mysql-connection-v34312.webp)

在 **认证** 中填写获准的源 MySQL **用户** 和 **密码**。该账号与登录 taosExplorer 的 TDengine 账号相互独立，至少要能查询测试表；用设备分组查询时，还要能执行对应的 DISTINCT 查询。

![MySQL 源端用户名和密码](../../assets/mysql-auth-v34312.webp)

在 **连接选项** 中检查字符集、SQL 模式和 SSL 模式，再点击 **检查连通性**。连接失败时查看返回的错误，按第 5 节定位；不要为了通过检查去关闭生产 TLS 或修改全局 SQL 模式。字段含义见第 3 节。

![MySQL 字符集 SQL 模式开关和 SSL 模式](../../assets/mysql-options-v34312.webp)

### 2.3 设置 SQL 与时间窗口 {#设置-sql-与时间窗口}

在 **SQL 查询** 中，首次练习的 **子表字段** 留空。**SQL 模板** 填写：

```sql
SELECT ts, device, temperature FROM taosx_mysql_readings
WHERE ts >= ${start} AND ts < ${end} ORDER BY ts;
```

先将页面时区设为 `UTC`，再填写任务，避免切换时区后未保存的表单重置。**起始时间**、**结束时间** 分别设为 `2026-11-20 00:00:00`、`2026-11-20 00:01:00`。本版本界面的 **查询间隔** 只提供天和小时，本例选 `1 小时`；明确的结束时间会将本次读取范围限制在这一分钟内。首次不要留空结束时间；留空会转为持续读取，并不代表“自动判断历史结束”。

![MySQL UTC 一分钟窗口及一小时查询间隔](../../assets/mysql-query-v34312.webp)

SQL 模板是单行输入框，下图为同一输入框向右滚动后的末尾，完整语句见上方代码：

![MySQL 同一 SQL 模板的时间边界及排序条件](../../assets/mysql-query-sql-end-v34312.webp)

设备较多、要按设备分别读取时，再把 **子表字段** 配置为 `SELECT DISTINCT device FROM taosx_mysql_readings;`，并在 SQL 模板的时间条件后加上 `AND ${device}`。这个占位符会展开成完整的等值条件；不要写成 `device=${device}`。多字段分组、日期占位符和迟到数据的处理见 [关系库共同规则](01-relational-rules.md)。

### 2.4 获取样例并配置映射 {#获取样例并配置映射}

1. 展开 **数据映射**，点击 **从服务器检索**。初始样例行数上限是 `5`，请求超时为 `30` 秒；这两项只控制样例请求，不代表正式任务已运行，也不代表窗口已完成。
2. 在 **识别的列** 中确认有 `ts`、`device`、`temperature`，检查时间值、数值类型和空值。取不到样例时，先在 MySQL 客户端查询同一窗口，不要用伪造的样例掩盖源查询失败。
3. 本例不增加提取、拆分和过滤。实际需要时，按 [关系库样例映射](01-relational-rules.md#sample-mapping-workflow) 增加规则并分别预览正反样例。
4. 在 **映射** 中选目标超级表 `temperatures`，子表模板设为 `t_{device}`；源 `ts` 映射为目标时间戳列，源 `temperature` 映射为 `DOUBLE` 数据列，源 `device` 映射为标签。
5. 点击 **预览**，应生成 `t_d001`，时间与源样本约定一致，温度为 `23.5`、`24.5`，设备标签为 `d001`。时间不符合预期时，先检查源类型、页面时区和时间转换，不能用“当前时间”替代源时间。

![MySQL 样例检索 识别列 提取 过滤和映射入口](../../assets/mysql-mapping-v34312.webp)

图中是填写前的配置区域；选择目标库、取得样例后，再完成映射。提取、过滤和映射的完整语法分别见 [提取、拆分、过滤与转换](../03-processing-and-modeling/03-extract-filter-transform.md) 和 [目标表建模与字段映射](../03-processing-and-modeling/04-modeling-and-mapping.md)。

<details>
<summary>查看已配置的映射与结果</summary>

下面的独立示例把多种源列映射到超级表 `mysql_tb_test3`，子表为 `tb_1`。左侧依次是检索样例、识别列、提取或拆分、过滤和目标映射，右侧是映射预览。这个示例用来说明配置后怎么对照列和值，不是前文三列温度样本的运行结果，不用为此再建一张多列测试表。

![MySQL 多列映射配置及对应结果预览](../../../assets/mysql-01.webp)

点击实际任务的 **预览** 后，逐项对照子表名、时间、源列和目标列，横向查看超出面板的列；有符号和无符号整数、浮点数和空值不能只看前几列。回到温度练习时，应得到 `t_d001` 和两条已知温度记录，不要照抄图中的表名、列名或数值。预览通过后仍要提交任务并查询目标。

</details>

### 2.5 提交并确认任务状态 {#提交并确认任务状态}

按第 3 节检查高级选项和异常策略，然后点击 **提交**，回到任务列表找到 `quickstart_mysql`。确认任务已启动；没启动时在原任务上启动，不要重复创建。查看状态和活动说明，有错误时保留具体信息。列表显示运行或完成后，仍要按第 4 节验收入库。

## 3. 必须确认的连接选项 {#必须确认的连接选项}

| 界面项 | 如何填写 |
| --- | --- |
| 服务地址、端口、数据库 | 填实际 MySQL 服务；数据库名不能当作主机，也不能当作 schema 查询条件。 |
| 用户、密码 | 用已授权的源端身份，与 TDengine 写入身份分开。 |
| 字符集 | 选项有 `utf8`、`utf8mb4`、`utf16`、`utf32`、`gbk`、`big5`、`latin1`、`ascii`，要与源连接要求一致。界面初值是 `utf8`，直接 DSN 未配置时是 `utf8mb4`，两个入口的默认值不要混写。 |
| 双竖线字符串连接 | 控制是否请求 `PIPES_AS_CONCAT`，影响 `\|\|` 的语义；界面初始为开启。 |
| 禁止存储引擎替换 | 控制是否请求 `NO_ENGINE_SUBSTITUTION`；界面初始为开启。 |
| SSL 模式 | 界面提供 `DISABLED`、`PREFERRED`、`REQUIRED`，分别是不启用、优先 TLS 但可回退、要求 TLS；初值为 `PREFERRED`。加密连接不代表已校验服务器身份。 |

直接源 DSN 的 `ssl_mode` 还支持 `VERIFY_CA` 和 `VERIFY_IDENTITY`，前者校验服务端证书信任链，后者进一步校验服务器身份。这两项不在上面的界面下拉框中；需要严格校验或客户端证书时，先与交付人员确认入口和配置材料，不要在界面里找不存在的选项。`ssl_ca` 用于这两种校验模式，`ssl_client_cert` 和 `ssl_client_key` 用于 `VERIFY_IDENTITY` 下的客户端证书；路径位于实际读取主机，运行身份要能读取。不要把私钥路径误填成文件内容，也不要以为把这些参数加到 `PREFERRED` 或 `REQUIRED` 上就会生效。

**双竖线字符串连接** 影响 `||` 的含义，**禁止存储引擎替换** 影响会话 SQL 模式。关闭选项不代表会移除服务器会话原有的模式。接入兼容 MySQL 协议的其他产品时，不能因为协议兼容就认为这些模式都受支持；例如 Doris 要分别检查这两个选项，不能直接沿用 MySQL 的默认配置。

连接 Doris 时，先与源端管理员确认协议和支持版本，再关闭上面两个 SQL 模式选项，做小范围验证；关闭选项只是不主动请求增加模式，不能代替源端检查。不要为此修改生产服务的全局 SQL 模式。

任务的 `time_zone` 同时设置 MySQL 会话时区：`TIMESTAMP` 按绝对时刻比较，`DATETIME` 按任务时区的本地时间比较。两组日期时间占位符都生成相同的 `STR_TO_DATE` 表达式，精确到秒，不再加引号。任务时区的来源、MySQL 各版本偏移范围及读出值的处理见 [时间与时区](01-relational-rules.md#time-and-time-zone)。查询间隔只切分窗口，持续阶段的约每秒检查、延迟安全水位和最小实时窗口见 [查询间隔与延迟](01-relational-rules.md#查询间隔与延迟)。

直接配置源 DSN 时，按 [MySQL 读取参数](../../09-reference/03-dsn-and-parameters.md#mysql-read-options) 核对类型、默认、单位及 URL 编码，不将界面标签直接当作参数名。

MySQL 界面的 **查询间隔** 初值是 1 天，**延迟时长** 是 0 秒；本例把查询间隔改为 1 小时，并用明确的起止时间限定一分钟练习范围。**最小实时同步窗口** 初值是 10 秒，用于持续阶段的窗口控制，不是每次任务的休眠时间；不要把它当成 Oracle 的定时计划。样例初始读取上限 5 行、请求超时 30 秒，能取到样例不代表整个查询窗口已同步。

### 3.1 高级选项 {#高级选项}

展开 **高级选项**。**最大读取并发数** 控制源端同时读取的规模，**批次大小** 控制交给后续写入链路的批次，两者都不等于查询时间窗口。先用一个设备和一个有界窗口建立基线，再按源端负载、任务耗时和目标写入情况逐项调整；不要一上来就用最大值做全库迁移。

![MySQL 高级选项及界面初值](../../assets/mysql-advanced-v34312.webp)

新建界面的最大读取并发数初值为 `0`，批次大小为 `10000`。另记录健康检查窗口、写入队列和错误阈值；阈值不是允许的丢行数量。直接 DSN 的默认、零值和生效范围见 [查询源高级参数](../../09-reference/03-dsn-and-parameters.md#shared-query-options)，表单初值不等于直接 DSN 默认。调优方法见 [调优与资源控制](../../08-operations/05-tuning-and-resources.md)，健康字段见 [健康判断与无数据定位](../../08-operations/02-health-and-no-data.md)。

### 3.2 写入异常策略 {#写入异常策略}

:::warning

在映射预览后、提交任务前展开 **异常处理策略**。本例的目标超级表已由管理员创建；允许自动创建子表不代表允许任意扩列。重点检查时间列空值、数值转换和超长设备标识；归档或丢弃可能让目标行数少于源端，不能只看读取窗口在推进就判定迁移完整。

:::

<Link id="逐项选择异常动作" />
<Link id="缓存与归档的保留设置" />
<Link id="保存后怎样验收" />

归档查询和文件提取的具体操作见 [日志与性能](../../08-operations/03-logs-and-performance.md)，影响范围和补录方法见 [写入错误与异常数据](../03-processing-and-modeling/05-write-errors.md)。

## 4. 验收 {#验收}

记录一个源设备和时间窗口，在 taosExplorer 的“数据浏览器”或 taos CLI 中查询实际子表，例如设备 `d001` 对应：

```sql
SELECT ts, temperature, device FROM mysql_demo.t_d001
ORDER BY ts LIMIT 20;
```

独立空目标的首次练习应返回两行，温度依次为 `23.5`、`24.5`，设备都是 `d001`，不含结束边界的 `25.5`。与源端同窗口的结果逐项比较时间、值和设备；预览本身不会向目标写入。目标已有记录时，按本次窗口筛选，并考虑相同主键覆盖，不能用全库累计行数代替本次迁移的数量。试迁移结束后，再按需求配置持续模式，验证新提交的数据。

<Link id="exact-types-example" />

### 4.1 精确小数与日期的独立示例 {#精确小数与日期的独立示例}

本例与前面的温度练习分开，使用获准的独立 MySQL 测试库和 TDengine 目标库。它验证小数、日期、微秒时间和空值，不会改动原来的温度任务。

在 MySQL 客户端中，先确认当前库是专用测试库，再创建源表并插入三条数据：

```sql
SET time_zone = '+00:00';
CREATE TABLE exact_readings (
  event_time DATETIME(6) NOT NULL,
  device VARCHAR(32) NOT NULL,
  amount DECIMAL(38,10),
  business_day DATE,
  elapsed TIME(6)
);
INSERT INTO exact_readings VALUES
  ('2026-11-20 00:00:00.123456','d001',12345678901234567890.1234567890,'2026-11-20','12:34:56.123456'),
  ('2026-11-20 00:00:00.223456','d001',-0.0000000001,'2026-11-20','25:00:00.000001'),
  ('2026-11-20 00:00:00.323456','d001',NULL,NULL,NULL);
SELECT event_time, device, CAST(amount AS CHAR) AS amount_text,
       CAST(business_day AS CHAR) AS business_day_text,
       CAST(elapsed AS CHAR) AS elapsed_text
FROM exact_readings
WHERE event_time >= '2026-11-20 00:00:00'
  AND event_time < '2026-11-20 00:01:00'
ORDER BY event_time;
```

记录上面的源端结果。`amount_text` 应保留全部有效数字；第三行的三个可空字段都是真正的 `NULL`。MySQL 的 `TIME` 还能表示超过一天或为负的时长，本例的 `25:00:00.000001` 按文本保留，不能当作某一天的钟表时刻转成主时间戳。

在 taosExplorer 的“数据浏览器”或 taos CLI 中创建独立目标，时间精度用微秒：

```sql
CREATE DATABASE mysql_exact_demo PRECISION 'us';
CREATE STABLE mysql_exact_demo.exact_readings
  (ts TIMESTAMP, amount DECIMAL(38,10), business_day_text NCHAR(10), elapsed_text NCHAR(24))
  TAGS (device VARCHAR(32));
```

新增一个独立的 MySQL 任务，按本页的连接步骤使用上面的源测试库，目标库选 `mysql_exact_demo`，起止时间明确设为 UTC 的 `2026-11-20 00:00:00` 至 `00:01:00`。源 `DATETIME` 不带时区，本例约定它保存 UTC；业务约定不同时，任务的时间解释也要跟着调整。SQL 模板为：

```sql
SELECT event_time, device, CAST(amount AS CHAR) AS amount_text,
       CAST(business_day AS CHAR) AS business_day_text,
       CAST(elapsed AS CHAR) AS elapsed_text
FROM exact_readings
WHERE event_time >= ${start} AND event_time < ${end}
ORDER BY event_time;
```

检索样例时包含这三行，保留 `amount_text` 字符串，再选择目标超级表并配置：

| 目标 | 来源与设置 | 必须核对 |
| --- | --- | --- |
| 子表 | `t_{device}` | 三行都进入 `t_d001`。 |
| `ts` | `event_time`，按源日期时间格式和 UTC 转为时间戳 | 保留六位小数，三行不合并成同一个毫秒主键。 |
| `amount` | `amount_text`，目标 `DECIMAL(38,10)` | 直接做十进制定点转换，不先转成 `DOUBLE`；不要设置默认零。 |
| `business_day_text` | 同名源字段，`NCHAR(10)` | 日期按原文本保留，空值不会变成字符串 `"NULL"`。 |
| `elapsed_text` | 同名源字段，`NCHAR(24)` | 保留超过一天的时长和微秒。 |
| 标签 `device` | `device` | 三行都是 `d001`。 |

先预览三行和目标类型，再提交、启动任务。在 taosExplorer 的“数据浏览器”或 taos CLI 中执行：

```sql
DESCRIBE mysql_exact_demo.exact_readings;
SELECT ts, amount, business_day_text, elapsed_text, device
FROM mysql_exact_demo.t_d001
ORDER BY ts;
SELECT COUNT(*) AS total_rows, COUNT(amount) AS nonnull_amount_rows
FROM mysql_exact_demo.t_d001;
```

预期总行数为 `3`，非空金额为 `2`。第一、二行的金额分别精确等于 `12345678901234567890.1234567890`、`-0.0000000001`，第三行保持空值；时间戳小数依次为 `.123456`、`.223456`、`.323456`。如果客户端把结果显示成科学计数法或限制显示位数，保留未经浮点解析的原始查询结果再比较，不要凭显示的近似值通过验收。

另外在隔离的预览中测试超过目标精度、小数位过多和含非法字符的输入，检查实际错误和已选的异常动作；这类输入不计入上面的三条正常样本。已有目标列与任务指定类型不一致时，先解决模型差异，不要靠自动扩列或重跑覆盖。其他关系库的读取表示和日期差异见 [定点数与日期规则](01-relational-rules.md#定点数与日期的读出和目标类型)。

## 5. 故障排查 {#故障排查}

| 现象 | 检查 |
| --- | --- |
| 连接初始化失败 | 检查账号、字符集、SSL 和会话 SQL 模式，兼容协议的产品尤其要看。 |
| 查询窗口无数据 | 在源客户端用同样的时间和时区查询，确认数据已提交、模板展开正确。 |
| 中文乱码或目标类型错误 | 检查源连接字符集、样例的实际类型和目标列定义。 |
| 目标比源少行 | 先检查窗口和时区，再查过滤、同设备同时间的主键碰撞、归档和丢弃，不要靠增加并发解决。 |

其他任务、写入和运行问题见 [按症状排障](../../08-operations/06-troubleshooting.md)。

## 6. 停止、恢复与限制 {#停止恢复与限制}

停止原任务并保留状态，恢复后核对未完成的窗口。这条查询路径不保证能捕获对游标已越过的旧数据所做的修改，也不会自动迁移 MySQL 的索引、触发器和用户权限。数据切换前还要另外验证原业务查询。

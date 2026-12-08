---
slug: /data-ingest-and-delivery/quick-start/pi-backfill/
title: "从 PI 回填一段历史"
description: "从 PI 回填一段历史"
sidebar_label: PI 历史回填
---

# 从 PI 回填一段历史 {#从-pi-回填一段历史}

本节的示例从 PI Data Archive 回填一个数值型 Point 的一分钟存档，使用 **PI Data Archive Only** 连接和单列模型。先确认服务身份可以读取这段历史，再配置映射和时间范围，最后在目标库核对时间、值、状态和记录数。

操作入口：taosExplorer → 数据写入 → PI backfill；准备和验收 SQL 在目标集群的“数据浏览器”或 taos CLI 中执行。

历史数据由 Windows 采集主机上的 PI 连接器读取，再写入 TDengine。该主机需要 PI AF Client（包含 AF SDK）和配套运行环境；执行身份需要点位属性与历史数据读取权限，另需任务管理权限，以及目标端的建表和写入权限。

## 1. 前置条件 {#前置条件}

### 1.1 确认采集主机和读取身份

与 PI 管理员确认 PI Data Archive 主机名、测试 Point 和服务实际使用的 Windows 身份。用这个身份检查点位属性和历史值能否读取；交互登录用户能读，不能证明服务账户也能读。

在实际采集主机上安装与 taosX 版本匹配的 PI 连接器插件和 PI AF Client，并准备 .NET Framework 4.8 或更高版本。taosX 部署在 Linux 上时，在可访问 PI 的 Windows 主机上部署 taosX-Agent，并将这些依赖安装在 Agent 主机上。

检查采集主机到 PI Data Archive 服务端口的连通性，默认端口为 TCP `5450`。本节只连接 Data Archive，不需要 AF Server；安装和身份检查见 [PI 前置条件](../03-data-ingestion/06-industrial/03-pi/index.md#前置条件)。

### 1.2 记录测试窗口和源端基线

选择一段已有存档事件的一分钟区间，例如 `2026-11-20 08:00:00` 至 `08:01:00`，记录其时区。确认源存档可读，且目标库保留期覆盖这段时间；需要换用其他区间时，同步修改任务和验收查询。

请 PI 管理员记录同一 Point 在该区间内的存档事件数量，以及若干事件的原始时间、值和状态。记录两端边界附近的事件，供后续核对；不要用插值查询的点数代替存档事件数量。

### 1.3 准备目标数据库

由有权限的 TDengine TSDB 管理员创建独立测试库。如果同名库已存在，换用新名称并同步修改配置和查询：

```sql
CREATE DATABASE taosx_pi_demo PRECISION 'ms';
```

## 2. 最小配置与启动 {#最小配置与启动}

1. 在 **数据写入** 中点击 **创建新任务**，名称填写 `quickstart_pi_backfill`，类型选择 **PI backfill**，目标数据库选择 `taosx_pi_demo`。
2. 选择已安装 PI 依赖、具备读取权限的 Windows 执行主机；通过 Agent 运行时，选择对应代理。
3. 连接方式选择 **PI Data Archive Only**，填写实际 **PI DA Server 名称**。使用服务身份时，Windows 凭据字段留空；需要显式凭据时，按 PI 管理员提供的信息成对填写用户名和密码，并确认所需域信息。点击 **检查连通性**。
4. 数据模型选择 **单列模型**，将范围限定为测试 Point，点击 **下载默认配置**。检查 CSV 中的 `POINT` 映射只包含这个点，并记录对应的超级表、子表模板、时间戳列、值列和状态列。仍有其他点时，先修正筛选，或编辑 CSV 后上传，不要直接提交全量点表。
5. 填写已确认的 **开始时间** 和 **结束时间**，核对页面时区。检查高级选项，不启用并行的大范围回填或自动新增点位。
6. 提交并启动任务，等待所选区间处理结束。保留任务标识和运行活动记录，再执行目标查询。

![仅连接 PI Data Archive 时的服务名称及 Windows 认证字段](../assets/pi-archive-only-v34312.webp)

图中的 `server` 为服务名称示意，填写时使用实际 PI Data Archive 主机名。不要选择依赖 AF Server 的连接方式后留空 AF 字段，来代替 **PI Data Archive Only**。

![PI 历史回填的开始与结束时间输入位置](../assets/pi-backfill-5-v34312.webp)

填写两个完整时刻并核对时区。截图中的格式提示不是已配置的时间，也不表示回填已经完成。

## 3. 本例必须明确的配置 {#本例必须明确的配置}

回填范围由 Point 映射、开始和结束时间共同确定，不能用实时 PI 任务的“重启补偿时间”代替本次有界历史范围。

默认模型按服务器实际点位生成，不同系统的表名可能不同。首次配置必须下载并检查模型，后续查询使用其中的真实名称；模型定义见 [PI 模型配置文件](../03-data-ingestion/06-industrial/03-pi/03-models.md)，身份配置见 [配置 Windows 认证和 PI 权限](../03-data-ingestion/06-industrial/03-pi/index.md#配置-windows-认证和-pi-权限)。

![单列模型筛选范围与默认配置下载上传的位置](../assets/pi-4-v34312.webp)

:::warning

先限定测试 Point，再下载模型。CSV 上传成功不能证明对象范围和列类型正确。模型 CSV 用于配置映射，不是待导入的业务数据，不要将它交给通用 CSV 数据导入任务。

:::

## 4. 验收 {#验收}

### 4.1 核对模型和时间范围

在目标集群的“数据浏览器”或 taos CLI 中查询。下面假设模型中的子表为 `pi_test_point`，时间戳列为 `ts`、值列为 `value`、状态列为 `status`；执行前全部替换为实际名称。

以下 SQL 还假设测试窗口为 UTC `2026-11-20T00:00:00Z` 至 `00:01:00Z`。只有前述 `08:00:00` 至 `08:01:00` 使用 UTC+8 时，两组时间才对应同一窗口；其他时区先换算，不能直接复制。

```sql
SELECT COUNT(*), MIN(ts), MAX(ts)
FROM taosx_pi_demo.pi_test_point
WHERE ts >= '2026-11-20T00:00:00Z'
  AND ts < '2026-11-20T00:01:00Z';

SELECT ts, value, status
FROM taosx_pi_demo.pi_test_point
WHERE ts >= '2026-11-20T00:00:00Z'
  AND ts < '2026-11-20T00:01:00Z'
ORDER BY ts LIMIT 100;
```

这里用左闭右开的区间比较源、目标记录，不据此推定回填任务两个端点的包含规则。单独核对实际端点记录和窗口外数据；完整说明见 [PI 历史回填与实时接续](../03-data-ingestion/06-industrial/03-pi/04-history-and-realtime.md#历史回填)。

### 4.2 对照源端基线

确认所选 Point 写入正确子表，查询时间戳对应同一源端时刻，抽样值与状态和存档事件一致，再比较同一窗口、同一读取口径下的记录数。目标库为毫秒精度，源端更高精度、无效值处理或同一目标主键的多次写入都可能影响计数，应先解释差异。

明细查询最多显示 `100` 行；记录更多时，分段核对完整的一分钟范围，不能用这一页结果作为总数。任务结束只表示范围处理结束，对象、时间、值、状态或计数存在未解释的差异时，验收不通过。

查不到记录时，先按 [首次接入无数据](05-no-data.md) 检查。完整配置和限制见 [PI](../03-data-ingestion/06-industrial/03-pi/index.md)；停止与恢复见 [重启、断点与存储转发](../08-operations/04-restart-and-recovery.md)，其他症状见 [按症状排障](../08-operations/06-troubleshooting.md)。

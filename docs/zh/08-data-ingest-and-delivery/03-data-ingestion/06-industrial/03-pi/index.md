---
slug: /data-ingest-and-delivery/data-ingestion/industrial/pi/
title: "PI"
description: "PI"
sidebar_label: PI
---

import Link from '@docusaurus/Link';

# PI {#pi}

本页用一个可读 Point 完成 PI 接入闭环：准备 Windows 采集环境，限制源对象范围，审核模型，回填一分钟存档，再验证实时新值。生产部署、模板扩采和故障恢复在专题页说明。

操作入口：taosExplorer → 数据写入 → PI 或 PI backfill。

:::info

PI backfill 读取指定范围的存档事件，PI 实时任务接收后续变化。两者共用连接和目标模型，但进度与恢复状态相互独立。

:::

## 1. 前置条件 {#前置条件}

PI 读取必须由 Windows 主机执行。taosX 可以直接部署在该主机，也可以由 Windows taosX-Agent 连接 Linux 或 Windows 上的 taosX。Linux 主机不能用本地安装 AF SDK 的方式替代 Windows 采集路径。

| 项 | 准备内容 | 检查方式 |
| --- | --- | --- |
| 采集软件 | 匹配 taosX 版本的 PI 插件、PI AF Client 2018+（含 AF SDK）、.NET Framework 4.8+；按接入指南准备 Windows Server 2016+ 或 Windows 10+。 | 在实际 Windows 采集主机确认安装。 |
| PI Data Archive | 主机名、实际端口（默认 TCP `5450`）、一个可读测试 Point 和一段已知存档事件。 | 用采集身份检查点位属性、历史值、状态和时间。 |
| AF 模式 | 仅 AF 接入需要 AF Server 主机名、数据库名和实际端口（默认 TCP `5457`）。 | 在 PI System Explorer 中确认目标库、元素和属性可读。 |
| 服务身份 | taosX 或 taosX-Agent 服务实际使用的 Windows 账户。 | 在 Windows 服务管理器的登录配置中查看。交互用户可读不代表服务账户可读。 |
| 代理模式 | Windows Agent 到源端、到预期 taosX 的 gRPC 地址（默认 `6055`）可达。 | 按 [Agent 部署与维护](../../../07-deployment-and-security/03-agent-deployment.md) 安装并上线。 |
| TDengine | 目标集群、在线 Xnode、独立测试库、任务管理及建表写入权限。 | 在 taosExplorer 的“数据浏览器”或 taos CLI 中执行 `SHOW XNODES;`，确认目标库和权限。 |

在 Windows 采集主机的 PowerShell 中检查源端网络，替换为实际主机名。仅 AF 模式需要第二项检查：

```powershell
$piHost = 'pi-archive.example.com'
Test-NetConnection -ComputerName $piHost -Port 5450
```

```powershell
$afHost = 'pi-af.example.com'
Test-NetConnection -ComputerName $afHost -Port 5457
```

预期 `TcpTestSucceeded` 为 `True`。失败时检查 DNS、路由和防火墙；成功后仍要验证 Windows 认证与 PI 权限。

### 1.1 配置 Windows 认证和 PI 权限 {#配置-windows-认证和-pi-权限}

| 连接字段 | 使用的身份 | 操作要求 |
| --- | --- | --- |
| Username、Password、Domain 全部留空 | 采集进程的 Windows 身份。 | 核实服务登录账户，再由 PI 管理员授权。 |
| Username 和 Password 都填写，Domain 按环境填写 | 指定的 Windows 账户。 | 两项成对填写；不是 PI 内部账户或 TDengine 账户。 |

:::warning

只填用户名或密码中的一项可能退回进程身份，造成预期账户与实际账户不一致。生产环境使用专用服务账户和组织认可的凭据轮换策略，不授予 PI 写权限。

:::

1. 由 PI 管理员在 **PI System Management Tools（SMT）** 的 **Mappings** 中，将实际 Windows 身份映射到对应的 **PI Identity**，授予测试 Point 属性和数据的读取权限。
2. AF 模式还要在 **PI System Explorer（PSE）** 中为该身份授予目标 AF 数据库、元素和属性的 **Read**、**Read Data** 权限。
3. 用同一身份验证源端读取，记录一个测试对象及其存档事件。
4. 在 taosExplorer 的 **数据写入** 中创建 **PI backfill**，填写任务名称、目标库和 Windows 采集代理。仅使用 Data Archive 时选择 **PI Data Archive Only** 并填写 **PI DA Server 名称**；需要 AF 时选择 **PI Data Archive and Asset Framework (AF) Server**，再填写 AF Server 和数据库名，然后检查连通性。

![仅连接 PI Data Archive 的字段位置](../../../assets/pi-archive-only-v34312.webp)

![PI Data Archive 与 AF Server 的字段位置](../../../assets/pi-2-v34312.webp)

图中主机名仅作字段示意。仅 Data Archive 模式不需要安装或连接 AF Server。

由有权限的 TDengine TSDB 管理员创建独立测试库。同名库已存在时换一个名字：

```sql
CREATE DATABASE pi_demo PRECISION 'ms';
```

## 2. 完成单点接入闭环 {#完成单点接入闭环}

模型 CSV 描述源对象与目标库表的映射。Data Archive Only 使用单列模型，一个 Point 对应一张子表；AF 多列模型按元素组织属性列，详见 [PI 模型配置文件](03-models.md)。

### 2.1 筛选并下载模型 {#筛选并下载模型}

1. 选择单列模型，将 **数据集过滤** 限定为已批准的测试 Point，再点击 **下载默认配置**。不要直接下载全量点表。
2. 用 UTF-8 文本编辑器检查 CSV，保留超级表定义和对应 Point 映射，不让电子表格转换点名、日期或长 ID。
3. 确认时间列、值列、状态列和来源标签，再通过 **上传配置文件** 上传。浏览器下载目录不等于采集主机的插件目录。

图中选择单列模式，以 `point` 和 `pi_test_point` 展示单点筛选。该名称尚未经过源端可读性验证；实际操作时先用采集身份确认 Point 可读，再填写真实点名并下载模型。

![PI 单列模式 point 单点筛选及模型下载上传](../../../assets/pi-4-v34312.webp)

### 2.2 审核单点模型 {#审核单点模型}

以下示例要求数值型 Point `pi_test_point` 真实存在且可读。名称不同时替换最后一行，数据类型按源点调整：

```csv
SuperTable,pi_numeric
SubTable,${point_name}
Filter,
ts,KEY,TIMESTAMP,$ts
value,COLUMN,DOUBLE,$value
status,COLUMN,INT,$status
point_name,TAG,VARCHAR(100),$point_name

pi_test_point,POINT,pi_numeric
```

`SuperTable` 定义目标超级表，`SubTable` 用 Point 名生成子表，`ts` 保留源事件时间，`value` 和 `status` 分别保存点值与质量状态。最后的 `POINT` 行引用已定义的超级表，修改表名时要同步修改该行。`Filter,` 为空表示不附加记录过滤，不改变数据集筛选范围。

<Link id="af-多列模型如何检查" />

AF 多列还要核对属性值列、状态列和真实元素 ID。带 `Template` 的模型可能初始化模板全部实例，筛选命中数不能代表正式采集范围；提交前按 [多列模板与采集范围](02-filters.md#pi-multicolumn-scope) 验收。

### 2.3 回填一分钟存档 {#回填一分钟存档}

1. 在已创建的 **PI backfill** 中选择 `pi_demo`、采集主机和审核后的单点模型。
2. 填写一分钟窗口的完整开始和结束时刻，确认该时段有源存档事件，并记录页面时区。
3. 提交并启动，等待范围处理完成。任务完成状态不能代替数据验收。

![PI Backfill 的历史填充开始与结束时间](../../../assets/pi-backfill-5-v34312.webp)

在 taosExplorer 的“数据浏览器”或 taos CLI 中按实际窗口查询。以下时间需替换为刚才使用的一分钟范围：

```sql
DESCRIBE pi_demo.pi_numeric;
SELECT ts, value, status, point_name
FROM pi_demo.`pi_test_point`
WHERE ts >= '2024-01-01T00:00:00.000Z'
  AND ts < '2024-01-01T00:01:00.000Z'
ORDER BY ts;
```

逐项比较源端存档事件的时间、值和状态，不要把插值采样点当作原始存档事件。完整单点操作见 [从 PI 回填一段历史](../../../02-quick-start/03-pi-backfill.md)。

### 2.4 验证实时新值 {#验证实时新值}

1. 新建 **PI** 任务，使用同一连接和模型，目标仍为独立测试范围。
2. 明确 **重启补偿时间**。新建表单初值为 `0` 分钟，需要补偿时显式设置；它不是无限历史回填。
3. 首次关闭自动扩采、元素删除及历史修改等维护选项，再提交并启动。
4. 请管理员为 `pi_test_point` 产生可识别的新值，在目标子表核对源时间、值和状态。

![PI 实时任务的重启补偿时间](../../../assets/pi-5-v34312.webp)

<Link id="提交前审核高级选项" />

![PI 模型维护开关与批次选项](../../../assets/pi-6-v34312.webp)

页面显示的维护开关可能部分初始开启，应逐项核对实际值。表单的日志级别 `info`、批次大小 `1000`、批次延时 `1` 秒可先用于小范围验收；直接 DSN 的缺省值、单位和优先级见 [PI 连接与运行参数](../../../09-reference/03-dsn-and-parameters.md#pi-runtime-options)。维护选项的适用条件和删除风险见 [PI 历史回填与实时接续](04-history-and-realtime.md)。

## 3. 验收 {#验收}

按同一源对象、时区和窗口比较源端与目标端，同时检查质量状态。多列模型还要按元素、属性和事件时间核对，未变化的属性不等于源端空值。

## 4. 故障排查 {#故障排查}

| 现象 | 检查 |
| --- | --- |
| 缺少插件或 AF SDK | 检查实际 Windows 采集主机和服务运行环境。 |
| 用户工具可读、任务被拒绝 | 核对服务身份、PI Mapping 和对象权限。 |
| 回填无数据 | 用相同身份查询源端存档范围，检查时区和 CSV Point。 |
| 新点未接入 | 检查固定 CSV 与自动发现规则、功能开关和建模日志。 |

其他任务、写入和运行问题见 [按症状排障](../../../08-operations/06-troubleshooting.md)。

## 5. 停止、恢复与限制 {#停止恢复与限制}

停止原任务后，保留 CSV、身份配置、进度和执行主机文件。恢复后核对故障窗口；超过有限补偿范围的历史用有界 backfill 补录。换 Xnode 不会自动搬运原任务状态，历史与实时重叠时还要核对边界及更新结果。具体操作见 [PI 任务维护与恢复](05-maintenance.md)，PI 与 WinCC 接续见 [PI 历史回填与 WinCC 实时采集](../../08-scenarios/01-pi-wincc.md)。

## 6. 专题导航 {#专题导航}

按以下顺序完成生产接入：

| 步骤 | 主文 |
| --- | --- |
| 选择直连、代理或多工厂汇聚 | [PI 采集方案](01-deployment.md) |
| 限定 Point、元素、路径或模板范围 | [PI 数据集筛选](02-filters.md) |
| 审核单列、多列模型和映射表达式 | [PI 模型配置文件](03-models.md) |
| 执行历史回填、实时接续及维护选项验收 | [PI 历史回填与实时接续](04-history-and-realtime.md) |
| 处理中断补录、原节点恢复和跨节点接管 | [PI 任务维护与恢复](05-maintenance.md) |

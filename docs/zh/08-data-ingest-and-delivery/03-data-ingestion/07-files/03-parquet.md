---
slug: /data-ingest-and-delivery/data-ingestion/files/parquet/
title: "Parquet 命令行导入"
description: "Parquet 命令行导入"
sidebar_label: Parquet
---

import Tabs from '@theme/Tabs';
import TabItem from '@theme/TabItem';

# Parquet 命令行导入 {#parquet-命令行导入}

:::note

标准 Parquet 文件用命令行导入：源文件和 `mapping.json` 由运行命令的主机读取，目标由 DSN 指定。拼写错误的列名会被忽略，退出码为 0 也不代表写入完整。

:::

操作入口：在持有 Parquet 文件的主机上运行 `taosx run`；SQL 在 taosExplorer 的“数据浏览器”或 taos CLI 中执行。

本页读取标准 Parquet 数据文件。异常归档提取、Parquet 查询导出和数据库备份恢复是不同操作，不能因为文件扩展名相同就相互替代。

## 1. 前置条件 {#前置条件}

按 [共同准备与映射](index.md#cli-file-mapping) 准备 `sample.parquet` 和 `mapping.json`，核对 `ts`、`device`、`temperature` 三列、毫秒时间单位及源文件记录。

由有权限的 TDengine TSDB 管理员在 taosExplorer 的“数据浏览器”或 taos CLI 中创建独立对象：

```sql
CREATE DATABASE parquet_demo PRECISION 'ms';
CREATE STABLE parquet_demo.temperatures (ts TIMESTAMP, temperature DOUBLE)
TAGS (device VARCHAR(32));
```

## 2. 执行 {#执行}

先运行 `taosx run --help`，确认当前程序。把目标占位符替换成已授权身份和实际地址，端口使用目标 taosAdapter 的实际值：

<Tabs groupId="operating-system">
<TabItem value="linux" label="Linux">

在 Linux Bash 中执行：

```bash
taosx run -f 'parquet:./sample.parquet?batch_size=1000&projection=ts,device,temperature' -p '@./mapping.json' -t 'taos+ws://<用户>:<密码>@<目标主机>:6041/parquet_demo'
```

</TabItem>
<TabItem value="windows" label="Windows">

Windows PowerShell 的对应命令如下，文件位于运行此命令的 Windows 主机：

```powershell
taosx.exe run -f 'parquet:./sample.parquet?batch_size=1000&projection=ts,device,temperature' -p '@./mapping.json' -t 'taos+ws://<用户>:<密码>@<目标主机>:6041/parquet_demo'
```

</TabItem>
</Tabs>

命令参数方向和凭据要求见 [共同准备](index.md#cli-file-mapping)。

### 2.1 字符串数值转整数后入库 {#字符串数值转整数后入库}

有些 Parquet 文件把电表电流保存为字符串，而目标是整数。独立练习文件 `meters-string.parquet` 包含 `ts`、`tbname`、`current`、`voltage`、`phase`、`groupid`、`location`，其中 `current="12"`，其余字段按目标类型准备。先由管理员创建独立目标：

```sql
CREATE DATABASE parquet_cast_demo PRECISION 'ms';
CREATE STABLE parquet_cast_demo.meters
  (ts TIMESTAMP, current INT, voltage INT, phase FLOAT)
  TAGS (groupid INT, location VARCHAR(24));
```

保存完整配置为 `meters.json`：

```json
{
  "parse": {
    "ts": { "as": "TIMESTAMP(ms)" },
    "voltage": { "as": "INT" },
    "phase": { "as": "FLOAT" },
    "groupid": { "as": "INT" },
    "location": { "as": "VARCHAR(24)" }
  },
  "mutate": [
    { "map": { "current_str": {"cast": "current", "as": "varchar(100)"} } },
    { "map": { "current": {"cast": "current_str", "as": "INT"} } }
  ],
  "model": {
    "name": "${tbname}",
    "using": "meters",
    "tags": ["groupid", "location"],
    "columns": ["ts", "current", "voltage", "phase"]
  }
}
```

在文件所在目录执行以下命令，源文件保持不变，目标地址和身份按实际情况替换：

```bash
taosx run \
  -f 'parquet:./meters-string.parquet' \
  -t 'taos+ws://USER:PASSWORD@target-host:6041/parquet_cast_demo' \
  -p '@./meters.json'
```

:::warning

第一段 `mutate` 把源 `current` 保留为字符串 `current_str`，第二段再生成目标需要的整数 `current`。它适用于 `12` 这类整数字符串；`12.3`、含单位或空字符串要分别验证，不能用整数转换掩盖小数或异常。子表表达式中的 `tbname` 必须有来源；源文件没有该字段时，先按实际业务标识修改模型。

:::

在目标集群的 taosExplorer“数据浏览器”或 taos CLI 中查询目标超级表的实际子表，核对 `current` 类型和值：

```sql
DESCRIBE parquet_cast_demo.meters;
SELECT ts, current, voltage, phase, groupid, location
FROM parquet_cast_demo.meters ORDER BY ts LIMIT 20;
```

结果应保留源时间、设备和数值，`current=12` 为整数。只显示一行或命令退出 0 不能代替这项检查；转换失败的行还要按日志和异常策略核对。

## 3. 读取选项 {#读取选项}

`batch_size` 为每批读取行数，默认 `1000`，不是总量上限，也不是导出侧的 Row Group 大小。`projection` 可按列名选择根字段，名称区分大小写；数值投影从 `0` 开始，表示根字段位置，不是 ORC 类型编号或嵌套叶子列编号。首次建议使用列名，避免 schema 调整后选错列。时间、标签和模型需要的所有列都必须保留。

拼写错误的名称会被忽略，不能只看命令是否接受参数，就判断选列正确。列名清单只选列，不会按填写顺序重新排列；`device.id` 也不会自动解释为嵌套路径。不要混写列名和数字序号，先核对源 schema 和最终模型引用。

多个文件用逗号列出明确路径，例如 `parquet:./part-001.parquet,./part-002.parquet?batch_size=1000`，不要假定引号内的 `*.parquet` 会自动展开。路径中有逗号时，先使用无歧义的隔离路径。`unprocessed_batches` 控制处理流水线的积压批次数量，未设置时运行链路使用 `64`，不是最多导入的文件数，也不代表可恢复的进度；首次保留默认值，调优前先取得负载基线。完整定义见 [Parquet 读取参数](../../09-reference/03-dsn-and-parameters.md#parquet-read-options)，不要查导出参数表。

## 4. 验收 {#验收}

在 taosExplorer 的“数据浏览器”或 taos CLI 中执行，再按 [共同验收方法](index.md#cli-file-validation) 限定本轮设备和窗口核对：

```sql
SELECT ts, temperature, device FROM parquet_demo.t_d001 ORDER BY ts LIMIT 20;
SELECT COUNT(*), MIN(ts), MAX(ts) FROM parquet_demo.temperatures;
```

## 5. 故障排查 {#故障排查}

| 现象 | 检查 |
| --- | --- |
| `open parquet file error` | 检查运行 `taosx run` 的主机、当前目录、每个完整路径和运行身份的权限，不要检查浏览器下载目录。 |
| `build parquet reader error` 或 `read parquet batch` | 用标准阅读器确认文件完整、没有被其他程序改写；归档容器要先按 [异常归档查看与提取](../../08-operations/03-logs-and-performance.md#查看异常归档) 处理，不要直接改扩展名。 |
| 列缺失或目标类型不符 | 对照文件 schema、列名大小写、列投影和映射；先确认实际选出的列，不能只看扩展名。 |

例如，投影漏掉 `ts` 时可能同时出现 `selected column ts not found in stream message`、`receive failed ack` 和读取完成记录，`taosx run` 也可能返回 0。先补上映射需要的时间列，再核对实际目标数据；不要用最后一条成功日志或退出码掩盖前面的错误。需要在终端查看该次日志时，可以在可执行文件之后、`run` 之前添加 `--no-log-to-files`，同时保留原命令的源、映射和目标参数；它只改变此次 `taosx run` 的日志输出，不更改服务任务日志设置。其他日志开关的限制见 [CLI 参考](../../09-reference/01-cli.md#cli-global)。

其他任务、写入和运行问题见 [按症状排障](../../08-operations/06-troubleshooting.md)。

## 6. 停止、恢复与限制 {#停止恢复与限制}

中止和重跑按 [重新执行边界](index.md#cli-file-validation) 处理；复杂或嵌套类型先做代表性试导，不要凭一次简单文件导入推断全部类型兼容。

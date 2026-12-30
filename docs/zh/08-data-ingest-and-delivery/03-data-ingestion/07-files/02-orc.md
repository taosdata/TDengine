---
slug: /data-ingest-and-delivery/data-ingestion/files/orc/
title: "ORC 命令行导入"
description: "ORC 命令行导入"
sidebar_label: ORC
---

import Tabs from '@theme/Tabs';
import TabItem from '@theme/TabItem';

# ORC 命令行导入 {#orc-命令行导入}

:::note

ORC 文件通过命令行导入：按明确路径读取，解析并映射后写入 TDengine。它不监听目录，也不会展开通配符；`projection` 按根字段名选列且区分大小写，写错名称可能被忽略。

:::

操作入口：在持有源文件和读取权限的主机上运行 `taosx run`；目标准备和验收在 taosExplorer 的“数据浏览器”或 taos CLI 中执行。

先用一份已完成写入的小文件验证格式和类型。

## 1. 准备文件与映射 {#准备文件与映射}

按 [共同准备与映射](index.md#cli-file-mapping) 准备 `sample.orc` 和 `mapping.json`，核对 `ts`、`device`、`temperature` 三列、毫秒时间单位及源文件记录。

由有权限的 TDengine TSDB 管理员在 taosExplorer 的“数据浏览器”或 taos CLI 中创建：

```sql
CREATE DATABASE orc_demo PRECISION 'ms';
CREATE STABLE orc_demo.temperatures (ts TIMESTAMP, temperature DOUBLE)
TAGS (device VARCHAR(32));
```

## 2. 执行 {#执行}

先运行 `taosx run --help` 确认当前程序，并把目标 DSN 的用户、密码、主机占位符全部替换成已授权信息。

<Tabs groupId="operating-system">
<TabItem value="linux" label="Linux">

在上述工作目录的 Linux Bash 中执行：

```bash
taosx run -f 'orc:./sample.orc?batch_size=1000&projection=ts,device,temperature' -p '@./mapping.json' -t 'taos+ws://<用户>:<密码>@<目标主机>:6041/orc_demo'
```

</TabItem>
<TabItem value="windows" label="Windows">

在 Windows PowerShell 中执行对应命令，当前目录同样要包含这两个文件；程序不在 PATH 时，改用实际安装路径：

```powershell
taosx.exe run -f 'orc:./sample.orc?batch_size=1000&projection=ts,device,temperature' -p '@./mapping.json' -t 'taos+ws://<用户>:<密码>@<目标主机>:6041/orc_demo'
```

</TabItem>
</Tabs>

命令参数方向和凭据要求见 [共同准备](index.md#cli-file-mapping)。

## 3. 本例参数 {#本例参数}

`batch_size=1000` 为每批读取行数，也是直接 DSN 的默认值，不限制总导入量。`unprocessed_batches` 未设置时，运行链路的待处理批次数量为 `64`；它不是文件数或磁盘缓存，首次保留默认值。

`projection` 按根字段名选择列，本例必须同时保留模型引用的三列。名称区分大小写；拼写错误的名称可能被忽略，不一定在选列时立即报错。先用源文件工具确认三列的真实名称；命令接受了参数，也不能证明选列正确。列名清单不会按填写顺序重新排列。

:::warning

数字投影使用 ORC 根字段的类型编号，不是从 `0` 开始的列位置。嵌套类型会占用编号，因此不能把 Parquet 的列序号配置直接复制过来，也不能把嵌套字段编号当成独立输出列。首次建议使用列名，不要混写列名和序号。

:::

多个文件可在源路径中用逗号列出，例如 `orc:./part-001.orc,./part-002.orc?batch_size=1000`。先逐个确认文件可读且结构一致；路径中包含逗号等分隔字符时，不要未经测试直接使用。多个文件并发读取，不保证文件间的全局顺序；路径中的 `*.orc` 不会自动展开。完整类型、默认值和生效条件见 [ORC 读取参数](../../09-reference/03-dsn-and-parameters.md#orc-read-options)。

## 4. 验收 {#验收}

在 taosExplorer 的“数据浏览器”或 taos CLI 中执行，再按 [共同验收方法](index.md#cli-file-validation) 限定本轮设备和窗口核对：

```sql
SELECT ts, temperature, device FROM orc_demo.t_d001 ORDER BY ts LIMIT 20;
SELECT COUNT(*), MIN(ts), MAX(ts) FROM orc_demo.temperatures;
```

## 5. 故障排查 {#故障排查}

| 现象或日志关键字 | 检查与下一步 |
| --- | --- |
| `open orc file error` | 在运行 `taosx run` 的主机上检查当前目录、每个完整路径和运行身份的读取权限，不要检查浏览器主机的同名目录。 |
| `build orc async reader error` | 用源文件工具确认它是完整的 ORC 文件，而不是同名文本、仍在写入或已截断的文件。保留原件，不要靠改扩展名修复。 |
| 缺字段或类型错误 | 对照源 schema、列名大小写、投影后的字段和映射引用；先改对选列，再检查类型。 |
| `receive failed ack` | 结合同一次运行中的写入错误定位，不能据此认定源文件尚未读取。 |

命令退出或打印出文件读取完成，不能替代查询验收。

其他任务、写入和运行问题见 [按症状排障](../../08-operations/06-troubleshooting.md)。

## 6. 停止、恢复与限制 {#停止恢复与限制}

中止和重跑按 [重新执行边界](index.md#cli-file-validation) 处理。ORC 嵌套类型和特殊类型转换要分别试导，文件能读不代表所有列都能写入。

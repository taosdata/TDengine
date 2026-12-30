---
slug: /data-ingest-and-delivery/data-ingestion/files/
title: "文件导入"
description: "文件导入"
sidebar_label: 文件导入
---

import Link from '@docusaurus/Link';

# 文件导入 {#文件导入}

:::info

本章介绍如何将文件数据导入 TDengine：CSV 支持上传与目录监听，ORC、Parquet 用命令行导入。最容易混淆的是文件所在主机：目录监听和命令行读取的是 taosX 主机上的路径，不是浏览器主机。

:::

| 文件 | 入口 | 文件在哪台主机 |
| --- | --- | --- |
| [CSV](01-csv.md) | taosExplorer 上传或监听目录。 | 上传由浏览器选取并传到服务端；监听目录属于实际 taosX 主机。 |
| [ORC 命令行导入](02-orc.md) | `taosx run`。 | 属于运行 `taosx run` 的主机，进程要有读取权限。 |
| [Parquet 命令行导入](03-parquet.md) | `taosx run`。 | 属于运行 `taosx run` 的主机，不是浏览器主机。 |

导入前保留源文件副本，记录文件清单、大小、行数和模型；导入后检查目标对象、时间、值和标签。批次大小表示读取/处理批次，不是最多只导入这么多行。多个文件可能并行读取，不要把文件列表顺序当成跨文件的全局时间排序。

异常归档可能需要先提取为标准 Parquet，才能用通用工具读取；归档查看与提取不是本节的数据库导入或恢复流程。参阅 [日志与性能](../../08-operations/03-logs-and-performance.md)。备份文件也不能只改扩展名就当成 CSV/ORC/Parquet 导入。

<Link id="cli-file-mapping" />

## 1. ORC 与 Parquet 的共同准备 {#orc-与-parquet-的共同准备}

在已安装 taosX、将运行 `taosx run` 的主机上准备已完成写入的小文件和 `mapping.json`。运行身份须能读取两者，并能访问目标 taosAdapter；导入期间不修改输入，不读取仍在生成的 `.part` 文件。用相应格式的阅读器记录 schema、行数、时间范围、代表值和空值。

两页的温度示例都使用毫秒时间 `ts`、设备字符串 `device` 和数值 `temperature`，目标超级表为 `temperatures`。先按所选格式页创建独立目标库，再将以下配置保存为执行 `taosx run` 的工作目录中的 `mapping.json`，与 `sample.orc` 或 `sample.parquet` 放在一起。源列或单位不同时，先修改映射；同名业务对象不能覆盖。

```json
{
  "parse": {
    "ts": {"as": "timestamp(ms)"},
    "device": {"as": "varchar(32)"},
    "temperature": {"as": "double"}
  },
  "model": {
    "name": "t_{device}",
    "using": "temperatures",
    "tags": ["device"],
    "columns": ["ts", "temperature"]
  }
}
```

命令中 `-f` 指源 DSN，`-p '@./mapping.json'` 读取解析映射，`-t` 指目标 DSN；`+ws` 连接目标 taosAdapter，默认端口为 `6041`，按实际部署替换。先运行 `taosx run --help` 核对程序；凭据特殊字符须正确编码，真实命令和终端历史应按敏感信息保护，不将真实密码放进工单或共享脚本。

<Link id="cli-file-validation" />

## 2. 查询验收与重新执行 {#查询验收与重新执行}

按所选格式页的查询检查实际子表，再统计超级表的 `COUNT(*)`、`MIN(ts)`、`MAX(ts)`。使用与源文件相同的设备和时间窗口，比较唯一记录数、时间、值、类型、空值及标签。目标已有数据时，限定本轮范围，不拿整表总数比较本轮输入；多文件含相同主键时，也不能直接累加文件行数作为目标预期。

:::warning

读取完成或退出码为 `0` 均不能代替目标查询。需要中止时在运行 `taosx run` 的终端按 `Ctrl+C`，保留原文件、映射、日志和已验收窗口。独立命令不会由服务任务自动接管，重新执行可能重读文件，不保证按行断点续传；先在隔离目标确认重跑的主键覆盖效果。多文件不保证全局顺序，嵌套及特殊类型另做代表性试导。

:::

---
slug: /data-ingest-and-delivery/publishing-and-export/parquet-export/
title: "导出 Parquet"
description: "导出 Parquet"
sidebar_label: Parquet 导出
---

import Tabs from '@theme/Tabs';
import TabItem from '@theme/TabItem';

# 导出 Parquet {#导出-parquet}

:::info

Parquet 导出把一条只读查询的结果写成单个 Parquet 文件，供后续读取和分析。文件留在实际执行的主机上，验收要读取最终文件并核对内容，只看文件存在或 `.part` 增长不算完成。

:::

操作入口：taosExplorer → 数据发布 → Parquet，或命令行中的 `taosx run`；源查询在 taosExplorer 的“数据浏览器”或 taos CLI 中确认，文件内容用标准 Parquet 读取工具验收。

服务任务的文件位于实际执行导出的 taosX 服务主机上；CLI 文件位于命令行执行主机上，不是浏览器的下载目录。当前不支持通过 taosX-Agent 或 `VIA` 执行。

## 1. 准备查询与输出目录 {#准备查询与输出目录}

| 项目 | 前置条件 |
| --- | --- |
| 源连接 | 执行导出的主机能访问源 taosAdapter；查询身份有目标数据库、表和所选字段的读取权限。 |
| 查询 | 已在 taosExplorer 的“数据浏览器”或 taos CLI 中验证单条只读查询，明确时间范围、行数、字段、类型和空值。 |
| 输出位置 | taosX 服务或 `taosx run` 执行身份可写的目录，磁盘空间足够；默认不覆盖模式还要求文件系统支持并允许该身份创建同目录硬链接。取文件的人员要清楚实际执行节点。 |
| 验收工具 | 已有可读取 Parquet 的工具；使用本页 Python 检查时，验收主机要已有 Python 和 `pyarrow`。 |

先由有权限的 TDengine TSDB 管理员确认查询账户有所选数据的读取权限。在 taosExplorer 的“数据浏览器”或 taos CLI 中执行计划导出的查询，明确对象、字段、时间窗口和预期行数。只支持单条只读 `SELECT` 或 `WITH ... SELECT`，不支持 `SHOW`、`DESCRIBE` 或写数据、改结构等语句。

首次可用不读取业务表的 `SELECT 1 AS sample_value` 检查入口和路径，再替换为已核对的小范围业务查询。输出目录要提前存在、可写且空间充足，文件名必须以 `.parquet` 结尾。不要选仍在使用的文件名。

## 2. 最小图形界面导出 {#最小图形界面导出}

1. 新增 Parquet 发布任务，填写源 TDengine DSN；其中主机是源 taosAdapter，示例端口为 `6041`。
2. SQL 填 `SELECT 1 AS sample_value`。
3. 输出文件填 taosX 服务主机上的绝对路径，例如 Windows 的 `C:/taosx-export/sample-001.parquet` 或 Linux 的 `/var/tmp/taosx-export/sample-001.parquet`。这两个目录要分别在对应服务的主机上准备。
4. 覆盖选项关闭，压缩明确选择 `zstd`，Row Group 大小保留 131072 或使用下表允许的取值。
5. 提交、启动任务，等待完成；由有文件读取权限的人员在服务主机取文件验收。

## 3. CLI 示例与参数 {#cli-示例与参数}

下面的隔离练习要求执行命令的主机上已有 taosX，且 `127.0.0.1:6041` 为测试 taosAdapter，测试实例仍使用初始账户 `root` 和密码 `taosdata`。如果已修改密码或连接远端实例，使用实际只读身份和地址，不能把示例凭据用于生产。两种平台都创建新的临时输出目录，不覆盖已有结果。

<Tabs groupId="operating-system">
<TabItem value="linux" label="Linux">

在命令行执行主机的 Bash 中执行：

```bash
output_dir=$(mktemp -d "${TMPDIR:-/tmp}/taosx-parquet.XXXXXX") || exit 1
taosx run -f 'taos+ws://root:taosdata@127.0.0.1:6041?query=SELECT%201%20AS%20sample_value' -t "parquet:$output_dir/sample.parquet?overwrite=false&compression=zstd&row_group_size=1024"
export_status=$?
printf 'exit=%s output=%s\n' "$export_status" "$output_dir/sample.parquet"
[ "$export_status" -eq 0 ] || exit "$export_status"
ls -l "$output_dir/sample.parquet"
```

</TabItem>
<TabItem value="windows" label="Windows">

在命令行执行主机的 PowerShell 中执行：

```powershell
$outputDir = Join-Path $env:TEMP ('taosx-parquet-' + [guid]::NewGuid().ToString('N'))
New-Item -ItemType Directory -Path $outputDir | Out-Null
$outputDsn = 'parquet:' + ($outputDir.Replace('\', '/')) + '/sample.parquet?overwrite=false&compression=zstd&row_group_size=1024'
& 'C:\TDengine\taosx.exe' run -f 'taos+ws://root:taosdata@127.0.0.1:6041?query=SELECT%201%20AS%20sample_value' -t $outputDsn
if ($LASTEXITCODE -ne 0) { throw 'Parquet 导出失败 请保留错误信息' }
Get-Item -LiteralPath (Join-Path $outputDir 'sample.parquet')
```

</TabItem>
</Tabs>

先检查退出码为 0，再检查内容。示例目录是命令执行主机的临时目录，不是远端数据库目录。查询 SQL 放在 DSN 的 `query` 中时要先做 URL 编码；业务查询含空格、`&`、引号等字符时，也要正确编码。

| 参数 | 默认值与含义 |
| --- | --- |
| `overwrite` | 默认关闭；开启后，成功生成新文件会替换原最终文件，不是追加。 |
| `compression` | 默认 `uncompressed`；支持 `zstd`、`snappy`、`gzip`、`brotli`、`lz4_raw`。 |
| `compression_level` | 可选整数，`zstd` 为 1—22、`gzip` 为 0—9、`brotli` 为 0—11；不填时使用对应压缩库的默认等级。`uncompressed`、`snappy`、`lz4_raw` 不接受此参数。 |
| `row_group_size` | 每个 Row Group 最大行数，默认 131072，范围 1024—10000000；不是目标文件总行数。 |

类型、空值和生效条件统一见 [Parquet 导出参数](../09-reference/03-dsn-and-parameters.md#parquet-export-options)。这是目标 `--to` 的参数，不接受读取侧的 `projection` 或 `batch_size` 作为同义设置。不需要的参数要省略，不能用 `overwrite=`、`compression=` 等空字符串代替默认值。

服务任务使用相对路径时，路径以任务数据目录 `${data_dir}/tasks/<任务 ID>/<子任务 ID>/` 为基准。首次操作建议使用绝对路径，避免把服务工作目录和浏览器或终端目录混淆。

例如，在确认下游支持 `zstd` 后，可将输出 DSN 的参数部分改为 `compression=zstd&compression_level=3&row_group_size=131072&overwrite=false`。参数名和值区分大小写，不要用 `lz4` 代替 `lz4_raw`。较高压缩等级可能增加 CPU 和导出耗时，要按实际数据和下游读取结果选择，不要直接把最高等级作为生产默认。

## 4. 确认文件完成并读取内容 {#确认文件完成并读取内容}

导出先在同目录写 `<文件名>.part`，成功关闭文件并读取元数据后再生成最终文件。`.part` 存在或持续增长不代表可交付；Row Group 缓冲未写出时，文件大小也可能暂不增长。不要只据此重启任务。

:::warning

覆盖关闭时，已有最终文件或同名 `.part` 都会阻止导出。开启覆盖则会在准备阶段删除已有同名 `.part`；新文件完成后，再删除旧最终文件并尝试替换。替换失败不能保证旧结果仍在，因此不能把它当作原子覆盖或回退保障。先保留旧文件，首次和重试优先使用新文件名，不要删除其他运行中任务的临时文件。

:::

默认不覆盖模式通过同目录硬链接使最终文件就位，输出文件系统必须支持且允许这种操作。目录可写并不代表满足这个条件；使用网络共享或可移动介质时，先在计划使用的目录中，以实际运行身份完成小样本导出。如果最终就位失败，不要只在同一文件系统内换文件名反复重试，也不要为了绕过限制直接开启覆盖。

较小的 Row Group 可以让临时文件更频繁写出，但可能降低压缩率并增加文件元数据开销。先用默认值和代表性查询测量，再判断是否调整；文件增长更频繁不代表导出速度更快。

用已安装的标准 Parquet 工具读取最终文件，核对模式、行数和值。如果验收主机已有 Python 和 `pyarrow`，可以执行下面的跨平台检查；`PARQUET_FILE` 填刚生成的最终路径，不是 `.part` 文件：

```python
from pathlib import Path
import pyarrow.parquet as parquet

parquet_file = Path("<PARQUET_FILE>")
result = parquet.read_table(parquet_file)
print(result.schema)
print(result.num_rows)
print(result.to_pylist())
assert result.num_rows == 1
assert result.column("sample_value").to_pylist() == [1]
```

预期一行，列 `sample_value` 值为 `1`。没有这类工具时，由文件验收人员用现有的 Parquet 阅读器完成同样检查；文件存在、扩展名正确或头尾标记正确都不能代替内容验收。业务导出还要按相同的稳定窗口比较行数、时间边界、字段和空值。

### 4.1 核对时间戳的 UTC 语义 {#parquet-timestamp-utc}

按 [v3.4.4.2 发布记录](../../17-release-history/01-notes/3.4.4.2.md)，taosX 新导出的 Parquet 时间戳带 UTC 语义，保留源时间精度和数值；修复的是 schema 中的时区标记，不是给时间值增加或减去时差。旧版本是否包含该项变更，须按实际交付版本确认；已有文件也不会因此自动改写。

业务时间戳另用同一已知时刻验收：

1. 在源端确认一条已知记录，例如 `2026-11-20T00:00:00Z`，其毫秒值为 `1795132800000`，记录时间精度，再导出包含该行的小范围查询。
2. 用标准阅读器检查最终文件的 schema：Arrow 时间戳应带 `tz=UTC`；检查 Parquet 逻辑类型时应为 `isAdjustedToUTC=true`，时间单位与源精度一致。
3. 将文件中的值与源值按同一单位比较；上述时刻在毫秒精度下仍为 `1795132800000`。再按 UTC 显示并核对同一时刻，不因阅读器显示为本地时间就手工增减 8 小时。

## 5. 故障排查 {#故障排查}

| 症状 | 下一步 |
| --- | --- |
| SQL 被拒绝 | 确认只有一条只读查询，先在 taosExplorer 的“数据浏览器”或 taos CLI 中执行同一 SQL。 |
| 文件找不到 | 查执行节点和服务/CLI 的输出路径，不先查浏览器下载目录。 |
| 只看到 `.part` | 查任务日志、磁盘、权限和查询状态；文件仍在生成或已失败，不能直接改名交付。 |
| 已有文件导致失败 | 同时核对最终文件和同名 `.part` 的归属，优先换新路径；只有已保留旧结果且明确允许替换时，才开启覆盖。 |
| `Failed to promote Parquet output without overwrite` | 保留已完成的 `.part` 和完整错误原因，核对输出文件系统的硬链接支持和运行身份权限；在支持的目录用新路径重新导出，不要直接改名交付，也不要开启覆盖绕过。 |
| 文件无法被下游读取 | 核对完成状态、标准阅读器错误和字段类型，不能只检查文件大小。 |

服务日志和指标的获取方法见 [日志与性能](../08-operations/03-logs-and-performance.md)，再按任务日志中的查询、写入、关闭和完成阶段定位。

### 5.1 查看导出进度和耗时 {#查看导出进度和耗时}

服务任务先在 taosExplorer 的 **数据发布** 中找到原 Parquet 任务，查看对应任务的活动记录。按同一任务、同一次运行关联以下阶段；短任务可能没有中间进度记录，不能要求每条消息都出现：

| 活动关键字 | 已到达的阶段与下一步 |
| --- | --- |
| `Starting Parquet export query` | 开始查询；长时间没有后续记录时，检查源 SQL、源连接和数据库负载。 |
| `Fetching first block for schema inference` | 查询已返回，正在等待首批结果；仍无进展时检查源结果读取和对应错误，不要先断定目标磁盘故障。 |
| `Parquet export received first result block` | 已取得第一批结果，不代表全部查询结束。 |
| `Parquet export progress` | 显示已处理行数、批数和当时文件字节数；行数增加而字节数暂不变可能是 Row Group 缓冲。 |
| `Parquet writer closed` | 已关闭文件写入，还要等待最终文件就位和完成记录，不能直接交付 `.part`。 |
| `Parquet export completed` | 本轮导出结束，记录总行数、批数、最终字节数和耗时；仍要读取最终文件验收。 |
| `Parquet export failed` 或 `Parquet export cancelled` | 本轮失败或取消，保留完整原因和旧文件，再按新输出名重跑。 |

独立运行的 `taosx run` 没有服务任务的活动列表，保留本次命令的输出、退出码和最终文件检查结果，不要到其他任务中查找同名活动。任务运行较短时，历史监控也可能没有采到中间状态。

需要比较处理行数、文件大小和写入/关闭耗时时，按 [Parquet 指标查看与判读](../09-reference/06-metrics-and-alerts.md#parquet-导出指标) 查询实际监控表。先核对指标含义、对象和采样时间；最近一次写入耗时不代表整个查询耗时，累计输出行数也不能证明本轮文件已经完整。

其他任务、写入和运行问题见 [按症状排障](../08-operations/06-troubleshooting.md)。

## 6. 停止与重跑 {#停止与重跑}

服务任务在列表停止，CLI 前台可用 `Ctrl+C`。失败或停止后，重跑会从头查询，不会接着已有 `.part` 追加；先保留日志和旧文件，使用新输出名重试。重复查询期间源数据可能变化，因此要重新记录核对窗口。

## 7. 限制 {#限制}

不支持目录输出、多文件切分或追加；当前任务页面不提供文件下载，也不预估完整行数、大小和剩余时间。这个文件只包含查询结果，不含完整数据库恢复所需的全部结构、权限和状态，不能当作数据库备份。

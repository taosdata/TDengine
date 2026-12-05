---
slug: /data-ingest-and-delivery/publishing-and-export/csv-export/
title: "导出 CSV"
description: "导出 CSV"
sidebar_label: CSV 导出
---

import Tabs from '@theme/Tabs';
import TabItem from '@theme/TabItem';

# 导出 CSV {#导出-csv}

CSV 导出通过安装包中的 `taosx run` 命令，将一次 SQL 查询结果写成带列名的 CSV 文本文件，文件保存在命令行主机上。重跑前要先确认已有文件，不能靠追加续传。

操作入口：在能访问源集群的 Windows 或 Linux 命令行主机执行 `taosx run`。查询通过 taosAdapter 连接，CSV 写在命令行执行主机上，由当前执行账户创建。

:::warning

CSV 文件首行为列名，后续为数据。它不保存完整数据库结构和恢复状态，也不持续追踪新写入。CSV 输出行为和 Parquet 不同：目标文件同名时会直接创建或截断，这种方式不提供覆盖保护、临时完成文件或追加保证。

:::

## 1. 准备只读查询与新路径 {#准备只读查询与新路径}

先在 taosExplorer 的“数据浏览器”或 taos CLI 中执行计划导出的 `SELECT`，核对列名、时间范围、时区和预期值。只使用已审核的只读查询；不要把从外部取得的任意 SQL 直接放入导出命令。

首次使用 `SELECT 1 AS sample_value` 验证入口，不读取业务数据。准备一个新的受控目录，确保可写且有足够空间。查询中尽量给列取唯一名称，避免下游 CSV 读取器误处理重名列。

## 2. 执行最小导出 {#执行最小导出}

<Tabs groupId="operating-system">
<TabItem value="linux" label="Linux">

在 Linux Bash 中执行：

```bash
output_dir=$(mktemp -d "${TMPDIR:-/tmp}/taosx-csv.XXXXXX") || exit 1
output_file="$output_dir/sample.csv"
taosx run -f 'taos+ws://<用户>:<编码后的密码>@<源主机>:6041?query=SELECT%201%20AS%20sample_value' -t "csv:$output_file"
export_status=$?
printf 'exit=%s output=%s\n' "$export_status" "$output_file"
if [ "$export_status" -ne 0 ]; then exit "$export_status"; fi
python3 - "$output_file" <<'PY'
import csv
import sys

with open(sys.argv[1], encoding="utf-8", newline="") as input_file:
    reader = csv.DictReader(input_file)
    assert reader.fieldnames == ["sample_value"], reader.fieldnames
    rows = list(reader)
assert rows == [{"sample_value": "1"}], rows
print(rows)
PY
```

Python 只读取生成的文件，不连接数据库，也不修改任务。预期输出一条 `sample_value=1` 的记录；如果没有安装 Python，可以用现有的标准 CSV 工具完成同样的核对。

</TabItem>
<TabItem value="windows" label="Windows">

下面的命令在 Windows PowerShell 中执行，按实际情况替换源地址和身份；安装路径不同时，修改程序路径：

```powershell
$outputDir = Join-Path $env:TEMP ('taosx-csv-' + [guid]::NewGuid().ToString('N'))
New-Item -ItemType Directory -Path $outputDir | Out-Null
$outputFile = Join-Path $outputDir 'sample.csv'
$outputDsn = 'csv:' + ($outputFile.Replace('\', '/'))
& 'C:\TDengine\taosx.exe' run -f 'taos+ws://<用户>:<编码后的密码>@<源主机>:6041?query=SELECT%201%20AS%20sample_value' -t $outputDsn
if ($LASTEXITCODE -ne 0) { throw 'CSV 导出失败 请保留错误信息' }
Get-Content -LiteralPath $outputFile -Encoding utf8
$rows = @(Import-Csv -LiteralPath $outputFile -Encoding utf8)
if ($rows.Count -ne 1 -or $rows[0].sample_value -ne '1') { throw 'CSV 内容与预期不符' }
```

预期表头为 `sample_value`，数据为一行 `1`。`Import-Csv` 按 CSV 规则解析引号和分隔符，比直接按文本行数计算记录数更可靠；字段本身可能包含换行。

</TabItem>
</Tabs>

## 3. 参数与真实业务查询 {#参数与真实业务查询}

| 项目 | 含义与注意事项 |
| --- | --- |
| 源 `taos+ws://` | 连接源 taosAdapter，示例端口为 `6041`。 |
| 源 `query` | 需要导出的 SQL，作为 DSN 参数必须做 URL 编码；不是文件路径。 |
| 目标 `csv:` 路径 | 实际运行 `taosx run` 的主机上的文件，不是源集群服务器或浏览器路径。 |
| 引号 | PowerShell、Bash 都保留整段 DSN 引号，防止 `&` 等被 shell 解释。 |
| 列名与值 | 文件包含表头，各值都转成文本；不含数据库类型、标签类别等完整模式定义。 |

替换为业务查询时，明确列、对象和左闭右开时间范围，先在 taosExplorer 的“数据浏览器”或 taos CLI 中核对，再编码 SQL。导出超级表需要保留设备或子表归属时，要在查询投影中明确包含对应的标识和需要的标签，不能假定 CSV 自动附加全部上下文。

## 4. 验收 {#验收}

按同一稳定窗口核对 CSV 记录数、主时间戳、值和设备标识；用 CSV 解析器检查逗号、引号、换行和中文，不用文件大小替代内容验收。`NULL`、二进制、时间和特殊值的文本表示要先用实际查询样本验证，不能假定导出后再导入一定无损。

## 5. 故障排查 {#故障排查}

| 症状 | 下一步 |
| --- | --- |
| 命令失败或无输出文件 | 查源认证、查询错误、目标目录权限和可用空间。 |
| 只有表头 | 在源端执行同一查询，检查范围、过滤条件和源数据是否存在。 |
| 记录数看似过多 | 用 CSV 解析器读取，避免把带换行的字段按物理行误计。 |
| 重跑后旧文件变小 | 同一路径可能已被截断，先保留现场；恢复原件要靠独立备份，重跑不能恢复。 |
| Excel 显示时间或标识异常 | 按文本导入并指定类型，避免自动转换长整数或前导零。 |

含不可信字符串的数据还要防范电子表格把内容当成公式；未经审核时，不要用启用公式的方式打开或转交文件。

其他任务、写入和运行问题见 [按症状排障](../08-operations/06-troubleshooting.md)。

## 6. 停止与重跑 {#停止与重跑}

:::warning

前台按 `Ctrl+C` 可停止，已生成的文件可能只有部分结果，不能交付。保留原件和错误，使用新的目录或文件名从头导出，再重新比较内容。不要向已有结果追加，也不要把两次结果直接拼接当作续传。

:::

## 7. 限制 {#限制}

最小常量查询用于核对导出表头和单行值，不能证明所有业务类型都能无损往返，也不表示图形界面提供对应的 CSV 发布入口。大结果集、复杂类型和下游处理要按实际查询另行验收。

---
slug: /data-ingest-and-delivery/quick-start/cli-migration/
title: "用 CLI 迁移一个时间段"
description: "用 CLI 迁移一个时间段"
sidebar_label: CLI 时间段迁移
---

import Tabs from '@theme/Tabs';
import TabItem from '@theme/TabItem';
import QueryMigrationPreparation from '../_partials/_query-migration-preparation.mdx';

# 用 CLI 迁移一个时间段 {#用-cli-迁移一个时间段}

本节的示例用 `taosx run` 将一个超级表的一分钟历史数据迁移到独立测试库，读取结束后命令退出。准备三条已知记录，其中一条位于结束边界；迁移后核对结构、两条区间内记录及未迁入的边界记录。

操作入口：在 PowerShell 或 Bash 中执行 `taosx run`；准备和验收 SQL 在相应集群的“数据浏览器”或 taos CLI 中执行。

命令运行主机需要安装 taosX，并能通过两端 taosAdapter 的 WebSocket 端口连接源、目标集群。执行身份需要源端结构和数据读取权限、目标端结构创建和写入权限，以及企业版许可。

本例不持续追踪新增记录。首次练习可在同一测试集群中使用两个不同的数据库；跨集群时，准备和查询步骤分别连接对应的源、目标。

## 1. 前置条件 {#前置条件}

先执行 `taosx --version` 和 `taosx run --help`，确认可执行文件符合手册首页注明的版本。Windows 默认安装位置为 `C:\TDengine\taosx.exe`，没有加入 PATH 时使用完整路径。

<QueryMigrationPreparation />

## 2. 最小配置与执行 {#最小配置与执行}

以下命令仅用于隔离测试：两库在同一测试集群，taosAdapter 和命令行工具在同一环境中运行，默认账户 `root` / `taosdata` 尚未改密。生产或跨主机场景要换成获准使用的身份和实际地址；密码包含 DSN 保留字符时，先做 URL 编码。源和目标身份可以不同。

<Tabs groupId="operating-system">
<TabItem value="linux" label="Linux">

在装有 taosX 的 Linux 主机上打开 Bash，执行：

```bash
taosx run -f 'taos+ws://root:taosdata@127.0.0.1:6041/taosx_demo_src?stables=meters&mode=history&start=2026-11-20T00:00:00Z&end=2026-11-20T00:01:00Z' -t 'taos+ws://root:taosdata@127.0.0.1:6041/taosx_demo_dst'
echo $?
```

</TabItem>
<TabItem value="windows" label="Windows">

在装有 taosX 的 Windows 主机上打开 PowerShell 执行；安装位置不同时调整路径：

```powershell
& 'C:\TDengine\taosx.exe' run -f 'taos+ws://root:taosdata@127.0.0.1:6041/taosx_demo_src?stables=meters&mode=history&start=2026-11-20T00:00:00Z&end=2026-11-20T00:01:00Z' -t 'taos+ws://root:taosdata@127.0.0.1:6041/taosx_demo_dst'
$LASTEXITCODE
```

</TabItem>
</Tabs>

等待命令结束，确认退出码为 0，再核对数据。`127.0.0.1` 指执行 taosX 的环境；在容器或 WSL 中，不能据此认定它就是 Windows 主机或其他数据库主机。

## 3. 本例必须明确的配置 {#本例必须明确的配置}

源 DSN 的 `stables=meters` 选择超级表，`mode=history` 明确执行历史迁移，`start` 和 `end` 使用带时区的时间。本例时间范围为左闭右开：包含 `00:00:00Z`，不包含 `00:01:00Z`。

:::warning

`taos+ws` 通过 taosAdapter 连接，本例端口为 `6041`；不要把这个地址直接换成 taosd 原生端口。DSN 外侧的引号必须保留，否则 shell 会把 `&` 当作命令分隔符或后台执行符。

:::

以上是本例使用的选项；其他选项先用 `taosx run --help` 对照实际程序确认，迁移方式的选择见 [数据传输方式选择](../01-overview/03-choose-method.md)。

## 4. 验收 {#验收}

确认命令退出码为 `0`，并检查执行输出中没有未处理的读取或写入错误，再连接源集群核对本次输入：

```sql
SELECT ts, value, site
FROM taosx_demo_src.meter_1
WHERE ts >= '2026-11-20T00:00:00Z'
  AND ts < '2026-11-20T00:01:00Z'
ORDER BY ts;
```

连接目标集群，检查完整目标表、结构和窗口边界：

```sql
SELECT ts, value, site
FROM taosx_demo_dst.meter_1
ORDER BY ts;

DESCRIBE taosx_demo_dst.meters;

SELECT COUNT(*) FROM taosx_demo_dst.meter_1
WHERE ts >= '2026-11-20T00:00:00Z'
  AND ts < '2026-11-20T00:01:00Z';

SELECT COUNT(*) FROM taosx_demo_dst.meter_1
WHERE ts = '2026-11-20T00:01:00Z';

SELECT COUNT(*) FROM taosx_demo_dst.meter_1
WHERE ts < '2026-11-20T00:00:00Z'
   OR ts >= '2026-11-20T00:01:00Z';
```

在独立空目标库完成本例后，应满足：

1. 源窗口查询与目标整表查询都返回两行：`00:00:00Z` 的值为 `10.5`，`00:00:30Z` 的值为 `11.5`，标签均为 `lab`。客户端显示时区不同时，比较同一 UTC 时刻。
2. 目标结构包含 `ts TIMESTAMP`、`value DOUBLE` 和 `site VARCHAR(16)` 标签，与源端一致。
3. 目标窗口内计数为 `2`，结束边界等值查询和窗口外查询都为 `0`；值为 `12.5` 的第三条记录未迁入。

目标已有数据时，不能把整表行数直接作为本次迁移数量，应使用已记录的迁移前基线解释结果。退出码、行数或建表成功均不能单独代替上述验收。

查不到记录时，先按 [首次接入无数据](05-no-data.md) 检查。完整迁移配置和限制见 [TDengine 查询迁移](../04-migration-and-sync/01-query-migration.md)；停止与恢复见 [重启、断点与存储转发](../08-operations/04-restart-and-recovery.md)，其他症状见 [按症状排障](../08-operations/06-troubleshooting.md)。

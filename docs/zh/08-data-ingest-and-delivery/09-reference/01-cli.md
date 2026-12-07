---
slug: /data-ingest-and-delivery/reference/cli/
title: "CLI"
description: "CLI"
sidebar_label: 命令参考
---

import Link from '@docusaurus/Link';

# CLI {#cli}

taosX CLI 提供四个公开子命令和一组全局选项，用于运行任务、启动服务、迁移权限和查看归档。全局选项要放在子命令前；命令被接受或退出码为 0 都不代表任务成功，要结合错误日志和目标数据验收。

操作入口：在运行 taosX 的 Windows 主机上使用 PowerShell，在 Linux 主机上使用 Bash。Windows 默认可执行文件为 `C:\TDengine\taosx.exe`，Linux 使用 `taosx`。

选项属于命令解析层；DSN 查询参数属于某个源或目标，不能混写。命令中所有主机、路径、账户和对象都要按实际环境替换。

后续命令示例按 Linux Bash 写法给出；多行示例使用反斜杠续行。PowerShell 不支持反斜杠续行，需合并为一行，或用反引号续行，并按安装位置调用 `taosx`。

## 1. 查看版本与在线帮助信息 {#查看版本与在线帮助信息}

这些命令只读取版本和帮助，不启动任务或服务。

```text
taosx --version
taosx --help
taosx run --help
taosx serve --help
taosx privileges --help
taosx archive --help
taosx help run
```

`--help` 比 `-h` 展示更完整的帮助。先确认正在使用的程序版本；不要把其他版本新增的选项直接用于当前安装的程序。Bash 使用命令后的 `$?`、PowerShell 使用 `$LASTEXITCODE` 检查原生程序退出结果，同时记录错误输出。退出码为 0 仍需按任务指南核对业务结果。

`help` 是帮助入口，`taosx help run` 用于查看 `run` 的帮助，不会启动接入任务；其他子命令也可使用同一形式。命令帮助中的 `<FILES>` 与下文的 `INPUT_FILE` 都指需要替换的归档输入路径，并不要求文件名照用这些文字。

例如，Parquet 导入漏掉模型必需的时间列时，可能出现处理错误和下游失败确认，但命令仍返回 0。自动化验收要同时检查错误日志和目标窗口内的数据，不能只以退出码判成功；具体示例见 [Parquet 故障排查](../03-data-ingestion/07-files/03-parquet.md#故障排查)。

<Link id="cli-run" />

## 2. run {#run}

`run` 以命令行模式执行一个数据任务，按源和目标 DSN 读取、处理并写入，命令退出后任务结束。

```text
taosx [全局选项] run --from FROM_DSN --to TO_DSN [--parser PARSER] [--transform ACTION ...]
```

| 选项 | 类型及必填性 | 作用 |
| --- | --- | --- |
| `-f`、`--from` | DSN，必填 | 源；查询参数按源类型解释 |
| `-t`、`--to` | DSN，必填 | 目标；文件目标写在执行主机上 |
| `-p`、`--parser` | 解析定义，可选 | 按 [解析（JSON、Regex、UDT）](../03-data-ingestion/03-processing-and-modeling/02-parsing.md) 使用 JSON 或 `@文件`，并非所有结构化迁移路径都会用到 |
| `-T`、`--transform` | 转换动作，可重复 | 重命名、加标签等动作见 [对象选择与重命名](../04-migration-and-sync/03-object-selection-and-renaming.md)；不能直接填入任意的 UI 转换 JSON |

最小参数组合为 `-f/-t`。可运行的限定迁移示例和时间边界见 [用 CLI 迁移一个时间段](../02-quick-start/04-cli-migration.md)，备份恢复见运维指南的 [数据备份和恢复](../../12-operations-and-tooling/02-operations/10-backup.md)。`taosx run` 任务在当前进程运行，命令启动后不会自动注册为 Explorer 的后台管理任务。

解析文件、表清单、证书和输出目录要结合执行主机和服务身份核对。路径含空格时使用 shell 引号；DSN 内的 `&`、`?` 和特殊凭据另按 [DSN 与连接器参数](03-dsn-and-parameters.md) 处理。

常用示例：

1. 迁移一个库中指定超级表的历史数据：

```bash
taosx -v run \
  -f 'taos://USER:PASSWORD@source-host:6030/source_db?stables=meters&mode=history&start=2026-01-01T00:00:00Z&end=2026-01-02T00:00:00Z' \
  -t 'taos://USER:PASSWORD@target-host:6030/target_db'
```

2. 用解析文件把 CSV 导入目标库：

```bash
taosx -v run \
  -f 'csv:/data/meters.csv' \
  --parser '@./meters.json' \
  -t 'taos://USER:PASSWORD@target-host:6030/csv_db'
```

3. 把查询结果导出为 Parquet 文件：

```bash
taosx run \
  -f 'taos://USER:PASSWORD@source-host:6030/source_db?query=select tbname,* from meters' \
  -t 'parquet:/data/export/meters.parquet'
```

首次执行使用隔离测试目标，确认写入范围后再用于生产。

更多典型场景：

4. 先在执行主机创建独立备份目录并授予执行账户写权限，再只备份 `d0`、`d1` 两张子表的一天历史数据：

```bash
taosx -v run \
  -f 'taos://USER:PASSWORD@source-host:6030/source_db?tables=d0,d1&start=2026-01-01T00:00:00Z&end=2026-01-02T00:00:00Z' \
  -t 'local:/data/taosx-backup/table-set'
```

历史窗口为左闭右开，包含 1 月 1 日零点，不包含 1 月 2 日零点。备份结束后要检查目录内容和表清单；命令返回 0 不能代替备份完整性验收。

5. 把已核验的完整备份目录放到 `/data/taosx-restore/table-set`，恢复到独立目标库：

```bash
taosx -v run \
  -f 'local:/data/taosx-restore/table-set?watch=false' \
  -t 'taos://USER:PASSWORD@target-host:6030/restore_db'
```

识别为按表备份后，这条恢复分支会一次性读取完整目录；示例不使用 `from`、`to`，`watch=false` 也不用于缩小范围或控制监听；这两个时间参数用于任务级增量链的恢复，不在这条分支中筛选业务数据。不要删掉目录中的元数据文件，也不要把尚在写入的目录直接用于恢复；恢复后按表核对行数、时间边界和失败清单。完整前置条件见运维指南的 [数据备份和恢复](../../12-operations-and-tooling/02-operations/10-backup.md)。

6. 迁移 `meters` 超级表时，给目标子表名统一加 `_2` 后缀，避免与目标已有子表重名：

```bash
taosx -v run \
  -f 'taos://USER:PASSWORD@source-host:6030/source_db?stables=meters&mode=history&start=2026-01-01T00:00:00Z&end=2026-01-02T00:00:00Z' \
  -t 'taos://USER:PASSWORD@target-host:6030/renamed_db' \
  -T 'rename-child-table:suffix:_2'
```

这里只修改子表名，不会给超级表名加后缀。先检查转换后的名称是否冲突，再到目标库核对实际子表和数据；其他重命名方式见 [对象选择与重命名](../04-migration-and-sync/03-object-selection-and-renaming.md)。

### 2.1 `--task-id` 断点续传（未验证） {#--task-id-断点续传未验证}

旧资料中有一种独立运行 `taosx run` 的断点续传写法，试验思路是用相同的 `--task-id` 复用任务状态。当前版本保留了这个隐藏参数，但该路径尚未完成端到端验证，不能作为生产环境的断点续传承诺。只允许在隔离目标上试验：

```bash
taosx run \
  -f 'taos://USER:PASSWORD@source-host:6030/source_db?stables=meters&mode=history&start=2026-01-01T00:00:00Z&end=2026-01-02T00:00:00Z' \
  -t 'taos://USER:PASSWORD@target-host:6030/resume_demo' \
  --task-id=1001
```

:::warning

`1001` 是隔离试验标识，不要与其他任务共用。先记录源窗口内各表的行数，在写入中途停止，再在同一台执行主机上，使用相同的数据目录、源和目标配置及任务标识重跑；最后按表核对行数、时间边界以及重复、缺失记录。参数被接受只说明命令可以解析，不代表一定保存并恢复了读取位置。任何一项无法确认时，改用明确时间窗口补录，不要直接用于生产。

:::

<Link id="cli-serve" />

## 3. serve {#serve}

`serve` 以服务模式启动 taosX 进程，读取配置文件，并按本节选项设置监听地址、TLS 和请求超时等运行参数。

```text
taosx [全局选项] serve [服务选项]
```

生产服务沿用原有服务管理方式启动，已有服务运行时不要再执行本例。前台隔离检查可使用 `taosx -c /path/to/taosx.toml serve`，但要先确认启动、地址和目录已获批准，避免与现有实例冲突。

| 选项 | 值 | 作用及边界 |
| --- | --- | --- |
| `-l`、`--listen` | `地址:端口` | HTTP API 监听，默认 `0.0.0.0:6050`，限制可访问来源 |
| `-g`、`--grpc` | `地址:端口` | gRPC 监听，默认 `0.0.0.0:6055`；不是对外发布 URL |
| `--ssl-cert`、`--ssl-key`、`--ssl-ca` | 文件路径 | HTTP TLS 证书、私钥和 CA；按一组准备 |
| `--grpc-ssl-cert`、`--grpc-ssl-key`、`--grpc-ssl-ca` | 文件路径 | gRPC 独立 TLS 配置；未指定独立证书时可复用 HTTP 配置 |
| `--request-timeout` | 整数秒，默认 30 | 对需要此超时设置的接口生效，不是全部任务的数据处理超时 |
| `--do-not-resume` | `true` 或 `false` | 接受此参数，但服务任务恢复不受它控制；不能依靠它禁止自动恢复。维护前按任务指南停止任务并核对状态 |
| `-D`、`--database-url` | 字符串 | 兼容入口；任务元数据采用 TSDB，不按旧 SQLite 示例新建任务库或据此迁移旧任务 |
| `--repeat-interval` | 无符号整数秒 | 服务任务触发相关的高级入口，不作为备份调度或连接器采集周期的通用设置，常规运维使用任务自身的配置 |

TLS、注册地址、代理端点和 Explorer 后端地址的区别见 [部署与安全](../07-deployment-and-security/index.md)。`RESTART XNODE` 并不意味着会重启此进程。

常用示例：

1. 用指定配置文件在前台启动，便于隔离检查：

```bash
taosx -c /path/to/taosx.toml serve
```

2. 只监听本机回环地址，并提高日志详细程度：

```bash
taosx -v serve -l 127.0.0.1:6050 -g 127.0.0.1:6055
```

3. 为 HTTP 配置 TLS，并让 gRPC 复用同一组材料：

```bash
taosx serve \
  --ssl-cert /path/to/server.crt \
  --ssl-key /path/to/server.key \
  --ssl-ca /path/to/ca.crt
```

<Link id="cli-privileges" />

## 4. privileges {#privileges}

`privileges` 在源集群和目标集群之间迁移用户、权限和白名单，也可以先导出为文件，再从文件导入。

只接受以下三种输入输出组合：

```text
taosx privileges -f SOURCE_DSN -t TARGET_DSN [范围选项]
taosx privileges -f SOURCE_DSN -o EXPORT_FILE [范围选项]
taosx privileges -i EXPORT_FILE -t TARGET_DSN [范围选项]
```

| 选项 | 含义 |
| --- | --- |
| `-f`、`--from` | 源集群端点 DSN，与 `-i` 二选一 |
| `-i`、`--input` | 现有身份导出文件路径，不是源 DSN |
| `-t`、`--to` | 目标集群端点 DSN，与 `-o` 二选一 |
| `-o`、`--output` | 导出文件路径，不是恢复目录 |
| `-u`、`--users` | 用户身份材料，含对应的密码材料，不含未选中的白名单 |
| `-p`、`--privileges` | 权限范围；与 `run -p` 的解析含义不同 |
| `-w`、`--whitelist` | 用户白名单；需与用户范围一起迁移才有对应用户材料 |

:::warning

未选择范围标志时默认包含用户、权限、白名单；指定部分标志后按选定范围执行。输出包含敏感材料，只在获准的受控文件中保存；导入会改变目标身份权限，先按 [身份、权限与最小权限](../07-deployment-and-security/05-identity-and-privileges.md) 核对源和目标集群的版本及冲突。

:::

常用示例：

1. 从源集群直接迁移到目标集群：

```bash
taosx privileges \
  -f 'taos://USER:PASSWORD@source-host:6030' \
  -t 'taos+ws://USER:PASSWORD@target-host:6041'
```

2. 只导出用户和权限到 JSON 文件：

```bash
taosx privileges \
  -f 'taos://USER:PASSWORD@source-host:6030' \
  -o './identity-export.json' --users --privileges
```

3. 从 JSON 文件导入目标集群：

```bash
taosx privileges \
  -i './identity-export.json' \
  -t 'taos://USER:PASSWORD@target-host:6030' \
  --users --privileges
```

示例仅说明参数组合，需替换为真实 DSN 并事先批准导出；导出文件不包含业务表数据，也不代表所有 RBAC 角色模型都已完整迁移。

<Link id="cli-archive" />

## 5. archive {#archive}

`archive` 读取异常归档或待写缓存文件，打印摘要和样本，或把可读帧拆成标准 Parquet。

```text
taosx archive INPUT_FILE [INPUT_FILE ...] [--limit N] [-o OUTPUT_DIR]
```

| 参数 | 类型及默认 | 含义 |
| --- | --- | --- |
| `INPUT_FILE` | 一个或多个现有文件，必填 | 异常归档或待写缓存的受控副本；不是数据库备份 |
| `--limit` | 非负整数，默认 20 | 每个输入文件最多显示的样本行数；0 只显示摘要，仍需读取文件 |
| `-o`、`--output` | 可选目录 | 将所有可提取片段输出为标准 Parquet；不受样本显示行数限制 |

常用示例：

1. 查看一个归档文件的摘要和前 20 行样本：

```bash
taosx archive '/data/taosx-inspect/tasks-123-archive'
```

2. 只打印摘要，并同时检查多个文件：

```bash
taosx archive --limit 0 \
  '/data/taosx-inspect/tasks-123-archive' \
  '/data/taosx-inspect/tasks-123-cache'
```

3. 把可读帧拆分为标准 Parquet，供外部工具分析：

```bash
taosx archive \
  -o '/data/taosx-inspect/frames' \
  '/data/taosx-inspect/tasks-123-archive'
```

示例中的路径要换成执行主机上的受控副本；多个输入与 `-o` 同用时，每个输入的内容会提取到各自子目录；不要给 `-o` 传两个输出目录。使用新建的空输出目录，避免混入上次结果；检查提取文件、警告和退出结果。该命令不向数据库恢复数据，损坏文件的可读片段也不是完整性保证。Windows/Linux 的完整操作见 [异常归档查看](../08-operations/03-logs-and-performance.md#查看异常归档)。

<Link id="cli-global" />

## 6. 全局选项 {#全局选项}

全局选项作用于本进程及其启动的任务，不改变已运行的服务实例。命令位置会影响解析，下表选项统一放在子命令前，例如 `taosx -c /etc/taos/taosx.toml --monitor-fqdn keeper-host run ...`。并非每项都能放在子命令后；以对应位置的帮助为准。

`--log.path`、`--log.level`、`--log.compress`、`--log.rotationCount`、`--log.keepDays`、`--log.rotationSize`、`--log.reservedDiskSize`、`--log.watching` 和 `--monitor-fqdn` 只在主命令层声明，放在 `run`、`serve` 等子命令之后可能报未知选项。`--version` 也在主命令层使用。不要改成 TOML 拼写、添加任意前缀或写进 DSN 来绕过命令位置错误。

| 选项 | 作用 |
| --- | --- |
| `-c`、`--config` | 本进程 TOML 文件，不自动改变已运行系统服务 |
| `-v`、`--verbose`；`-q`、`--quiet` | 可重复，增加或减少日志详细程度 |
| `--tracing-events` | 帮助默认 `none`；接受此参数，但跟踪事件输出不受它控制，不依靠它开启排障日志 |
| `--plugins-home`、`--data-dir`、`--instance-id` | 插件、数据目录和同主机实例标识 |
| `--logs-home`、`--log-keep-days` | 兼容日志目录和保留入口；优先使用统一的 `log` 配置 |
| `--log.path`、`--log.level` | 日志路径与级别 |
| `--log.compress` | 日志轮转压缩开关，接受可选布尔值 |
| `--log.rotationCount`、`--log.keepDays` | 日志轮转数量及保留天数 |
| `--log.rotationSize`、`--log.reservedDiskSize` | 轮转大小及磁盘保留阈值，带单位字符串 |
| `--log.watching` | 监听模块日志配置变化，不表示所有配置支持热加载 |
| `-d`、`--debug` | 接受此开关，但不能据此增加日志位置或调整日志级别；位置显示取决于程序构建，日志级别使用 `log.level` 配置 |
| `--no-log-to-files` | 将此次进程的日志改为标准错误输出，注意对日志收集的影响 |
| `--no-async-log` | 接受此开关，但异步日志写入不受它控制；不能据此保证退出前日志已全部写出 |
| `-j`、`--jobs` | 默认运行时线程数，0 自动计算；不是表数、任务数或连接器读取并发 |
| `--otel` | OpenTelemetry 开关，还受发行包构建能力及部署条件限制，不是 taosKeeper 上报开关 |
| `--monitor-fqdn`、`--monitor-port`、`--monitor-interval` | taosKeeper 主机、端口和秒间隔；默认端口 6043、间隔 10，命令行间隔选项接受 1—10 的整数，未配置主机时不启用上报 |
| `--backup.autoCreateDir` | 是否创建用户指定备份目录，默认 false，不控制备份调度 |
| `--resource.enabled` | 资源控制总开关；无资源配置段时不启用，存在时默认启用 |
| `--resource.maxWriteMBps` | 数据写出预算，1 MB 为 1048576 字节，0 不限 |
| `--resource.maxMemoryMB` | 主进程加连接器子进程的软 RSS 预算，单位 MiB；0 在 Linux 尝试采用进程 cgroup 限制，否则不启用该内存预算 |
| `--resource.maxPauseSecs` | 资源暂停最大秒数，默认 10，0 使用默认值；到时允许恢复，不是硬内存保证 |
| `--resource.cgroupPath` | Linux 高级资源路径覆盖，不在 Windows 使用 |
| `--resource.maxCpuPercent`、`--resource.cpuResumePercent` | 按全部 CPU 总能力计的高水位和恢复水位；上限 0 不限，恢复值 0 使用高水位的 80% |
| `--resource.maxCpuCores` | 各运行时工作线程池上限，不是整个进程 CPU 使用率或全部线程数上限 |
| `--resource.cpuPriority` | Linux 降优先级 nice 值 1–19，0 不调整 |
| `-h`、`--help`；`-V`、`--version` | 查看帮助和版本，版本选项放在主命令层 |

配置键、环境变量和优先级见 [配置文件](02-configuration.md)，资源的单位、平台和验收见 [调优与资源控制](../08-operations/05-tuning-and-resources.md)。源 DSN 的 `workers`、`batch_size` 等属于对应连接器，不能由 `--jobs` 或任意全局选项替代。

### 6.1 布尔选项与取值方式 {#布尔选项与取值方式}

布尔选项不一定能单独使用，先按帮助中的 `<值>` 或 `[<值>]` 判断是否带值。`<值>` 表示必须紧跟一个值，`[<值>]` 表示值可省略；需要明确设置时优先写 `--选项=值`，避免把后面的子命令误当成选项值。

| 类型与例子 | 正确判读 |
| --- | --- |
| `--resource.enabled=true`、`serve --do-not-resume=false` | 必须提供 `true` 或 `false`，不能只写选项名。 |
| `--backup.autoCreateDir=true`、`--backup.autoCreateDir=false` | 值可省略；只写选项表示 true，不写选项则不覆盖原配置，不能据此认定当前值一定为 false。 |
| `--log.compress=true`、`--log.compress=false` | 值可省略；只写选项表示启用压缩，不写则保留配置合并后的结果。 |
| `--log.watching`、`--debug`、`--no-log-to-files`、`--no-async-log`、`--otel` | 无值开关，后面不要追加 `false` 来表示关闭；要检查对应配置和环境变量。 |
| `-vv`、`-qq` | 重复增加或减少日志详细程度，不是带整数值的并发或重试选项。 |

以上仅为语法示意，不要照此在已有服务运行时另起新实例。参数被接受，不代表它能实现名称暗示的效果；`--debug`、`--tracing-events`、`--no-async-log` 和 `--do-not-resume` 的限制见上表。压缩选项显式使用 `true` 或 `false`；对该选项的其他字符串不一定报错，误拼可能启用压缩，不能以命令被接受判断取值正确。`--no-log-to-file` 是 `--no-log-to-files` 的兼容别名，新命令统一使用后者。配置变更后的实际日志、预算或恢复行为仍按对应操作指南验收。

<Link id="cli-positionals" />

## 7. 帮助中的位置参数 {#帮助中的位置参数}

主命令帮助还显示以下三个位置参数；它们不带 `--`，按出现顺序解析，没有同名的 `--telemetry.server` 或 `--max-activities-per-entity` 选项。不建议在常规接入命令中追加数字或主机名来尝试配置。

| 位置参数 | 类型及缺省处理 | 用途与限制 |
| --- | --- | --- |
| `MAX_ACTIVITIES_PER_ENTITY` | 非负整数；服务启动时未设使用 100 | 保留的活动数量入口；服务控制器未使用该值限制活动记录。不能据此承诺只保存多少条日志、设置保留天数或限制任务数。 |
| `telemetry.server` | 主机名；帮助缺省为 `telemetry.taosdata.com` | 实例与版本信息上报的目标，与 taosKeeper 监控地址和 OpenTelemetry 不同。服务启动路径会尝试向该主机的 `/report` 发送 HTTP 请求，实际发送还取决于数据目录中的实例标识文件状态。不是按业务消息逐条上报或定期指标上报的配置。 |
| `telemetry.port` | 16 位无符号端口；帮助缺省为 80 | 上述实例信息上报的目标端口；改为 443 不会自动把协议改为 HTTPS，也不会改变 taosX 监听或 taosKeeper 端口。 |

实例上报包含实例标识、taosX 版本、构建信息和提交标识；不要把这个行为当成 `--monitor-fqdn` 或 `--otel` 的生效结果，也不能把已有实例标识文件当成上报成功的证明。受限网络中先由运维与安全负责人确认出口策略和发行包的上报管理方式；不要删除数据目录或实例文件来反复触发请求，也不要靠关闭 TLS 校验来解决不同用途的连接问题。

---
slug: /data-ingest-and-delivery/reference/configuration/
title: "配置文件"
description: "配置文件"
sidebar_label: 配置参考
---

import Link from '@docusaurus/Link';

# 配置文件 {#配置文件}

taosX 的配置按进程分散在命令行、环境变量和 TOML 文件中，同一设置可能被多层覆盖。改完不生效时，先查实际启动的是哪个进程、读的是哪份文件；日志和监控的合并各有例外。

操作入口：组件实际运行主机上的配置文件、服务启动参数和进程环境。

先判断设置作用于哪个进程，再修改对应入口。任务参数不是所有进程共享的 TOML 配置；修改终端中的环境变量也不会影响已经运行的系统服务。

## 1. 文件归属 {#文件归属}

| 进程 | Linux 默认文件 | Windows 默认文件 | 负责范围 |
| --- | --- | --- | --- |
| taosX | `/etc/taos/taosx.toml` | `C:\TDengine\cfg\taosx.toml` | 监听、插件、数据和日志路径、监控、备份目录策略及资源预算 |
| taosX-Agent | `/etc/taos/agent.toml` | `C:\TDengine\cfg\agent.toml` | 代理端点、Token、代理缓存及资源预算 |
| taosExplorer | `/etc/taos/explorer.toml` | `C:\TDengine\cfg\explorer.toml` | Web 入口及连接后端；不代替 taosX 监听配置 |
| taosd | `/etc/taos/taos.cfg` | `C:\TDengine\cfg\taos.cfg` | 数据库、管理和对应的安全参数 |
| taosKeeper | `/etc/taos/taoskeeper.toml` | `C:\TDengine\cfg\taoskeeper.toml` | 接收上报、监控目标集群和库名 |

使用自定义安装路径、容器挂载或 `-c/--config` 时，以服务实际启动设置为准。TOML 中 Windows 路径使用单引号字面量，或在双引号字符串中转义反斜线，不能把 `C:\TDengine` 直接作为未转义的双引号字符串照抄。

## 2. taosX 的覆盖顺序 {#taosx-的覆盖顺序}

:::note

一般按显式命令行、对应进程环境、TOML、程序默认值的顺序确定同一设置，但日志和监控合并存在下列例外。仅比较同一参数的映射，不把不同兼容键或不同进程的设置当作同一层；优先使用 `[log]`，不要混用旧日志键。

:::

日志合并有例外：在 TOML 配置 `log.loggers` 模块规则后，再显式使用 `--log.level`、`--log.path` 等命令行日志参数，可能使模块规则不再保留，不能理解为只覆盖命令行指定的字段。需要模块级日志时，把日志设置统一放进 TOML，避免再用命令行日志参数覆盖；变更后按 [日志与性能](../08-operations/03-logs-and-performance.md) 检查实际输出，而不只检查文件内容。

监控配置同样是例外，不能根据上述通用顺序认定命令行始终覆盖文件配置：解析完命令行后，还会用分层配置中的监控值再合并。此时，已设置的 `fqdn`、非零 `port`、1—10 范围内的 `interval` 会覆盖先前结果。建议把三项监控设置统一放在一个入口，清理其他入口的冲突值，并在启动日志的 `global config` 中核对 `monitor.fqdn`、`monitor.port`、`monitor.interval`。不启用上报时，要确保各入口都没有设置 `fqdn`，不能用空字符串代替未设置。

在 Linux 上，授权账户可执行 `systemctl cat taosx`、`systemctl show taosx -p ExecStart -p Environment`，查看服务实际启动参数和环境；在 Windows 上，查看服务属性及其实际配置来源。输出可能包含机密信息，外发前要脱敏。不要假设当前 PowerShell/Bash 的环境就是服务环境。

## 3. 常用配置与环境映射 {#常用配置与环境映射}

:::note

下表用于确认主要运维入口；命令行的完整语法见 [CLI](01-cli.md)，组件背景见 [taosX 参考](../../12-operations-and-tooling/03-components/06-taosx.md)。程序默认值与安装模板中已写入的值不同：模板显式写入的值会覆盖程序默认，例如 `monitor.fqdn`。不要把模板的注释项当作已经生效的配置。

:::

### 3.1 路径与进程 {#路径与进程}

<Link id="global-config" />

| TOML 键 | 对应环境变量或命令行选项 | 默认或使用条件 |
| --- | --- | --- |
| `plugins_home` | `PLUGINS_HOME`；`--plugins-home` | 采集进程能读取的插件根目录；检查实际安装和兼容旧目录 |
| `data_dir` | `TAOSX_DATA_DIR`；`--data-dir` | Linux 通常 `/var/lib/taos/taosx`，Windows `C:\TDengine\data\taosx`；包含需保全的状态 |
| `instanceId` | `INSTANCE_ID`；`--instance-id` | 同一主机内实例标识唯一，默认 16，不是 Xnode ID |
| `jobs` | `--jobs` | 默认 0 自动计算；与下文三项服务线程配置分别生效 |
| `otel` | `ENABLE_OTEL`；`--otel` | 默认不启用；依赖发行包是否包含 OpenTelemetry 支持，不能代替 taosKeeper 上报 |

`logs_home`（`LOGS_HOME`、`--logs-home`）、`log_level`（`LOG_LEVEL`）和 `log_keep_days`（`LOG_KEEP_DAYS`、`--log-keep-days`）是兼容入口。新配置分别使用 `log.path`、`log.level`、`log.keepDays`，不要两处同时设置再依赖覆盖顺序。临时排障的 `-v/-q` 等命令行参数见命令行参考。

`--no-log-to-files` 属于命令行日志控制，不能把它当作同名 TOML 设置；它改向标准错误输出，需另行配置服务输出收集。程序接受 `--debug`、`--no-async-log`，但不能据此承诺增加日志位置、调整日志级别或关闭异步写入，限制见命令行参考。

### 3.2 服务监听与线程 {#服务监听与线程}

<Link id="serve-config" />

| TOML 键 | 对应环境变量或命令行选项 | 默认或使用条件 |
| --- | --- | --- |
| `serve.listen` | `LISTEN`；`serve --listen` | 默认 IPv4 全接口端口 6050；支持 IPv6 绑定时还监听 `[::]:6050` |
| `serve.grpc` | `TAOSX_GRPC`；`serve --grpc` | 默认 IPv4 全接口端口 6055；支持 IPv6 绑定时还监听 `[::]:6055` |
| `serve.ssl_cert`、`serve.ssl_key`、`serve.ssl_ca` | `serve --ssl-cert`、`--ssl-key`、`--ssl-ca` | 默认不启用 TLS，成组准备 |
| `serve.grpc_ssl_cert`、`serve.grpc_ssl_key`、`serve.grpc_ssl_ca` | `GRPC_SSL_CERT`、`GRPC_SSL_KEY`、`GRPC_SSL_CA`；对应 `serve --grpc-ssl-*` | 独立配置 gRPC TLS，证书可回退复用 HTTP 配置 |
| `serve.request_timeout` | `TAOSX_REQUEST_TIMEOUT`；`serve --request-timeout` | 默认 30 秒，仅对需要此设置的接口生效 |
| `serve.xnode_dsn_private_key_file` | TOML 入口，无同名公开命令行选项 | 默认空；Linux 与 Windows 企业版 DSN 保护私钥路径，要协调其他组件 |
| `serve.rest_api_threads` | TOML 配置 | REST 服务线程数；未指定或为 0 时自动计算 |
| `serve.grpc_threads` | TOML 配置 | gRPC 服务线程数；未指定或为 0 时自动计算 |
| `serve.scheduler_threads` | TOML 配置 | 任务调度服务线程数；未指定或为 0 时自动计算 |

监听地址可用英文逗号分隔，同一字段中的各地址必须使用相同的非零端口；IPv6 使用 `[地址]:端口`。默认可能双栈监听，防火墙也需核对 IPv6；要限制接口暴露范围，应显式配置允许的地址。监听地址不是提供给其他主机访问的地址，不能向代理提供 `0.0.0.0` 或 `[::]` 作为目标。

`jobs` 和三项服务线程配置的自动值都是可用并行度的两倍，至少 8；显式指定 1—7 也先提升为 8。启用资源预算且 `resource.maxCpuCores` 为正数时，再分别应用该上限，因此最终也可能少于 8。这些设置不是连接器并发数、进程总线程数上限或硬 CPU 配额。修改后在维护窗口内重启对应 taosX 服务，再从启动配置摘要核对生效值；调优步骤见 [调优与资源控制](../08-operations/05-tuning-and-resources.md)。

### 3.3 监控与日志 {#监控与日志}

<Link id="monitor-log-config" />

| TOML 键 | 对应环境变量或命令行选项 | 默认或使用条件 |
| --- | --- | --- |
| `monitor.fqdn` | `MONITOR_FQDN`；主命令 `--monitor-fqdn` | 未设置时不上报；`localhost` 仅在 Keeper 与上报进程同环境时可用 |
| `monitor.port` | `MONITOR_PORT`；`--monitor-port` | 默认 6043 |
| `monitor.interval` | `MONITOR_INTERVAL`；`--monitor-interval` | 秒，默认 10；命令行选项校验为 1—10 的整数，不据此推断所有配置入口有相同校验 |
| `log.path`、`log.level` | `LOG_PATH`、`LOG_LEVEL`；`--log.path`、`--log.level` | 默认路径为 Linux `/var/log/taos` 或 Windows `C:\TDengine\log`，默认 info；仍需核对服务实际设置 |
| `log.compress` | `LOG_COMPRESS`；`--log.compress` | 默认 false，控制轮转日志是否压缩 |
| `log.rotationCount`、`log.keepDays` | `LOG_ROTATION_COUNT`、`LOG_KEEP_DAYS`；`--log.rotationCount`、`--log.keepDays` | taosX 程序默认分别为 3 个和 3 天；不将 taosX-Agent 的默认值套用于 taosX |
| `log.rotationSize`、`log.reservedDiskSize` | `LOG_ROTATION_SIZE`、`LOG_RESERVED_DISK_SIZE` | 默认各 1GB；分别用于轮转和低磁盘时日志降级 |
| `log.watching`、`log.loggers` | `LOG_WATCHING` 对应监听开关；模块规则在配置文件设置 | 默认监听开启；仅重载全局日志级别和模块过滤规则，不是全部 TOML 热加载；命令行辅助入口见命令行参考 |

### 3.4 备份目录 {#备份目录}

<Link id="backup-config" />

| TOML 键 | 对应环境变量或命令行选项 | 默认或使用条件 |
| --- | --- | --- |
| `backup.autoCreateDir` | `TAOSX_BACKUP_AUTO_CREATE_DIR`；`--backup.autoCreateDir` | 默认 false；只控制用户指定备份目录的自动创建 |

### 3.5 临时调整日志级别 {#临时调整日志级别}

<Link id="log-reload" />

1. 在 taosX 服务所在主机确认实际配置文件和日志位置，保存旧文件并约定诊断时长。需要日志重载时，保持 `log.watching = true`；文件应已在启动时存在，不要把配置放在文件系统根目录。
2. 在已有 `[log]` 段修改 `level`，需要时在 `[log.loggers]` 设置模块规则，不要追加第二个同名段。例如全局保持 `level = "info"`，仅将已确认需要排障的模块设为 `"debug"`。模块名从日志或支持人员的建议中取得，不要为所有模块长期打开 trace。
3. 保存后查找 `received config file change event` 和 `reload tracing filter successfully`，并核对对应模块的实际日志。文件监听依赖修改事件，并非所有编辑器的原子替换保存都能触发；没有生效证据时，不要以文件已保存判断成功，按维护计划安排重启。
4. 诊断结束恢复原全局级别和模块规则，复查日志和磁盘使用。如果过滤规则本身屏蔽 info，成功提示可能不可见，要以实际过滤结果和错误日志共同判断。

重载会重新读取文件中的 `log.level` 和 `log.loggers`；省略全局级别时使用 info，不重新合并启动时的 `--log.level`、`LOG_LEVEL` 或 `-v/-q` 调整。进程已有的 `RUST_LOG` 过滤指令仍可能影响结果，因此不建议混用多个过滤入口。路径、轮转、保留天数、监听地址、线程和资源预算不随这次重载更新。完整日志定位和压缩日志检索见 [日志与性能](../08-operations/03-logs-and-performance.md)。

### 3.6 遥测目的地址 {#遥测目的地址}

<Link id="telemetry-config" />

| TOML 键 | 类型与默认值 | 使用边界 |
| --- | --- | --- |
| `telemetry.enabled` | 布尔值，`false` | 设为 `true` 才启用服务启动时的实例遥测 |
| `telemetry.server` | 字符串，`telemetry.taosdata.com` | 服务模式遥测报告的目的主机，不是 taosKeeper 或 Grafana 地址 |
| `telemetry.port` | 16 位无符号整数，80 | 遥测 HTTP 目的端口，TOML 中使用整数，不照抄带引号的端口字符串 |

安装包默认关闭实例遥测。省略 `[telemetry]` 段或 `enabled` 时也关闭，包括升级时保留的旧配置。关闭时，taosX 不读写遥测用的 `instance.*` 文件，也不发送遥测请求。已获授权且需要继续上报的部署，应在正在使用的 `taosx.toml` 的 `[telemetry]` 段中设置 `enabled = true`，并重启 taosX。

如果回退到仅凭 `[telemetry]` 段是否存在来决定上报的旧版本，需要移除整个段才能关闭遥测。实例遥测独立于 taosKeeper 监控和 OpenTelemetry，也不改变源、目标连接。

### 3.7 目标表元数据缓存 {#目标表元数据缓存}

此项用于支持该能力的 taosX 交付，已在 [v3.4.4.2 配置参数变更](../../17-release-history/01-notes/3.4.4.2.md#63-配置参数变更) 中记录；旧版本是否包含该项能力须按实际交付版本确认。

| 环境变量 | 类型与默认 | 生效范围与限制 |
| --- | --- | --- |
| `TAOSX_TABLE_NAME_EXISTS_CACHE_TTL_SECS` | 无符号整数秒，默认 `0`；空值、负数、带单位或其他非法值告警并回退为 `0` | 控制每次任务运行的目标表元数据缓存。`0` 不跨批次保留查询结果；正整数会缓存查询成功得到的表类型、所属超级表及表不存在的结果，从查询完成时计时，缓存命中不延长有效期。查询失败或表身份冲突的结果不缓存。 |

变量名区分大小写，配置在实际执行目标写入的 taosX 进程环境中，不写成 TOML 键或任务 DSN 参数；修改后按维护计划重启该进程。任务重启会清空该缓存，同次运行中的 IPC 重连沿用缓存。本地建表和缺表写入错误会使相关缓存失效；其他客户端修改表结构或创建表后，可能要等缓存到期才能被任务观察到。调大 TTL 前评估这段延迟，并核对目标结构、写入错误和同窗口数据。

## 4. Oracle 源进程环境 {#oracle-源进程环境}

Oracle 的连接池 `min_connections`、`max_connections`、`connection_timeout` 优先使用源 DSN 的显式值，否则依次读取实际源进程的对应环境变量并回退到默认值。变量名、默认和“连接超时”的实际空闲回收含义见 [Oracle 读取参数](03-dsn-and-parameters.md#oracle-read-options)，不把它们当成所有连接器的 TOML 配置。

| 环境变量 | 类型与默认 | 生效范围与限制 |
| --- | --- | --- |
| `TAOSX_ORACLE_READ_CALL_TIMEOUT` | 正整数秒；可用范围 1—4294967。未设置、0、空值或无法解析为 64 位无符号整数时不主动设置调用超时 | 正式读取时，用于设置 Oracle 客户端单次数据库往返的超时，不是完整 SQL、整轮任务、建立连接或样例请求的超时。需要 Oracle Client 18.1 或更高版本；能解析但超过 4294967 秒的值在客户端设置时失败，不回退成不限时。 |

例如 `60` 表示每次数据库往返最多 60 秒；`60s`、`5m` 不是本变量的合法整数格式。一次 SQL 可能包含多次往返，即使总时长超过 60 秒，也不一定触发该超时；客户端清理还可能额外耗时。参数应由 DBA 根据实际负载确定，不能用极小值代替索引、执行计划和读取窗口治理。

将变量配置在实际 Oracle 读取进程的启动环境中，保留旧配置并按维护流程使新环境生效；在另一个终端临时设置不会改变现有服务。变更后检查源读取错误、窗口进度和目标同窗口数据，不要以进程仍在运行或没有超时日志代替验收。该变量不计入源 DSN 的 13 个查询键。

## 5. KingHistorian SDK 环境 {#kinghistorian-sdk-环境}

此项只适用于 Windows 上实际执行采集的 taosX 或 taosX-Agent 进程，不是 taosExplorer 浏览器、Linux 管理进程或所有节点的共享配置。

| 环境变量 | 未设置时与查找顺序 | 生效范围与限制 |
| --- | --- | --- |
| `KINGHISTORIAN_SDK_DLL_PATH` | 先尝试加载变量指定路径；未设置时先尝试 `KRTDBAPIx64.dll`。首次加载失败后再尝试 `C:\Program Files\KingHistorian\SDK\C\KRTDBAPIx64.dll` | Windows 厂商 SDK 主 DLL，建议使用受控绝对路径，服务身份需要有加载权限。首次初始化结果在进程内保留，不保证改变量后已有进程立即重试。它不是源连接地址，也不是 CSV 配置文件路径。 |

由管理员安装与发行包位数匹配的 SDK 及其依赖，并审核服务启动环境。改完后要按维护流程让对应采集进程加载新环境；重启浏览器或仅执行 `RESTART XNODE` 不能代替该进程的环境变更。文件存在不证明加载成功，检查连接、下载点表及源/目标数据的方法见 [KingHistorian](../03-data-ingestion/06-industrial/05-kinghistorian.md)。

## 6. 资源配置映射 {#资源配置映射}

<Link id="resource-config" />

taosX 与 Agent 分别在自己的 TOML 中配置 `[resource]`，预算独立，不是集群合计预算。缺少整个资源段时不启用，配置段存在时 `enabled` 默认启用；不能把所有数值为零简单理解为所有平台都没有约束，Linux 内存预算还可能来自 cgroup。

| 键 | taosX 环境变量 | 默认值 | 单位与作用 |
| --- | --- | --- | --- |
| `resource.enabled` | `TAOSX_RESOURCE_ENABLED` | 段存在时 `true` | 布尔总开关；整个段不存在时关闭。 |
| `resource.maxWriteMBps` | `TAOSX_RESOURCE_MAX_WRITE_MBPS` | `0` | 每秒 1048576 字节单位，0 不限；允许短时突发，不计全部协议和控制流量。 |
| `resource.maxMemoryMB` | `TAOSX_RESOURCE_MAX_MEMORY_MB` | `0` | MiB 软预算，0 尝试采用 Linux 进程 cgroup 限制；未取得限制时不启用内存预算。Windows 需要显式预算，不从 Linux 路径推导。 |
| `resource.maxPauseSecs` | `TAOSX_RESOURCE_MAX_PAUSE_SECS` | `10` | 最长暂停秒数，0 使用默认；到期放行不代表资源已降到预算内。 |
| `resource.cgroupPath` | `TAOSX_RESOURCE_CGROUP_PATH` | 未设置 | Linux 高级目录，未设置时尝试解析当前进程的 cgroup；Windows 上不使用。 |
| `resource.maxCpuPercent` | `TAOSX_RESOURCE_MAX_CPU_PERCENT` | `0` | 全部 CPU 总能力百分比高水位，0 不限；不是单个核的占用百分比。 |
| `resource.cpuResumePercent` | `TAOSX_RESOURCE_CPU_RESUME_PERCENT` | `0` | 必须低于高水位，0 使用高水位的 80%。 |
| `resource.maxCpuCores` | `TAOSX_RESOURCE_MAX_CPU_CORES` | `0` | 各运行时线程池上限，0 不限制；不是硬 CPU 配额。 |
| `resource.cpuPriority` | `TAOSX_RESOURCE_CPU_PRIORITY` | `0` | Linux nice 1–19，仅降低优先级，0 不改；其他平台告警并忽略。 |

表中使用完整键名；写在 `[resource]` 段内时省去 `resource.` 前缀，例如 `maxMemoryMB = 512`。taosX 对应的命令行选项在完整键名前加 `--`，例如 `--resource.maxMemoryMB 512`。Agent 的资源选项也显式接受上述 `TAOSX_RESOURCE_*` 环境变量，但必须设置在代理进程的服务环境中，两者并不共享运行中的配置或预算。代理其他参数的环境映射按 [Agent 配置](../../12-operations-and-tooling/03-components/07-taosx-agent/01-configuration.md) 核对，不要依变量名前缀猜测。配置后的实际触发日志、指标和回退检查见 [调优与资源控制](../08-operations/05-tuning-and-resources.md)。

## 7. Agent 专用配置 {#agent-专用配置}

| 入口 | 类型、默认和条件 |
| --- | --- |
| `endpoint`、`token` | 必填，来自代理创建流程；多个端点英文逗号分隔，Token 保密 |
| `instanceId` | 默认 48，同一主机唯一的实例 ID，不是注册 Agent ID |
| `ca` | 代理主机可读的 CA 文件路径或直接 PEM 内容；HTTPS 管理连接未配置时会跳过服务器证书校验，不能把在线状态当作身份验证通过 |
| `compression` | 默认 false，控制 gRPC 压缩，不代替 TLS |
| `in_memory_cache_capacity` | 正整数，默认 64 批，不是内存字节上限；未成功设置正数配置时还有 `AGENT_CACHE_CAPACITY` 环境回退入口 |
| `keep_online` | 默认 true；设为 false 会在首次连接前退出端点循环，不能用于“只连接一次、不重连” |
| `[client_port_range]` 的 `min`、`max` | 两项都未设置时由系统选择端口；至少设置一项时，另一项补为 49152 或 65535，并将范围限于 49152—65535。用于管理连接的客户端源端口，不是入站监听或全部数据连接的范围 |
| `TAOSX_AGENT_DELIVERY_MAX_BATCHES` | 环境变量，不是 TOML 键；默认采用内存缓存批数 |
| `TAOSX_AGENT_DELIVERY_MAX_BYTES` | 环境变量，默认 67108864 字节，发送中数据窗口，不是 RSS 限制 |
| `TAOSX_AGENT_DELIVERY_TIMEOUT_SECS` | 环境变量，默认 120 秒，已发送未确认的数据超时；不是源空闲超时 |

启用客户端端口范围后，HTTP 管理连接或配置了 CA 的管理连接，端点要使用数值 IPv4 地址和显式端口，不能直接照抄 `taosx-host` 占位符；HTTPS 还需确保证书对该 IP 有效。不要为了使用主机名而取消 CA 校验，网络规划应先核对这项限制，必要时保持系统分配客户端端口。

三个 `TAOSX_AGENT_DELIVERY_*` 变量都要求正整数；零、空串或非法整数会使交付配置失败，不会回退到默认值。窗口满、单批超限、日志验收和 Linux systemd 环境配置步骤统一见 [交付窗口与超时](../../12-operations-and-tooling/03-components/07-taosx-agent/01-configuration.md#交付窗口与超时)，不要把它们复制进任务配置。服务环境变更前后还要按 [Agent 维护](../07-deployment-and-security/03-agent-deployment.md#缓存交付窗口与维护) 核对受影响任务。

## 8. 安全变更和验收 {#安全变更和验收}

先保存旧配置、启动参数和当前状态，确认变更作用于哪台主机和哪个进程，再使用 TOML 工具检查语法并按项安排重启。不要靠试启动第二套服务验证生产配置。除上文明确的日志过滤重载外，不要把文件保存当作配置已生效。

启动后核对实际监听、版本、路径、监控产生的新样本和资源日志，再用同一个已知业务样本检查数据。失败时根据日志回退对应设置，不要清空缓存或旧状态来绕过错误。TLS 和密钥变更的协同要求另见 [TLS、DSN 与敏感文件](../07-deployment-and-security/06-tls-and-secrets.md)。

---
sidebar_label: 录制与回放
title: 录制与回放
toc_max_heading_level: 3
---

工作负载录制把应用发往 TDengine 的操作记录下来，`taosreplay` 再在测试集群上原样重放，用于复现现场问题、性能分析和回归验证。

:::warning
录制文件包含未经脱敏的 SQL 和参数绑定数据。请限制目录和文件的访问权限，传输、保存及删除时按敏感数据处理。回放可能执行写入和 DDL；务必指定隔离测试集群的地址，并确认目标数据库及账号权限，不要对生产集群执行回放。
:::

## 支持的操作系统

| 能力 | 支持情况 |
| --- | --- |
| 录制 | Windows 和 Linux |
| 回放 | 仅 Linux（`taosreplay` 只在 Linux 源码构建中生成，不随安装包发布） |

Windows 上录制的文件可复制到 Linux 机器直接检查和回放。

## 工作原理

录制与回放只在客户端库 `libtaos` 内完成，不修改服务端，也不改通信协议。

**录制** 相当于给 `libtaos` 装了一台「行车记录仪」：应用每调用一次公开 API（连接、SQL、STMT、schemaless、取结果等），就记下调了什么、参数是什么、什么时间、返回了什么，再由后台线程落盘成 `.wlr` 文件；写盘失败时录制停止，该次会话可能不完整。

**回放** 相反：`taosreplay` 读取 `.wlr` 文件，按原来的连接数、线程数和节奏在测试集群上重放一遍。

## 三种连接方式与录制开关

开关要写在**加载 `libtaos` 的那个进程**的 `taos.cfg` 里，并重启该进程才能生效：

| 连接方式 | 谁加载 libtaos | 改哪个 `taos.cfg` | 重启哪个应用 |
| --- | --- | --- | --- |
| 原生（Native） | 应用自身（taos CLI、taosBenchmark、连接器、自研程序等） | 该应用的 `taos.cfg` | 该应用 |
| WebSocket | taosAdapter | taosAdapter 的 `taos.cfg` | taosAdapter |
| REST | taosAdapter | taosAdapter 的 `taos.cfg` | taosAdapter |

WebSocket 和 REST 的请求都由 taosAdapter 内部的 libtaos 执行，因此在 taosAdapter 上开启录制即可录下这两种连接的操作。

`taos.cfg` 的位置：

- 默认：
  - Linux：`/etc/taos/taos.cfg`
  - Windows：`C:\TDengine\cfg\taos.cfg`
- 指定：
  - taosAdapter，`taosadapter.toml` 里设置了 `taosConfigDir`，修改此位置下的 `taos.cfg`。
  - 其它应用（如工具及连接器等），修改此应用指定加载的 `taos.cfg`

## 开启录制

在加载 `libtaos` 的进程的 `taos.cfg` 中加入：

```ini
workloadRecord 1
workloadRecordDir /var/log/taos/workload
workloadRecordBufferSize 256
```

- `workloadRecord`：`0` 关闭，`1` 开启；`2`～`255` 为保留值，按关闭处理。
- `workloadRecordDir`：录制文件目录，默认 `logDir/workload`。
- `workloadRecordBufferSize`：录制缓冲大小（MB），范围 `16`～`4096`。

注意：

- 三个参数只在启动时读取，改完需重启应用。
- 录制文件为 `wlr-*.wlr` 分段文件和会话清单，建议业务操作结束后正常退出再复制。
- 停止录制时把 `workloadRecord` 改回 `0` 并重启。
- 参数详见 [taosc 配置参数](../../03-components/02-taosc.md#workloadrecord)。
- 录制目录不可用或写盘失败时，业务调用继续执行，但录制可能不完整；可在客户端日志中查看 `WLR` 信息确认状态。

## 检查录制文件

`taosreplay` 是仅在 Linux 源码构建中生成的开发工具，不随产品安装包提供。在源码构建目录的 `build/bin` 中找到 `taosreplay`。先检查录制内容：

```bash
taosreplay inspect --input /var/log/taos/workload
```

`--input` 可以指定包含 `.wlr` 文件的目录或单个 `.wlr` 文件，也可以重复指定。需要查看每条事件时添加 `--verbose`；详细输出可能包含 SQL 文本，注意保护终端输出。

单次运行默认最多加载 20000000 条事件。超过上限时打印 WARNING，停止加载，并用已加载的前缀继续回放，不中断运行；WARNING 会给出已加载事件数、跳过库过滤后保留的事件数以及被过滤丢弃的事件数。上限是内存预算：事件数组按每条事件 376 字节占用内存（容量按 2 的幂增长），各分段文件也会整块读入内存；需要更多事件时用 `--max-events` 提高上限（最大 50000000）。使用 `--report-dir` 生成的 `replay-report.json` 会记录 `truncatedAtCap`、`inputEventCap`、`skippedDbCalls` 与 `skippedDbEvents`，便于自动化区分截断/过滤过的运行与完整运行。

## 导出录制内容

需要做调用分布统计或离线分析时，把录制导出为文本格式：

```bash
taosreplay export --input /var/log/taos/workload --format csv --output /tmp/recording.csv
```

`--format csv` 每行一条事件，最后一列 `session` 标识所属会话；`--format jsonl` 每行一个 JSON 对象，字段与会话列表一致。省略 `--output` 时写入标准输出，便于接其他命令过滤。导出的内容同样包含 SQL 和参数绑定数据，按敏感数据处理。

## 在测试集群回放

先在隔离测试集群准备所需的数据库及账号。使用 `--target-host` 将录制中的所有连接指向测试集群；未指定 `--target-port` 时使用端口 `6030`。以下示例通过环境变量提供账号密码，避免密码出现在命令行参数和 shell 历史中：

```bash
export TAOSREPLAY_USER_PASSWORD='root=测试集群密码'
taosreplay replay --input /var/log/taos/workload \
  --target-host test-taos.example.com --target-port 6030
unset TAOSREPLAY_USER_PASSWORD
```

多个录制账号可重复使用 `--user-password user=password` 指定密码；该方式会把密码暴露在进程列表和 shell 历史中，应仅在受控环境使用。若需将不同的原始地址分别映射到测试地址，可重复使用 `--endpoint-map old-host:port=new-host:port`，但不能与 `--target-host` 或 `--target-port` 同时使用。请为每个录制地址提供映射，避免意外连接到原集群。

录制中的连接地址通常是现场环境的 FQDN，与公司测试集群的 FQDN 往往不同。回放时用 `--target-host` 把全部连接统一指向测试集群，或按 `--endpoint-map 现场FQDN:6030=测试FQDN:6030` 逐条映射，避免连接回落到原集群。FQDN 的解析与配置方式见 [网络与 FQDN 配置](../09-network.md)。

默认拒绝存在事件缺口的录制文件。确认可接受只回放完整前缀时，才使用 `--allow-incomplete`；仅有尚未结束的调用不属于事件缺口。`--unfinished-timeout` 设置未完成调用的等待上限，默认 300 秒，设为 `0` 可取消该限制。使用 `--report-dir` 可将 `replay-report.json` 写入已存在的目录；不指定时仍会在终端输出回放报告。

默认按录制时的时间节奏回放。`--time-scale` 压缩或拉伸该节奏，例如 `--time-scale 10` 把录制中 10 秒的间隔压到 1 秒；它只改变发送节奏，不减少调用次数，也不改变调用顺序。

指定 `--start-time` 后，录制里的绝对时间被整体丢弃，只保留事件之间的差值：最早的一条写入正好落在 `--start-time`，其余写入按各自与它的距离顺延。因此某线程的首条写入若比最早时刻晚 10 分钟，它的首条就落在 `--start-time + 10 分钟`，同线程后续再叠加相邻差值。`--start-time` 接受带时区的 ISO 时间（如 `2026-12-16T00:00:00+08:00`；不带时区按本地时间，可只给日期）、10/13/16/19 位 epoch 整数（秒/毫秒/微秒/纳秒），或 `now`（不区分大小写，取回放真正开始的那一刻）。不指定时按录制原始时间回放，并且只回放 1 轮。只改写写入：`INSERT ... VALUES` 的字面量、行协议 payload，以及 STMT/STMT2 绑定参数里的 TIMESTAMP 列（绑定值不带精度，按该列首个非空值的 10/13/16/19 位推断秒/毫秒/微秒/纳秒，无法判定时整列保持原值；tag 列与表名列表不改）。录制的查询保持自己的时间窗口，因此 rebase 之后这些查询通常匹配不到数据；平移后的时间应落在数据库 `KEEP` 窗口内。

`--repeat` 指定循环轮数，默认在给了 `--start-time` 时为 `24`，否则为 `1`；未给 `--start-time` 却显式要求多于 1 轮会直接报错。每轮在上一轮基础上再前进「录制数据跨度 + 1 ms」，因此循环不会覆盖上一轮的主键。某一轮以「有 API 错误/跳过」结束时仍会继续下一轮（最终退出码取各轮中最差的），只有连接失败、参数或内部错误才会中断循环。多轮回放时每轮报告分别写入 `<report-dir>/round-<r>/`，目录不存在会自动创建。

用 `--start-time now` 回放时，每轮都会等到本机时钟到达该轮的预定起点才开始：每轮开始前会把本轮起点与本机时钟比较，如果会提前就等待时钟追上，并在终端提示。这样跨轮偏移不会累积。轮内的时间戳仍按 `--time-scale` 的节奏发送，因此压缩回放时轮内时间戳仍可能比本机时钟最多领先一个录制跨度。`--no-follow-clock` 关闭这份等待，让各轮紧接执行，适合只求尽快灌数据的场景。显式指定的 `--start-time` 不做这种等待，否则 `--start-time` 指向未来时就会一直挂住。

`--drop-unchanged` 只保留相对该表上次保留行发生变化的普通 `INSERT ... VALUES`。除首列时间戳以外的字段都相同则丢弃该行；整句没有剩余行时不再发送。比较对象是本进程内上次准备发送的行，不是目标库里已有的数据，因此每张表的第一行总会保留。表按数据库和表名区分：不带库名的表名使用该连接当前的数据库，即连接时指定的库或之后成功执行的 `USE`；不加反引号的名称不区分大小写。列清单或 `USING ... TAGS` 与上次保留的行不同时视为已变化。整数、字符串、`NULL` 和布尔按精确值比较，超出双精度范围的大整数也不会被近似成相同的值。`--drop-tolerance <abs>` 同时开启该过滤，默认 `0`，取值必须为非负数；只有写成小数或科学计数法的数值才按绝对差比较，绝对差不超过该值视为未变化。`STMT`、schemaless、`INSERT ... SELECT` 以及其他无法完整识别的写入原样通过。过滤在 `--start-time` 平移之前进行，同一进程内的多轮 `--repeat` 共用这份状态，因此后续轮次里取值未变的行也会被丢弃。结束报告会给出丢弃行数、写入行数、未发送语句数和改写语句数。不使用这些选项时，回放结果不变。

默认不重放 `log` 库。录制同样会记下 taoskeeper、taosAdapter 等监控客户端写入 `log` 库的语句，回放这些语句只会把另一套实例的监控数据混进目标库，对复现业务负载没有帮助。加载阶段就会丢弃这类调用：表引用以 `db.table`、`` `db`.`table` `` 形式指向该库，或执行 `USE db`、调用 `select_db`，整条调用连同属于它的取数、释放和 STMT 调用一起跳过，终端会打印跳过的调用数与事件数。列限定或表别名恰好与库名相同（例如 `log` 是另一个库里的表名或表别名时的 `log.ts`）不算对数据库的引用。过滤器还会通过 connect、`select_db`、`USE` 与 `reset_current_db` 跟踪每个连接的默认库，在连接切到其它库之前，没有把表限定到其它库的 SQL 语句会被丢弃。所有表引用都限定了其它库的语句（如 `INSERT INTO business.t`）会保留；只要有一个表引用未限定库名，在默认库被跳过时仍会丢弃。失败（返回码非 0）的 `USE` / `select_db` 不会改变跟踪的默认库。`--skip-db <db>` 在默认的 `log` 列表基础上增加要跳过的库，可重复指定；`--skip-db none` 表示全部回放。识别依据仍是语句文本，因此不携带 SQL、依赖连接默认库的写入（例如不带前缀的 schemaless 写入）仍会回放。

默认还拒绝「异步调用在 DONE 之前同线程又发起后续调用」的依赖形状：此时 lane 的同步等待会把后续的 kill/stop 排在被取消操作之后，回放结果不可信。确认可接受按录制发起顺序串行重放时，使用 `--allow-async-overlap`。该参数不会复现重叠本身——异步 API 仍以同步方式重发，每个调用都在下一个调用开始前结束——但能让这类录制（例如 taosAdapter 的异步 STMT2 写入）真正回放起来。若录制的 `connect` 携带了目标端尚不存在的数据库，回放会在默认库不存在时改为不指定默认库重连，让录制中的 `CREATE DATABASE` 与 `use` 自行建立——因此从空实例开始录制的会话可以自举。重连成功后终端会提示该连接已无默认库，此时依赖默认库且未先 `use` 的语句会失败；其他连接失败（密码、网络等）不会重试，直接报错。

## 完整示例

下面以一个典型场景为例，说明从现场录制到公司环境回放的完整过程。

1. **在现场客户端上开启录制。** 按连接方式找到加载 `libtaos` 的进程（见上文「三种连接方式与录制开关」），编辑该进程使用的 `taos.cfg`，添加：

   ```ini
   workloadRecord 1
   workloadRecordDir /var/log/taos/workload
   workloadRecordBufferSize 256
   ```

   重启客户端进程，然后执行需要复现的业务操作。操作完成后正常退出客户端。

2. **打包录制文件。** 录制目录下会生成 `wlr-*.wlr` 分段文件和会话清单。把整个目录打包并传到公司环境：

   ```bash
   tar -czf workload.tgz -C /var/log/taos/workload .
   ```

   Windows 上录制的文件同样可以直接复制到 Linux 机器使用。

3. **在 Linux 机器上检查录制。** 解压后用 `taosreplay inspect` 查看会话汇总：

   ```bash
   tar -xzf workload.tgz -C /tmp/workload
   taosreplay inspect --input /tmp/workload
   ```

   需要时用 `--verbose` 查看逐条事件，或用 `taosreplay export --format jsonl` 做离线统计。

4. **准备测试集群。** 在隔离的测试集群上导入现场数据快照，创建录制中使用到的数据库和账号。录制中的连接地址通常是现场 FQDN，与测试集群不同，回放时用 `--target-host` 统一指向测试集群，或按 FQDN 逐条映射。

5. **回放。** 用环境变量提供账号密码，避免密码出现在命令行历史中：

   ```bash
   export TAOSREPLAY_USER_PASSWORD='root=测试集群密码'
   taosreplay replay --input /tmp/workload \
     --target-host test-taos.example.com --target-port 6030
   unset TAOSREPLAY_USER_PASSWORD
   ```

   如需加速复现，追加 `--time-scale 10` 把节奏压缩到十分之一；只加速发送，不减少调用次数。

6. **查看回放报告。** 回放结束后终端会输出报告，包含成功、失败和跳过的调用数。使用了 `--drop-unchanged` 时，报告还会给出丢弃行数、写入行数、未发送语句数和改写语句数。用 `--report-dir /tmp/replay-report` 可把 `replay-report.json` 写入指定目录。

   回放过程中终端会持续给出进度：启动时打印输入路径、加载耗时、事件与调用数量、录制跨度、目标地址与凭据数量；每执行 10 万个调用打印一行进度（含已执行/总数、百分比、跳过数、API 错误数和已耗时）；每轮开始与结束各一行（结束行含本轮耗时与退出码）；计数 30 秒没有变化时打印一行「仍在运行」。等待本机时钟对齐时每 30 秒打印剩余秒数，睡眠按 1 秒分片，便于随时用 Ctrl+C 终止。

## taosreplay 参数

| 序号 | 参数 | 适用命令 | 说明 |
| ---- | ---- | -------- | ---- |
| 1 | `--input <path>` | `inspect`、`export`、`replay` | 必填，可重复指定。接受录制目录或单个 `.wlr` 分段文件。 |
| 2 | `--verbose` | `inspect` | 输出每条事件的详细信息，可能包含 SQL；默认只输出汇总。 |
| 3 | `--format <csv\|jsonl>` | `export` | 导出格式，`csv` 为表格文本，`jsonl` 为每行一个 JSON 对象。 |
| 4 | `--output <path>` | `export` | 写入指定文件；省略时输出到标准输出。 |
| 5 | `--user-password <user=password>` | `replay` | 提供录制账号在目标集群上的密码，可重复指定。至少需要一个账号密码；若未提供此参数，可使用 `TAOSREPLAY_USER_PASSWORD=user=password` 环境变量提供一个账号密码。命令行参数中的密码可能暴露在进程列表和 shell 历史中。 |
| 6 | `--target-host <host>` | `replay` | 将所有录制连接指向指定目标主机；不能与 `--endpoint-map` 同时使用。建议始终明确指定隔离测试集群的地址。 |
| 7 | `--target-port <port>` | `replay` | 目标端口，范围为 `1`～`65535`；仅可与 `--target-host` 一起使用，省略时默认为 `6030`。 |
| 8 | `--endpoint-map <old-host[:port]=new-host[:port]>` | `replay` | 将一个录制地址映射到目标地址，可重复指定；不能与 `--target-host` 或 `--target-port` 同时使用。 |
| 9 | `--allow-incomplete` | `replay` | 允许回放有事件缺口的录制文件中可验证的前缀；默认拒绝此类输入。 |
| 10 | `--unfinished-timeout <seconds>` | `replay` | 未完成调用的等待上限，默认 `300` 秒；设为 `0` 表示不限制。 |
| 11 | `--allow-async-overlap` | `replay` | 允许回放「异步调用在 DONE 之前同线程又发起后续调用」的录制，按录制发起顺序串行重放；默认拒绝此类输入。不会复现重叠本身。 |
| 12 | `--report-dir <path>` | `replay` | 将 `replay-report.json` 写入指定的已存在目录；省略时仅在终端输出报告。 |
| 13 | `--time-scale <factor>` | `replay` | 将发送节奏压缩或拉伸为录制的 `1/factor`；默认 `1`，`10` 表示压缩到 1/10。只改变节奏，不减少调用次数。 |
| 14 | `--start-time <值>` | `replay` | 回放的时间原点：ISO 时间（可带时区，不带按本地时间）、10/13/16/19 位 epoch 整数或 `now`。不指定时按录制时间回放且只回放 1 轮。 |
| 15 | `--repeat <n>` | `replay` | 循环轮数，默认给了 `--start-time` 时为 `24`，否则为 `1`；每轮在上一轮基础上前进「录制数据跨度 + 1ms」。 |
| 16 | `--max-events <n>` | `inspect`、`export`、`replay` | 单次最多加载的事件数，默认 `20000000`，最大 `50000000`。达到上限时打印 WARNING，并在已加载的前缀上继续回放。 |
| 17 | `--drop-unchanged` | `replay` | 丢弃普通 `INSERT ... VALUES` 中相对该表上次保留行没有变化的数据行；整句没有剩余行时不再发送。默认关闭。 |
| 18 | `--drop-tolerance <abs>` | `replay` | 浮点绝对死区，默认 `0`，并同时开启 `--drop-unchanged`。取值必须为非负数。只作用于小数和科学计数法；整数、字符串、`NULL` 和布尔仍精确比较。 |
| 19 | `--skip-db <db>` | `inspect`、`export`、`replay` | 不重放指向该库的调用，可重复指定。默认已包含 `log`；`--skip-db none` 表示全部回放。 |
| 20 | `--no-follow-clock` | `replay` | 关闭「`--start-time now` 回放时等待本机时钟」的行为，让各轮紧接执行。 |
| 21 | `--help`、`-h` | `inspect`、`export`、`replay` | 显示命令用法。 |

退出码 `0` 表示成功，`2` 表示输入或参数错误，`3` 表示凭据或连接错误，`4` 表示回放已结束但存在错误、跳过的调用或不完整输入，`5` 表示内部错误；退出码 `1` 为保留值。

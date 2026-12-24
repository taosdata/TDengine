---
title: taosX-Agent 高可用
sidebar_label: 高可用
toc_max_heading_level: 4
---

## 功能概述

taosX-Agent 支持两种高可用部署。单 Agent 连接多个 taosX 时，可以在 taosX 故障后改派任务。OPC UA 和 OPC DA 点位采集还可以配置 [双 Agent 热备](#opc-ua-agent-hot-standby)，在当前写主故障后由另一台 Agent 接管。

一个 taosX-Agent 可以同时连接多个 taosX。集群中每个 taosX 实例注册为一个 xnode，通过该 Agent 采集的任务由 xnoded 调度到其中一个 taosX 上运行。某个 taosX 停机后，任务会改派到同一 Agent 连接的另一个 taosX 上继续采集，无需修改任务配置。

```mermaid
graph LR
    subgraph OT["工厂侧（OT 网络）"]
        DS["数据源<br/>PI / OPC UA / OPC DA"]
        AG["taosX-Agent"]
    end
    subgraph IT["数据中心侧"]
        TX1["taosX 1<br/>（xnode 1）"]
        TX2["taosX 2<br/>（xnode 2）"]
        TD["TDengine<br/>（xnoded）"]
    end
    DS --> AG
    AG -- "运行任务" --> TX1
    AG -. "备用连接" .-> TX2
    TX1 --> TD
    TX2 --> TD
```

## 典型部署

- 部署至少两个 taosX，并分别通过 `CREATE XNODE` 注册到同一个 TDengine 集群。参阅 [数据接入（Xnode）](../../../05-tdengine-sql/08-cluster-management/02-xnode.md)。
- 在数据源所在网络部署一个 taosX-Agent，`endpoint` 填写全部 taosX 的地址。
- 创建采集任务时选择该 Agent（taosExplorer 中从 **代理** 下拉框选择，或在 SQL 中使用 `VIA` 指定 Agent ID）。

:::warning
仅部署两台 Agent 不会启用故障切换。普通任务仍绑定所选 Agent。要在 Agent 之间切换，需将两个 Agent 连接到同一个 taosX，并为同一个 OPC UA 或 OPC DA 点位采集任务配置热备。
:::

## 配置

### 先注册 xnode，再创建 Agent

在 taosExplorer 中创建 Agent 时，系统会读取当前已注册的全部 xnode，将其地址以英文逗号分隔，生成 `endpoint`。因此建议先注册全部 taosX，再创建 Agent。

Agent 创建之后新注册的 xnode，不会自动加入已有 Agent 的配置。需要手工将新地址追加到 `agent.toml` 的 `endpoint` 中，并重启 taosX-Agent。

### 配置示例

```toml
# 多个 taosX 的 gRPC 服务地址，以英文逗号分隔
endpoint = "http://taosx-1:6055,http://taosx-2:6055"

# 在 taosExplorer 中创建 Agent 时生成的 Token
token = "<your_token>"
```

:::note

- 生成的地址来自 `CREATE XNODE` 时填写的 URL。若注册时使用了 `localhost` 等仅本机可访问的地址，需改为 taosX-Agent 主机可以访问的地址。
- 已注册但当前离线的 xnode 地址同样会出现在生成的 `endpoint` 中。
- taosX-Agent 需要能够访问每一个 taosX 的 gRPC 服务端口（默认 6055）。

:::

## 故障切换过程

1. xnoded 发现某个 taosX 离线，持续约 30 秒后开始改派该 taosX 上的任务。
2. 对每个通过 Agent 采集的任务，xnoded 在该 Agent 当前连接的其他 taosX 中，选择可用内存最多的一个启动任务。
3. taosX-Agent 先停止原连接上的采集，确认其已退出后，再在新连接上启动。无法确认原采集已退出时，本次启动失败，不会同时运行两份。
4. 原 taosX 恢复后发来的过期启动、停止、取消命令以及迟到的任务状态会被忽略，任务继续留在新的 taosX 上运行。

只有运行中的任务会被改派。已停止或正在停止的任务不会改派。

## 适用范围与限制

下表适用于绑定单个 Agent 的任务。

| 场景 | 结果 |
| --- | --- |
| 一个 taosX 停机，Agent 仍连接其他 taosX | 任务改派到其他 taosX，继续采集 |
| taosX-Agent 停机，或与全部 taosX 断开 | 采集中断，任务不会改派给其他 Agent |
| 部署多个 Agent，每个 Agent 只连接一个 taosX | 不构成高可用，任务只在所绑定的 Agent 上运行 |

使用时请注意：

- 故障切换期间不保证数据不丢失，也不保证数据只写入一次。Agent 与 taosX 之间网络中断时的本地缓存与补发，请参阅 [存储转发](./02-store-and-forward.md)。
- 「先确认原采集退出、再启动」需要升级 taosX-Agent 后才能生效。与旧版本组件混合部署时，正常的启动和停止仍然可用，但不能严格拦截过期命令的重放。

## OPC UA 和 OPC DA 双 Agent 热备 {#opc-ua-agent-hot-standby}

为同一个点位任务配置两台 Agent 后，两台都持续采集并在各自的磁盘上缓存数据，只有当前写主获准向目标库写入。OPC UA 热备支持点位轮询和订阅，告警与事件任务仍使用单 Agent。OPC DA 热备仅支持点位轮询。

### 配置热备

在 SQL 中删除热备任务后，自动清理遗留任务需要 xnoded 使用超级用户连接 TDengine，以区分任务已删除和因 SQL 权限而不可见这两种情况。

1. 在不同主机上部署并注册两个 Agent。两端都要能访问同一个 OPC 服务器，并连接到同一个 taosX 实例。使用 OPC DA 时，两端都需要 Windows 主机，且各自的服务账号都要有读取目标点位所需的 COM/DCOM 权限。taosX、taosX-Agent 和 OPC 插件应使用相匹配且支持热备的版本。
2. 在 taosExplorer 的 OPC UA 或 OPC DA 任务配置页，为 **首选 Agent** 和 **备用 Agent** 选择不同的 Agent。选择备用 Agent 后，两端自动启用本地磁盘队列。
3. 设置 **回看窗口（秒）**，或留空使用默认值 30 秒。保存并启动任务。首次授予写权限前，taosX 等待两台 Agent 的控制链路均已连通，且均未报告采集进程启动失败。即使 OPC UA 会话或订阅仍在建立中，taosX 也可以向首选 Agent 授予写权限。

每个 taosX-Agent 将热备数据保存在自己的 `<data_dir>/tasks/<task_id>/<job_id>/opc_ha/<agent_id>/` 下。`registry/` 记录队列身份；每个 `generation-<N>/` 下的 `segments/` 保存采样批次，`checkpoint/` 保存发送进度和清理旧数据所需的时间记录。热备任务使用 Agent 的 `data_dir`；普通单 Agent 任务仍支持通过 `persist_data_dir` 单独设置队列目录。

单 Agent 模式与热备模式不能就地转换。切换模式时，请删除原任务并按所需模式重新创建。热备与自动同步新增点位（`auto_sync_new_points`）不能同时启用。

编辑已有热备任务时，**首选 Agent** 和 **备用 Agent** 置灰，只读。要更换任一 Agent，请删除原任务并使用所需的主备组合重新创建。任务名称、连接与采集选项、点位、变换规则、目标数据库和回看窗口（`ha_replay_window_seconds`）仍可编辑。保存时先执行 `ALTER XNODE TASK`，再执行 `START XNODE TASK`，使运行中的任务重启或已停止的任务启动。

通过 SQL 创建任务时，在 `FROM` 的 OPC UA 或 OPC DA 源 DSN 中添加 `failover_agents=41,57&ha_replay_window_seconds=30`。示例中的 `41` 和 `57` 分别为首选和备用 Agent ID，必须是两个不同的已注册 Agent ID，并设置 `WITH VIA 41`。`ha_replay_window_seconds` 接受正整数，省略时使用 30 秒。可通过 `SHOW XNODE AGENTS` 查询 Agent ID，通过 `SHOW XNODE TASKS` 查看任务状态和 `via`。语法见 [数据接入（Xnode）](../../../05-tdengine-sql/08-cluster-management/02-xnode.md)。

导出任务时保留 `failover_agents` 和 `ha_replay_window_seconds`，移除运行态的 `via` 和写入纪元（`agent_write_epoch`）。导入时，请在目标环境中重新选择两台不同的 Agent 作为首选和备用。`ha_replay_window_seconds` 必须设置在数据源参数（`from.data`）中。`endpoint` 查询字符串中包含该参数时，导入会被拒绝。若旧导出文件使用了这种格式，请先将该参数移至 `from.data` 再导入。

### 队列容量

在 taosX-Agent 进程的环境中设置 `TAOSX_HOT_STANDBY_SEGMENT_BYTES`（默认 128 MiB）和 `TAOSX_HOT_STANDBY_MAX_BYTES`（默认 2 GiB）。两项均接受以字节为单位的正整数，分别设置该 Agent 上每个热备队列的段大小和容量上限。队列容量上限至少应为段大小的两倍。

设置 `TAOSX_HOT_STANDBY_DELIVERY_TIMEOUT_SECS` 可调整 Agent 发送一个批次并等待写入回执的总时限。该变量接受以秒为单位的正整数，默认 300 秒。如需使用相同的时限，请在两台 Agent 上设置相同的值。

如果下一批数据会使队列超出容量上限，Agent 会记录告警，等有足够空间后再确认入队。Agent 根据采集器状态报告健康情况。持续的队列背压可能导致采集停滞或中断，进而影响健康状态。如果重启时提示活动段剩余空间不足以轮转，请将 `TAOSX_HOT_STANDBY_MAX_BYTES` 增至错误提示中的字节数或更高，再重启 Agent。

启用 taosX 监控后，可在 `taosx_opc_ha_queue` 超级表中按 `task_id`、`agent_id` 查看队列占用 `taosx_opc_ha_queue_bytes`、容量上限 `taosx_opc_ha_queue_limit_bytes`，以及入队等待状态 `taosx_opc_ha_queue_append_blocked`。有批次因容量不足等待入队时，等待状态为 `1`。

### 接管和补发

- 当前写主失联或采集状态异常持续达到 30 秒，且备用 Agent 在线并正常采集时，xnoded 提升写入纪元，将备用 Agent 切换为写主。taosX 拒绝旧纪元提交的新批次。原写主恢复后作为备用继续采集。
- OPC DA 采集器按轮询结果上报健康状态。读取失败或本轮没有返回任何点位时，采集器报告异常。读到了点位但值没有变化，并不表示采集中断。
- 在 OPC UA 订阅模式下，如果 OPC UA 服务器支持标准节点 `Server_ServerStatus_CurrentTime`，taosX-Agent 会监控该节点作为心跳。点位长时间没有变化本身不会触发切换。如果服务器拒绝监控该心跳节点，只有实际发生采集、连接、Publish 或监控项故障时，才会判定订阅状态异常。
- 在任务列表的 **代理** 列查看当前写主。
- 如果接收端丢失本地控制日志，且两台 Agent 都无法提供该任务的持久化写授权记录，恢复流程会等待两台 Agent 均就绪，再向首选 Agent 授予写权限。如果任一 Agent 持续不可用，数据将无法继续投递。
- 备用 Agent 从自身入队数据的最大主键时间戳中减去 `ha_replay_window_seconds`，得到本地清理边界。水位按各点位配置的主键时间戳列（`original_ts`、`request_ts` 或 `received_ts`）计算，跳过经过变换的主键时间戳。备用 Agent 从队头起连续删除已封口队列段，仅删除已知最大时间戳且该时间戳严格早于清理边界的段。活动段、达到或跨越边界的段，以及水位未知的段均保留。如果写主在故障前落后于备用端超过回看窗口，备用端已清理的队列段无法补发。回看窗口与触发切换的 30 秒故障判定时间独立。调大窗口通常会增加磁盘占用。
- Agent 获得或重新获得写权限时，从本地持久队列的断点（`committed`）起，按队列顺序补发所有保留的批次，无需另一台 Agent 确认。早于回看窗口但仍保留的批次也会补发。投递采用至少一次语义。目标表使用源时间戳作为主键时，重发会按主键覆盖相同时间戳的行。补发持久化批次时会保留原有的请求时间（`request_ts`）和接收时间（`received_ts`）。两台 Agent 独立采集同一源事件时，可能记录不同的请求时间或接收时间。如果目标表使用其中一种时间作为主键，就可能写入重复行。热备依靠两端实际采集的数据，无法补齐两端都未采到的样本，也不保证切换期间零丢失或恰好写入一次。

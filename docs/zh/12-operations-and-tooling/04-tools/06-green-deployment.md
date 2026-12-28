---
title: 绿色版部署与运行
sidebar_label: 绿色版部署与运行
toc_max_heading_level: 3
---

绿色版使用 TDengine TSDB-Enterprise 完整版服务端发行包，在 Linux 上运行独立的 TDengine TSDB 实例。实例使用包内的程序和客户端库，配置、数据和日志按实例保存，可与已有的 TDengine TSDB 安装并存。每台主机上的启动器管理 taosd、taosAdapter、taosX、taosKeeper 和 taosExplorer 五个组件。

:::info

绿色部署从解压包内的 `green/` 目录进行初始化，直接运行启动器，无需执行 `install.sh`。启动器不注册系统服务，也不替换系统 `taos`。操作绿色实例时使用本页介绍的绿色命令入口。

:::

## 部署准备

准备与主机架构匹配的 TDengine TSDB-Enterprise 完整版 Linux 服务端包，以及 Python 3.6 或更高版本。启动器只依赖 Python 标准库；主机仍需满足发行包的系统运行库要求，并具备 Bash、`/bin/sh` 和支持 `.tar.xz` 的 `tar`。

使用同一账号解压程序包、启动和停止实例，建议采用普通用户，并确保程序目录和实例目录仅由可信账号维护。若启动器和模板单独交付，将 `taos-instance.py`、`green.example.json` 放到解压根目录的 `green/` 下，使 `green/` 与 `bin/`、`driver/` 同级。

以下命令均在包内的 `green/` 目录执行。推荐把实例目录放在程序目录之外，便于更换程序包时保留实例数据。

| 目录 | 用途 |
| --- | --- |
| 解压根目录 | 存放包内程序和客户端库 |
| `<解压根目录>/green/` | 存放启动器、首次部署的输入文件和生成的快捷命令 |
| `--instance-dir` 指定的目录 | 存放实例配置、默认数据、日志和运行文件 |

实例目录须预先创建，并允许运行账号写入；实例目录和程序目录不能互为上级或下级目录。使用不含空格的短绝对路径，避免超过 Unix socket 的路径长度限制。省略 `--instance-dir` 时，实例目录为解压根目录，而非 `green/`。

### 节点与端口

`nodes` 中的节点键按 `node1` 到 `nodeN` 连续填写，各节点的地址互不相同；`--node` 指定其中的键名。单节点可用 `localhost`。多节点使用各主机之间可相互解析、访问的 hostname 或 IPv4 地址，不使用回环地址或 IPv6 写法。

六个端口号都须是 `7000`～`7999` 范围内的整数，且互不相同。省略的端口键使用下表中的默认值；部署前确认这些端口可用，并按访问需求配置网络规则。

| 配置键 | 默认端口 | 用途 |
| --- | ---: | --- |
| `taosd` | 7030 | SQL 连接和 DNode 组网 |
| `adapter` | 7041 | REST / WebSocket |
| `taosx_http` | 7050 | taosX HTTP 健康检查 |
| `taosx_grpc` | 7055 | taosX gRPC，注册 XNode |
| `keeper` | 7043 | 监控上报 |
| `explorer` | 7060 | taosExplorer 页面 |

节点地址、单节点的 `taosd` 端口，以及多节点的整组端口在首次部署时确定。已有单节点实例可修改其他组件的端口，并通过重启整个实例使修改生效。

## 单节点部署

在 `green/` 目录复制模板：

```bash
cp green.example.json green.json
```

按实际主机地址和端口修改 `green.json`。下面是仅供本机访问的单节点示例：

```json
{
  "nodes": {
    "node1": "localhost"
  },
  "ports": {
    "taosd": 7030,
    "adapter": 7041,
    "taosx_http": 7050,
    "taosx_grpc": 7055,
    "keeper": 7043,
    "explorer": 7060
  },
  "taosd": {
    "supportVnodes": 128,
    "numOfCommitThreads": 32,
    "keepColumnName": 1,
    "timezone": "UTC-8",
    "audit": 0,
    "logKeepDays": 5,
    "numOfRpcSessions": 30000,
    "numOfRpcThreads": 30,
    "compressMsgSize": 512,
    "arbSetAssignedTimeoutMs": 14000
  },
  "env": {
    "explorer": {
      "EXPLORER_SKIP_REGISTER": "true"
    }
  },
  "resources": {}
}
```

创建独立的实例目录并首次启动。将示例路径换成运行账号有写权限的目录：

```bash
mkdir -p /data/tsdb-green
python3 ./taos-instance.py start -i \
  --config ./green.json \
  --node node1 \
  --instance-dir /data/tsdb-green
```

首次部署时，`--config` 与 `--node` 成对指定。`-i`（`--initialize`）用于在启动后检查并创建 QNode、SNode 和 XNode，只在 `node1` 执行。普通 `start`、`restart` 沿用已有实例的配置和数据，不执行初始化。

启动后，在同一目录检查：

```bash
./taosctl status
./taosgreen -s 'SHOW DATABASES;'
./taosgreen -s 'SHOW QNODES;'
./taosgreen -s 'SHOW SNODES;'
./taosgreen -s 'SHOW XNODES;'
```

确认五个组件的状态均为 `active`，SQL 查询成功，QNode、SNode 有记录，XNode 为 `online`。在本机浏览器中打开 `http://127.0.0.1:7060/`；单节点部署时，taosExplorer 默认只监听本机地址，远程访问可使用 SSH 端口转发。修改过端口时使用实际值。

:::note

启动整个实例时，启动器会逐项尝试启动各组件。部分组件启动失败时，正常运行的组件和后台主管进程仍可继续运行，启动命令返回非零退出码；若使用了 `-i`，本次初始化会跳过。

排除组件故障后，在 `node1` 执行 `./taosctl start -i` 补做初始化。

:::

## 多节点部署

以下步骤用于部署新的 TDengine TSDB 集群。每台主机分别准备程序包、独立的实例目录和 `green.json`，使用相同的节点拓扑及端口配置。以三节点为例，将配置中的 `nodes` 改为：

```json
{
  "nodes": {
    "node1": "green-node1.example.com",
    "node2": "green-node2.example.com",
    "node3": "green-node3.example.com"
  }
}
```

若配置中已有其他字段，将上述节点配置合并到原配置中，保留端口、调优参数和资源设置。

1. 在 `node1` 所在主机上按单节点部署命令首次启动，保留 `-i`，使用本机实例目录。
2. 在 `node1` 所在主机上执行 `./taosgreen`，在 SQL 客户端中注册其余 DNode，地址和端口须与 JSON 配置一致：

   ```sql
   CREATE DNODE 'green-node2.example.com:7030';
   CREATE DNODE 'green-node3.example.com:7030';
   ```

3. 分别在其余主机首次启动，指定各自的节点键和实例目录，省略 `-i`。`node2` 示例：

   ```bash
   mkdir -p /data/tsdb-green
   python3 ./taos-instance.py start \
     --config ./green.json \
     --node node2 \
     --instance-dir /data/tsdb-green
   ```

4. 在 `node1` 的 SQL 客户端中执行 `SHOW DNODES;`，确认所有预期 DNode 的状态均为 `ready`；执行 `SHOW XNODES;`，确认 `node1` 对应 XNode 的状态为 `online`。再用独立测试库验证跨节点写入和查询。

客户端首次连接的端点 `firstEp` 指向 `node1`，多节点配置中的 `secondEp` 指向 `node2`。本流程注册其余 DNode，但不创建额外 MNode；配置备用端点本身不构成管理节点高可用。每台主机运行 taosX，也不表示每台主机上的 taosX 都已注册为 XNode。已有集群的扩缩容按集群运维流程处理，保留原节点身份和数据目录。

## 日常启停与连接

首次启动后，在本机 `green/` 目录使用快捷命令；快捷命令已绑定实例目录，日常无需重复指定 `--config`、`--node`。

常用命令与绿色版命令对照如下。绿色版列使用当前目录下的快捷入口；按下文 [Shell 别名](#shell-别名) 加载后，`taosctl`、`taosgreen` 和 `taosxgreen` 可省略 `./`。

| 操作 | 常规安装命令 | 绿色版命令 |
| --- | --- | --- |
| 查看 taosd 状态 | `systemctl status taosd` | `./taosctl status taosd` |
| 启动 taosd | `systemctl start taosd` | `./taosctl start taosd` |
| 停止 taosd | `systemctl stop taosd` | `./taosctl stop taosd` |
| 重启 taosd | `systemctl restart taosd` | `./taosctl restart taosd` |
| 打开 SQL 客户端 | `taos` | `./taosgreen` |
| 使用 taosX CLI | `taosx` | `./taosxgreen` |
| 导出与恢复数据 | `taosdump` | `./taosdumpgreen` |
| 运行压测工具 | `taosBenchmark` | `./taosBenchmarkgreen` |
| 运行巡检工具 | `taosk` | `./taoskgreen` |
| 运行造数工具 | `taosgen` | `./taosgengreen` |

`systemctl` 管理系统服务，`taosctl` 管理绑定的本机绿色实例；表中对应的是操作用途，绿色版不注册系统服务。`taosxgreen` 是 taosX CLI 入口，启停 taosX 服务使用 `taosctl start taosx`、`taosctl stop taosx` 等组件管理命令。工具快捷入口按包内实际包含的工具生成。

整实例管理与其他常用操作如下：

| 操作 | 命令 |
| --- | --- |
| 查看实例状态 | `./taosctl status` |
| 启动尚未运行的组件，保留已运行组件 | `./taosctl start` |
| 停止全部组件和后台主管进程，保留数据 | `./taosctl stop` |
| 重新加载配置并重启整个实例 | `./taosctl restart` |
| 单组件操作 | `./taosctl status taosx`、`./taosctl start taosx`、`./taosctl stop taosx`、`./taosctl restart taosx` |
| 打开 SQL 客户端 | `./taosgreen` |
| 查看 taosX CLI 用法 | `./taosxgreen --help` |

单组件操作使用的组件键为 `taosd`、`adapter`、`taosx`、`keeper`、`explorer`。单独停止或重启 taosd 时，其他组件保持运行，依赖 taosd 的请求会受到影响。组件意外退出后需排查原因，再执行 `start <组件>` 恢复运行。

启动整个多节点集群时，先启动 `node1`，再启动其余节点；全部停机时按相反顺序操作。每条启停命令只管理本机实例。

:::info

部分组件未运行时，实例可显示 `degraded`。即使 `status` 返回退出码 `0`，也可能只有部分组件运行，健康检查须核对各组件的状态。`taosgreen` 默认读取生成配置中的 `firstEp`；SQL 执行成功只说明目标集群可连接，本机实例的运行状态和 DNode 入群情况仍需分别用 `status`、`SHOW DNODES;` 确认。

:::

### Shell 别名

启动器尝试为运行账号注册 `taosctl`、`taosgreen` 和 `taosxgreen` 别名。使用 Bash 或 Zsh 时，在快捷命令目录中执行以下命令，使别名立即在当前终端生效：

```bash
source <(./taosctl shell-aliases)
```

普通启动保留同一账号已有的绿色实例别名绑定。切换实例或完成换包验证后，执行以下命令更新 Shell 启动文件中的绑定，并核对命令实际指向的路径：

```bash
./taosctl shell-aliases --install
source <(./taosctl shell-aliases)
type taosctl
```

重复安装别名时，只保留一份启动器管理的别名区块，并保留区块外的 Shell 设置。脚本、定时任务和 SSH 远程命令使用快捷入口的绝对路径。

### 备份、压测与造数工具

启动器根据包内已有工具生成 `taosdumpgreen`、`taosBenchmarkgreen`、`taoskgreen` 和 `taosgengreen`。这些工具包装器使用包内程序及配套客户端库，四种工具的相对输入输出路径均以调用时的工作目录为基准。

前三种工具优先使用显式指定的配置目录；省略配置目录参数时，如所选实例已生成 `cfg/generated/taos.cfg`，则使用该配置，否则采用工具自身的默认配置。执行前核对目标实例。

例如，通过绿色实例的 taosAdapter 导出测试库的结构和扩展元数据，使用实际地址、端口和数据库名：

```bash
./taosdumpgreen -Z 1 -h 127.0.0.1 -P 7041 -D mydb -s -M all -o ./dump-mydb
```

需要同时导出数据时去掉 `-s`。恢复时使用 `-i <备份目录>`，并显式指定目标地址和端口。其余参数可分别用各工具的 `--help` 查看。

`taosgengreen` 的 `-c` 指定 YAML 任务文件，目标连接在 YAML 的 `tdengine.dsn` 中设置；该工具包装器不自动传入实例的 `taos.cfg`：

```bash
./taosgengreen -c ./example.yaml
```

## 配置管理

首次启动时，以 `--config` 指定的文件作为配置输入；后续维护实例目录中的 `cfg/green.json`。两份文件各有用途，不自动同步。

| 实例内路径 | 内容 |
| --- | --- |
| `cfg/green.json` | 日常维护的实例配置 |
| `cfg/generated/` | 生成的组件配置及节点身份文件 `node-identity.json` |
| `data/` | 默认数据目录；显式配置 `taosd.dataDir` 可替换 taosd 的数据目录 |
| `log/` | 后台主管进程、初始化过程和各组件的日志 |
| `tmp/`、`run/` | 临时文件、实例锁和控制套接字等 |

将 taosd 调优参数写到 `taosd` 对象中，taosExplorer 环境变量写到 `env.explorer`。将以下示例字段合并到现有实例 JSON 配置中时，保留原来的 `nodes` 和其他配置：

```json
{
  "taosd": {
    "numOfLogLines": 1000000,
    "enableCoreFile": 1
  },
  "env": {
    "explorer": {
      "EXPLORER_SKIP_REGISTER": "true"
    }
  },
  "resources": {
    "cpu_cores": 4,
    "memory_gib": 8
  }
}
```

`taosd` 参数按所用 TDengine TSDB 企业版的要求设置。地址、端口、日志目录和临时目录由启动器管理；生成的配置文件由启动器更新，日常配置修改应写入 `cfg/green.json`。

`env.explorer` 中的环境变量值使用字符串，变量名须在支持范围内；连接和目录相关的受管理变量仍由启动器设置。`EXPLORER_SKIP_REGISTER` 为字符串 `"true"` 时跳过 taosExplorer 注册流程；使用模板部署时，检查该设置是否符合需要。

| 修改内容 | 生效方式 |
| --- | --- |
| taosd 调优参数 | `./taosctl restart taosd` |
| taosExplorer 环境变量 | `./taosctl restart explorer` |
| 多个组件的配置 | 分别重启相关组件，或执行 `./taosctl restart` |
| 资源限额、允许修改的共享端口 | `./taosctl restart` |

`restart <组件>` 重新读取实例 JSON 配置，并生成该组件的配置文件。普通 `start` 保留已运行组件；要使配置修改生效，使用相应的重启命令。

### 多级存储

新实例可在首次部署配置的 `taosd` 对象中设置 `dataDir` 数组。以下示例配置两个第 0 层数据目录，第一个为主目录：

```json
{
  "nodes": {
    "node1": "localhost"
  },
  "taosd": {
    "dataDir": [
      "/mnt/data1 0 1",
      "/mnt/data2 0 0"
    ]
  }
}
```

每项依次填写绝对路径、存储层级和是否为主目录的标志。存储层级取值为 `0`、`1`、`2`，从 0 连续填写，且必须有且只有一个第 0 层主目录。使用多级存储时，同时遵循所用 TDengine TSDB 版本的数据保留策略和存储规则。

首次启动前，准备已存在、可写、为空且非软链接的目录。各目录不能互为上级或下级目录，并须与程序目录、配置目录和日志目录分开。此设置只替换 taosd 的数据目录，其余组件的数据和日志仍由实例目录管理。

:::warning

首次启动后，数据目录列表写入节点身份文件。已有实例须保留该列表，修改或删除列表会被拒绝。迁移已有数据需另行制定方案；备份和换包时应同时包含所有外置数据目录。

:::

### 资源限额

`resources.cpu_cores` 与 `resources.memory_gib` 须同时设置为正整数。上述 `4`、`8` 表示本机实例的后台组件及其子进程合计最多使用相当于 4 个逻辑 CPU 的时间，以及 8 GiB 内存。这是本机实例的合计上限，不是单个组件的上限或整个集群的总上限，也不绑定 CPU、不预留资源。按实际负载设置内存上限，超限可能触发 OOM。

省略 `resources` 或设为 `{}`，表示启动器不对实例设置资源限额。启用限额需要 systemd、`busctl`、可用的 CPU 和内存控制器，以及创建临时 scope 的权限。启动器建立 scope 并读回确认限额后，才启动新组件；失败时查看 `log/supervisor.out`。修改或关闭限额后，重启整个实例。

## 维护与排障

### 同版本换包

以下流程用于更换相同 TDengine TSDB 版本的程序包，且实例使用外置实例目录。跨版本升级、滚动升级及回退，须按目标版本的发行说明确认兼容性和操作步骤。

1. 暂停写入，在旧包的快捷命令目录执行 `./taosctl stop`，用 `./taosctl status` 确认各组件已停止。
2. 备份完整实例目录，以及通过 `taosd.dataDir` 额外指定的数据目录，保留旧包及备份。
3. 将新包解压到新目录，在新包的 `green/` 下指定原实例目录启动：

   ```bash
   python3 ./taos-instance.py start --instance-dir /data/tsdb-green
   ```

4. 检查各组件的运行状态、集群节点状态和已知数据，再按 Shell 别名一节切换命令绑定，确认后恢复写入。

沿用原实例时省略 `--config`、`--node` 和 `-i`，启动器读取已有配置和节点身份。采用默认实例目录的部署，应先备份整个旧解压目录，再按部署方案将配置、节点身份文件和数据离线迁移到独立目录。

### 更新启动器

仅替换 `taos-instance.py` 时，保留实例配置和数据，在原位置替换脚本后执行：

```bash
./taosctl status
./taosctl restart
./taosctl status
```

首次状态检查可能提示后台主管进程（`supervisor`）与磁盘上的启动器（`launcher on disk`）不一致；重启整个实例后，确认两者的版本及代码指纹一致，五个组件的状态均为 `active`。代码指纹取自脚本 SHA-256 值的前 12 位。`./taosctl -v` 仅显示磁盘上的启动器版本；启动器版本与 TDengine TSDB 产品版本分别管理。

### 常见问题

| 现象 | 检查与处理 |
| --- | --- |
| 配置或路径校验失败 | 按终端提示核对首次部署的 `--config` 文件或实例目录中的 `cfg/green.json`、hostname 解析、目录权限和节点身份 |
| 部分组件未启动或已退出 | 查看 `log/supervisor.out` 及对应组件日志，处理后执行 `./taosctl start <组件>` |
| 首次初始化失败 | 查看 `log/initialize.out`，处理后在 `node1` 执行 `./taosctl start -i` |
| 终端找不到绿色命令 | 先用 `./taosgreen` 等入口，再检查 Shell 别名及其实际路径 |
| 客户端连接失败 | 核对生成的 `taos.cfg` 中的 `firstEp`、地址解析、实际端口及目标服务状态 |
| 资源限额失败 | 查看后台主管进程日志中的 scope 信息，核对 systemd、控制器和运行账号权限 |

验证绿色实例与已有 TDengine TSDB 安装并存时，在绿色实例启动前、运行中和停止后，分别用原客户端、原连接地址查询已有实例。验证绿色实例时，使用独立测试库和数据源。

### 移除实例

先停止目标实例并确认各组件已停止，再按数据保留要求归档。外置实例目录与程序目录可分别处理；采用默认实例目录时，程序和实例数据都在解压根目录，移除程序前须一并核对数据备份。

清除运行账号 Shell 配置中指向该实例的 `# BEGIN TSDB GREEN ALIASES` 至 `# END TSDB GREEN ALIASES` 区块，或将别名切换到仍在使用的实例。移除绿色实例时，仅处理其自身目录，保留已有的 TDengine TSDB 系统安装；从运行中的集群移除单个 DNode，仍按集群运维流程执行。

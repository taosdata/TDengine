---
title: Anode 管理
sidebar_label: Anode 管理
description: 介绍 Anode 管理指令
---

import Tabs from '@theme/Tabs';
import TabItem from '@theme/TabItem';
import PkgListV3 from "/components/PkgListV3";

本节介绍安装版 TDgpt Anode 的服务启停、模型启停、日志位置、目录结构和基本注册管理方法。

### 启停 Anode 服务

<Tabs>
<TabItem label="Linux 系统" value="linux-service">

Linux 系统中安装 Anode 以后会自动创建 `taosanoded` 服务，用户可使用 `systemd` 来管理 Anode 服务，使用如下命令启动、停止、检查 Anode 运行状态。

```bash
systemctl start  taosanoded
systemctl stop   taosanoded
systemctl status taosanoded
```

</TabItem>
<TabItem label="Windows 系统" value="windows-service">

Windows 安装完成后会自动注册 `Taosanode` 服务，推荐优先通过 Windows 服务或安装目录下的批处理脚本管理。

| 方式 | 命令 | 说明 |
| --- | --- | --- |
| Windows 服务 | `net start Taosanode` | 启动服务 |
| Windows 服务 | `net stop Taosanode` | 停止服务 |
| Windows 服务 | `sc query Taosanode` | 查看服务状态 |
| 批处理脚本 | `C:\TDengine\taosanode\bin\start-taosanode.bat` | 启动服务并等待就绪 |
| 批处理脚本 | `C:\TDengine\taosanode\bin\stop-taosanode.bat` | 停止服务 |
| 批处理脚本 | `C:\TDengine\taosanode\bin\status-taosanode.bat` | 查看服务状态 |

</TabItem>
</Tabs>

### 启停时间序列基础模型服务

<Tabs>
<TabItem label="Linux 系统" value="linux-model">

提供时序基础模型服务需要占用较大的内存资源。为避免启动过程中资源不足导致失败，暂不提供自动启动时间序列基础模型的功能。若需要体验时序基础模型服务，请手动执行如下命令。

```bash
# 启动涛思时序数据基础模型
start-model tdtsfm
# 启动 Time-MoE 基础模型
start-model timemoe
```

```bash
# 停止涛思时序数据基础模型
stop-model tdtsfm
# 停止 Time-MoE 基础模型
stop-model timemoe
```

> 上述命令只在安装版本中可用，使用 Docker 镜像和云服务，该命令不可用。更多信息请参考 [时序模型服务启动和停止脚本](./06-dev/03-tsfm/index.md#时序模型服务启动和停止脚本)。
>
> 当前安装版 `start-model` / `stop-model` 脚本会直接使用安装目录下主虚拟环境的 Python：
> Linux 为 `<install_dir>/venv/bin/python3` 或 `<install_dir>/venv/bin/python`。如果主虚拟环境缺失，脚本会直接报错，不再回退到系统 PATH 中的 Python。

</TabItem>
<TabItem label="Windows 系统" value="windows-model">

Windows 安装完成后，可通过安装目录下脚本管理模型服务。

| 场景 | 命令 | 说明 |
| --- | --- | --- |
| 启动单个模型 | `C:\TDengine\taosanode\bin\start-model.bat tdtsfm` | 启动指定模型 |
| 停止单个模型 | `C:\TDengine\taosanode\bin\stop-model.bat tdtsfm` | 停止指定模型 |
| 查看模型状态 | `C:\TDengine\taosanode\bin\status-model.bat` | 查看全部模型状态 |
| 启动全部已存在模型目录 | `C:\TDengine\taosanode\bin\start-model.bat all` | 批量启动当前已导入模型 |
| 停止全部模型 | `C:\TDengine\taosanode\bin\stop-model.bat all` | 批量停止全部模型 |

Windows 模型脚本会固定使用主虚拟环境 `C:\TDengine\taosanode\venvs\venv\Scripts\python.exe`。如果主虚拟环境缺失，脚本会直接报错，不会回退到系统 Python。

</TabItem>
</Tabs>

### 目录及配置文件说明

<Tabs>
<TabItem label="Linux 系统" value="linux-layout">

安装完成后，Anode 主体目录结构如下：

| 目录/文件 | 说明 |
| --- | --- |
| /usr/local/taos/taosanode/bin | 可执行文件（脚本）目录 |
| /usr/local/taos/taosanode/resource | 资源文件目录，链接到文件夹 /var/lib/taos/taosanode/resource/ |
| /usr/local/taos/taosanode/lib | 库文件目录 |
| /usr/local/taos/taosanode/model/ | 模型文件目录，链接到文件夹 /var/lib/taos/taosanode/model |
| /var/log/taos/taosanode/ | 日志文件目录 |
| /etc/taos/taosanode.config.py | 配置文件 |

</TabItem>
<TabItem label="Windows 系统" value="windows-layout">

Windows 默认安装目录为 `C:\TDengine\taosanode`，关键目录如下：

| 目录/文件 | 说明 |
| --- | --- |
| `C:\TDengine\taosanode\bin` | 可执行脚本和服务包装脚本 |
| `C:\TDengine\taosanode\cfg` | 配置文件和安装状态文件 |
| `C:\TDengine\taosanode\lib` | Python 业务代码 |
| `C:\TDengine\taosanode\log` | 安装日志、服务日志、模型日志 |
| `C:\TDengine\taosanode\model` | 模型目录 |
| `C:\TDengine\taosanode\venvs` | 主虚拟环境和模型虚拟环境 |
| `C:\TDengine\taosanode\python` | 外部离线 tar 导入时落地的 Python runtime 目录 |

Windows 关键日志如下：

| 日志文件 | 说明 |
| --- | --- |
| `C:\TDengine\taosanode\log\install.log` | 安装日志 |
| `C:\TDengine\taosanode\log\uninstall.log` | 卸载日志 |
| `C:\TDengine\taosanode\log\taosanode-service.log` | 主服务管理日志 |
| `C:\TDengine\taosanode\log\model_*.log` | 模型服务日志 |

</TabItem>
</Tabs>

#### 配置说明

<Tabs>
<TabItem label="Linux 系统" value="linux-config">

配置文件 `taosanode.config.py` 默认位于 `/etc/taos/` 目录下。`v3.4.1.0` 及之后版本由 Gunicorn 驱动运行，此前版本使用 uWSGI 和 `taosanode.ini`。

同一个文件被两个进程读取：Gunicorn 通过启动参数 `-c` 直接加载，Anode 应用通过环境变量 `TDGPT_CONF` 读取。修改配置后需要重启 `taosanoded` 才会生效。文件内按使用方分为五段，便于判断配置项归属：

| 分段 | 读取方 | 主要内容 |
| --- | --- | --- |
| 平台与安装路径 | 所有进程 | `base_dir`、`log_dir`、`data_dir` |
| HTTP 服务端 | Gunicorn，Windows 为 Waitress | 监听地址、进程与线程数、请求准入控制、超时、日志、`waitress_config` |
| 应用 | Anode 应用 | 应用日志、模型目录、日志级别、`draw_result` |
| 服务管理 | 服务管理脚本 | `timeouts` 中的启动、模型就绪与关闭超时 |
| 时序基础模型 | 模型服务 | `models`、模型虚拟环境目录、模型相关超时 |

主要配置项如下：

| 配置项 | 默认值 | 说明 |
| --- | --- | --- |
| `bind` | `0.0.0.0:6035` | 服务监听地址与端口 |
| `workers` | `2` | Gunicorn 工作进程数，Windows 不生效 |
| `worker_class` | `sync` | `threads` 大于 1 时 Gunicorn 自动使用 `gthread` 工作模式 |
| `threads` | 由准入控制参数推导 | 每个进程的线程数，Windows 的 `waitress_config['threads']` 复用同一数值 |
| `max_requests` | `1000` | 单个工作进程处理的请求数上限，达到后自动重启以回收内存 |
| `max_requests_jitter` | `50` | 重启阈值的随机抖动，避免多个工作进程同时重启 |
| `timeout` | `1200` | Gunicorn 工作进程存活检测时间，不是单个请求的超时时间 |
| `keepalive` | `1200` | 空闲长连接的保持时间 |
| `app_log` | `/var/log/taos/taosanode/taosanode.app.log` | Anode 应用日志路径 |
| `model_dir` | `/usr/local/taos/taosanode/model/` | 模型存储目录 |
| `log_level` | `DEBUG` | 应用日志级别，可选 `DEBUG`、`INFO`、`CRITICAL`、`ERROR`、`WARN` |
| `draw_result` | `False` | 是否绘制分析结果 |

##### 请求准入控制

Anode 的分析接口支持并发准入控制，默认关闭。开启后，同一进程内同时执行的分析请求数不超过 `max_concurrent_requests`，超出的请求按先入先出顺序排队，队列深度上限为 `max_queued_requests`。

| 配置项 | 默认值 | 说明 |
| --- | --- | --- |
| `request_limiter_enabled` | `False` | 是否开启准入控制 |
| `max_concurrent_requests` | `8` | 每个进程同时执行的分析请求上限 |
| `max_queued_requests` | `32` | 等待队列深度，每个排队请求占用一个线程及其请求体 |
| `queue_wait_ratio` | `0.9` | 排队等待时间占调用方超时时间的比例 |
| `queue_wait_min` | `5` | 排队等待时间下限，单位秒 |
| `caller_default_timeout` | `60` | 调用方未指定 `timeout` 时采用的超时时间，单位秒，需与 `taosd` 侧的 `ANALY_DEFAULT_TIMEOUT` 一致 |
| `limit_reserve_threads` | `2` | 在并发上限与队列容量之外预留的线程数 |

排队等待时间由调用方自身的超时时间推导：请求选项中的 `timeout`（未指定时使用 `caller_default_timeout`）乘以 `queue_wait_ratio`。等待上限同样由调用方决定，最多为 1200 × `queue_wait_ratio`（默认 0.9 时为 1080 秒），因此无需单独设置上限。`timeout` 超出 1–1200 秒范围或无法解析时，同样使用 `caller_default_timeout`。调用方超时时间不大于 `queue_wait_min` 时请求不进入队列：有空闲槽位则立即执行，所有槽位都在执行时才返回 `BUDGET_TOO_SMALL`。`timeout` 的用法参见 [常见问题](./07-faq.md)。

线程数按下列规则推导，Windows 复用同一结果：

```python
# 开启准入控制：线程数需覆盖并发上限、队列容量与预留线程
threads = max_concurrent_requests + max_queued_requests + limit_reserve_threads
# 关闭准入控制：回退到按 CPU 核数计算的线程数
threads = max(multiprocessing.cpu_count() // 8 + 1, 2)
```

线程池跟随实际生效的开关值，包括 `TDGPT_REQUEST_LIMITER` 覆盖：Gunicorn 在启动时读取配置文件，因此由该文件自行解析这个环境变量。若线程池按关闭状态推导，其值会小于 `max_concurrent_requests`，此时准入控制将无法拒绝任何请求。升级安装后，请先将 `taosanode.config.py.new` 合并到 `/etc/taos/taosanode.config.py`：安装脚本在已有配置文件时不会覆盖它，只会把新文件写成 `.new`，合并之前配置文件不会解析 `TDGPT_REQUEST_LIMITER`，线程池仍按关闭状态推导。

由于 Gunicorn 以多个工作进程运行，服务级并发上限为 `workers × max_concurrent_requests`，服务级队列容量为 `workers × max_queued_requests`。

准入控制拒绝请求时返回 HTTP `503`，响应体包含 `msg`、`rows` 和 `reason` 字段，响应头带有 `Retry-After`：

| `reason` | 触发条件 | `Retry-After` |
| --- | --- | --- |
| `QUEUE_FULL` | 等待队列已满，未进入排队 | `5` |
| `QUEUE_TIMEOUT` | 排队时间达到等待上限 | 等待上限的秒数，最多 `60` |
| `BUDGET_TOO_SMALL` | 调用方超时时间不大于 `queue_wait_min`，且所有槽位都在执行 | `5` |

需要临时关闭准入控制而不修改配置文件时，可在启动 `taosanoded` 前设置环境变量 `TDGPT_REQUEST_LIMITER=off`；设置为 `on` 则在配置文件关闭时强制开启，并按准入控制规模重新计算线程数。服务启动日志会记录准入控制是否开启，关闭时还会列出不再生效的准入控制配置项。

#### 提示

配置文件中的其余 Gunicorn 设置请参考 [Gunicorn 官方文档](https://gunicorn.org/reference/settings/)。

关闭准入控制后，超出线程数的请求会进入 Gunicorn 自身的等待队列，该队列没有长度上限、没有等待超时，也无法通过日志观察，因此生产环境建议开启准入控制。

</TabItem>
<TabItem label="Windows 系统" value="windows-config">

Windows 配置文件默认位于：

```text
C:\TDengine\taosanode\cfg\taosanode.config.py
```

Windows 主服务使用 Waitress 运行，配置项与 Linux 相同，仅默认路径不同。线程数由 `threads` 统一推导，`waitress_config` 直接复用该值：

```python
threads = max(multiprocessing.cpu_count() // 8 + 1, _queue_threads)

waitress_config = {
    'threads': threads,
    'channel_timeout': 1200,
    'connection_limit': 1000,
    'cleanup_interval': 30,
    'log_socket_errors': True,
}
```

Waitress 以单进程运行，同一台机器上不存在多个工作进程，因此服务级并发上限即为 `max_concurrent_requests`，服务级队列容量即为 `max_queued_requests`。

</TabItem>
</Tabs>

### Anode 基本操作

用户可通过 TDengine 的命令行工具 `taos` 进行 Anode 的管理。执行下述命令都需要确保 `taos` shell 工作正常。相关系统信息也可参见 [SHOW ANODES](../../05-tdengine-sql/09-system-info/03-show.md#show-anodes)。

#### 创建 Anode

```sql
CREATE ANODE {node_url}
```

`node_url` 是提供服务的 Anode 的 URL 字符串。Anode 启动后需要注册到 TDengine 集群中才能提供服务。不建议将 Anode 同时注册到两个集群中。

**URL 格式要求**

URL 须满足以下所有条件：

- 协议前缀必须为 `http://` 或 `https://`。不带协议的 `host:port` 格式及其他协议（如 `file://`、`ftp://`）将被拒绝。
- 默认情况下，解析到私有或内网地址的 URL **被允许**。如需拒绝此类地址，在 `taos.cfg` 中将 `anodeAllowInternalUrl` 设置为 `false` 并重启 `taosd`。受限范围包括：回环地址（`127.0.0.0/8`、`::1`）、链路本地地址（`169.254.0.0/16`、`fe80::/10`）及 RFC-1918 私有地址段（`10.0.0.0/8`、`172.16.0.0/12`、`192.168.0.0/16`）。

示例：

```sql
CREATE ANODE 'http://192.168.1.50:6035'
```

**限制 Anode URL 只能使用公网地址**

在 TDengine 服务端不应连接内部服务的环境中（例如多租户或云端部署），可在 `taos.cfg` 中将 `anodeAllowInternalUrl` 设置为 `false` 并重启 `taosd`：

```ini
anodeAllowInternalUrl false
```

| 参数 | 作用范围 | 默认值 | 说明 |
|------|---------|--------|------|
| `anodeAllowInternalUrl` | taosd | `true` | 允许 `CREATE ANODE` 使用解析到私有或内网地址的 URL。设置为 `false` 后将拒绝回环、链路本地及 RFC-1918 地址。可通过 `ALTER ALL DNODES 'anodeAllowInternalUrl' '0'` 热更新，无需重启。 |

#### 查看 Anode

列出集群中所有的数据分析节点，包括其 `id`、`url`、`status`、创建与更新时间等属性。

```sql
SHOW ANODES;
```

```sql
taos> SHOW anodes;
  id |     url          | status |       create_time       |       update_time       |
=======================================================================================
  1  | 192.168.0.1:6035 | ready  | 2024-11-28 18:44:27.089 | 2024-11-28 18:44:27.089 |
Query OK, 1 row(s) in set
```

#### 查看可用分析模型

```sql
SHOW ANODES FULL;
```

```sql
taos> SHOW anodes FULL;
     id      |            type            |              algo              |
============================================================================
           1 | anomaly-detection          | grubbs                         |
           1 | anomaly-detection          | lof                            |
           1 | anomaly-detection          | shesd                          |
           1 | anomaly-detection          | ksigma                         |
           1 | anomaly-detection          | iqr                            |
           1 | forecast                   | arima                          |
           1 | forecast                   | holtwinters                    |
           1 | forecast                   | tdtsfm_1                       |
           1 | forecast                   | timemoe-fc                     |
Query OK, 9 row(s) in set
```

列表中的算法分为异常检测与预测分析两类；具体条目以当前节点实际加载结果为准。常见内置模型如下：

| 类型 | 模型名称 | 说明 |
| --- | --- | --- |
| 异常检测 | `grubbs`      | 基于数学统计学检测模型 |
| 异常检测 | `lof`         | 基于密度的检测模型 |
| 异常检测 | `shesd`       | 季节性 ESD 算法模型 |
| 异常检测 | `ksigma`      | 数学统计学检测模型 |
| 异常检测 | `iqr`         | 数学统计学检测模型 |
| 预测分析 | `arima`       | 移动平均自回归预测算法 |
| 预测分析 | `holtwinters` | 多次指数平滑预测算法 |
| 预测分析 | `tdtsfm_1`    | 涛思时序数据基础模型 v1.0 版本 |
| 预测分析 | `timemoe-fc`  | Time-MoE 时序基础模型的预测能力 |

相关算法的具体介绍和使用说明见后续章节。若部署了预训练示例模型或其他自定义模型，也可能出现在 `SHOW ANODES FULL` 结果中。

#### 刷新分析算法列表缓存

```SQL
UPDATE ANODE {anode_id}
UPDATE ALL ANODES
```

#### 删除 Anode

```sql
DROP ANODE {anode_id}
```

删除 Anode 只是将 Anode 从 TDengine 集群中移除。Linux 环境下，管理 Anode 的启停仍然需要使用 `systemctl` 来操作，卸载 Anode 需要使用 `rmtaosanode` 命令。Windows 环境下，删除 Anode 不会停止本机 `Taosanode` 服务，也不会卸载本机安装；服务启停请使用安装目录下脚本或 Windows 服务命令，卸载请使用安装包卸载程序。

# TDgpt 基础模型升级与兼容性排查

适用于使用共享 TSFM runtime 的 TDgpt。示例以资源发布版 `1.0.1`、旧 runtime `1.0.0` 和 Moirai 为例。下次发版时，用候选包的实际版本和目标平台替换示例值。

**现场先查本机，再查清单，最后跑一次预测。** 如果 `resource verify all` 通过，旧模型正在运行且预测正常，优先排查清单地址、格式和发布内容。仅凭列表报错就更换 Python 或重新下载权重，可能中断正常服务。

## 1. 一次请求走到哪里

```mermaid
flowchart TD
    A[管理页或其他客户端] --> B[GET foundation-models]
    B --> C[resource check 指定发布版]
    C --> D{发布清单可读且格式受支持？}
    D -->|是| E[按平台和架构选资源，比对本机摘要]
    E --> R{默认列表且旧 runtime 通过本机校验？}
    R -->|是，摘要不同| S[标为已安装，另列可升级版本]
    R -->|其他情况| F[合并本地运行状态、部署时间和异步任务]
    S --> F
    F --> G[200 发布资源列表]
    D -->|否| H{指定了版本或仓库？}
    H -->|是| I[返回原始 500 或 504]
    H -->|否| J[resource list 读取本机]
    J -->|读取失败| I
    J -->|可读| K[200 本机资源列表，catalog_available 为 false]
    K --> L[按模型名称启动或停止]
    G --> L
    L --> M[核对文件、进程和任务，提交异步操作]
    M --> N[启动时校验本机 runtime 和模型文件]
    N --> O[模型 worker 就绪]
    P[POST /forecast] --> Q[预测算法调用已运行的 worker]
    O --> Q
```

IDMP 的请求入口是 `GET /tdgpt/api/v1/foundation-models`。代理转给 TDgpt 的 `GET /api/v1/foundation-models`，默认端口为 `6035`。以下命令直接访问目标 TDgpt 实例，便于把代理、发布站和本机问题分开定位。

| 操作 | 数据来源 | 怎样判断结果 |
| --- | --- | --- |
| 默认 HTTP 列表 | REST 选定默认资源版，CLI 查询发布站，再读本机和 SQLite | 正常列出可下载资源。清单失败且本机可读时返回 `data.catalog_available=false`，只列本机校验通过的资源 |
| 指定 `release` 或 `resource_base_url` 的 HTTP 列表 | 按指定条件执行 `resource check` | 清单检查失败返回 500，检查超时返回 504。发布验收应执行一次显式查询 |
| `taosanodectl resource check` | 省略 `--release` 时读随包的 `share/tsfm/tsfm-release.json` | 核对安装包实际携带的版本和资源 |
| `taosanodectl resource check --release 1.0.1` | 读取该版本发布清单 | 复核发布站内容及本机安装摘要。CLI 失败时非零退出 |
| `resource list` / `GET .../moirai` | 本机目录、安装记录、进程和任务 | 详情返回 `install_status`、`service_status`、`deployed_at`。该模型无本地记录时可返回 404 |
| `POST .../start`、`POST .../stop` | 本机进程、安装记录、SQLite 状态机 | 202 表示已受理。再查任务终态及实际 worker 状态 |
| `POST /forecast` | 按算法名调用已运行的 worker | 检查 `rows` 和 `res`。模型列表成功与推理成功各有独立验收条件 |
| 下载、`download-start`、runtime 升级 | 需要可用的目标清单、资源包和摘要 | 本机列表回退只提供查询能力。下载和升级各自执行目标校验 |

默认列表对 `check` 和 `list` 各设 `min(tsfm_resource_exec_timeout, 20 秒)` 的子进程上限，给 60 秒代理超时留出余量。显式查询使用配置的执行超时，默认 120 秒。清单正常而本机读取失败时仍返回发布列表，缺失的 `service_status` 表示状态未知。

## 2. 升级涉及哪些版本

| 对象 | 从哪里取值 | 升级时核对什么 |
| --- | --- | --- |
| TDgpt 程序与 CLI | `taosanodectl --version`、安装包或镜像标识 | 运行中的 REST 服务与其实际调用的 CLI 应来自同一候选包。优先检查服务进程的 `PATH` |
| 资源发布版 `release` | `DEFAULT_RESOURCE_RELEASE`，示例为 `1.0.1` | 普通列表默认查询一个具体版本。`latest` 可用于 runtime 目标查询，提交升级要用解析出的具体版本和 SHA-256 |
| 资源清单 `schema_version` | 发布 JSON 顶层 | 当前解析器支持 1、2。schema 1 从发布版目录取文件。schema 2 模型声明 `path=models/<file>`，从相邻的共享 `models/` 目录取权重，runtime 仍放在发布版目录 |
| 共享 runtime | `tsfm_venv/manifest.json`、`requirements.lock`、`.tdgpt-install-complete.json` | 核对本地 manifest 格式、平台、架构、依赖摘要、解释器及完成标记。runtime 的本地 schema 与发布清单 schema 分开演进 |
| 模型权重 | `tsfm_model_dir/<模型名>` 和 `resource_dir/state/models/<模型名>.json` | `model_id`、`model_version`、资源 `version` 和归档 SHA-256 分别记录。资源版 `1.0.1` 可继续引用 `1.0.0` 的模型 |

发布地址模板为 `<base>/tdengine-tdgpt-enterprise/tsfm/<release>/tdengine-tdgpt-tsfm-release-<release>.json`。核对请求参数、`TDGPT_RESOURCE_BASE_URL` 和 `resource_base_url` 配置，默认站点为 `https://downloads.taosdata.com`。配置其他站点时，网络或 JSON 读取失败可能重试默认站点。查日志中的实际来源，尤其是 `Primary resource URL failed`。拿到 JSON 后发现 schema 不支持，会直接拒绝该清单。

### 升级现场：清单读取成功，页面仍要求安装 runtime

现场日志显示 `built=3.12.12 actual=3.12.16`、`runtime_id=tsfm-runtime-1.0.0` 和 `TSFM runtime validated`。`resource check` 读取了 `1.0.1`，本机归档摘要与目标不同，因此报告 `outdated`。旧列表返回 `model_state=missing`，IDMP 也会直接将 `state=outdated` 解释为未安装。此时再次调用 `runtime/download` 可能因已有目录且默认禁止替换而失败。

在同一实例上对照三条请求，确认当前就绪状态和升级目标。

| 请求 | 旧 runtime 通过校验时的预期结果 |
| --- | --- |
| `GET /api/v1/foundation-models` | `data.release=1.0.1`，本机共享 runtime 的 `state=installed`、空闲时 `model_state=idle`、`version=1.0.0` |
| `GET /api/v1/foundation-models?release=1.0.1` | 按目标归档比较，通常返回 `state=outdated`、`version=1.0.1`。目标下载失败时返回 `state=failed` 和任务错误 |
| `GET /api/v1/foundation-models/runtime` | 从 `data` 读取当前版本 `installed.version` 和目标包版本 `target.version`。默认使用随包推荐清单，可加 `?release=1.0.1` 核对指定目标 |

旧包的 `installed.runtime_id=tsfm-runtime-1.0.0` 对应 `installed.version=1.0.0`。自定义标识无法确定版本时，`installed.version` 为 `null`。本机校验失败时 `installed` 为 `null`，原因见 `installed_error`。`target` 为 `null` 时查看 `target_error`。

发布清单可以复用已有的 runtime 包。例如，清单 `target.release=1.0.2` 可以指向 `target.version=1.0.1`。页面展示目标包版本 `1.0.1`，发起升级时提交清单版本 `1.0.2` 和 `target.sha256`。

若下载 1.0.1 失败，默认列表仍将校验通过的 1.0.0 报告为已安装。`error` 保留目标任务的报错，下载或导入中的任务继续显示进度。升级判断统一读取 `/runtime` 的 `data.upgrade_available`。

默认列表仅在 `resource list` 验证共享 runtime 成功时复用旧版。旧安装缺少归档大小和摘要时，这两个字段可能为 `null`，部分 IDMP 版本会把大小显示为 `0 KB`。运行环境就绪后按第 3 节复测启动和预测。有升级计划时按第 4 节操作。

**另一种故障：清单解析失败。** 旧 CLI 只识别 schema 1，REST 默认已指向 `1.0.1`，线上文件采用 schema 2。发布站返回 HTTP 200，CLI 仍报 `unsupported resource release manifest`。旧列表接口随即返回 500，跳过本机状态合并。显式查询 `1.0.0` 可用于对照。[缺陷与复现证据](https://project.feishu.cn/taosdata_td/defect/detail/7213076408)

### Python 兼容判断

`built` 取自共享 runtime 的 `manifest.json` 中的 `python_version`，`actual` 取自该 venv 里的 Python 进程。登录终端的 `python3 --version` 可能来自另一个解释器。当前要求主版本和次版本一致，实际补丁号大于或等于构建补丁号。

| built | actual | 版本检查结果 |
| --- | --- | --- |
| 3.12.12 | 3.12.12 | 通过 |
| 3.12.12 | 3.12.16 | 通过，继续验证依赖与预测 |
| 3.12.16 | 3.12.12 | 拒绝，选择匹配的解释器或保留与旧解释器匹配的 runtime |
| 3.12.12 | 3.13.0 | 拒绝，准备对应 Python 次版本的 runtime |

## 3. 现场检查与判定

在目标节点或容器中，以服务运行用户执行。下例使用 POSIX shell。Windows 使用安装目录下的 `bin\taosanodectl.bat` 和 `curl.exe`，地址、端口及 TLS 按部署配置填写。

```sh
BASE=http://127.0.0.1:6035
API="$BASE/api/v1/foundation-models"
REL=1.0.1
taosanodectl --version
taosanodectl resource list --format json
taosanodectl resource verify all
taosanodectl model status all --format json
curl -sS -i "$API/moirai"
curl -sS -i "$API/runtime"
```

先记录运行中的模型集合与版本。`resource list` 的 `runtime` 为空时，查看 `GET .../runtime` 的 `data.installed_error`。`installed` 表示本地 runtime 信息，`target` 表示候选包信息，`target_error` 表示目标解析失败。即使模型目录通过校验，其 worker 仍需共享 runtime 才能重新启动。

```sh
taosanodectl resource check --format json
taosanodectl resource check --release "$REL" --format json
curl -sS -i "$API?release=$REL"
curl -sS -i "$API"
```

| 看到的现象 | 下一步 |
| --- | --- |
| 随包检查成功，指定发布版失败 | 对照实际 URL、网络、`schema_version`、`file` 和 `path`。留存 CLI 退出码和错误正文 |
| 默认请求 200 且 `catalog_available=false` | 当前处于本机模式。`data.release` 是尝试查询的发布版，已安装版本看各条目的 `version`。本机没有合格资源时 `resources` 可为空。恢复发布站后刷新即可重试 |
| 默认请求仍为 500 或 504 | 查看 REST 日志中的 `Resource check` 和 `Local resource view`，分别检查 CLI 路径、运行用户、权限、超时和本机 JSON。确认部署包包含本修复 |
| `state=outdated` | 对照 `resource verify all`、本地摘要和进程状态。CLI 和显式查询按目标发布版比较。默认列表中共享 runtime 仍为 `outdated` 时，检查本机 `resource list` 的 `runtime` 和 `runtime_id` |
| `TSFM runtime Python is incompatible` | 核对报错中的 built / actual。若提示解释器缺失，检查 venv 的 Python 链接和升级后的宿主路径 |
| `install_status=invalid`、`runtime import is incomplete` 或依赖摘要失败 | 分别核查模型必需文件、完成标记和 lock 文件。用已验证归档修复对应资源后再启服务 |
| 已安装但启动受阻 | 核对在途操作、`GET .../runtime` 的 `task`、worker PID 和端口。维护期间相关写操作可返回 409，进程状态无法确认时可返回 503 |

### 如何读 `resource check` 的 JSON 和日志

`resource check --release 1.0.1` 的 `resources[].version` 和 `digest` 来自目标清单。本机目录存在时，目标摘要不匹配或本机校验失败都可能返回 `outdated`。先用 `resource runtime-status tsfm_runtime` 看 `installed` 和 `installed_error`，再用 `resource verify tsfm_runtime` 单独核对本机校验结果。若本机是可用的 1.0.0，目标是 1.0.1，诊断查询返回 `outdated` 符合预期。包含 !4706 的默认 HTTP 列表在本机校验通过、目标比较为 `outdated` 时会返回 `state=installed` 和本机版本。

`--format json` 将结果写到 stdout，诊断日志写到 stderr。用 `--log-level debug` 时，匹配目标摘要的 `state/tasks/*.json` 不存在会记录 `ENOENT`，表示该目标暂无任务记录。排查时可以分开保存两路输出。

```sh
taosanodectl --log-level debug resource check --release 1.0.1 --format json > resource-check.json 2> resource-check.log
```

### 在验收环境验证启停与预测

以下以已停止的 Moirai 为例。已有运行中的服务先执行预测，用独立验收实例验证重启。记录初始状态，验收完成后恢复。

```sh
curl -sS -i -H 'Content-Type: application/json' -d '{"model_name":"moirai"}' "$API/start"
# 将下行的 TASK_ID 替换成上一步返回的 task_id，轮询到 completed 或 failed。
curl -sS "$API/TASK_ID/status"
curl -sS "$API/moirai"
```

详情显示 `service_status=running` 后执行预测。示例生成 512 个等间距样本，预期 `rows=5` 且 `res` 含五个时间戳和五个预测值。发布站可达和不可达时各执行一次。

```sh
python3 - <<'PY' | curl -sS -H 'Content-Type: application/json' --data-binary @- "$BASE/forecast"
import json
ts = [1700000000000 + 1000 * i for i in range(512)]
print(json.dumps({"algo": "moirai", "data": [ts, [float(i % 24) for i in range(512)]],
                  "schema": [["ts", "TIMESTAMP", 8], ["val", "DOUBLE", 8]],
                  "forecast_rows": 5, "start": ts[-1] + 1000, "every": 1000, "prec": "ms"}))
PY
```

```sh
curl -sS -i -H 'Content-Type: application/json' -d '{"model_name":"moirai"}' "$API/stop"
# 使用停止操作新返回的 task_id。
curl -sS "$API/TASK_ID/status"
curl -sS "$API/moirai"
```

预期停止任务完成，详情为 `stopped`。命令行等价操作为 `taosanodectl model start moirai` 和 `taosanodectl model stop moirai`。若列表正常而预测失败，查 `/list` 的算法注册、模型服务地址、进程日志及预测返回正文。

## 4. 下次发布前怎么验

1. **锁定输入。** 记录旧包和候选包标识、平台、架构、资源版、schema、runtime ID、Python built / actual、模型摘要和运行集合。在旧环境跑通一次预测并保存结果。
2. **同时校验程序与清单。** 对齐 REST 和 CLI 的 `DEFAULT_RESOURCE_RELEASE`、Linux 与 Windows 打包脚本、随包 JSON 和实际发布地址。旧版发布 URL 保留原有解析契约。新增 schema 时，先交付能读新旧格式的解析器，再切换默认版本。对仍受支持的旧包，用其自带 CLI 读取对应发布地址。
3. **保留旧数据升级程序。** 在验收环境复用原模型、共享 runtime、资源状态和持久化目录。容器升级应核对卷挂载和宿主 Python 路径。按第 3 节验证，记录 `outdated` 条目的实际本地校验结果。
4. **演练四种清单响应。** 在隔离环境为服务配置测试发布站，依次提供正常清单、不支持的数字 schema、非 JSON 内容和超时。网络隔离时覆盖配置站点与默认站点。用无参数 GET 验证本机回退，并用显式 GET 观察失败。发布站恢复后刷新默认列表，确认下载项重新出现。清单和本机同时不可读时，应保留错误。
5. **验证可用性。** 比对运行集合、模型版本与摘要，复测正在运行的模型、一次停止再启动和实际预测。单独验证新装时下载 runtime 和模型。记录任务终态、预测行数和日志，确认清单查询没有触发下载、替换或停止 worker。

### 如果本次还要升级共享 runtime

```mermaid
flowchart TD
    A[查询 runtime 的 installed 与 target] --> B{已安装有效且确需更新？}
    B -->|沿用| C[验证原有 worker 与预测]
    B -->|更新| D[提交具体 release 和 expected_sha256]
    D --> E[准备并校验新包，备份旧 runtime]
    E --> F[记录并停止运行中的模型]
    F --> G[切换 runtime 并验证摘要]
    G --> H[恢复原有 worker，复测预测]
    E -->|准备失败| I[检查失败原因，保留旧环境]
    F -->|失败| J[尝试从快照回滚]
    G -->|失败| J
    H -->|恢复 worker 失败| J
    J --> K{回滚完成？}
    K -->|是| C
    K -->|否| L[保留任务与备份，进入人工恢复]
```

查询 `GET .../runtime?release=1.0.1`，核对 `target.release`、`target.sha256`、平台、架构与 `upgrade_available`。首次安装走 `POST .../runtime/download`。已有有效 runtime 且决定升级时，等待模型操作完成，在维护窗口向 `POST .../runtime/upgrade` 提交 `release` 和 `expected_sha256`。已完成的相同目标可返回 200，新任务返回 202。

用 `GET .../runtime/upgrades/<task_id>` 查进度。`phase=rolled_back` 且 `rollback_status=completed` 表示旧环境已恢复，本次升级仍为失败。`phase=manual_intervention` 时保留现场、任务 ID 和快照，检查 `error` 与 `rollback_error`，确认恢复条件后使用 `POST .../runtime/upgrades/<task_id>/recover`。用 `GET .../runtime/snapshots` 查看备份。完成真实预测验收后再决定是否清理快照。

## 5. 发布记录模板与维护入口

| 记录项 | 升级前 | 升级后 |
| --- | --- | --- |
| 安装包 / 镜像、CLI 版本、平台和架构 | | |
| 随包与远端 release、schema、URL | | |
| runtime ID、SHA-256、Python built / actual | | |
| 模型名、版本、摘要、运行集合 | | |
| 默认和显式列表 HTTP 状态、回退标记 | | |
| 清单异常、恢复、启停任务、预测结果 | | |
| 升级任务、快照、回滚结果和日志位置 | | |

在 TDgpt 源码目录执行相关自动化回归。Linux 原生升级与回滚用例需在 Linux 上执行。

```sh
python -m pytest -q -rs tests/foundation_model_test.py tests/foundation_model_runtime_test.py \
  tests/foundation_model_sync_test.py tests/resource_manager_test.py tests/resource_manifest_test.py \
  tests/taosanodectl_test.py tests/runtime_upgrade_test.py tests/release_payload_test.py
```

- HTTP 路由、默认资源版与列表回退见 [app.py](../lib/app.py)、[response_event.py](../lib/tsfm/mgmt/response_event.py)、[foundation_model.py](../lib/tsfm/mgmt/foundation_model.py)。
- CLI 参数、清单加载、版本校验和升级状态见 [taosanodectl.py](../script/taosanodectl.py)、[resource_manager.py](../script/resource_manager.py)、[resource_manifest.py](../script/resource_manifest.py)、[runtime_upgrade.py](../script/runtime_upgrade.py)。
- 打包选版见 [Linux](../script/release.sh)、[Windows](win_release.py)。模型服务与推理见 [taosanode_service.py](../script/taosanode_service.py) 和 [TSFM 预测调用](../lib/taosanalytics/algo/tsfm.py)。
- 相关操作参见 [HTTP 接口](../doc/api.md)、[离线导入与模型验收](TDGPT-LITE-VALIDATION-CN.md)。

## 6. IDMP 更新接口

本节记录 TDgpt 提供的接口。IDMP 页面接入和发布站 latest 上线需要分别验收。

表中的路径以 `/foundation-models` 开头。直连 TDgpt 时加 `/api/v1`，经 IDMP 代理时使用 `/tdgpt/api/v1/foundation-models`。

| 操作 | 接口 | 返回与兼容性 |
| --- | --- | --- |
| 打开页面 | `GET /foundation-models?catalog=bundled` | 在现有列表结构上提供显式离线查询，读取随包清单和本机状态，保留未安装候选。旧客户端不传 `catalog` 时沿用现行行为。`catalog=bundled` 与 `release` 或 `resource_base_url` 同时出现返回 400 |
| 检查更新 | `GET /foundation-models/updates?release=latest` | 新增只读接口。一次解析 `latest`，用同一份固定清单比较 runtime 和模型。也接受具体 `release` 以核对指定目标 |
| 更新 runtime | `POST /foundation-models/runtime/upgrade` | 复用现有接口，传 `release` 和 `expected_sha256`，轮询 `GET /foundation-models/runtime/upgrades/{task_id}` |
| 替换模型 | `POST /foundation-models/download` | 复用现有入口，传 `model_name`、具体 `release` 和 `replace=true`。支持 `expected_sha256`，新页面提交时携带，旧调用可省略。轮询 `GET /foundation-models/{task_id}/status` |

### CLI 与 HTTP 对照

| 操作 | TDgpt 命令 | IDMP 调用 |
| --- | --- | --- |
| 核对本机和随包候选 | `taosanodectl resource list --format json` 查看本机，`taosanodectl resource check --format json` 用随包清单比较 | `GET /tdgpt/api/v1/foundation-models?catalog=bundled` 一次读取离线列表 |
| 检查新版本 | `taosanodectl resource updates --release latest --format json` | `GET /tdgpt/api/v1/foundation-models/updates?release=latest` |
| 核对固定发布版 | `taosanodectl resource updates --release 1.0.1 --format json` | `GET /tdgpt/api/v1/foundation-models/updates?release=1.0.1` |
| 单独排查 runtime | `taosanodectl resource runtime-status tsfm_runtime` | `GET /tdgpt/api/v1/foundation-models/runtime` |

`resource updates` 要求显式传 `--release`，与 HTTP 更新查询共用比较逻辑。TDgpt 服务所在机器执行联网查询，目标站可为内网镜像。CLI 查到包差异仍以 0 退出，查询失败以非零退出。JSON 写到 stdout，诊断写到 stderr。

### IDMP 读取哪些字段

IDMP 用离线列表的 `resources[].state` 和 `service_status` 展示本机安装和运行状态。用户点击检查后，按 `kind` 和 `name` 将更新结果关联到页面条目，读取 `installed.version`、`target.version` 和 `comparison` 展示版本与差异。TDgpt 负责读取清单、校验本机资源和比较摘要。用户确认后，IDMP 提交同次查询的 `data.release` 及所选条目的 `target.sha256`，按对应任务接口更新进度。

离线列表中的 `resources[].state` 表示本机状态，取 `installed`、`missing`、`invalid`。已安装条目的 `version` 来自本机，随包候选的版本另见 `bundled_version`。模型运行状态沿用 `service_status`，任务阶段通过 `operation_status` 和进度字段展示。本机状态读取失败时返回查询错误，避免将未知状态显示成未安装。随包清单不可读但本机可读时返回已知本机条目，并通过 `catalog_available=false` 标记候选列表不可用。

TDgpt 每次查询只读取一份本机资源清单和一份目标发布清单。复用 `resource list` 的本机校验逻辑以及 `resource check` 的清单解析和平台筛选逻辑，按 `kind` 和 `name` 汇总 runtime 与模型。点击检查时先解析 `latest` 指针，再读取一次固定版清单。比较时保留各自的本机校验结果、版本和摘要。现有 `resource check` 已将多个原因归入 `outdated`，统一更新查询直接返回目标条目和本机校验结果。

更新查询成功时返回 HTTP 200。下面仅列出运行环境和 Chronos 两项。离线列表、更新检查和超时的 JSON 示例见 [REST API 文档](../doc/api.md#idmp-update-query-responses)。

```json
{
  "status": "success",
  "data": {
    "release": "1.0.1",
    "resources": [
      {
        "kind": "runtime",
        "name": "tsfm_runtime",
        "installed": {"state": "installed", "version": "1.0.0"},
        "target": {"version": "1.0.1", "sha256": "556f49759847b5f80ef7381ec269be79b29269638c92250a5c33f70878765609"},
        "comparison": "different"
      },
      {
        "kind": "model",
        "name": "chronos",
        "installed": {"state": "installed", "version": "1.0.0"},
        "target": {"version": "1.0.0", "sha256": "1e831352cb335315bfb61d72b3c79bd9d0034b8799bc221370683f7726ace028", "required_runtime": "1.0.0"},
        "comparison": "same"
      }
    ]
  }
}
```

`comparison` 取 `same`、`different` 或 `unknown`。只有本机校验通过且两边摘要可比较时才返回 `same` 或 `different`。本机缺失、校验失败、摘要未知或目标缺失时返回 `unknown`。目标清单没有该资源时 `target=null`。页面结合本机状态判断是否可安装，结合摘要判断内容是否变化，结合可比较的包版本区分升级与回退。一次检查提供整份发布清单的对照，用户可以分别更新 runtime 或某个模型。带摘要的模型替换会校验本机共享 runtime，并根据目标的 `required_runtime` 检查包版本。三段数字版本按最低版本比较，其他格式要求完全相等。版本不足时，任务会提示所需和当前版本。版本相同但摘要不同可显示「包已变化」。

`latest` 或固定清单不可读时，更新查询返回 502，超时返回 504，错误正文包含可展示的原因。页面保留上一次成功读取的本机状态，清除本次更新结果并提示「暂时无法检查更新」。已有 `GET /foundation-models/runtime` 和 `resource check` 继续用于单项诊断。

更新请求提交查询返回的具体 `data.release` 和该条目的 `target.sha256`，由后端在下载和替换前核对。提交时发现模型摘要变化，返回 409 并要求重新检查。任务开始时再次核对摘要，若目标已变则任务失败，保留本机权重。运行中的模型须先停止并等待任务完成。下载或替换失败时保留旧权重并报告错误，恢复旧模型的启停和预测需作为验收项。

发布端确认固定发布版清单及其引用的包均可下载、摘要一致后，再更新下载站的 `latest` 指针。验收时从下载站回读指针和固定清单。若需回退推荐版本，将指针指回仍可用的固定版。已装资源由用户显式发起更新或回退。

按以下场景联调。

- 禁网打开页面，验证已装资源和随包候选可见，记录页面请求是否触发远端访问。
- 分别模拟目标包相同、本机可用但目标摘要不同、本机校验失败、目标清单超时或 404，核对页面提示和允许的操作。
- 模拟模型权重更新成功和替换失败，验证模型启停、真实预测及旧权重恢复。保留旧清单引用的权重包，便于验证回退。
- 用现有 CLI 和 HTTP 调用方做兼容性检查，确认 JSON 字段、任务状态和诊断查询的原有含义。

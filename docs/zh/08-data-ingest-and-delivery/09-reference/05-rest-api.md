---
slug: /data-ingest-and-delivery/reference/rest-api/
title: "REST API"
description: "REST API"
sidebar_label: 接口参考
---

import Tabs from '@theme/Tabs';
import TabItem from '@theme/TabItem';

# REST API {#rest-api}

taosX HTTP 接口的只读入口包括健康、版本、插件和指标说明，接口定义以当前服务的 `/api-doc/openapi.json` 为准。HTTP 200 只表示请求成功，会改变状态的操作要先确认公开范围和副作用。

操作入口：taosX HTTP 服务的 `/api-doc/openapi.json`；受控管理主机上的 HTTP 客户端。

:::info

taosX API 面向数据任务的辅助操作。它不是 taosAdapter 的 SQL REST API；执行数据库管理操作时，优先按 [SQL 管理](04-sql-management.md)，日常运维优先使用 taosExplorer 和公开的 `taosx` 命令。

:::

## 1. 取得当前服务的接口定义 {#取得当前服务的接口定义}

<Tabs groupId="operating-system">
<TabItem value="linux" label="Linux">

Linux 管理主机需要 `curl` 和 Python 3。以下命令在 Bash 中读取定义，依次显示 OpenAPI 格式版本、接口包信息、路径列表和 `/profile` 的 GET 定义：

```bash
set -o pipefail
curl --fail --silent --show-error --connect-timeout 5 --max-time 10 \
  'http://taosx-host:6050/api-doc/openapi.json' |
  python3 -c 'import json, sys
api = json.load(sys.stdin)
print("OpenAPI:", api["openapi"])
print(json.dumps(api["info"], ensure_ascii=False, indent=2))
print("\n".join(sorted(api["paths"])))
print(json.dumps(api["paths"].get("/profile", {}).get("get"), ensure_ascii=False, indent=2))'
```

</TabItem>
<TabItem value="windows" label="Windows">

在可访问 taosX 的 Windows 管理主机上，使用 PowerShell 读取：

```powershell
$api = Invoke-RestMethod -Uri 'http://taosx-host:6050/api-doc/openapi.json' -TimeoutSec 10
$api.openapi
$api.info
$api.paths.PSObject.Properties.Name
$api.paths.'/profile'.get | ConvertTo-Json -Depth 10
```

</TabItem>
</Tabs>

地址按实际监听与 TLS 替换。该 GET 只读取定义，不执行其中操作。默认发行包可提供 JSON；交互式 Swagger UI 受发行包构建条件限制，不要把打开 Swagger 页面当作服务可用的必要条件。同一主机有多个实例、容器或 WSL 转发时，只看 `localhost` 无法判断访问的是哪个对象；先用下节的 `/profile` 核对版本和平台，必要时使用明确的实例地址。

检查 `paths` 下的请求方法、路径参数、查询参数、请求体和响应。定义中的 `info.version` 可能是组件包版本，而不是 TDengine 发行版本；必须另核对 `taosx --version` 或 `/profile`，不能用 `2.0.0` 等组件包版本代替实际 TDengine 发行版本。

先在路径列表中找到需要的接口，再查看对应方法。上例最后一项只展示 `/profile` 的 GET 定义，不发起该业务请求。某些定义只列成功状态和说明，没有完整响应字段；不要因此猜测请求体、响应结构或认证方式。路径缺失时，也不要自行拼接内部路由；先按本手册的明确入口或联系技术支持确认。

## 2. 运维常用的只读入口 {#运维常用的只读入口}

| 方法与路径 | 用途 | 结果如何判读 |
| --- | --- | --- |
| `GET /profile` | 当前 taosX 版本与构建标识 | 对照实际服务版本，不代替任务验证；外发前评估构建信息 |
| `GET /plugins` | 列出当前 taosX 实例检测到的不可用插件驱动和原因 | 不是所有连接器的支持清单；不证明代理主机依赖或源端权限已满足 |
| `GET /metrics/description` | 指标名称说明，默认英文，`?lang=zh` 为中文 | 对照 [指标字典与告警建议](06-metrics-and-alerts.md)，描述存在不代表当前任务有样本 |
| `GET /metrics` | 当前进程的 Prometheus 文本指标 | 按实例、任务和时间比较，历史数据从监控库查 |
| `GET /health` | 服务健康响应 | 仅证明接口可用，不证明源数据到达目标 |

`/metrics` 和 `/health` 的使用依据见 [日志与性能](../08-operations/03-logs-and-performance.md)、[健康判断与无数据定位](../08-operations/02-health-and-no-data.md)；不是要求它们必须全部出现在 OpenAPI 的 `paths` 中。

## 3. 核对版本并查看插件问题 {#核对版本并查看插件问题}

在能访问目标 taosX HTTP 服务的管理主机上执行，替换 `taosx-host`。这里检查的是该服务实例，不是管理主机上另一个 `taosx` 程序，也不是 taosX-Agent 实例。两条请求不会启动采集任务；插件检查可能短暂调用 OPC 插件的版本命令，不要把它当作高频监控探针。

<Tabs groupId="operating-system">
<TabItem value="linux" label="Linux">

在 Bash 中执行，需要 `curl` 和 Python 3：

```bash
set -o pipefail
base='http://taosx-host:6050'
curl --fail --silent --show-error --connect-timeout 5 --max-time 10 \
  "$base/profile" |
  python3 -c 'import json, sys
profile = json.load(sys.stdin)
for key in ("version", "core", "commit", "build_target", "build_os"):
    print(key + ":", profile.get(key))'
curl --fail --silent --show-error --connect-timeout 5 --max-time 20 \
  "$base/plugins" |
  python3 -c 'import json, sys
rows = json.load(sys.stdin)["unavailable"]
print("不可用驱动条目数：", len(rows))
for row in rows:
    print(json.dumps(row, ensure_ascii=False))'
```

</TabItem>
<TabItem value="windows" label="Windows">

在 PowerShell 中执行：

```powershell
$base = 'http://taosx-host:6050'
$profile = Invoke-RestMethod -Uri "$base/profile" -TimeoutSec 10
$profile | Select-Object version, core, commit, build_target, build_os
$plugins = Invoke-RestMethod -Uri "$base/plugins" -TimeoutSec 20
"不可用驱动条目数：$(@($plugins.unavailable).Count)"
$plugins.unavailable | Format-Table driver, package, installable, reason -Wrap
```

</TabItem>
</Tabs>

收到 HTTP 200 后，仍需按以下顺序检查：

1. 对照 `version` 与计划部署的 TDengine 发行版本；`core` 为组件包版本，`commit` 为构建提交标识，`build_target` 和 `build_os` 用于核对平台。版本不符时先确认是否访问错实例，再按 [许可与版本](../07-deployment-and-security/07-license-and-version.md) 核对部署。
2. 查看 `unavailable`。每项的 `driver` 为受影响的驱动，`package` 为对应插件包，`reason` 为当前检查失败原因。一个插件可影响多个驱动，不要把条目数当成缺失包数量。
3. `installable=true` 表示该问题可通过安装对应插件包处理，并不表示已经安装成功；`false` 时，先查平台限制，不能靠重复安装解决。安装前仍要确认包版本、平台、维护窗口和授权。
4. 列表为空或某驱动未列出，只表示这次检查未将其判为不可用，不保证 Java、SDK、源端权限和代理环境已满足要求，也不保证真实读取已成功。继续按 [连接器选择矩阵](../03-data-ingestion/01-connector-matrix.md) 找到连接器的前置条件，并完成源数据和目标数据验收。

`/profile` 还可能返回 `grpc_tls_enabled`；该标志不能代替 TLS 握手、服务端身份或完整证书链验证。插件原因可能包含服务主机路径，对外提交前按 [诊断包与工单](../08-operations/09-diagnostics.md) 脱敏。

## 4. 查询一项指标的中文解释 {#查询一项指标的中文解释}

需要确认累计写入计数的含义时，可直接查询当前服务的描述字典。以下请求只读取说明，不取得历史样本或目标数据：

<Tabs groupId="operating-system">
<TabItem value="linux" label="Linux">

```bash
set -o pipefail
curl --fail --silent --show-error --connect-timeout 5 --max-time 10 \
  'http://taosx-host:6050/metrics/description?lang=zh' |
  python3 -c 'import json, sys; print(json.load(sys.stdin)["total_written_rows"])'
```

</TabItem>
<TabItem value="windows" label="Windows">

```powershell
$response = Invoke-WebRequest -Uri 'http://taosx-host:6050/metrics/description?lang=zh' -UseBasicParsing -TimeoutSec 10
$description = [Text.Encoding]::UTF8.GetString($response.RawContentStream.ToArray()) | ConvertFrom-Json
$description.total_written_rows
```

此处显式按 UTF-8 解码，避免 Windows PowerShell 在响应未声明字符集时把中文显示为乱码。

</TabItem>
</Tabs>

`lang` 接受 `zh` 或 `en`，不指定时为英文；`cn` 等无效值会返回 HTTP 400。如果没有得到该指标说明，先核对状态码、查询参数和实际服务版本；中英文字典的条目不一定完全相同，中文没有该项时可改用 `lang=en` 核对，不要把缺失说明当成指标值为零。计数的统计窗口、重复写入和无样本分支见 [指标字典与告警建议](06-metrics-and-alerts.md)；在监控库、Grafana 中或从当前进程查看实际样本时，按 [日志与性能](../08-operations/03-logs-and-performance.md#查看向-taoskeeper-上报的指标) 操作。

## 5. 其他操作先检查副作用 {#其他操作先检查副作用}

:::warning

OpenAPI 中可包含备份点查询、点位浏览或文件辅助、身份迁移等定义。部分操作会访问源系统、创建文件、改变身份权限或移动消费位置，不能仅凭 GET/POST 方法判断风险。尤其“跳到末尾”不用于普通故障恢复，会影响未消费数据的处理范围。

:::

接口定义中关于文件清理等内部辅助功能的说明，不代表这些接口可作为稳定的对外约定。需要自动化时，先确认接口的公开范围、版本、认证和副作用，不要从浏览器抓到的任意请求推导公开 API。尚未正式定义的接口，不在本页补写请求体。

## 6. 安全与故障排查 {#安全与故障排查}

API 只允许必要的管理来源访问，按部署启用 TLS 与访问控制。OpenAPI 没有声明某个安全字段，不代表可安全地对公网无认证开放。请求体和响应可能含 DSN、身份信息或点位数据，日志和文件都要脱敏。

连接失败时先查监听、DNS、TLS 和防火墙；出现 HTTP 错误时，记录状态码和响应体；HTTP 200 后仍要检查业务响应和操作结果。请求超时不能证明服务端没有执行，写操作不要在未知状态下无限重试，先通过对应任务或对象查询确认。需要支持时收集 [诊断包与工单](../08-operations/09-diagnostics.md)，不提交真实 Token 或私钥。

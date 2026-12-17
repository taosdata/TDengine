# Windows ISS 迁移与删除对照

核对日期：2026-11-25。本文根据两个 MR 开发分支的代码整理，用于审阅目录收敛方案。文档中的删除项均为候选，本轮已清理旧模板和 include 入口及六份未发现生产调用的历史模板；资源保留。下文第 6、11、12 节记录分阶段判断，第 13 节是当前状态。

## 1. 先看结论

- **TSDB 安装模板统一放到 `source/taos-community/packaging/windows/iss/`，包括 OEM。** 当前有七个角色入口，其中 `core.iss` 复用 `server.iss`。
- **platform-group 的发布代码包含这七种角色的选择路径。** 因此不能仅因某个版本没有打 OEM、Community 或 Core 包，就把相应模板当作无用文件删除。这里核对的是代码支持的调用路径，不表示七种包在当前发布配置中全部启用。
- 六份旧 32/64 位模板及对应旧入口已删除；仓库扫描未发现生产调用。
- 六个旧主模板入口及四个旧 include 转发入口均已删除，发布工具直接选择统一目录。
- **FQ 预检查漏改已在配套 platform MR 修复并补回归：优先读取统一目录，历史源码回退旧目录；153 项相关测试通过。正式安装包验收仍需单独完成。**

关联 MR：

- TSDB：[!3964](https://git.tdengine.net/rd-public/tsdb/-/merge_requests/3964)，复查代码基线 `2c71212cf202`。
- platform-group：[!554](https://git.tdengine.net/rd-test/platform-group/-/merge_requests/554)，复查代码基线 `04c06c8d8206`。

以上为本次文档提交前的代码基线；已核对远端 MR head 一致。本文引用的历史测试不代表后续提交或当前流水线已通过。

## 2. 路径约定

下表为了避免长路径反复出现，采用三个缩写：

| 缩写 | TSDB 仓库内完整路径 |
| --- | --- |
| `I/` | `source/taos-internal/packaging/` |
| `C/` | `source/taos-community/packaging/` |
| `U/` | `source/taos-community/packaging/windows/iss/`，统一后的模板目录 |

`platform-group` 通过 `install_info.community_dir` 定位 community 源码，通过 `install_info.packaging_dir` 定位 internal 的 packaging 目录。模板集中，并不意味着把图标、批处理、扩展包脚本等资源一起搬走。

## 3. 主模板：旧路径 → 新路径 → 实际调用

| 安装角色 | 原来的模板 | 迁移后的模板 | platform-group 调用入口 | 建议 |
| --- | --- | --- | --- | --- |
| 企业版完整 Server | `I/windows/tdengine.iss` | `U/server.iss` | `process_package_server()` → `resolve_windows_iss("server")`；Oracle 能力检测也读取它 | 保留新模板 |
| 企业版 Core | `I/windows/tdengine-core.iss` | `U/core.iss` | Server 的拆包分支 → `stage_windows_split(..., core_installer=...)` → ISCC | 保留新入口；它 include `server.iss`，没有另一份完整 Server 实现 |
| 企业版 Client | `I/tools/tdengine.iss` | `U/client.iss` | `process_package_client()`，非 Community 分支 | 保留新模板；承接本次 Client 文件白名单修复 |
| Community Client | `C/tools/tdengine.iss`，传入排除 Server 的参数 | `U/community-client.iss` | `process_package_client()`，Community 分支 | 保留新模板 |
| Community Server | `C/tools/tdengine.iss`，Server 参数分支 | `U/community-server.iss` | `process_package_server()`，Community 分支 | 保留新模板；不能套用 Client 的文件裁剪规则 |
| OEM Client | `I/oem_release_cfg/oem.iss` | `U/oem-client.iss` | `process_package_OEM_client()` → `prepare_oem_client_iss()` | 保留新模板；品牌、AppId 等仍由打包代码改写 |
| OEM Server | `I/oem_release_cfg/server_oem.iss` | `U/oem-server.iss` | `process_package_server()` 的 OEM 分支 → `prepare_oem_server_iss()` | 保留新模板；品牌等仍由打包代码改写 |
| TSDB-Lite | 从 `I/windows/tdengine.iss` 生成 `I/windows/tdengine_lite.iss` | 从 `U/server.iss` 生成 `U/tdengine_lite.iss` | `copy_and_modify_iss()` → `process_package_server()` 的 Lite 分支 | 运行时生成文件，不新增一份长期维护的 Lite 模板 |

**为什么原来六个主入口，现在变成七个？** 原来的 Community Server 和 Client 共用一个 `C/tools/tdengine.iss`，迁移后按角色拆成两个文件。旧 Community 入口清理前按 `MyAppExcludeSource` 是否非空分流，现已删除。

## 4. 共享 include：仍然需要，统一维护一份

| 原路径 | 新路径 | 使用者 | 删除判断 |
| --- | --- | --- | --- |
| `I/vc_redist_files.issinc` | `U/vc_redist_files.issinc` | 六个独立主模板的 Files 部分；Core 随 Server 引入 | 保留新文件；旧转发文件待调用收敛后删除 |
| `I/vc_redist_code.issinc` | `U/vc_redist_code.issinc` | 六个独立主模板的 Code 部分；Core 随 Server 引入 | 同上 |
| `I/fq_runtime_files.issinc` | `U/fq_runtime_files.issinc` | `server.iss`、`oem-server.iss`；Core 随 Server 引入 | 保留新文件；预检查已改为优先读取新位置 |
| `I/fq_runtime_code.issinc` | `U/fq_runtime_code.issinc` | 同上，包含 Oracle FQ 注册逻辑 | 保留新文件；旧路径预检查已修复 |

Client 模板不应因为共享目录存在 FQ include，就把 FQ/Oracle 服务端依赖装进去。目录统一与安装载荷范围是两件分别验收的事。

## 5. platform-group 自己有哪些改动

| 文件 / 函数 | 调整内容 | 当前状态 |
| --- | --- | --- |
| `versionRelease/new_win_release.py` / `resolve_windows_iss()` | 优先读取 community 统一目录，按七种角色选择模板；没有统一目录时回退历史路径 | 已在开发分支实现 |
| 同文件 / `windows_iss_resource_dir()` | 按角色返回原资源目录，供图标、安装前说明等使用 | 已在开发分支实现 |
| 同文件 / `copy_and_modify_iss()` | Lite 从统一目录的 `server.iss` 生成，生成文件与源模板同目录 | 已在开发分支实现 |
| 同文件 / Server、Client、OEM 打包函数 | 通过 resolver 选择模板，替换分散的模板硬编码 | 已在开发分支实现 |
| `versionRelease/windows_split_package.py` | 新增可选 `core_installer` 参数；主发布流程传入统一路径的 `core.iss` | 已在开发分支实现；函数自身仍保留旧路径默认值 |
| `versionRelease/new_win_release.py`，约 1257–1264 行 | FQ 编译前检查 include 是否存在，并检查 Oracle 注册函数正文 | 已修复：统一目录优先、历史目录回退；UTF-8 BOM 兼容读取 |
| `versionRelease/tests/test_new_win_release_paths.py` | 七种新路径、历史路径回退、缺模板报错等检查 | 已补旧布局、新布局带转发文件、新布局无旧文件三种场景；覆盖统一目录缺文件时禁止回退 |

### 已修复的 FQ 预检查漏改（原因与验证）

修复前，FQ 预检查固定读取：

```text
install_info.packaging_dir / fq_runtime_code.issinc
```

但迁移后的这个旧文件只有 `#include` 转发语句，真正的实现已经位于：

```text
install_info.community_dir / packaging/windows/iss/fq_runtime_code.issinc
```

当 FQ flags 非空、启用 Windows Oracle runtime，且源码包含 Oracle 安装 CMake 文件时，代码会要求读取的文件中出现 `procedure RegisterOracleFQRuntime`。旧转发文件不包含该正文，因此会在编译配置阶段报“缺少 installer registration support”。

**修复结果：** include 预检查改为统一目录优先，仅在统一目录不存在时回退旧目录，读取真正的实现；新目录存在但缺文件仍明确报错。新增测试在修复前复现为两种新布局失败、旧布局通过；修复后路径、拆包、FQ 相关测试共 153 项通过。原来的 151 项未覆盖此场景。此缺陷会在对应条件下阻止新源码构建，不会改变已发布安装包的行为。

## 6. 清理前的候选盘点（已按第 13 节执行）

### A. 第一批候选：无已发现生产调用的旧模板

以下六份历史模板现在位于 `U/legacy/`，原路径在 `I/windows/InnoSetupScripts/`，原处各留一份转发文件。

| 历史文件名 | 当前新位置 | 当前旧入口 | 建议 |
| --- | --- | --- | --- |
| `tdengine-32bit.iss` | `U/legacy/tdengine-32bit.iss` | `I/windows/InnoSetupScripts/tdengine-32bit.iss` | 模板与转发入口成对删除 |
| `tdengine-32bit-power.iss` | `U/legacy/tdengine-32bit-power.iss` | `I/windows/InnoSetupScripts/tdengine-32bit-power.iss` | 同上 |
| `tdengine-32bit_j.iss` | `U/legacy/tdengine-32bit_j.iss` | `I/windows/InnoSetupScripts/tdengine-32bit_j.iss` | 同上 |
| `tdengine-64bit.iss` | `U/legacy/tdengine-64bit.iss` | `I/windows/InnoSetupScripts/tdengine-64bit.iss` | 同上 |
| `tdengine-64bit-power.iss` | `U/legacy/tdengine-64bit-power.iss` | `I/windows/InnoSetupScripts/tdengine-64bit-power.iss` | 同上 |
| `tdengine-64bit_j.iss` | `U/legacy/tdengine-64bit_j.iss` | `I/windows/InnoSetupScripts/tdengine-64bit_j.iss` | 同上 |

这批共 **12 个文件**。在已检查的 platform-group 生产脚本，以及 TSDB internal/community/xservice 的源码文本中，没有找到调用上述文件名或目录的生产入口；不包含模板自身的资源路径和转发引用。

边界：TSDB 仍有一个老 `I/release.bat`，硬编码访问构建机 D 盘外部的 `windows-client-64bit/tdengine_j.iss` 和 `windows-client-32bit/tdengine_j.iss`。它不是上面六个仓库文件的直接调用证据，但说明旧手工发布流程还留有痕迹。未检查构建机外部脚本，不能声称全公司无人再用。该旧脚本应单独判定退役或迁移，不能被兼容入口的存在掩盖。

### B. 第二批候选：迁移完成后去掉旧路径转发层

| 候选组 | 文件数 | 删除前条件 |
| --- | --- | --- |
| 表 3 中原主模板转发入口（OEM Client 已删） | 5 | 已知生产调用全部切到统一目录；明确新版源码配套使用支持新布局的发布工具；更新要求旧入口存在的测试 |
| 表 4 中四个原 include 入口 | 4 | FQ 预检查已修复；仍需确认其余旧路径使用约定并同步转发入口测试 |

这批原共 **10 个文件**，本轮已删除 OEM Client 旧入口 1 个，剩余 **9 个文件**。删除它们不会删除统一目录中的七种有效入口或四个 include 实现。

**历史 tag 回退本身不要求新源码保留旧转发文件。** 重打历史 tag 时，检出的是那个 tag 自己的旧文件。新源码是否保留转发层，只影响“旧发布工具调用新版源码”等组合；要按实际使用约定决定，不能以“兼容历史 tag”为由永久留下重复入口。

`windows_split_package.py` 的旧路径默认参数也需要明确契约：主发布流程已经传入新模板路径，但其他直接调用者若省略该参数，仍会依赖旧入口。删除入口时应一起检查，不宜只看主入口测试。

### C. 保留：其他产品或资源，不按“TSDB 旧模板”删除

| 文件 / 目录 | 已核对的调用或用途 | 本次建议 |
| --- | --- | --- |
| platform-group `versionRelease/explorer.iss` | `versionRelease/build_taosx.py:532` 用于独立 Explorer | 保留，不搬入 TSDB 模板目录 |
| `source/taos-community/tools/tdgpt/packaging/installer/tdgpt.iss` | TDgpt `packaging/win_release.py` 选择和复制模板 | 保留，属于 TDgpt |
| 同目录 `tdgpt-lite.iss` | 同一 TDgpt 发布流程的 Lite 模式 | 保留，属于 TDgpt |
| `source/taos-xservice/packaging/taosx.iss` | taosX `packaging/release.py:1293` 直接调用 | 保留，属于 taosX |
| platform-group `tdengine-idmp-release/packaging/scripts/generate_installer.py` 所定位的 `exe/<product>.iss` | IDMP 自身的安装模板选择逻辑 | 属于另一产品，未在本次盘点中作清理结论 |
| `I/windows/`、`I/tools/`、`I/oem_release_cfg/`、`C/tools/` 中的图标、说明、批处理等 | 新模板的 `SourceDir` 与 platform 资源函数仍使用它们 | 不能整目录删除；按具体资源另查 |

## 7. 推荐最终保留的 TSDB 模板目录

若按上述候选清理，目标可以收敛成：

```text
source/taos-community/packaging/windows/iss/
├── README.md
├── migration.md                # 本迁移对照文档
├── server.iss
├── core.iss                    # include server.iss
├── client.iss
├── community-server.iss
├── community-client.iss
├── oem-server.iss
├── oem-client.iss
├── vc_redist_files.issinc
├── vc_redist_code.issinc
├── client_fq_files.issinc      # Enterprise Client provider files
├── fq_runtime_files.issinc
└── fq_runtime_code.issinc
```

`tdengine_lite.iss` 是发布过程生成物，不属于上面长期维护的源文件清单。原资源目录保留必要资源，旧模板入口和 `legacy/` 则按第 6 节条件清理。

## 8. 验证证据与尚未覆盖的部分

以下为本次迁移已有记录，不是生成本文时重新执行的测试：

| 验证 | 已有结果 | 能说明什么 / 限制 |
| --- | --- | --- |
| TSDB 本地针对性测试 | 88 passed、21 skipped、49 subtests passed | 模板与相关脚本检查；skip 不计通过 |
| platform-group 针对性测试 | 151 passed | 路径、拆包、FQ 既有检查；原记录未覆盖旧 include 转发场景；后续补回归后 153 项通过 |
| Windows 2.74，Inno Setup 6.2.2 | 企业 Client、Community Client 的新路径与旧入口，共四次编译成功；OEM Client 新路径编译成功 | 使用 fixture payload 与实际资源/include；不等于正式完整产物安装验收 |
| Server / Core / OEM Server 编译探查 | Server、Core 到达缺少 connector fixture；OEM Server 到达缺少 OEM 图标 | 仅说明到达的编译阶段，不能列为完整编译通过 |
| 本轮安装测试 | 未执行 | 2.74 仅用于此前的临时编译检查，没有执行安装或改服务；临时目录清理结果有记录 |

已有验证记录与小型证据归档在 [platform-group 配套报告](https://git.tdengine.net/rd-test/platform-group/-/blob/fix/windows-iss-layout/versionRelease/reports/2026-11-25-windows-iss-layout/report.md)。

删除发生后，现有记录不能直接代表删除后的最终版本通过；至少需要验证新入口编译、旧 tag 回退、FQ/Oracle 预检查及 Core 拆包调用。

## 9. 代码核对入口

- [platform 模板选择与资源定位](<https://git.tdengine.net/rd-test/platform-group/-/blob/fix/windows-iss-layout/versionRelease/new_win_release.py#L2183>)
- [platform FQ include 路径预检查](<https://git.tdengine.net/rd-test/platform-group/-/blob/fix/windows-iss-layout/versionRelease/new_win_release.py#L1257>)
- [platform Lite / Server 模板调用](<https://git.tdengine.net/rd-test/platform-group/-/blob/fix/windows-iss-layout/versionRelease/new_win_release.py#L2268>)
- [platform Core 拆包默认模板](<https://git.tdengine.net/rd-test/platform-group/-/blob/fix/windows-iss-layout/versionRelease/windows_split_package.py#L75>)
- [platform 独立 Explorer 模板调用](<https://git.tdengine.net/rd-test/platform-group/-/blob/fix/windows-iss-layout/versionRelease/build_taosx.py#L532>)
- [TSDB 统一目录说明](<https://git.tdengine.net/rd-public/tsdb/-/blob/fix/windows-client-payload/source/taos-community/packaging/windows/iss/README.md>)
- [TSDB 旧入口转发测试，删除时需调整](<https://git.tdengine.net/rd-public/tsdb/-/blob/fix/windows-client-payload/source/taos-internal/packaging/tests/test_windows_iss_layout.py>)
- [TSDB 仍引用构建机外部模板的旧 release.bat](<https://git.tdengine.net/rd-public/tsdb/-/blob/fix/windows-client-payload/source/taos-internal/packaging/release.bat#L22>)

## 10. 本轮范围收敛

本轮保留 Client / Server 独立模板，聚焦路径统一、Client 文件范围和 FQ 预检查修复。Community 服务注册、升级替换能力优化及公共逻辑抽取留待后续单独 MR；本轮不改变这些安装行为；旧入口和无生产调用历史模板清理已完成，见第 13 节。

## 11. 阶段记录：OEM 旧入口能否删除

### `I/oem_release_cfg/oem.iss` 的明确结论

**在当前两个 MR 配套使用的前提下，可以删除这个旧文件；实际 OEM Client 模板 `U/oem-client.iss` 必须保留。已在当前开发分支完成删除及对应验证。**

| 调用位置 | 当前实际情况 | 删除旧入口的影响 |
| --- | --- | --- |
| TSDB `I/new_win_release.py` / `process_package_OEM_client()` | 直接选择 community `packaging/windows/iss/oem-client.iss` | 不依赖旧入口 |
| TSDB `I/win_release.py` / `process_package_OEM_client()` | 同样直接选择新模板 | 不依赖旧入口 |
| platform `prepare_oem_client_iss()` | resolver 选择新模板，再改写 OEM AppId 和说明页路径 | 新布局不依赖旧入口 |
| platform resolver 的历史路径表 | 仅统一目录不存在时选择 `oem_release_cfg/oem.iss` | 重打历史源码使用历史文件，不要求新源码保留旧文件 |
| TSDB `test_windows_iss_layout.py` | 已调整为断言旧入口不存在、新入口存在 | platform 另覆盖历史布局与新布局的 OEM 改写 |
| 脚本中注释的旧路径 | TSDB/platform 已移除这处失效注释 | 无运行行为变化 |

### 新源码与旧发布工具的边界

不能把“旧入口仍在”理解成所有旧工具均兼容。目录迁移前的 platform 工具会直接读取并改写 OEM ISS 的 AppId，以及检查 Server 模板中的 Oracle 能力标记。旧文件变成 include 转发后，文本改写和标记扫描不会自动进入真实模板：OEM AppId 改写可能没有生效，Oracle 能力可能被误判。新版工具已选择真实模板再执行这些操作。

**使用约定：先部署含 !554 的发布工具，再使用含 !3964 的新布局源码。** 旧 tag 可以由新工具回退处理；旧工具配新布局不在本次保证范围。保留转发文件只能帮助直接交给 ISCC 的旧调用，不能替代上述配套要求。

### 本轮复查结果与余项

- 路径扫描确认七种角色有明确选择入口，OEM 新模板仍使用原资源目录，Lite 生成文件仍与实际 Server 模板同目录。
- 已修复的 FQ 预检查按统一目录优先、旧目录回退；没有再发现同一预检查的旧路径读取遗漏。
- 仅删除 OEM Client 旧入口，其余候选未删除；Core helper 的旧默认路径、构建机外部手工脚本仍是后续清理时的边界。
- Community 当前只有安装目录识别/限制、配置保留等部分升级逻辑，不具备企业版现有完整服务替换与恢复流程；本次不改行为，后续优化单独实施。
- 本次静态复查不能代替正式 Server/Core/OEM 包编译及安装验收，也不能保证不存在其他缺陷。

## 12. 阶段记录：OEM Client 单入口删除验收

本轮删除 `I/oem_release_cfg/oem.iss`，保留真实模板、OEM 资源及 platform 历史源码回退逻辑。同步调整入口测试，清除两个发布脚本中的无效旧路径注释。

| 验证 | 结果 | 范围 |
| --- | --- | --- |
| TSDB 针对性回归（删除后） | 88 passed、21 skipped、49 subtests passed | 模板、Client 清单、布局、快捷方式及相关安装脚本检查 |
| platform 回归（新增两种布局 OEM 测试） | 155 passed | 路径、拆包、FQ；新旧布局均覆盖说明路径与 AppId 改写；不是历史包完整重打 |
| 2.74 原生 Inno，旧入口物理缺失 | 编译成功 | 使用实际 platform prepare 函数处理新模板；真实 OEM 资源/VC include，最小 fixture payload 与 fixture VC 文件；仅替换暂存目录，不执行安装 |
| 2.74 清理 | `CLEANUP_ROOT_EXISTS=False` | 临时目录及输入 ZIP 已移除，无服务或系统安装修改 |

fixture EXE SHA256：`21D1F7FB57173CB6DD8592B4D6301EDD07B51262481B468D2863861C8A07274D`。该 EXE 是编译验证产物，**不能用于正式安装或交付**，验证后已清理。平台报告保留输出及输入 ZIP 哈希。

### 现在可以进入哪一步

开发分支已具备启动正式包构建测试的条件，不表示正式安装验收已完成。先使用 !554 的发布工具，固定 !3964 的源码提交；不得使用旧发布工具替代。首次正式测试优先 OEM Client 包，核对品牌、稳定 AppId、说明页/图标和文件清单，再在确认空闲的专用安装环境验证首次安装、覆盖安装及卸载。2.74 保持构建用途，不做产品安装。

Server/Core/OEM Server 全量构建和安装仍未在本轮完成；Community 服务流程优化、其他旧入口删除仍另行处理。停止点为测试准备完成，不自动合并、发布或触发占用共享环境的正式流水线。

## 13. 最终清理状态（以本节为准）

用户确认清理后，本轮再删除 21 个文件：剩余 5 个主模板转发入口、4 个共享 include 转发入口、6 个 InnoSetupScripts 历史转发入口，以及统一目录 legacy 下的 6 份历史模板。加上此前删除的 OEM Client 入口，总计移除 22 个旧文件。

- 新版源码中所有 TSDB 活跃模板与四份共享 include 仅在 community 统一目录维护；七个角色入口保留。
- 原 windows/tools/oem_release_cfg 目录中图标、说明、批处理和扩展包脚本保留。未删除 TDgpt、taosX、Explorer 等独立产品模板。
- platform 历史路径表保留，用于历史源码；当前统一布局缺角色时明确失败。Core 主发布调用显式传入新 core 模板；helper 的旧默认路径仍服务旧调用契约。
- 仓库扫描未发现被删历史模板的生产调用。老 release.bat 引用的构建机外部 tdengine_j.iss 并非这批文件；外部手工发布流程未全面审计，不纳入新布局兼容保证。
- 2.74 已有无 OEM 旧入口的原生 fixture 编译通过证据；本次剩余清理不修改 canonical 模板或资源。Server/Core/OEM Server 完整编译安装仍待正式验证，不能视为全部安装包已通过。

配套顺序不变：先新版 platform 工具，再新布局源码；正式测试应固定两个 MR 最终提交。旧工具直调新源码不再保留转发层支持。

清理后回归：TSDB 90 passed、21 skipped、49 subtests passed；platform 155 passed。历史阶段记录的 88/153 等数字只对应当时覆盖范围。

## 14. 旧 Windows 发布脚本退役

按用户要求删除 TSDB 自带 `source/taos-internal/packaging/win_release.py`。调用它的 `release.py` Windows 分支改为在执行准备动作前明确报错，并指向 platform-group `versionRelease/build_installer.py`，避免保留找不到文件的调用或误执行旧准备动作。Linux/macOS 分支保持原样。

本次未删除 TSDB 自带 `new_release.bat`、`new_win_release.py`；它们的退役另行处理。platform-group 的 `new_win_release.py`、TDgpt 的 `win_release.py`、taosX 的 `release.py` 属于不同入口，均保留。

## 15. 企业原生 Client FQ 范围纠正（2026-12-01）

此前将企业 Client 的 FQ 运行库全部排除的验收结论撤回。原生客户端链接 `extconnector`，catalog 获取外部表元数据会调用 `extConnectorOpen`；因此原生 Client 也需要对应数据源运行库。Community 不支持 FQ，继续精简；所有 Client 不需要 `taospyudf`。

企业Client新增client_fq_files.issinc：MySQL/MariaDB及认证插件、libpq及OpenSSL/国际化运行库、Influx插件放安装根目录；Oracle运行库保留driver/oracle版本目录和active选择；复用Server的SQL Server MSI安装及Oracle ODBC注册/归属清理逻辑。第三方FQ DLL不放System32，服务器EXE/服务不进入Client。

文件清单是按已知provider与构建暂存规则确定，不宣称实际FQ查询已验收。待验证：3.4.4.2原始产物的完整传递依赖、实际客户端进程加载、各数据源查询、Oracle选择/ODBC安装与卸载。此前清单“无FQ即通过”不再是企业Client验收标准。OEM原有FQ载荷尚未按新公共规则收敛，不能当作已完成同等验证。

2026-12-01 补充验证：2.74 原生 Inno 编译新版企业 Client 成功，最小 fixture 清单包含 FQ provider、Oracle 19c/23ai/active 和 SQL Server MSI；故意加入输入的 taospyudf 未收集，FQ DLL 未写入 System32。测试目录和输入 ZIP 已删除。此结果仅证明模板编译和清单规则，不替代真实运行库及数据库连接验收。新增 client_fq_files.issinc 后，统一目录现有五份 include；前文四份为迁移阶段的历史数量。

使用真实 3.4.4.2 企业 Client 二进制重打包与清单检查通过：保留上述 FQ 运行库，排除 taospyudf/taosd；dumpbin 检查 libpq、MariaDB、Influx 的直接依赖，结果与清单一致。未执行产品安装及真实连接，亦未证明完整传递依赖闭包。最终本地回归 22 passed、21 skipped。配套报告保存真实文件清单、哈希和清理结果。

## 16. 剩余旧 Windows 打包入口退役

同步最新 main 后，按用户要求删除以下旧入口：

| 删除文件 | 原用途 / 替代 |
| --- | --- |
| `source/taos-internal/packaging/new_release.bat` | 旧 Windows 构建打包与 OEM 流程 |
| `source/taos-internal/packaging/new_win_release.py` | 仓库内旧 Windows 发布实现 |
| `source/taos-internal/packaging/release.bat` | 硬编码 TDinternal 2.0 / VS2013 外部目录 |
| `source/taos-community/packaging/release.bat` | 旧 Community Windows 打包入口，根 README 已更新 |

统一使用 platform-group `versionRelease/build_installer.py` 及该仓库的 Windows 发布实现。此前已删除 internal `win_release.py`，`release.py` Windows 分支保留明确拒绝提示；Linux/macOS 逻辑、make_install.bat、有效 ISS、其他产品发布脚本保留。仓库扫描未发现前三个旧入口的有效调用，Community 入口仅根 README 推荐，已改为统一入口。历史发布设计文档保留原始命令记录，不代表当前可用入口。前文保留/待退役描述为历史阶段记录，以本节为准。未审计构建机外部个人脚本，旧 tag 的脚本不受当前分支删除影响。

## 17. Review 处理（2026-12-04）

按维护者决定不恢复 check-windows-install；CI 运维支持矩阵和变更记录说明当前无等价自动静态守护，真实安装验收仍需执行。Community Client 去掉 mimalloc 许可和切换脚本；README 指向 main 内部发布工具；CI 合成路径用例使用统一目录，并反映 ISS 不触发 Linux/macOS 构建的现行规则。模板定义移到版权头之后；企业模板在路径分类中精确保留商业许可，未改变原许可。新增测试补齐版权头。


## 18. Community/OEM 安装路径修复（2026-12-05）

OEM Client/Server 将编译时图标来源与安装后文件名分开，快捷方式只引用安装目录中的图标文件名。OEM Server 去掉重命名前 taosBenchmark.exe 的重复必需收包项，保留客户品牌后的程序。

Community ODBC 在安装后按最终安装目录直接写入 x86/x64 Unicode 驱动注册及共享用户 DSN；卸载按实际 TDengine/MyTDengine 名称、对应注册表视图及 DLL 路径归属清理，避免删除被其他安装接管的注册。两个 Community 模板共用实现。Windows Community Server 当前暂不打包，本次不启用打包或补做服务生命周期优化。

本地针对性回归 22 passed、4 subtests passed；另经独立代码复查。未执行 Windows 原生 Inno 编译、ODBC 实际注册/查询、覆盖安装及卸载。注册路径已改用 Unicode 注册表写入，移除 ANSI INI 编码损耗；含非系统代码页字符路径及注册/连接仍需原生验证，不能将静态检查视为安装验收。

2026-12-05 review 跟进：沿用 Server 的 Unicode 注册逻辑，保留已有 DSN 连接属性及其他驱动拥有的同名 DSN；补注释说明 HKCU 用户 DSN 不按 WOW64 重定向，两遍清理分别检查 x64/x86 DLL 路径归属。

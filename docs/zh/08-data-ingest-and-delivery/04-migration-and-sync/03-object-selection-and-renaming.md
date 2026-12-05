---
slug: /data-ingest-and-delivery/migration-and-sync/object-selection-and-renaming/
title: "对象选择与重命名"
description: "对象选择与重命名"
sidebar_label: 对象选择与重命名
---

import Tabs from '@theme/Tabs';
import TabItem from '@theme/TabItem';

# 对象选择与重命名 {#对象选择与重命名}

:::info

对象选择决定读取范围，重命名决定目标名称，两者都不改动源端对象。查询迁移用超级表或表清单固定范围，TMQ 由主题定义决定；空清单不表示明确的空集合，规则变化也不会搬迁已写入的对象。

:::

操作入口：TDengine 查询或数据订阅任务的对象和转换配置；CLI 使用源 DSN 选择对象，用 `taosx run -T` 设置转换动作。

对象选择和重命名都不能代替源端权限控制。迁移前列出“源库、超级表、子表、目标库、目标名称”，避免只改子表名而忽略超级表引用或多个源的名称冲突。

## 1. 固定对象集合 {#固定对象集合}

查询迁移中，源 DSN 的 `stables=meters` 选择超级表及其子表范围；`tables=meter_1` 选择具体表。非空 `stables` 优先于 `tables`，两者不是交集；启用稀疏模式时，同时提供两种有效清单会报错。首次测试只使用一种明确选择，不要靠同时填写缩小范围。指定历史 `start`、`end` 的方法见 [TDengine 查询迁移](01-query-migration.md)。

:::warning

内联空字符串、纯空白或只有逗号的清单，以及真正的空清单文件，都不表示明确的空对象集合，可能退回另一种选择或枚举全库。不要用清空字段表示“本次不读取任何表”；要停止任务时，停止原任务。完整语法和范围限制见 [查询源参数](../09-reference/03-dsn-and-parameters.md#query-source-options)。

:::

对象较多时，直接源 DSN 可用 `tables=@文件路径` 或 `stables=@文件路径` 引用执行主机的逐行清单，也可和逗号分隔的内联名称混用。它不是改名用的两列 CSV；文件每行是一项对象名称，不会自动识别注释或清理行首行尾空白。先按实际权限检查文件内容和非空对象清单，再启动小范围任务；不要把浏览器上传路径直接当成服务进程可读路径。

TMQ 的对象范围首先由主题定义决定，见 [TMQ 持续同步](02-tmq-sync.md)。不要把查询迁移的 `stables` 参数直接加到订阅 DSN，期望它重新过滤已创建主题。变更范围前记录原主题和目标对象。

在 taosExplorer 的“数据浏览器”或 taos CLI 中查询实际表清单、结构和标签，保存脱敏结果；对象数量大时先选代表性的小集合验证。新增源表是否自动纳入，取决于所选方式和主题范围，不能从一次迁移成功推断。

## 2. 最小重命名示例 {#最小重命名示例}

先按 [用 CLI 迁移一个时间段](../02-quick-start/04-cli-migration.md) 准备 `taosx_demo_src.meters` 和 `meter_1`，目标库保持独立。以下命令给超级表加前缀 `copy_`，给子表加前缀 `src_`：

练习要求源和目标位于同一隔离测试集群，taosAdapter 与命令执行环境相同，且默认 `root` / `taosdata` 未改密。实际部署替换两端获准的身份和地址，并按 DSN 规则编码保留字符，不要把默认账户用于生产。

<Tabs groupId="operating-system">
<TabItem value="linux" label="Linux">

在可访问两端的 Linux 命令行主机上，用 Bash 执行：

```bash
taosx run -f 'taos+ws://root:taosdata@127.0.0.1:6041/taosx_demo_src?stables=meters&mode=history&start=2026-11-20T00:00:00Z&end=2026-11-20T00:01:00Z' -t 'taos+ws://root:taosdata@127.0.0.1:6041/taosx_demo_dst' -T 'rename-super-table:prefix:copy_' -T 'rename-child-table:prefix:src_'
```

</TabItem>
<TabItem value="windows" label="Windows">

在可访问两端的 Windows 命令行主机上，用 PowerShell 执行；安装路径不同时调整：

```powershell
& 'C:\TDengine\taosx.exe' run -f 'taos+ws://root:taosdata@127.0.0.1:6041/taosx_demo_src?stables=meters&mode=history&start=2026-11-20T00:00:00Z&end=2026-11-20T00:01:00Z' -t 'taos+ws://root:taosdata@127.0.0.1:6041/taosx_demo_dst' -T 'rename-super-table:prefix:copy_' -T 'rename-child-table:prefix:src_'
```

</TabItem>
</Tabs>

预期目标超级表为 `copy_meters`，子表为 `src_meter_1`，子表仍使用已改名的超级表结构。命令只在独立测试目标上执行，先检查新名称没有被占用。

## 3. 选择转换规则 {#选择转换规则}

查询迁移和 TMQ 服务任务共用 **转换参数** 入口。展开这个区域，点击 **添加转换规则**，选择规则并填写所需值；每加一条都核对它和已有规则共同作用的结果。删除规则时，仅操作对应的规则行，保留任务。

下图示意各类规则的输入方式，示例路径、前后缀和标签值都要按迁移清单填写，不要求同时添加全部规则：

![查询迁移与 TMQ 共用的 CSV 前后缀 正则和自定义转换规则示意](../../assets/transform-actions-01.webp)

| 界面规则 | 要填写的内容 | 验收重点 |
| --- | --- | --- |
| 按 CSV 映射重命名超级表 | 上传无表头的两列映射文件，或填写按该入口交付的文件引用。 | 超级表名称和子表引用一起核对，文件方法见下一节。 |
| 按 CSV 映射重命名表 | 填写源表名到目标表名的映射。 | 先列出实际影响的表，不要把超级表映射文件当作子表清单。 |
| 添加表名前缀 | 如 `v1_`。 | 核对完整的合成名、长度和是否重名，不要只查前缀是否出现。 |
| 添加表名后缀 | 如 `_backup`。 | 同样核对目标对象和持续数据是否沿用这个名称。 |
| 按正则重命名表 | 格式为 `正则表达式::替换文本`，如 `^old(?<name>.*)$::new_$name`。 | 用匹配、不匹配、边界和可能重名的源表分别检查，保持捕获组语法。 |
| 自定义规则 | 完整且已确认可用的 `-T` 动作，如 `add-tag:location=beijing`。 | 输入的是转换动作，不是 SQL、shell 命令或通用解析表达式。 |

固定值标签示例会增加 `location` 标签，值为 `beijing`。先核对源对象类型、目标现有标签和权限，避免与已有同名标签冲突；这个动作不支持动态标签模板，不要套用消息字段映射的表达式语法。增删转换规则后，已写入的数据不会自动搬表或自动修复标签，首次只对独立测试对象操作。

### 3.1 CLI 动作与规则 {#cli-动作与规则}

| 动作 | 用途 | 检查重点 |
| --- | --- | --- |
| `rename-super-table` | 修改超级表名并维护相关引用。 | 超级表定义和子表关联都正确。 |
| `rename-child-table` | 修改子表名称。 | 同一设备或源对象持续进入同一目标子表。 |
| `rename-table` | 对表名应用规则。 | 先确定实际影响的表类型，不要和其他动作重复改名。 |
| `prefix`、`suffix` | 增加固定前缀或后缀。 | 合成后名称合法、长度可接受，不与现有对象冲突。 |
| `template` | 使用名称模板。 | 先用实际表名逐项检查生成结果。 |
| `map` | 按旧名到新名的清单改名。 | 无表头 CSV，每行两列，覆盖全部预期对象。 |
| `replace_with_regex` | 按匹配规则替换。 | 正反样例、未匹配名称和重名风险。 |

上表列出改名所需的动作和规则，`taosx run -T` 的其他用法另查参考；添加固定标签使用前文的 `add-tag`。多个动作会共同影响结果，首次只使用最小组合，验证后再增加；不要把消息解析的 `t_{device}` 模板原样用于迁移的表名模板。

查询迁移目标 DSN 的 `remap` 是另一种列名映射，不是这里的表名转换动作。它的输入是“表名、源列、目标列”三项，不能把本页无表头的两列改名文件直接用于它；语法、分组顺序和适用路径见 [目标列名映射](../09-reference/03-dsn-and-parameters.md#query-target-remap)。迁移后同时核对列名和数据，不要只检查表名是否变化。

## 4. 使用 CSV 映射文件 {#使用-csv-映射文件}

例如子表清单如下，文件无表头：

```csv
meter_1,plant_a_meter_1
meter_2,plant_a_meter_2
```

`taosx run` 在实际执行命令的主机上准备文件，由执行账户读取。参数示例：

```text
-T "rename-child-table:map:@C:/taosx-config/rename-tables.csv"
```

Linux 路径示例为 `-T "rename-child-table:map:@/etc/taos/rename-tables.csv"`。这里 `@` 表示读取文件，不是文件名的一部分。不要把首行写成 `old,new`，否则它会被当作实际映射。

图形界面使用映射文件上传入口，上传后检查选用的文件；不要把浏览器主机路径填写成 taosX 服务可以直接读取的路径。文件按正常配置维护，不包含业务凭据。

## 5. 验收结构、值和增量 {#验收结构值和增量}

在目标集群的 taosExplorer“数据浏览器”或 taos CLI 中执行：

```sql
DESCRIBE taosx_demo_dst.copy_meters;
SHOW taosx_demo_dst.TABLES;
SELECT ts, value, site FROM taosx_demo_dst.src_meter_1 ORDER BY ts;
```

本例预期两行历史数据，值为 `10.5`、`11.5`，标签为 `lab`。核对子表所属的超级表和全部目标名称，不要只看行数。如果用于持续同步，还需要发送新时间点，确认增量沿用相同的改名规则，并在独立对象上验证需要的结构变更。

## 6. 故障排查与恢复 {#故障排查与恢复}

| 症状 | 下一步 |
| --- | --- |
| 映射文件无法读取 | 检查 `taosx run` 或服务实际执行主机、文件交付方式、路径和账户权限。 |
| 目标已存在或结构冲突 | 对照迁移清单确认重名，不要删除业务对象重试。 |
| 子表关联错误 | 检查超级表和子表动作是否配套，是否有重复转换。 |
| 新数据进入另一批表 | 检查恢复时是否变更了规则或源标识，停止扩大范围并核对分流时间。 |

停止和恢复原任务时，保留同一规则、映射文件和状态。改名规则变化不会搬迁已经写入的对象；回退配置后还要处理变更期间产生的对象和数据。补录、删表或重建需要单独审批。

## 7. 限制 {#限制}

本页适用于普通查询迁移和订阅转换，不用于专用 `replica` 双活任务；双活任务不接受 `PARSER` 或此类转换配置。用户和权限迁移另按安全管理流程处理，不加入表名映射清单。

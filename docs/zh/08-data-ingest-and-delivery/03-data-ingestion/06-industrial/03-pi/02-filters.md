---
slug: /data-ingest-and-delivery/data-ingestion/industrial/pi/filters/
title: "PI 数据集筛选"
description: "PI 数据集筛选"
sidebar_label: 数据集筛选
---

import Link from '@docusaurus/Link';

# PI 数据集筛选 {#pi-数据集筛选}

:::info

数据集筛选用于查找源对象、生成模型，并在启用自动新增后保存发现规则。先用本页把范围限定到已批准对象，再进入 [PI 模型配置文件](03-models.md)。AF 多列按模板建模时可能初始化该模板的全部实例，下载命中数不等于正式采集名单。

:::

操作入口：taosExplorer → PI 或 PI backfill → 数据模型配置 → Dataset Filter（数据集过滤）。

## 1. 按连接方式选择 {#按连接方式选择}

| 系统与模型 | 筛选单位 | 最终目标粒度 |
| --- | --- | --- |
| PI Data Archive Only 单列 | `point` | 每个 Point 一张子表。 |
| Data Archive 与 AF Server 单列 | `element`、`path` 或 `template` | 从 AF 元素属性确定 Point，仍按 Point 建子表。 |
| Data Archive 与 AF Server 多列 | `element`、`path` 或 `template` | 每个 AF 元素一张子表。 |

AF 单列仍需要元素和属性上下文，不能使用 Data Archive Only 的 `point` 筛选。电表示例中，Archive 单列用 `point` 选择 `Meter_001_Voltage`；AF 多列用 `element` 或 `path` 选择 `Meter_001`，或按 `template` 选择 `MeterTemplate`。

通过 DSN 配置时，AF 直接筛选按 `filter_element`、`filter_path`、`filter_template` 的存在顺序选择，不求交集。通用值、筛选种类和带模型前缀的别名各有优先级，空前缀值也可能遮住后面的窄范围值。每次修改后重新下载并审核对象；完整键名见 [PI 模型与筛选参数](../../../09-reference/03-dsn-and-parameters.md#pi-model-options)。

## 2. 名称与路径规则 {#名称与路径规则}

`*` 匹配零个或多个字符，`?` 匹配一个字符，精确名称不会自动补 `*`。这些规则不是正则表达式，不要输入 `^Meter.*$`。

| 输入 | 匹配含义 |
| --- | --- |
| `Meter_001_Voltage` | 完整 Point 名。 |
| `Meter_001_*` | 该电表的 Point 名前缀。 |
| `Meter_00?` | 名称末尾恰好一个字符。 |

`point` 和 `template` 只接受名称模式。`element` 支持元素名或精确父路径，`path` 对完整相对路径做通配匹配。

<!-- autocorrect-disable -->

### 2.1 element：名称或精确父路径 {#element名称或精确父路径}

<!-- autocorrect-enable -->

`element` 路径相对于 AF 数据库根，不含 AF Database 名。规则中没有 `\` 时按名称查找；含有 `\` 时，以最后一个 `\` 分隔精确父路径和名称模式。含路径的规则只返回匹配的叶子元素，不能用分组节点自身的属性推断已经采集；无路径的名称查找不套用该叶子限制。

| 输入 | 解释 |
| --- | --- |
| `Meter_001` | 按完整元素名查找。 |
| `Meter_00*` | 按元素名前缀匹配。 |
| `\California\San Diego\` | 选择该精确父路径下的叶子元素，末尾空名称部分相当于 `*`。 |
| `\California\Meter_*` | 在实际 `California` 父路径内匹配叶子元素名。 |
| `\California\San Diego\Meter_00?` | 指定父路径和末尾名称模式。 |

父路径各节点必须精确存在，`*`、`?` 只用于最后的名称模式。`\California\San Diego` 把 `San Diego` 当作元素名；如果它是分组节点，结果可能为空。末尾加 `\` 才表示选择该父路径下的叶子元素。

<!-- autocorrect-disable -->

### 2.2 path：完整相对路径通配 {#path完整相对路径通配}

<!-- autocorrect-enable -->

需要在父路径段使用通配符时选择 `path`。它匹配相对 AF 数据库根的完整路径，不含 AF Server 和 AF Database 前缀，通常不加开头反斜杠，只返回叶子元素。

实际路径为 `California\San Diego\Meter_001` 时，可用 `California\*\Meter_00?` 匹配。`*` 可以跨路径分隔符，不能用它限制精确的目录层数；末尾 `\` 也是模式的一部分，不会按 `element` 的省略名称规则展开。

:::warning

**Path 过滤大小写敏感** 只控制 `path` 扫描匹配，不改变 Point、Template 或其他运行期比较。空模式可能扩大到全部叶子元素，首次使用必须填写已批准的小范围。

:::

## 3. 下载模型与自动新增 {#下载模型与自动新增}

1. 填写筛选后下载默认配置，核对实际 Point、元素、模板和映射，确认没有越过授权范围。
2. 单列固定任务可进一步裁剪 Point 映射，并关闭自动新增。AF 多列还要审核下节的模板范围。
3. 自动新增重放保存的规则。手工删除初始 CSV 的行不会同步收窄后续发现范围，修改范围时要同时审核规则和模型。
4. Point 名称规则可发现新增 Point；AF 模板范围可接入新增 PI Point 属性；未限定模板的元素或路径规则可发现新匹配元素。固定列表或没有可重放规则的 CSV 不会自动扩采。
5. 新对象的已有历史由 backfill 单独处理。删除和变型也不属于新增，详见 [PI 历史回填与实时接续](04-history-and-realtime.md)。

数据集筛选、模型块的 `Filter` 表达式和入库后的 SQL 查询过滤是三种不同机制，不能互相替代。

<Link id="pi-multicolumn-scope" />

## 4. 多列模板与采集范围 {#多列模板与采集范围}

多列默认按 AF 模板组织采集，`ignore_template` 默认为 `false`。`element` 或 `path` 命中带模板的 `Meter_001` 后，下载模型可能生成 `MeterTemplate` 定义；正式任务会查找该模板的全部实例。关闭自动新增或裁剪下载文件，都不能限制初始化时的模板实例范围。

| 采集要求 | 提交前操作 |
| --- | --- |
| 允许采集整个模板 | 请 AF 管理员列出 `MeterTemplate` 的全部实例和属性，审核完整范围后再启动。 |
| 只允许指定元素 | 使用 `element` 或 `path`，并在模型生成和正式任务中保持 `ignore_template=true`，按独立元素建模。两个环节必须一致。 |
| 按 `template` 筛选 | 不与 `ignore_template=true` 同用；该组合会被拒绝，也不能借此获得模板内的固定元素名单。 |

`ignore_template` 是 DSN 查询参数，不是独立的命令行开关。配套表单没有该配置入口时，先向交付或支持人员确认可用方式，不要猜测开关名称、修改运行中的文件或在受限范围下启动后观察。没有模板的元素也要确认独立元素建模与正式采集配置一致。

范围验收使用独立测试目标，并请 AF 管理员准备两个同模板元素：获准的 `Meter_001` 和未获准的 `Meter_002`。确认前者的新值或指定历史写入正确，后者没有额外建表或写入；同时核对完整目标子表清单和来源标签。若 `Meter_002` 已被采集，先修正配置，再按批准流程处理扩采数据，不要继续扩大回填。

## 5. 匹配异常检查 {#匹配异常检查}

匹配为空时，依次检查系统与模型、筛选单位、父路径或完整相对路径、末尾反斜杠、大小写、叶子范围和读取身份。修正后重新下载小范围模型，不要直接扩大为全库 `*` 并启动生产采集。

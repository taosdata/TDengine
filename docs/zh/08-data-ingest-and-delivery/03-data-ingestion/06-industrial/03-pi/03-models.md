---
slug: /data-ingest-and-delivery/data-ingestion/industrial/pi/models/
title: "PI 模型配置文件"
description: "PI 模型配置文件"
sidebar_label: 模型配置
---

import Link from '@docusaurus/Link';

# PI 模型配置文件 {#pi-模型配置文件}

模型 CSV 将已筛选的 PI 对象映射到 TDengine 超级表、子表、列和标签。本页说明如何审核分块结构、修改映射并验收上传结果；源对象范围先在 [PI 数据集筛选](02-filters.md) 中确认。

操作入口：taosExplorer → 数据写入 → PI 或 PI backfill → 数据模型配置 → 下载默认配置或上传配置文件。

:::warning

模型文件采用分块 CSV，各类记录的列数可以不同。修改前保留下载原件，使用 UTF-8 文本编辑器，避免电子表格转换日期、点名或长 ID。对已有任务下载的文件可能复用已保存模型，因此要核对文件内容，不能把再次下载或文件修改时间当作重新扫描的证明。

:::

通过 DSN 使用时，正式任务要显式配置 `model` 和无前缀的 `transform_config_file`，文件必须对实际执行主机和服务身份可读。扫描省略模型、文件校验接受带前缀名称，都不代表正式任务可以省略这些配置。文件路径不能写成 Base64 内容或远程 URL；完整条件见 [PI 模型与筛选参数](../../../09-reference/03-dsn-and-parameters.md#pi-model-options)。

## 1. 选择模型 {#选择模型}

| 模型 | 源端条件 | 目标粒度 | 审核重点 |
| --- | --- | --- | --- |
| 单列 | Data Archive Only 或 AF 模式 | 一个 Point 一张子表，值和状态分别存列 | Point 映射、源类型、UOM、点名模板。 |
| 多列 | AF Server 和实际的元素/属性 | 一个 AF 元素一张子表，多项 PI Point 属性写不同列 | 元素模板、`element_id`、每项属性值/状态列、静态属性标签。 |

单列默认模型的超级表命名取决于入口：

| 入口 | 默认命名与审核 |
| --- | --- |
| Data Archive Only | 默认扫描不提供 UOM，按源类型生成 `ts_<类型小写>`。Point 有工程单位不代表默认按单位分表。 |
| AF 单列 | 有 UOM 字符串时，将单位转小写、非 ASCII 字母数字替换为下划线，再与类型拼接；没有 UOM 时使用 `ts_<类型小写>`。检查空单位和规范化重名。 |

最终以下载文件的定义和映射为准。按业务或单位分表时，要同步维护定义和 Point 映射。多列默认把 PI Point 属性作为数据列，其他静态属性作为标签；元素缺少属性和属性值为空是不同情况。

## 2. 超级表块与映射记录 {#超级表块与映射记录}

块之间用空行分隔，一个文件可定义多个超级表。

| 行格式 | 含义 | 要求 |
| --- | --- | --- |
| `SuperTable,名称` | 声明目标超级表 | 改名后同步修改引用。 |
| `SubTable,模板` | 目标子表名 | 单列可用 `${point_name}`；多列可用 `${element_name}_${element_id}`。 |
| `Template,模板名` | AF 模板来源 | 使用实际模板；同名字符串不会创建 AF 对象。 |
| `Filter,表达式` | 本块的记录过滤 | 空表示不附加表达式，不等同于数据集筛选。 |
| `列名,KEY,TIMESTAMP,映射` | 时间主键 | 每个超级表块必须有且仅有一个 `TIMESTAMP` 类型的 `KEY`。 |
| `列名,COLUMN,类型,映射` | 数据列 | 值和质量状态分别配置。 |
| `列名,TAG,类型,映射` | 标签列 | 类型、长度和属性取值匹配；多列必须保留 `element_id`。 |
| `Point名称,POINT,超级表名` | 单列映射 | Point 必须存在、可读，并引用已定义的超级表。 |
| `元素名称,ELEMENT,超级表名,元素ID[,路径]` | 多列元素记录 | 保留下载的真实 ID、路径和映射；方括号只表示路径可选，不是文件内容。 |

多列下载文件可能包含实际元素记录。不要只保留 `Template` 行后猜测元素范围；按模板采集时，正式任务可能纳入模板全部实例，范围审核见 [多列模板与采集范围](02-filters.md#pi-multicolumn-scope)。

## 3. 单列模型 {#单列模型}

以下模型把电表电压和电流分别写入对应单位的超级表。Point 必须替换为实际可读对象，列类型按源类型调整：

```csv
SuperTable,volt_float32
SubTable,${point_name}
Filter,
ts,KEY,TIMESTAMP,$ts
value,COLUMN,FLOAT,$value
status,COLUMN,INT,$status
point_name,TAG,VARCHAR(100),$point_name
engunits,TAG,VARCHAR(100),$engunits
descriptor,TAG,VARCHAR(100),$descriptor

SuperTable,milliampere_float32
SubTable,${point_name}
Filter,
ts,KEY,TIMESTAMP,$ts
value,COLUMN,FLOAT,$value
status,COLUMN,INT,$status
point_name,TAG,VARCHAR(100),$point_name
engunits,TAG,VARCHAR(100),$engunits
descriptor,TAG,VARCHAR(100),$descriptor

Meter_001_Voltage,POINT,volt_float32
Meter_001_Current,POINT,milliampere_float32
```

两个块结构相同但量纲不同，电流 Point 不能引用电压表。默认下载还可能包含 `path`、`ptclassname`、`sourcetag`、`tag`、`exdesc`、`pointsource`、`step`、`future` 等元数据，按检索需要保留来源标识。

AF 单列可带 `element_paths`，例如：

```text
element_paths,TAG,VARCHAR(512),`$element_paths.replace("\\", ".")`
```

反引号内是 PI 模型映射表达式，不是 SQL，也不遵循普通 CSV 双引号转义规则。保留下载格式，并用小范围数据验证。

### 3.1 完整元数据下载样例 {#完整元数据下载样例}

<Link href={'pathname://' + new URL('../../../assets/pi-single-column-full-metadata.csv', import.meta.url).pathname} autoAddBaseUrl={false} download="pi-single-column-full-metadata.csv">下载完整元数据单列配置</Link>。该样例保留两种单位的完整标签和六条 Point 映射，用于审查字段，不要与上面的同名块拼接。

- `path`、`point_name`、`sourcetag`、`tag` 和 `ptclassname` 保留来源信息。
- `descriptor`、`exdesc`、`engunits` 分别保存描述、扩展描述和单位；`pointsource`、`step`、`future` 按源元数据核对。
- `element_paths` 表达式将反斜杠替换为句点。Data Archive Only 未提供 AF 元数据时不要假定该字段存在；`VARCHAR(512)` 也不保证任意深度的路径都能无损保存。

## 4. 多列模型 {#多列模型}

假设 AF 中存在 `MeterTemplate`，且含 `voltage`、`current` 属性，代表性模型块如下：

```csv
SuperTable,metertemplate
SubTable,${element_name}_${element_id}
Template,MeterTemplate
Filter,
ts,KEY,TIMESTAMP,$ts
voltage,COLUMN,DOUBLE,$voltage
voltage_status,COLUMN,INT,$voltage_status
current,COLUMN,DOUBLE,$current
current_status,COLUMN,INT,$current_status
element_id,TAG,VARCHAR(100),$element_id
element_name,TAG,VARCHAR(100),$element_name
path,TAG,VARCHAR(200),$path
categories,TAG,VARCHAR(100),$categories
```

此块只解释结构，不能替代现场下载文件中的真实元素列表。属性名必须来自源端，taosX 不会自动补造。审核归一化后的列名是否重复，尤其要检查源属性与 `element_id` 等固定标签重名的情况。

### 4.1 双模板下载样例 {#双模板下载样例}

<Link href={'pathname://' + new URL('../../../assets/pi-multi-column-two-templates.csv', import.meta.url).pathname} autoAddBaseUrl={false} download="pi-multi-column-two-templates.csv">下载 MeterTemplate 与 Farm 双模板配置</Link>。该参考样例用于审核多模板结构，其中 `Farm` 包含五项 PI Point 属性及各自的状态列。

`farm_lifetime_production__weekly_` 和 `farm_lifetime_production__hourly_` 是归一化字段名，连续下划线必须按实际下载结果保留。两个模板的 `path` 长度示例不同，应按真实路径审核目标类型。`Template` 不代表一个具体元素，实际范围仍按 [多列模板与采集范围](02-filters.md#pi-multicolumn-scope) 验收。

## 5. 映射变量与表达式 {#映射变量与表达式}

| 写法 | 含义 | 适用条件 |
| --- | --- | --- |
| `$ts` | 源事件时间 | 单列和多列。 |
| `$value`、`$status` | 点值和状态 | 单列；多列通常使用各属性的值和状态字段。 |
| `$point_name`、`$engunits` | Point 名称和工程单位 | 实际存在 Point 元数据。 |
| `$element_name`、`$element_id` | AF 元素名称和 ID | AF 多列。 |
| `$path`、`$categories`、`$element_paths` | 路径、分类、Point 关联元素路径 | 按下载模型和源模式选择，不假定 Data Archive Only 含 AF 元数据。 |
| `$属性名` | 实际属性值 | 与下载字段名一致，状态列另行核对。 |
| 反引号内表达式 | 路径或数值变换 | 验证输入、输出、单位和类型，不直接复制 SQL 函数。 |

`${...}` 用于子表名模板，`$...` 用于列映射。模型 `Filter` 在列映射前执行，只能使用映射前的输入字段，不能使用后续生成的目标列；它也不同于 [PI 数据集筛选](02-filters.md) 的名称通配符。

:::warning

时间戳类型列不应用自定义映射表达式，不能通过改写 `ts` 映射修正时区或制造采样时间。部分无效表达式不一定在上传或校验时报错，必须用已知输入核对目标字段和值。

:::

单列 `POINT` 记录按普通逗号拆分，不能把其他记录的反引号或 CSV 双引号规则推广为含逗号 Point 名称的全链路支持。遇到此类名称时先确认交付方案，不要删改源名称、转为 URL 编码或用其他点替代。

## 6. 上传与验收 {#上传与验收}

先把范围限定为一个 Point 或 AF 元素。上传后核对超级表、实际子表名、时间、值、状态和标签，在 taosExplorer 的“数据浏览器”或 taos CLI 中执行：

```sql
SHOW pi_demo.STABLES;
SHOW pi_demo.TABLES;
DESCRIBE pi_demo.volt_float32;
```

再按实际表执行带时间范围的查询。单列逐条核对源存档事件；多列按元素、属性和时间分别核对，不要求每条变化都包含所有属性的完整最新快照。不能用总行数代替各属性的有效记录数，也不能忽略状态码后只比较数值。

固定 CSV 与自动发现规则要分别审核。单列裁剪 `POINT` 映射后，还要关闭自动新增并验证范围；AF 多列关闭自动新增也不能限制模板初始化。相关规则见 [PI 数据集筛选](02-filters.md)，维护开关及删除风险见 [PI 历史回填与实时接续](04-history-and-realtime.md)。

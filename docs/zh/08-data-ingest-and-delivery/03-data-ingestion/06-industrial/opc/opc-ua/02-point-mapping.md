---
slug: /data-ingest-and-delivery/data-ingestion/industrial/opc-ua/point-mapping/
title: "OPC UA 点位映射 CSV"
description: "OPC UA 点位映射 CSV"
sidebar_label: 点位映射
---

import Link from '@docusaurus/Link';

# OPC UA 点位映射 CSV {#opc-ua-点位映射-csv}

:::info

OPC UA 点位 CSV 是采集配置，每行指定 NodeId、目标表和列；上传它不会导入业务数据。`point_id` 要填完整 NodeId，浏览名称和路径只用于定位，批量启用前按展开后的表名检查冲突。

:::

操作入口：taosExplorer → 数据写入 → OPC UA → 点位集 → 下载数据点位或上传 CSV 配置文件。

`point_id` 是协议 NodeId；`BrowseName`、`DisplayName` 和浏览路径只用于定位节点，替代不了 NodeId。

<!-- autocorrect-disable -->

## 1. 下载 审核与上传 {#下载-审核与上传}

<!-- autocorrect-enable -->

1. 配置连接并通过连通性检查，先把浏览范围缩小到允许测试的节点。
2. 查看点位列表，下载已有点位模板，保留 UTF-8 编码和原始备份。支持带 BOM 和不带 BOM 的 UTF-8。
3. 检查每行点标识、启用状态、目标库表、类型、时间列和标签；先只保留一个可控点，在新测试库验证。
4. 上传文件。按返回的校验错误修正重复列、重复点、列数或类型；不要在校验失败时直接扩大采集范围。
5. 任务启动后核对实际表结构和同一时刻的源值；上传成功不代表所有点都能读取，也不代表目标写入成功。

:::warning
`enabled=0` 不是安全的“暂时暂停”操作：对应子表可能在应用模型时被删除，历史数据也会受影响。需要暂停整个任务时，用任务停止操作；禁用点、删除同步或替换模型之前，都先评估已有目标表和备份，不要直接对生产点表尝试。
:::

## 2. 列与取值 {#列与取值}

<Link id="point-csv-columns" />

| 列 | 必需性和含义 | 配置注意 |
| --- | --- | --- |
| `point_id` | 必填，任务内唯一；如 `ns=2;s=Demo/Temperature` | 数字、字符串、GUID、不透明标识分别用 `i=`、`s=`、`g=`、`b=`；完整复制实际 NodeId。 |
| `stable` | 必填，目标超级表 | `opc_{type}` 按值类型分表；对象节点模板可以生成 `opc_object`，对象不作为普通数值点读取。 |
| `tbname` | 必填，目标子表 | 可以用 `t_{ns}_{id#/_}`；替换后检查同名冲突，不能只看源点名是否不同。 |
| `enabled` | 可选，`1` 启用、`0` 禁用；缺省或空值按启用处理 | 禁用有删表风险，见上方警告。同一个 NodeId 不能同时配置为启用和禁用，即使两行位于不同的 CSV，或未开启变化上报。要禁用点位，请修改原行的 `enabled`，不要另加一行。 |
| `value_col` | 需要保存采集值时保留此表头；单元格为空时列名为 `val` | 缺少整个表头时不会自动配置值列；同一目标结构的列名和类型必须一致。 |
| `value_transform` | 可选，写入前的值表达式 | 例如值列为 `val` 时，可用 `val * 1.8 + 32` 做温度转换；先核对转换前后的类型和值。 |
| `type` | 可选，覆盖值列类型；空值沿用源类型 | 影响 `{type}` 的展开；覆盖类型不代表任意数据都能无损转换。 |
| `quality_col` | 可选，质量码目标列 | 没有这个表头时不添加质量列；有表头而行值为空时使用 `quality`，不能用空值表示“不保存”。 |
| `quality_mode` | 可选；`opcua_quality_category_v1` 按质量类别转换状态码，必须同时配置 `quality_col` | 不配置时保存原始 UA 状态码；转换模式保留服务器返回的受支持值。 |
| `ts_col` | 源时间戳的目标列名 | 如 `ts`；对应 `original_ts`，不写作 `origin_ts`。 |
| `request_ts_col` | 请求时间戳的目标列名 | 如 `qts`；不要和源时间混同。 |
| `received_ts_col` | 接收时间戳的目标列名 | 如 `rts`；反映接收时刻，不代表设备生成时刻。 |
| `ts_transform`、`request_ts_transform`、`received_ts_transform` | 对各自时间列的可选变换 | 用对应的目标列名引用输入；单位和精度必须明确，不要为“显示差 8 小时”盲目加减偏移。 |
| `tag::TYPE::name` | 可选，可重复添加不同标签 | 如 `tag::VARCHAR(1024)::Path`；标签名不能重复，值必须符合类型和长度。 |
| `No.` 等其他列 | 人工辅助列 | 不用作目标数据列，也不要靠它决定主键或顺序。 |

表头按上面的精确拼写填写，不能随意改大小写或用近义词替换。例如 `enable` 不是 `enabled`，`Point_ID` 也不是 `point_id`；缺少必填表头会失败，拼错可选表头时可能只被当作辅助列，不能凭“上传未报错”判断该设置生效。每次修改模板后，对照表头逐列复核，再看实际结构和值。

新建 OPC UA 点位表的质量列默认使用 `BIGINT`，按非负整数保存完整的 32 位原始 UA 状态码；已有表不会自动改类型。已有 `INT` 质量列可以保存 Good 和 Uncertain 状态码，但无法保存超出 `2147483647` 的原始 Bad 状态码。可以映射到使用 `BIGINT` 质量列的表，或显式配置 `quality_mode=opcua_quality_category_v1`，以质量类别码兼容已有 `INT` 列。使用原始模式时，类型不兼容会在实际写入时报错，任务启动不会为此额外扫描目标表。

`opcua_quality_category_v1` 仅适用于 OPC UA：Good（包括非零 Good 状态）转换为 `0`，Uncertain 转换为 `308`，Bad 转换为 `307`，质量缺失、非法状态或保留类别的值和质量均写为 `NULL`。有效质量类别下，服务器返回的受支持值会保留；服务器返回空值时仍写 `NULL`，保留对应类别码。该模式不保存原始状态的具体子码，也不会修改历史数据。它与 OPC DA 的 `pi_compatible_v1` 不同，后者会将 Bad 和 Uncertain 的值置为 `NULL`。

要上报 Uncertain 和 Bad 样本，还需在采集配置中开启 `contains_bad=true`；`quality_mode` 不会绕过质量过滤、读取失败或类型检查。未开启时只保留 Good severity 的点值。对于 Bad 样本，即使值被保存，也应结合质量码判断能否用于计算和告警。

建议显式保留至少一个非空时间列。三种时间表头都不存在时，回退为源时间列 `ts`；已有时间表头而行值为空时，不要期待同样的回退。存在多个时间表头时，最左边的时间表头决定主键，这一列每行都要有明确的列名。不要靠调换表头顺序无意中更换主键来源。

配置目标时间列之前，还要确认 Server 是否提供源时间戳。UA 源时间戳缺失时的时间回退，和轮询、订阅在请求时间、接收时间上的差异，见 [普通点值的时间解释](../../../../08-operations/05-tuning-and-resources.md#查看-opc-普通点值留存)。要验收源事件时间或新鲜度时，先确认源实际提供时间戳，再比较目标列。

导出模板通常带 `tag::VARCHAR(1024)::name`、`BrowseName`、`DisplayName`、`Description`、`Path` 标签列。它们只是下载时保存的浏览信息，不是另一组订阅地址。保留这些列，可以按可读名称或路径查询；自定义的工厂、产线标签可以另加，但不要和已有标签或 Property 重名。

### 2.1 浏览标签的含义 {#浏览标签的含义}

| 标签 | 下载点表中的取值 | 运维检查 |
| --- | --- | --- |
| `name` | 由节点标识内容生成，把 `/` 换成 `.` 并去掉首尾的替换字符 | 不一定等于 `BrowseName` 或 `DisplayName`，也替代不了完整 NodeId。 |
| `BrowseName` | 浏览结果中的节点名称 | 对照实际下载值检查，不要按显示名猜源标识。 |
| `DisplayName` | 浏览结果中的显示名称 | 供人员识别，但不同节点可能重名。 |
| `Description` | 浏览结果中的描述；源未提供时可为空 | 空描述不代表节点不可读取。 |
| `Path` | 浏览结果保存的路径 | 用实际下载值确定路径前缀，不要假定所有 Server 使用相同的根节点和分隔格式。 |

例如，下载的点表已经保留 `Path` 标签，实际路径以 `Objects.Demo.` 开头时，可以在 taosExplorer 的“数据浏览器”或 taos CLI 中查询：

```sql
SELECT TBNAME, Path FROM opcua_demo.opc_double
WHERE Path LIKE 'Objects.Demo.%' LIMIT 10;
```

此例按实际标签过滤已经写入的数据，不改变采集范围；查询没有结果时，先核对真实的超级表、标签名和路径值，不要靠扩大源端采集范围解决。完全不配置标签表头和保留上述五列不同：普通点模型通常添加 `point_id`、`point_name` 两个默认标签，不保证自动沿用任意已有超级表的标签结构。需要业务标签时，显式配置并核对目标结构。

### 2.2 值类型名称 {#值类型名称}

审核点表时，可以按下表填写 `type` 的名称或别名。这些名称用来配置值列类型；填写有效名称不代表任意 OPC 值都能转换成功。为空时沿用源类型；覆盖类型前，先比较允许测试点转换前后的值、范围、精度和目标结构。

| 类型 | 名称与别名 |
| --- | --- |
| 布尔 | `BOOL`、`boolean`、`b` |
| 有符号整数 | `TINYINT` / `i8`、`SMALLINT` / `i16`、`INT` / `i32`、`BIGINT` / `i64` |
| 无符号整数 | `TINYINT UNSIGNED` / `u8`、`SMALLINT UNSIGNED` / `u16`、`INT UNSIGNED` / `u32`、`BIGINT UNSIGNED` / `u64` |
| 浮点 | `FLOAT` / `f32`、`DOUBLE` / `f64` |
| 字符串与二进制 | `VARCHAR(n)` / `BINARY(n)`、`NCHAR(n)`、`VARBINARY(n)`；明确填写符合业务和目标约束的长度 |
| 时间值 | `TIMESTAMP`、`TIMESTAMP(ms)`、`TIMESTAMP(us)`、`TIMESTAMP(ns)` |
| 特殊类型名称 | `JSON`、`DECIMAL(p,s)`、`BLOB`、`NULL` / `none` 能被类型名称解析识别，但不能据此认为它们是普通 OPC 值列或标签的推荐可用类型；必须先确认该方向和目标的支持约束 |

类型名称解析不区分大小写，但 `{type}` 的表名展开不保证把别名归一成同一个名称，例如显式 `f64` 和 `double` 可能生成不同的超级表名。采用统一写法，并检查实际目标表。给值列填写 `TIMESTAMP(us)` 也不会自动修改时间主键或数据库精度；`type` 和 `ts_col` 等时间列配置不是同一个设置。

### 2.3 点位变化上报 {#点位变化上报}

OPC UA Observe 轮询（`collect_mode=observe`）可在变量行设置 `enable_change_reporting=1`。留空、填 `0` 或省略不会改变合法点表的原有上报行为。Subscribe 不支持开启此功能，告警与事件和对象节点不加载规则。

```csv
point_id,stable,tbname,value_col,type,quality_col,ts_col,enable_change_reporting,span,exc_dev_percent
ns=2;s=Pump.Pressure,pressures,pump_pressure,val,double,quality,ts,1,50,2
```

本例按量程跨度 50 的 2% 换算，得到 1 个源值单位的数值变化门槛（死区）。上报规则、参数和生效方式见 [OPC 点位变化上报](../03-change-reporting.md)。

## 3. 可核对的单点样例 {#可核对的单点样例}

以下样例假定管理员提供 NodeId `ns=2;s=Demo/Temperature`，实际使用时替换为现场点；目标超级表按 `DOUBLE` 类型展开。文件完整内容为：

```csv
point_id,enabled,stable,tbname,value_col,quality_col,ts_col,received_ts_col,tag::VARCHAR(64)::site
ns=2;s=Demo/Temperature,1,opc_{type},t_{ns}_{id#/_},val,quality,ts,rts,lab
```

在 taosExplorer 的“数据浏览器”或 taos CLI 中查询目标测试库，库名示例为 `opcua_demo`：

```sql
DESCRIBE opcua_demo.`t_2_Demo_Temperature`;
SELECT ts, rts, val, quality, site
FROM opcua_demo.`t_2_Demo_Temperature`
ORDER BY ts DESC LIMIT 10;
```

预期结构包含源时间 `ts`、接收时间 `rts`、值 `val`、质量码 `quality` 和标签 `site`；`site` 为 `lab`。把 `ts` 对照 Server 源时间，`rts` 对照接收时刻，质量码按 Server 规范解释，不要用“非零就是好值”来判断。请管理员改变允许测试的点并核对新值，避免只验证旧记录。

## 4. 手动增加少量点位 {#手动增加少量点位}

这个流程用于向使用 CSV 点表的现有 OPC UA 或 OPC DA 任务追加一条映射，不是修改规则筛选或订阅事件。OPC DA 的源标识使用 `tag_name`，其余 DA 专有要求见 [OPC DA 点位映射 CSV](../opc-da/01-point-mapping.md)。

1. 在任务列表找到原任务，记录任务名称、目标库、实际采集主机和代理，点击 **编辑**。先下载 **使用中的 CSV 文件** 保存原件，确认新点尚未列入原点表。
2. 检查 **点位更新模式**。需要在运行中载入新增点时用 `Append`，并确认 **点位更新间隔**；只有明确需要删除同步时才用 `Update`。`None` 不执行周期性点表更新，不要因为追加成功就期待运行中的任务立即采集新点。首次修改模式要安排维护窗口，按 [日常操作](../../../../08-operations/01-daily-operations.md) 保存并核对任务状态，再追加点位。
3. 在 **上传 CSV 配置文件** 页签点击 **增加数据点位**。填写完整 `point_id`（DA 使用 `tag_name`）、`enabled=1`、超级表和子表映射，再逐项填写值、质量、时间和标签。弹窗的列取自任务配置中的第一份 CSV，可能和下图不同；手动加点要求这份 CSV 是可写文件。没有对应列时，先按本页规则审核点表，不要把可选列名直接填进其他字段。
4. 点击 **确定**。同一 NodeId 不能一行启用、一行停用；有一行开启变化上报时，同一 NodeId 也不能有两行参与采集。用不同写法表示同一 NodeId 或更换目标表名，均不能绕过这两项校验。其他重复点仍按原有规则校验。代理任务还要确认代理在线，点表已经传到实际采集主机。
5. 点击 **查看点位列表**，检查新点及其映射，再等待点表更新和后续的采集、写入。更新间隔只是检查周期，不能当作新点入库时限的保证。
6. 在 taosExplorer 的“数据浏览器”或 taos CLI 中按新增映射查询目标表，核对同一源时刻的值、质量和标签，并抽查原有点是否仍在更新。追加成功或点位列表出现新行，都不能代替这项验收。

![OPC UA 手动增加点位的映射表单示例](../../../../../assets/opcua-10.webp)

图中 `ns=3;i=1003` 和标签值只演示填写位置；不要直接用到上文的 `Demo/Temperature` 练习。`No.` 只作辅助编号，`enabled` 才是启用字段；时间和标签列以任务现有点表为准。增加点位不会补回该点在加入采集之前的全部变化，这个流程不承诺任何故障下都不丢数据。

如果列表里有新点但目标没有值，先核对更新模式、等待周期、源端读取权限和实际展开的目标表；再检查点表更新、代理传输和目标写入日志。不要反复追加相同的点、清空缓存或删除原任务。

## 5. 名称模板与标签 {#名称模板与标签}

| 模板 | 可用字段 | 作用和示例 |
| --- | --- | --- |
| `{type}` | `stable` | `opc_{type}` 按值类型展开；显式类型别名的表名差异见上方说明。 |
| `{ns}` | UA `tbname`、按标识生成的标签值 | `ns=2;s=Demo/Temperature` 得到 `2`。 |
| `{id}` | UA `tbname`、按标识生成的标签值 | 取去掉标识前缀后的内容，得到 `Demo/Temperature`。 |
| `{id#/_}`、`{id#-_}` | UA `tbname`、按标识生成的标签值 | 把 `/` 或 `-` 换成 `_`，并去掉首尾的替换字符；例如 `Demo/Temperature` 得到 `Demo_Temperature`。 |
| `{BrowseName}`、`{DisplayName}`、`{Description}`、`{Path}` | 规则型任务的自定义标签 | 浏览属性，如 `VARCHAR(1024)::Path::{Path}`；CSV 标签值要检查下载后的实际内容。 |
| `{Path#/_}`、`{DisplayName#_.}` | 规则型任务的自定义标签 | 对浏览属性做替换，分别是 `/` → `_`、`_` → `.`，不作为子表模板。 |
| `{id/}`、`{id.}`、`{id_}` | 按标识生成的标签值，不用于 `tbname` | 去掉最后一个对应分隔段；如 `Device/Type/Tag` 的 `{id/}` 为 `Device/Type`。 |
| `{id..}`、`{..id.}` | 按标识生成的标签值，不用于 `tbname` | `A.B.C.D` 分别得到 `A.B`、`C`。 |
| `{id#/.}`、`{id#-.}` | 按标识生成的标签值，不用于 `tbname` | 把 `/` 或 `-` 换成 `.`，并去掉首尾的替换字符。 |
| `{id/#/.}`、`{id_#_.}` | 按标识生成的标签值，不用于 `tbname` | 先去掉最后一个 `/` 或 `_` 段，再把剩余分隔符换成 `.`；如 `Device/Type/Tag` 得到 `Device.Type`。 |

规则型任务的自定义标签用 `数据类型::标签名::模式`，多项用分号分隔，例如 `VARCHAR(1024)::name::{id#/.};VARCHAR(1024)::Path::{Path}.Value;INT::version::1`。CSV 用表头 `tag::TYPE::name` 和每行的标签值，不要把这两种输入格式混写。

:::warning

表名变换不保证不同 NodeId 仍然唯一。例如 `/` 和 `_` 归一化后可能碰撞。批量启用前，按展开后的超级表、子表、值列组合检查，不要只查 `point_id` 是否重复。多个点共享目标子表时，值列要不同，并且和既有结构兼容；先单独验证宽表更新效果。

:::

## 6. 两个点写入同一子表 {#两个点写入同一子表}

假定源管理员提供两个实际可读的 Double 点 `ns=2;s=Demo/Temperature`、`ns=2;s=Demo/Pressure`，分别代表同一设备的温度和压力。只在独立测试库中上传以下点表，目标 `device_readings` 和 `device_01` 不要和既有业务表混用；名称和 NodeId 按现场替换。

```csv
point_id,enabled,stable,tbname,value_col,type,quality_col,ts_col,tag::VARCHAR(64)::site
ns=2;s=Demo/Temperature,1,device_readings,device_01,temperature,DOUBLE,temperature_quality,ts,lab
ns=2;s=Demo/Pressure,1,device_readings,device_01,pressure,DOUBLE,pressure_quality,ts,lab
```

两行的子表、时间主键和标签一致，值列和质量列不同。启动后在 taosExplorer 的“数据浏览器”或 taos CLI 中执行：

```sql
DESCRIBE opcua_demo.device_01;
SELECT ts, temperature, temperature_quality, pressure, pressure_quality, site
FROM opcua_demo.device_01 ORDER BY ts DESC LIMIT 10;
```

先核对结构包含两组值和质量列，再由管理员分别改变获准测试点，按各自的源时间核对对应列。两点的源时间可能不同，某行只出现其中一组值，不代表另一点丢失；本配置不会自动把不同时刻的值对齐成完整的设备快照。不要要求每次温度变化都同时产生新的压力读数，也不要把不同点都写到同一个 `value_col` 来强行拼成一列。

## 7. 逗号与双引号 {#逗号与双引号}

节点 `ns=2;s=Site,Plant,Tag-01` 包含 CSV 分隔符，需要用双引号包住整列；字段内部的双引号需要写成两个双引号。示例：

```csv
point_id,enabled,stable,tbname,value_col,ts_col
"ns=2;s=Site,Plant,Tag-01",1,opc_{type},site_tag01,val,ts
"ns=2;s=Tag""A""",1,opc_{type},tag_a,val,ts
```

分隔符固定为逗号；不要先把 NodeId 做 URL 编码，不要用反斜杠转义逗号，也不要把整行当成一个带引号的字段。不要把 CSV 的引号当作 NodeId 内容。上传前确认每行列数一致、没有重复表头、点标识准确、最左时间列非空、标签长度足够。CSV 配置错误查本页；源不可读或安全连接失败时，回到 [OPC UA](index.md)。

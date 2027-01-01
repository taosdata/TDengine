---
slug: /data-ingest-and-delivery/data-ingestion/industrial/opc-da/point-mapping/
title: "OPC DA 点位映射 CSV"
description: "OPC DA 点位映射 CSV"
sidebar_label: 点位映射
---

import Link from '@docusaurus/Link';

import PiConversion from '../../../../_partials/_opc-da-pi-conversion.mdx';

# OPC DA 点位映射 CSV {#opc-da-点位映射-csv}

:::info

OPC DA 点表用 CSV 维护源 Item ID 与目标库表的对应关系，源标识列是 `tag_name`，不能用 UA 的 `point_id` 替代。先下载模板保存原件，单点验证后再按宽表、供应商元数据标签或 PI 历史模型扩展。

:::

操作入口：taosExplorer → 数据写入 → OPC-DA → 点位集 → 下载或上传 CSV 配置文件。

文件用 UTF-8，可以带 BOM；首行是表头，后续每行配置一个点。它与 OPC UA 使用同一类目标映射规则，但源标识是 `tag_name`，不能用 UA 的 `point_id` 或 `ns=...` 直接替代。

## 1. 准备与字段 {#准备与字段}

先请 Server 管理员在实际执行采集的 Windows 主机上，用实际运行身份确认一个可读的 Item ID。连接和 COM/DCOM 前提见 [OPC DA](index.md)。从页面下载模板，保存原件，再审核并上传副本。

<Link id="point-csv-columns" />

| 列 | DA 配置要求 |
| --- | --- |
| `tag_name` | 必填，任务内唯一，精确填写源端的 Item ID，例如 `Channel1.Device1.Temperature`。 |
| `stable`、`tbname` | 必填，指定目标超级表和子表，例如 `opc_{type}` 和 `t_{id}`。`{id}` 使用完整的 Item ID；`{tag_name}` / `{TagName}` 只取最后一个句点后面的片段，跨设备同名末段可能碰撞。 |
| `enabled` | 可选，只使用 `0` 或 `1`；缺省启用。使用 `enabled`，不要照抄旧表头 `enable`。同一个 `tag_name` 不能同时配置为启用和禁用，即使两行位于不同的 CSV，或未开启变化上报。要禁用点位，请修改原行的 `enabled`，不要另加一行。 |
| `value_col`、`value_transform`、`type` | 保存采集值要保留 `value_col` 表头；这一列单元格为空时列名为 `val`，缺表头不会自动配置值列。表达式引用实际值列名，类型可选覆盖。 |
| `quality_col` | 保存质量码的目标列；删除这个表头才表示不配置质量列，表头存在但行值为空时使用 `quality`。 |
| `quality_mode` | 可选；`pi_compatible_v1` 按下文类别转换质量和值，必须同时配置质量列。不配置时保留原质量语义。 |
| `value_map` | Digital 代码到非空状态名称的 JSON 字典，目标值类型必须是 `NCHAR/VARCHAR`，不能和 `value_transform` 同用。 |
| `ts_col`、`request_ts_col`、`received_ts_col` | 源、请求、接收时间的目标列名；要明确填写非空列名，最左边的时间表头决定主键。 |
| `ts_transform`、`request_ts_transform`、`received_ts_transform` | 对应时间列的可选变换，引用实际目标列名，先确认输入单位。 |
| `tag::TYPE::name` | 目标标签表头，例如 `tag::VARCHAR(64)::site`；每行写这个点的标签值。 |

共性目标列的默认值、类型覆盖、时间列缺失行为和标准 CSV 引号规则，统一见 [点位映射列定义](../opc-ua/02-point-mapping.md#列与取值)、[值类型名称](../opc-ua/02-point-mapping.md#值类型名称) 和 [逗号与双引号](../opc-ua/02-point-mapping.md#逗号与双引号)。只复用目标映射规则，不复用 UA 的源端标识或证书配置。

表头使用精确的小写 `tag_name`；不能把表名模板中的 `{TagName}` 写成源标识表头 `TagName`，两者不是同一个入口。其他表头也要按定义拼写；可选列拼错不一定触发必填校验，应按共用列定义逐项检查实际生效结果。

:::warning
`enabled=0` 可能删除点位对应的子表及其历史数据，不只是停止读值。暂停任务要用任务停止操作；提交禁用点表或删除同步前，先评估所有共享该目标表的点，并保全备份。
:::

### 1.1 按点位上报变化 {#点位变化上报}

OPC DA 轮询可在 CSV 中对单个 Item 设置 `enable_change_reporting=1`。例如，下列温度点把与上次上报值相差 0.5 设为数值变化的门槛（绝对死区），累计量点仍按原方式上报。开启后可减少下游收到的样本，不改变轮询频率，也不改变任务的“上报异常值”设置。

```csv
tag_name,stable,tbname,value_col,type,quality_col,ts_col,enable_change_reporting,exc_dev
Mixer.Temperature,temperatures,mixer_temp,val,double,quality,ts,1,0.5
Meter.Total,meters,meter_total,val,double,quality,ts,0,
```

源标识仍填写完整的 `tag_name`。上报规则、参数和生效方式见 [OPC 点位变化上报](../03-change-reporting.md)。

## 2. 单点示例 {#单点示例}

下面的 Item ID 只是格式示例，必须替换为管理员提供的真实可读点。固定时间列是源时间 `ts`，保留质量和接收时间，便于验收：

```csv
tag_name,enabled,stable,tbname,value_col,quality_col,ts_col,received_ts_col,tag::VARCHAR(64)::site
Channel1.Device1.Temperature,1,opc_{type},t_{id},val,quality,ts,rts,lab
```

本例使用完整标识模板 `t_{id}`，句点会归一化为下划线；如果源点是 Double，在 taosExplorer 的“数据浏览器”或 taos CLI 中执行下面的查询。表名仍要与实际预览核对，不能把模板换成 `t_{tag_name}` 后继续查同一个表名：

```sql
DESCRIBE opcda_demo.`t_Channel1_Device1_Temperature`;
SELECT ts, rts, val, quality, site
FROM opcda_demo.`t_Channel1_Device1_Temperature`
ORDER BY ts DESC LIMIT 10;
```

预期 `site` 为 `lab`，值与同一源时间的读数一致，质量码按 OPC DA Server 的规范解释。请管理员改变允许测试的点，再查新值。收到一个历史值后，还要验证新值持续写入。

## 3. 将供应商元数据整理为标签 {#将供应商元数据整理为标签}

:::note

点值、质量和时间可以通过 DA 读取；供应商的 `Description`、`EngineeringUnit`、量程上限/下限和源路径，不会只因为 Server 提供这些属性就自动成为目标 TAG。需要保留这些信息时，请管理员用供应商工具导出点表或 dump，确认 Item ID 和实际采集点一致，再整理成本页的 CSV。不同厂商的导出命令和列名不同，不要直接把原始文件当作 taosX 点表上传。

:::

例如供应商导出下面的信息，`ItemID` 是关联键，`Description` 中含逗号，必须保留 CSV 引号：

```csv
ItemID,Description,EngineeringUnit,Low,High
Channel1.Device1.Temperature,"反应罐1,入口温度",degC,-40,150
```

整理成完整的目标映射行，示例使用明确的超级表、子表和源时间列：

```csv
tag_name,enabled,stable,tbname,value_col,quality_col,ts_col,tag::NCHAR(128)::description,tag::VARCHAR(16)::unit,tag::DOUBLE::range_low,tag::DOUBLE::range_high
Channel1.Device1.Temperature,1,opcda_meta,t_device1_temperature,val,quality,ts,"反应罐1,入口温度",degC,-40,150
```

1. 把源 Item ID 精确填入 `tag_name`，不要用描述、显示名或去掉设备前缀的末段来匹配。
2. 按每一列的类型核对长度和数值，保留空值和空字符串的区别。标签名要唯一，列数要一致；不要用有损截断让模板通过。
3. 上传到独立测试任务，核对生成的 `opcda_meta` 标签定义和 `t_device1_temperature` 的实际标签值，再扩大点数。本例不对采集值做单位换算，`unit` 只是元数据。
4. 查询这个点的值、质量和时间，同时核对标签。源量程变化时，另行评审是否需要修改数值换算；改标签不会自动修改 `value_transform`。

### 3.1 维护已入库标签 {#维护已入库标签}

资产属性和工业元数据可以按现有管理流程在 [TDengine IDMP](https://idmpdocs.taosdata.com/) 中维护。IDMP 中的属性和 TDengine 库内 TAG 是否联动，要按实际集成配置核对；只修改资产显示，不能认定库内标签已经更新。没有使用 IDMP，或需要直接维护库内 TAG 时，由有权限的管理员执行 SQL，语法见 [修改标签值](../../../../../05-tdengine-sql/02-ddl/02-table.md#修改标签值) 和 [批量修改标签值](../../../../../05-tdengine-sql/02-ddl/02-table.md#批量修改标签值)。

下面的 SQL 仅用于前述独立测试子表；先确认目标对象和原标签，再执行修改：

<!-- autocorrect-disable -->

```sql
DESCRIBE opcda_demo.opcda_meta;
SHOW TAGS FROM opcda_demo.t_device1_temperature;
ALTER TABLE opcda_demo.t_device1_temperature SET TAG description = '反应罐1入口温度';
ALTER TABLE opcda_demo.t_device1_temperature SET TAG range_high = 180;
SHOW TAGS FROM opcda_demo.t_device1_temperature;
SELECT ts, val, quality, description, unit, range_low, range_high
FROM opcda_demo.t_device1_temperature
ORDER BY ts DESC LIMIT 10;
```

<!-- autocorrect-enable -->

修改 TAG 会改变这个子表的标签属性，按标签查询历史记录时也使用更新后的标签；它不会为每条历史记录保存一份原标签版本。需要保留元数据变更历史时，应另设审计记录。这个操作不改源 Server 的属性，也不替代采集点表维护。

修改完成后，同步维护受控的 CSV 原件，并核对后续模型更新或重新建表后的标签，防止旧配置把旧值带回来；不要假定重新上传 CSV 会自动覆盖全部既有 TAG，也不要用禁用行重建子表来更新标签。多人共用目标表时，先协调维护窗口，保留修改前后的标签和查询结果。

## 4. 宽表与维护检查 {#宽表与维护检查}

不同 `tag_name` 可以映射到同一子表的不同值列，但 `value_col` 必须不同，所有点的结构和时间都应与已有目标表兼容。一个任务中，相同源点不能重复配置为多个目标；确实有一源多目标需求时，另建任务并评估源负载。

完整的两点宽表结构和验收方法见 [两个点写入同一子表](../opc-ua/02-point-mapping.md#两个点写入同一子表)。DA 使用时把源标识表头改为 `tag_name`，每行填管理员提供的实际 Item ID，不保留 UA 的 `ns=...`；仍要使用不同的值列，并分别核对源时间、值和质量，不要求不同点每次同时更新。

提交前核对表头无重复、标签名无重复、各行列数一致、至少配置一行、时间主键明确、目标表映射不冲突。不认识的辅助列不能代替必需字段；大小写、点号和空格按源端实际标识保留。修改后同时验收原点和新增点，不要为了修改点表重装 Agent。

## 5. PI 历史模型接续 {#pi-历史模型接续}

只有目标确实沿用 PI 历史模型时，才使用下面的选项。普通 OPC DA 任务不需要为此改变质量编码。

<PiConversion sectionNumber={5} startNumber={0} />

下面的示例把点位映射到两个既有目标子表。使用前要确认现有结构兼容，并把所有点名、表名、列名和类型替换为现场审核结果，不要用示例名称覆盖已有模型：

```csv
tag_name,enabled,stable,tbname,ts_col,value_col,type,quality_col,quality_mode,value_map
Furnace01.Temp,1,ts_float32,tb_temp,ts,value,FLOAT,status,pi_compatible_v1,
Furnace01.State,1,ts_digital,tb_state,ts,value,NCHAR(100),status,pi_compatible_v1,"{""0"":""Idle"",""1"":""Charge""}"
```

JSON 内的双引号按 CSV 规则写成两个双引号，不能直接删去引号，也不能把含逗号的字典拆成多列。先在测试任务中预览，核对 `tb_temp` 的值和状态、`tb_state` 的状态名和状态编号，再按 [PI 历史回填与 WinCC 实时采集](../../../08-scenarios/01-pi-wincc.md) 验收交接窗口。

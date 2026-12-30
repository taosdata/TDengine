---
slug: /data-ingest-and-delivery/data-ingestion/industrial/opc-ua/property-tags/
title: "将 OPC UA Property 映射为标签"
description: "将 OPC UA Property 映射为标签"
sidebar_label: 属性标签
---

# 将 OPC UA Property 映射为标签 {#将-opc-ua-property-映射为标签}

:::info

Property 是附属于节点的元数据，不是另一个按过程值采集的普通点。本例把温度点的 `limit` 和 `EngineeringUnits` 写为目标标签，源端要确实把属性暴露为 Property，否则映射不出这两个标签。

:::

操作入口：OPC UA Server 的地址空间管理工具；taosExplorer → 数据写入 → OPC UA → 选择数据点位；taosExplorer 的“数据浏览器”或 taos CLI。

## 1. 前置条件 {#前置条件}

- 源端确实把属性暴露为 Variable 的 Property，例如通过 `HasProperty` 关系；只创建一个同名的普通 Variable 不等价。
- 实际采集身份有浏览点和属性的权限，已经完成普通点的安全连接检查。
- 使用独立测试库或新的目标超级表名称，避免已有结构掩盖新增标签；不要删除生产表来“刷新”结构。
- `custom_tags` 不要和 Property 同名，属性名称和类型要与目标建模兼容。

## 2. 配置示例 {#配置示例}

请 Server 管理员提供与下例等价的地址空间和真实 NodeId；不要假定各 Server 的 `ns=2;i=3` 都指向同一位置。

```text
Objects
└── Plant
    └── Area1
        └── Temperature (Variable)
            ├── limit = "0~100" (Property)
            └── EngineeringUnits = "degree Celsius" (Property)
```

1. 在点位规则中把根节点收窄到包含 Temperature 的父节点，节点类型选 `all`，保留属性浏览范围。
2. 首次只匹配这个测试 Variable，超级表模板使用 `opc_limit_{type}`，子表模板使用 `t_{ns}_{id#/_}`。
3. 时间来源按业务选择，如普通源时间 `original_ts`，列名 `ts`。Property 映射为标签时，不要求为了入库而改成接收时间。
4. 查看点位列表和映射，确认属性没有被误选成两个独立的过程量。提交并启动，等测试点写入。

## 3. 查询与判读 {#查询与判读}

示例目标库为 `opcua_demo`，Double 点的预期超级表为 `opc_limit_double`；以实际展开名称为准。在 taosExplorer 的“数据浏览器”或 taos CLI 中执行：

```sql
DESCRIBE opcua_demo.opc_limit_double;
SELECT tbname, `limit`, `EngineeringUnits`
FROM opcua_demo.opc_limit_double
LIMIT 5;
```

`DESCRIBE` 应显示两个属性对应的标签列；查询值要和 Server 的 Property 一致。如果表已经创建但标签全为空，仍要排查属性映射，并核对所查子表是否对应本例的 Variable。

## 4. 常见问题与维护 {#常见问题与维护}

| 现象 | 检查与处理 |
| --- | --- |
| 只有自定义标签 | 检查节点是不是真正的 Property、浏览身份是否有权限、规则范围和节点类型是否包含属性。 |
| 找不到新标签 | 先检查实际目标表和已有结构；用新的测试表区分建模问题，不要直接清理历史表。 |
| 同名标签或类型冲突 | 调整自定义标签命名，核对已有超级表；结构迁移要评估现有查询和备份。 |
| 源属性改了但目标未更新 | 不要把标签当实时采样列；先确认任务的模型更新机制，已有标签按标签 SQL 或对应的管理工具维护。 |

:::note

标签保存点位属性，不保留每次量程变更的历史。需要属性变化的时间序列时，应另行设计模型。点表 CSV 和规则型自定义标签的区别见 [OPC UA 点位映射 CSV](02-point-mapping.md)。

:::

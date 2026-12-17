---
title: 测点统计范围
sidebar_label: 测点统计范围
toc_max_heading_level: 4
---

测点数是 TDengine 的授权项之一。本页说明测点的计算方法，以及哪些数据计入测点、哪些不计入。授权项的配额与用量查看见 [配额与槽位](./02-quota-and-slots.md) 与 [用量查看与可用性](./03-usage-and-availability.md)。

## 计算方法

测点数是集群中所有子表和普通表的普通列数之和，不含时间戳主键列：

- 超级表：子表数 ×（数据列数 − 1）。
- 普通表：数据列数 − 1。

计算时注意以下几点：

- 标签列不计入测点。
- 虚拟超级表、虚拟子表、虚拟普通表不计入测点，见 [虚拟表](../../../05-tdengine-sql/02-ddl/04-virtualtable.md)。
- 测点数只与表结构有关，与写入的行数无关。

例如，超级表 `meters` 包含 `ts`、`current`、`voltage`、`phase` 4 个数据列和 2 个标签列，共有 1000 张子表，则其测点数为 1000 ×（4 − 1）= 3000。

## 不计入测点的数据库

TDengine 用于记录监控、日志和审计信息的数据库不计入测点。

| 数据库 | 内容 |
| --- | --- |
| `log` | TDengine TSDB 的监控数据，包括集群、dnode、vnode、taosAdapter、taosX 等组件的运行指标和慢查询记录 |
| `audit` | TDengine TSDB 的审计数据，如 `operations` 表，见 [审计与合规](../../../11-security-guide/07-audit-and-compliance.md) |
| `idmp_audit` | TDengine IDMP 的审计数据 |

## TDengine IDMP 产生的数据

除 `idmp_audit` 库外，TDengine IDMP 写入 TDengine TSDB 的数据按普通业务数据计入测点。以默认库 `idmp` 为例：

| 数据 | 示例 | 是否计入测点 |
| --- | --- | --- |
| 分析结果表 | 分析任务通过流式计算写入的结果表 | 计入 |
| KPI 结果表 | KPI 计算通过流式计算写入的结果表 | 计入 |
| 虚拟表 | 元素、KPI 源表等对应的虚拟超级表和虚拟子表 | 不计入 |

## 查看测点用量

执行 `SHOW GRANTS` 查看集群当前的测点数，结果中的 `timeseries` 列即测点用量，见 [`INS_GRANTS`](../../../05-tdengine-sql/09-system-info/01-meta.md#ins_grants)。接入 CLS 后，也可在 CLS 的集群用量页面查看，见 [用量查看与可用性](./03-usage-and-availability.md)。

## 相关页面

- [License Center 参考手册](./index.md)
- [配额与槽位](./02-quota-and-slots.md)
- [用量查看与可用性](./03-usage-and-availability.md)
- [常见问题（FAQ）](./05-faq.md)

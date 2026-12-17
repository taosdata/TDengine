---
slug: /data-ingest-and-delivery/data-ingestion/scenarios/
title: "组合场景"
description: "组合场景"
sidebar_label: 组合场景
---

# 组合场景 {#组合场景}

:::note

本节提供 PI 历史接续和 InfluxDB 业务切换两条实施路线，均从单链路验证开始，按业务边界完成切换。两条路线都需要源端、采集和应用负责人共同确认模型、交接窗口和回退条件；任务显示完成不等于验收通过。

:::

组合场景协调多个任务、设备或应用，不是新增连接器。

- [PI 历史回填与 WinCC 实时采集](01-pi-wincc.md)：保持历史和新数据的表、时间、质量和点位语义一致。
- [InfluxDB 1.x 业务切换](02-influxdb-cutover.md)：保护增量、回灌历史、核对数据和查询后再切换。

:::warning

迁移验收至少要检查数据是否正确、故障窗口是否可解释、应用查询是否通过，以及回退条件是否明确。验收通过前，不要提前停掉旧系统。

:::

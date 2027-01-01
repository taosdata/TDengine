---
slug: /data-ingest-and-delivery/data-ingestion/industrial/
title: "Industrial data ingestion"
description: "Industrial data ingestion"
sidebar_label: Industrial ingestion
---

# Industrial data ingestion {#industrial-data-ingestion}

Industrial ingestion is organized by source: OPC UA, OPC DA, PI, AVEVA Historian, KingHistorian, and pSpace each have a guide, with a separate page for industrial gateways. For a gateway, first determine whether the data path passes through taosX, then open the corresponding guide.

Entry point: taosExplorer → Data Ingestion, then select the industrial connector.

Even when point names are identical, the meanings of time, quality, and status may differ.

To reduce repeated writes from OPC polling on a per-point basis, see [OPC point change reporting](opc/03-change-reporting.md).

| Source | Guide | Prerequisite checks |
| --- | --- | --- |
| OPC UA | [OPC UA](opc/opc-ua/index.md) | Plugin, endpoint security policy, certificate trust, and point/event permissions. |
| OPC DA | [OPC DA](opc/opc-da/index.md) | Windows collection host, COM/DCOM, and service identity. |
| PI | [PI](03-pi/index.md) | Windows collection host, PI plugin, AF SDK, Data Archive/AF permissions, and model. |
| AVEVA Historian | [AVEVA Historian](04-aveva.md) | History/Live mode, tags, and source query permissions. |
| KingHistorian | [KingHistorian](05-kinghistorian.md) | Windows collection host, vendor client dependencies, point list, and historical/real-time mode. |
| pSpace | [pSpace](06-pspace.md) | Matching plugin and Java environment, point scope, and collection mode. |
| Industrial gateways | [Industrial gateways](07-gateways.md) | Gateway configuration is outside taosX functionality. Kepware connects through taosX OPC UA; Neuron connects directly to taosAdapter without taosX. |

For industrial messaging that uses Sparkplug B, see [Sparkplug B](../04-messages/04-sparkplug-b.md). Kepware and Neuron are ecosystem integrations, not additional native taosX source types. Confirm the data path before deciding whether to create a taosX task.

:::tip

For the first test, select only one authorized point or event source. Verify port access, point browsing, target table creation, and ingestion of new data separately. Cache alone cannot recover data that was not collected during downtime.

:::

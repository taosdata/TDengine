---
slug: /data-ingest-and-delivery/data-ingestion/industrial/gateways/
title: "Industrial gateways"
description: "Industrial gateways"
sidebar_label: Industrial gateways
---

# Industrial gateways {#industrial-gateways}

:::info

When using Kepware or Neuron, whether to create a taosX task depends on the actual data path: taosX reads Kepware through OPC UA, while Neuron connects directly to taosAdapter through eKuiper and does not pass through taosX.

:::

Entry point: open the ecosystem integration guide for the gateway in use. Configure a collection task in taosExplorer only if the path uses taosX.

Kepware and Neuron are independent industrial gateway products, not native taosX connectors. Their installation, device drivers, point collection, and internal gateway rules are configured on the gateway side.

Whether taosX is used depends on the actual data path. An ingestion configuration or management entry in taosExplorer does not necessarily mean that data passes through taosX.

| Integration | Does taosX participate? | Main guide |
| --- | --- | --- |
| Kepware through OPC UA | Yes. taosX reads the OPC UA points provided by Kepware. | [Kepware integration](../../../13-ecosystem-integrations/01-collection/12-kepware.md). |
| Neuron through eKuiper directly to taosAdapter | No. This write path does not create a taosX collection task. | [Neuron integration](../../../13-ecosystem-integrations/01-collection/11-neuron.md). |

## 1. Kepware {#kepware}

Kepware first collects field data through device drivers and provides an OPC UA service. taosX reads points through the OPC UA connector and writes them to TDengine. The gateway administrator maintains the device drivers and Kepware configuration. taosX handles the subsequent OPC UA collection and target writes; it does not replace gateway management.

For an existing Kepware deployment, ask the gateway administrator for the endpoint, security policy, authentication, and one point authorized for testing. Follow [OPC UA](opc/opc-ua/index.md) to verify that point. For gateway installation and specialized configuration, see the [Kepware integration guide](../../../13-ecosystem-integrations/01-collection/12-kepware.md).

## 2. Neuron {#neuron}

The existing Neuron integration uses this data path:

```text
Devices → Neuron → eKuiper → taosAdapter → taosd
```

Neuron collects data through device protocols. eKuiper processes collection reports and uses an InfluxDB v1 write action to send Influx line protocol data to the taosAdapter HTTP endpoint. taosAdapter then writes the data to TDengine. NeuronEX integrates Neuron and eKuiper, allowing collection and processing to be configured in its UI.

:::warning

This path connects directly to taosAdapter without passing through taosX. It does not depend on Xnode or taosX-Agent to run collection tasks. For device, data stream, rule, and write action operations, see the [Neuron integration guide](../../../13-ecosystem-integrations/01-collection/11-neuron.md). Do not create an additional taosX task for the same direct-write path. Do not use taosX task status, metrics, or cache to assess this path's health or recovery.

:::

Consult [MQTT](../04-messages/03-mqtt.md) or [Sparkplug B](../04-messages/04-sparkplug-b.md) only if a separate path has been designed to forward data through a messaging service for taosX to consume. The Neuron direct connection described above does not require this step.

## 3. Verification and Troubleshooting boundaries {#verification-and-troubleshooting-boundaries}

- For Kepware, check device readings, the OPC UA service, taosX collection, and target writes in order. View task logs and metrics as described in the taosX operations guide.
- For the Neuron direct connection, check device readings, Neuron collection reports, eKuiper rules and write actions, taosAdapter responses, and target records in order. An online Xnode does not prove that this path is working.
- For both paths, query the actual child tables in the taosExplorer Data Browser or taos CLI. Compare the time, value, and available quality information for the same point, and verify continuous ingestion with one authorized new value change. An online gateway or successful send does not replace target verification.

To stop or recover collection, operate on the component that actually collects and forwards the data. The cache and retransmission conditions of Neuron/eKuiper do not follow the taosX-Agent store-and-forward description. If the source retains only current values, restoring the path cannot automatically produce complete historical data.

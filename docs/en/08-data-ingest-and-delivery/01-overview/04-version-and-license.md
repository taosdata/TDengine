---
slug: /data-ingest-and-delivery/overview/version-and-license/
title: "Versions, licensing, and support scope"
description: "Versions, licensing, and support scope"
sidebar_label: Versions and licensing
---

import Tabs from '@theme/Tabs';
import TabItem from '@theme/TabItem';

# Versions, licensing, and support scope {#versions-licensing-and-support-scope}

:::info

Whether a feature is available in a deployment depends on the software, license, and runtime environment of the actual execution node. Check connectors and native clients on the actual execution host.

:::

Where to operate: check versions on each component's host. Check the server version and Xnode status in the taosExplorer Data Browser or taos CLI. The cluster administrator checks the license.

This manual describes the use of enterprise taosX.

## 1. Record the version combination {#record-the-version-combination}

<Tabs groupId="operating-system">
<TabItem value="linux" label="Linux">

Run in Bash on the Linux host running taosX:

```bash
taosx --version
taos -V
```

</TabItem>
<TabItem value="windows" label="Windows">

Run in PowerShell on the Windows host. The commands below use the default installation path; replace it if the actual location differs:

```powershell
& 'C:\TDengine\taosx.exe' --version
& 'C:\TDengine\taos.exe' -V
```

</TabItem>
</Tabs>

Then connect to the actual target cluster and run the following in the taosExplorer Data Browser or taos CLI:

```sql
SELECT SERVER_VERSION();
SHOW XNODES;
```

Record the server, taosX, taosExplorer, taosX-Agent, and required plugin versions separately. Tools found in PATH may not be the versions used by system services; check service startup paths as well. `taos -V` alone cannot identify the remote cluster version.

## 2. Check the license {#check-the-license}

The cluster administrator must confirm that the license covers the required components and connectors, along with its validity period and quotas. When using License Center, see the license and usage pages in [License Center](../../12-operations-and-tooling/03-components/09-license-center/index.md).

:::note

For license rejection, expiry, or quota-exceeded messages, record the complete message, target cluster, component versions, and operation that triggered it, then ask the license administrator to check. Expiry and grace-period behavior may differ by license type. The fact that the database can still be queried does not mean ingestion remains covered by a valid license. Do not change the host time or recreate tasks to bypass licensing issues.

:::

## 3. Check runtime dependencies {#check-runtime-dependencies}

| Situation | Checks before production use |
| --- | --- |
| Missing connector plugin message | Check the plugin and matching version on the actual taosX or Agent host, not the browser host. |
| OPC DA or PI | Confirm that a Windows collection host is used. Check COM/DCOM or PI AF Client, the service identity, and source permissions separately. |
| Sources requiring a native client, such as Oracle | Confirm that the actual reading host can load the required client libraries and that bitness and runtime environment match. |
| Source upgrade | Reverify connectivity, reading, types, and timestamps with a small representative data set. Do not merely repeat a port test. |
| taosX or Agent upgrade | Confirm plugin and task state compatibility, and verify data after upgrading. See [Upgrade, rollback, and verification](../08-operations/08-upgrade-and-rollback.md). |

## 4. Usage boundaries {#usage-boundaries}

Find supported sources in the [Connector selection matrix](../03-data-ingestion/01-connector-matrix.md), and check that the actual source version and operating system meet the execution requirements. For migration across TDengine versions, alarm events, third-party SDKs, and special data types, follow the specific guides.

For DM8 ingestion, confirm the accompanying delivery first. For preparation, conditional configuration, and verification, see [DM8](../03-data-ingestion/05-databases/04-dm8.md). File imports and backup/restore files are not interchangeable merely because they share a file extension.

---
slug: /data-ingest-and-delivery/deployment-and-security/license-and-version/
title: "Licensing and versions"
description: "Licensing and versions"
sidebar_label: Licensing and versions
---

import Tabs from '@theme/Tabs';
import TabItem from '@theme/TabItem';

# Licensing and versions {#licensing-and-versions}

This page explains how to check component versions, Enterprise status, feature licensing, connector quotas, and plugin availability separately, and how to handle license errors and upgrades. Determine the licensed scope from actual authorization items.

Where to operate: version commands for each component; license queries on target and source clusters; the CLS management interface when License Center is used.

:::note

Being able to open taosExplorer or find a plugin in a directory does not mean the required license is active.

:::

## 1. Check running versions {#check-running-versions}

<Tabs groupId="operating-system">
<TabItem value="linux" label="Linux">

Run in Linux Bash on the host where each component is installed:

```bash
taosx --version
taosx-agent --version
taos -V
```

</TabItem>
<TabItem value="windows" label="Windows">

Run in Windows PowerShell on the host where each component is installed:

```powershell
& 'C:\TDengine\taosx.exe' --version
& 'C:\TDengine\taosx-agent.exe' --version
& 'C:\TDengine\taos.exe' -V
```

</TabItem>
</Tabs>

Run commands only on hosts where the corresponding component is installed. A missing agent file does not mean taosX itself is unavailable. If several installation directories exist, use the executable actually started by the service, not merely the one on PATH.

After connecting to the actual source, target, or management cluster, run in the taosExplorer Data Browser or taos CLI:

```sql
SELECT SERVER_VERSION();
SHOW GRANTS;
SHOW GRANTS FULL;
```

`SERVER_VERSION()` returns the server version for that connection, not the client version. Save license item names, expiration dates, and quota information, and interpret the actual output fields. If permissions are insufficient, have an authorized TDengine TSDB administrator query them. Do not interpret a failed query as “no license.”

## 2. Check license scope by task {#check-license-scope-by-task}

| Scenario | Key checks |
| --- | --- |
| External data ingestion | Actual connector authorization, validity, and quota; check target Enterprise status and source dependencies separately |
| TDengine migration and TMQ synchronization | Source and target versions and requirements for each mode; different synchronization modes do not check the same license item |
| Dedicated dual-active operation | Corresponding authorizations such as `active_active` on both sides and version requirements; two ordinary synchronization tasks do not replace dual-active licensing |
| Backup and restore | Enterprise status and licensing for the mechanism in use, and source subscription requirements; having backup files does not mean any target version can restore them |

Expired or unsupported authorization may produce errors such as `License error`, `expired`, or a connector not supported by the license. Check the correct cluster, authorization items, and validity. Automatic retries cannot fix these errors. For quota overruns, the specific item, measured object, and restriction behavior are determined by license queries, full task errors, and the formal licensing agreement. Do not make a blanket promise that “all tasks stop immediately” or “existing tasks are never affected.”

## 3. Environments using CLS {#environments-using-cls}

Check licenses, slots, and instance bindings according to [License Center](../../12-operations-and-tooling/03-components/09-license-center/index.md). The CLS management interface shows connected clusters and authorization usage. Total license quota and slot quota are different levels. Spare capacity in one slot does not mean any cluster can use it.

:::warning

CLS has no built-in high availability or automatic failover. How long operation can continue after CLS becomes unreachable depends on the version and license type. Check the deployed version and license terms. After renewal, quota changes, or offline import, recheck the instance's actual authorization and verify with the original small-scope task that failed. A successful submission in the management interface alone is not sufficient.

:::

## 4. Error handling and upgrades {#error-handling-and-upgrades}

Record component versions, cluster identity, authorization items, remaining quota or expiration information, full errors, and affected tasks. Contact the license administrator or technical support through controlled channels without including license secrets. Save the current state before updating, then recheck the same connection and task afterward.

Upgrade taosX and all connected agents to the same version. See the [Compatibility matrix](../09-reference/07-compatibility.md) for cross-version sources and targets, plugins, and operating modes, and [Upgrade, rollback, and verification](../08-operations/08-upgrade-and-rollback.md) for maintenance steps. Matching versions is a prerequisite; actual business data must still be checked.

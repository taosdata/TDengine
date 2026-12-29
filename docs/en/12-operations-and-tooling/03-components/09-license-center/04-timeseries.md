---
title: Time-Series Point Counting
sidebar_label: Time-Series Points
toc_max_heading_level: 4
---

The time-series point count is one of the TDengine license items. This page explains how the count is calculated and which data is included or excluded. For license quotas and usage, see [Quotas and Slots](./02-quota-and-slots.md) and [Usage and Availability](./03-usage-and-availability.md).

## Calculation

The time-series point count is the total number of ordinary columns across all child tables and normal tables in the cluster, excluding the timestamp primary key column:

- Supertable: number of child tables × (number of data columns − 1).
- Normal table: number of data columns − 1.

Keep the following in mind:

- Tag columns are not counted.
- Virtual supertables, virtual child tables, and virtual normal tables are not counted. See [Virtual Tables](../../../05-tdengine-sql/02-ddl/04-virtualtable.md).
- The count depends only on the table schema, not on the number of rows written.

For example, the supertable `meters` has four data columns, `ts`, `current`, `voltage`, and `phase`, plus two tag columns, and it has 1,000 child tables. Its time-series point count is 1,000 × (4 − 1) = 3,000.

## Databases Excluded from the Count

Databases that TDengine uses to store monitoring, log, and audit data are not counted.

| Database | Contents |
| -------- | -------- |
| `log` | Monitoring data for TDengine TSDB, including runtime metrics of the cluster, dnodes, vnodes, taosAdapter, taosX, and other components, and slow query records |
| `audit` | Audit data for TDengine TSDB, such as the `operations` table. See [Audit and Compliance](../../../11-security-guide/07-audit-and-compliance.md) |
| `idmp_audit` | Audit data for TDengine IDMP |

## Data Produced by TDengine IDMP

Except for the `idmp_audit` database, data that TDengine IDMP writes to TDengine TSDB is counted as ordinary business data. The default database `idmp` is an example:

| Data | Example | Counted |
| ---- | ------- | ------- |
| Analysis result tables | Result tables that analysis tasks write through stream processing | Yes |
| KPI result tables | Result tables that KPI calculations write through stream processing | Yes |
| Virtual tables | Virtual supertables and virtual child tables for elements, KPI source tables, and similar objects | No |

## Viewing Usage

Run `SHOW GRANTS` to view the current time-series point count of the cluster. The `timeseries` column in the result is the usage. See [`INS_GRANTS`](../../../05-tdengine-sql/09-system-info/01-meta.md#ins_grants). After the cluster connects to CLS, the same usage is also available on the CLS cluster usage page. See [Usage and Availability](./03-usage-and-availability.md).

## Related Pages

- [License Center Reference](./index.md)
- [Quotas and Slots](./02-quota-and-slots.md)
- [Usage and Availability](./03-usage-and-availability.md)
- [FAQ](./05-faq.md)

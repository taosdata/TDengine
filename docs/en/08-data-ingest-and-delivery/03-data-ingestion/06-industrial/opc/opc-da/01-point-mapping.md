---
slug: /data-ingest-and-delivery/data-ingestion/industrial/opc-da/point-mapping/
title: "OPC DA Point mapping CSV"
description: "OPC DA Point mapping CSV"
sidebar_label: Point mapping
---

import Link from '@docusaurus/Link';

import PiConversion from '../../../../_partials/_opc-da-pi-conversion.mdx';

# OPC DA Point mapping CSV {#opc-da-point-mapping-csv}

:::info

OPC DA Point lists use CSV to map source Item IDs to target database tables. The source identifier column is `tag_name`; UA's `point_id` cannot replace it. Download a template and retain the original. After single-Point verification, expand to wide tables, vendor metadata tags, or a PI historical model.

:::

Entry point: taosExplorer → Data Ingestion → OPC-DA → Point Set → Download or Upload CSV Configuration File.

Use UTF-8, optionally with a BOM. The first row is the header, and each subsequent row configures one Point. The target mapping rules are the same type as OPC UA's, but the source identifier is `tag_name`. Do not replace it directly with UA's `point_id` or `ns=...`.

## 1. Preparation and fields {#preparation-and-fields}

First ask the Server administrator to confirm a readable Item ID using the actual runtime identity on the Windows host that performs collection. For connection and COM/DCOM prerequisites, see [OPC DA](index.md). Download the template from the page, retain the original, then review and upload a copy.

<Link id="point-csv-columns" />

| Column | DA configuration requirements |
| --- | --- |
| `tag_name` | Required and unique within the task. Enter the exact source Item ID, such as `Channel1.Device1.Temperature`. |
| `stable`, `tbname` | Required. Specify the target supertable and child table, such as `opc_{type}` and `t_{id}`. `{id}` uses the complete Item ID; `{tag_name}` / `{TagName}` uses only the segment after the last period, so identical final segments across devices may collide. |
| `enabled` | Optional; use only `0` or `1`. Enabled by default. Use `enabled`, not the old header `enable`. Do not configure the same `tag_name` as both enabled and disabled, even across CSV files or when change reporting is off. To disable a Point, edit `enabled` in its existing row. |
| `value_col`, `value_transform`, `type` | Retain the `value_col` header to store collected values. An empty cell in this column defaults the column name to `val`; omitting the header does not configure a value column automatically. Expressions reference the actual value column name. Type overrides are optional. |
| `quality_col` | Target column for quality codes. Only removing this header means no quality column is configured; an existing header with an empty row value uses `quality`. |
| `quality_mode` | Optional. `pi_compatible_v1` converts quality and values by the categories below and requires a quality column. Without it, original quality semantics are retained. |
| `value_map` | JSON dictionary mapping Digital codes to nonempty state names. The target value type must be `NCHAR/VARCHAR`. Cannot be combined with `value_transform`. |
| `ts_col`, `request_ts_col`, `received_ts_col` | Target column names for source, request, and receive times. Enter explicit, nonempty column names. The leftmost time header determines the primary key. |
| `ts_transform`, `request_ts_transform`, `received_ts_transform` | Optional transformations for the corresponding time columns. Reference the actual target column name and confirm input units first. |
| `tag::TYPE::name` | Target tag header, such as `tag::VARCHAR(64)::site`; each row contains this Point's tag value. |

For common target-column defaults, type overrides, behavior when time columns are missing, and standard CSV quoting rules, see [Point mapping column definitions](../opc-ua/02-point-mapping.md#columns-and-values), [Value type names](../opc-ua/02-point-mapping.md#value-type-names), and [Commas and double quotes](../opc-ua/02-point-mapping.md#commas-and-double-quotes). Reuse only target mapping rules, not UA source identifiers or certificate configuration.

Use the exact lowercase header `tag_name`. Do not use the table-name template variable `{TagName}` as a source identifier header named `TagName`; these are different inputs. Spell other headers as defined too. Misspelled optional columns do not necessarily trigger required-field validation. Check the actual effect of each column against the shared definitions.

:::warning
`enabled=0` may delete the corresponding child table and its historical data, not merely stop reads. Use the task stop operation to pause a task. Before submitting a disabled Point list or enabling deletion synchronization, assess all Points sharing the target table and preserve backups.
:::

### 1.1 Report changes per point {#point-change-reporting}

For OPC DA polling, set `enable_change_reporting=1` on individual CSV rows. This example sets a threshold (absolute deadband) of 0.5 for the difference from the last reported temperature value. The meter total retains its existing reporting behavior. Change reporting can reduce the samples sent downstream without changing the polling frequency or the task's bad-quality setting.

```csv
tag_name,stable,tbname,value_col,type,quality_col,ts_col,enable_change_reporting,exc_dev
Mixer.Temperature,temperatures,mixer_temp,val,double,quality,ts,1,0.5
Meter.Total,meters,meter_total,val,double,quality,ts,0,
```

Use the complete Item ID as `tag_name`. See [OPC point change reporting](../03-change-reporting.md) for reporting rules, parameters, and when configuration changes take effect.

## 2. Single-Point example {#single-point-example}

The following Item ID only illustrates the format. Replace it with an actual readable Point provided by the administrator. The fixed time column is source time `ts`. Quality and receive time are retained for verification:

```csv
tag_name,enabled,stable,tbname,value_col,quality_col,ts_col,received_ts_col,tag::VARCHAR(64)::site
Channel1.Device1.Temperature,1,opc_{type},t_{id},val,quality,ts,rts,lab
```

This example uses the complete-identifier template `t_{id}`; periods are normalized to underscores. If the source Point is Double, run the following queries in the taosExplorer Data Browser or taos CLI. Still check the table name against the actual preview. Do not change the template to `t_{tag_name}` and continue querying the same table name:

```sql
DESCRIBE opcda_demo.`t_Channel1_Device1_Temperature`;
SELECT ts, rts, val, quality, site
FROM opcda_demo.`t_Channel1_Device1_Temperature`
ORDER BY ts DESC LIMIT 10;
```

Expect `site` to be `lab` and the value to match the reading at the same source time. Interpret quality codes using the OPC DA Server specification. Ask the administrator to change a Point approved for testing, then query the new value. After receiving one historical value, also verify that new values continue to arrive.

## 3. Convert vendor metadata into tags {#convert-vendor-metadata-into-tags}

:::note

DA can read Point values, quality, and time. Vendor attributes such as `Description`, `EngineeringUnit`, high/low range limits, and source paths do not automatically become target TAGs simply because the Server provides them. To retain this information, ask the administrator to export a Point list or dump using vendor tools. Confirm that Item IDs match the actual collection Points, then convert the result to this page's CSV format. Export commands and column names vary by vendor. Do not upload the raw export directly as a taosX Point list.

:::

For example, a vendor exports the information below. `ItemID` is the join key. `Description` contains a comma, so CSV quoting must be retained:

```csv
ItemID,Description,EngineeringUnit,Low,High
Channel1.Device1.Temperature,"Reactor 1, inlet temperature",degC,-40,150
```

Convert it to a complete target mapping row. The example uses explicit supertable, child-table, and source-time columns:

```csv
tag_name,enabled,stable,tbname,value_col,quality_col,ts_col,tag::NCHAR(128)::description,tag::VARCHAR(16)::unit,tag::DOUBLE::range_low,tag::DOUBLE::range_high
Channel1.Device1.Temperature,1,opcda_meta,t_device1_temperature,val,quality,ts,"Reactor 1, inlet temperature",degC,-40,150
```

1. Enter the exact source Item ID in `tag_name`. Do not match using a description, display name, or final segment with the device prefix removed.
2. Check lengths and numbers against each column's type, and retain the distinction between null and an empty string. Tag names must be unique, and column counts must match. Do not use lossy truncation to make the template pass.
3. Upload to a separate test task. Check the generated `opcda_meta` tag definitions and actual tag values for `t_device1_temperature` before expanding the Point count. This example does not convert collected value units; `unit` is only metadata.
4. Query this Point's value, quality, and time, and check its tags as well. If the source range changes, separately review whether numeric conversion needs changing. Changing a tag does not automatically change `value_transform`.

### 3.1 Maintain ingested tags {#maintain-ingested-tags}

Asset attributes and industrial metadata can be maintained in [TDengine IDMP](https://idmpdocs.taosdata.com/) through existing management processes. Check the actual integration configuration to determine whether IDMP attributes and TAGs in the TDengine database are linked. A change to the asset display alone does not establish that database tags have been updated. If IDMP is not used, or database TAGs must be maintained directly, have an authorized administrator execute SQL. For syntax, see [Modify tag values](../../../../../05-tdengine-sql/02-ddl/02-table.md#modify-subtable-tag-value) and [Modify tag values in batches](../../../../../05-tdengine-sql/02-ddl/02-table.md#batch-modify-subtable-tag-value).

The SQL below is only for the separate test child table described above. Confirm the target object and original tags before making changes:

<!-- autocorrect-disable -->

```sql
DESCRIBE opcda_demo.opcda_meta;
SHOW TAGS FROM opcda_demo.t_device1_temperature;
ALTER TABLE opcda_demo.t_device1_temperature SET TAG description = 'Reactor 1 inlet temperature';
ALTER TABLE opcda_demo.t_device1_temperature SET TAG range_high = 180;
SHOW TAGS FROM opcda_demo.t_device1_temperature;
SELECT ts, val, quality, description, unit, range_low, range_high
FROM opcda_demo.t_device1_temperature
ORDER BY ts DESC LIMIT 10;
```

<!-- autocorrect-enable -->

Changing a TAG changes the child table's tag attributes. Queries of historical records by tag also use the updated tag; an original tag version is not retained for each historical record. Maintain a separate audit log if metadata change history is required. This operation does not change source Server attributes or replace maintenance of the collection Point list.

After making changes, update the controlled original CSV as well. Check tags after subsequent model updates or table recreation to prevent old configuration from restoring old values. Do not assume that reuploading a CSV automatically overwrites all existing TAGs, and do not update tags by disabling rows to recreate child tables. When multiple users share a target table, coordinate a maintenance window and retain tag values and query results from before and after the change.

## 4. Wide tables and maintenance checks {#wide-tables-and-maintenance-checks}

Different `tag_name` values can map to different value columns in the same child table, but `value_col` must differ. The schema and time settings of every Point must be compatible with the existing target table. Within one task, the same source Point cannot be configured repeatedly for multiple targets. If one source genuinely needs multiple targets, create separate tasks and assess source load.

For a complete two-Point wide-table structure and verification method, see [Write two Points to the same child table](../opc-ua/02-point-mapping.md#write-two-points-to-the-same-child-table). For DA, change the source identifier header to `tag_name`, and enter the actual Item ID provided by the administrator in each row. Do not retain UA's `ns=...`. Still use different value columns and verify source time, value, and quality separately. Different Points need not update simultaneously each time.

Before submission, check for duplicate headers and tag names, consistent column counts, at least one configured row, an explicit time primary key, and no conflicting target table mappings. Unrecognized helper columns cannot replace required fields. Retain case, periods, and spaces according to the actual source identifier. After changes, verify both existing and new Points. Do not reinstall taosX-Agent merely to change a Point list.

## 5. Continue a PI historical model {#continue-a-pi-historical-model}

Use the following options only when the target actually reuses a PI historical model. Ordinary OPC DA tasks do not need to change quality encoding for this purpose.

<PiConversion sectionNumber={5} startNumber={0} />

The following example maps Points to two existing target child tables. Confirm compatibility with the existing schema before use, and replace every Point name, table name, column name, and type with the reviewed site values. Do not overwrite an existing model with example names:

```csv
tag_name,enabled,stable,tbname,ts_col,value_col,type,quality_col,quality_mode,value_map
Furnace01.Temp,1,ts_float32,tb_temp,ts,value,FLOAT,status,pi_compatible_v1,
Furnace01.State,1,ts_digital,tb_state,ts,value,NCHAR(100),status,pi_compatible_v1,"{""0"":""Idle"",""1"":""Charge""}"
```

Double quotes inside JSON are doubled according to CSV rules. Do not simply remove them or split a comma-containing dictionary across columns. Preview in a test task first. Check values and status in `tb_temp` and state names and state numbers in `tb_state`, then verify the handover window using [PI historical backfill and WinCC real-time collection](../../../08-scenarios/01-pi-wincc.md).

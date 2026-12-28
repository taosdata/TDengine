---
title: "External Data Sources"
sidebar_position: 4
toc_max_heading_level: 4
---

An external table can play either of two roles. A `FROM` after the trigger type uses incoming external readings to trigger the stream. A `FROM` in `AS SELECT` reads the external table when the calculation runs. For example, a local machine stop can trigger a lookup of work orders in another system. Restrict the query by machine and time to avoid retrieving every work order on each trigger.

## Trigger directly from an external table {#external-trigger}

Follow the [federated query prerequisites](../../05-tdengine-sql/04-data-query/06-federated-query.md#prerequisites) to enable `federatedQueryEnable` on the client and server, then create the external source. A query that reads only external tables requires a qnode. Verify that you can query the table and its timestamp column, then check the following trigger requirements.

| Source | Trigger groups and timestamps |
| --- | --- |
| MySQL, PostgreSQL, Oracle, SQL Server | The table needs a recognized primary timestamp column. `PARTITION BY` is unavailable. For SQL Server `datetime2` and `datetimeoffset`, specify at most six fractional digits for this column. The default precision of seven is too high. |
| InfluxDB 3.x and InfluxDB 1.8 | Group by `tbname` or tags. `PARTITION BY tbname` distinguishes series by their complete tag sets. A grouping function cannot wrap `tbname`. |

For InfluxDB 3.x, `%%tbname` identifies the combined tag values. If the name is too long, TDengine uses a hash. A tag name over 64 characters or a value over 256 characters causes an error. Correct the data and recreate the stream.

An external trigger table does not support `FILL_HISTORY`, `FILL_HISTORY_FIRST`, or manual recalculation. Do not rely on `EXPIRED_TIME`, `IGNORE_DISORDER`, or `DELETE_RECALC` to handle changes to a remote table. If you need historical backfill or corrections, consider ingesting the data into a local table and using that table as the trigger.

After a connection failure, check connectivity and stream status. Before dropping or altering a remote table, identify dependent streams and save their definitions. If they need to be recreated, drop those streams first, apply the schema change, and recreate them against the new schema.

### Use InfluxDB 1.8 as a Trigger Source

Starting in `v3.4.3.12`, stream processing supports InfluxDB OSS 1.8 external sources. When you create the external source, explicitly set `version = '1.8'` in `OPTIONS`, use HTTP, and optionally set the retention policy. See [InfluxDB external sources](../../05-tdengine-sql/04-data-query/06-federated-query.md#influxdb-parameters) for the external-source syntax and parameters.

Use `<external_source>.<database>.<measurement>` in `FROM` and omit the retention policy. The following example assumes an existing TDengine database `stream_db` with nanosecond precision and an external source `influx18_prod` with access to the `meters` measurement in `telegraf`. The `voltage` field is numeric.

```sql
CREATE STREAM stream_db.influx18_high_voltage
  INTERVAL(1m)
  FROM influx18_prod.telegraf.meters
  STREAM_OPTIONS(PRE_FILTER(voltage > 220))
  INTO stream_db.influx18_result
  AS
    SELECT
      _twstart AS ts,
      COUNT(*) AS cnt,
      AVG(voltage) AS avg_voltage
    FROM %%trows;
```

**Use nanosecond precision for the output database in this example.** The InfluxDB 1.8 trigger supplies `_twstart` as a nanosecond timestamp. Use it directly as the first result column. Dividing by 1000000 and casting to `TIMESTAMP` changes the number but leaves this column at nanosecond precision. A millisecond destination then fails at stream creation. Check the first column with [DESCRIBE CREATE STREAM](../reference/management-commands.md). Its `precision` should be `9` here.

This example combines all series. Suppose the readings in one minute are 215, 225, and 235 V, followed by 230 V in the next minute. Only 225 and 235 V pass the filter in the first minute, so `cnt` is 2 and `avg_voltage` is 230 V. If the next minute contains only a 215 V reading, the filter also removes that row and it cannot close the previous window.

Each InfluxDB 1.8 series has its own subtable identity. `PARTITION BY` determines the trigger groups: without it, one measurement uses one group; with `PARTITION BY tbname`, each series uses its own group; you can also group by measurement tags or a tag subset. To bind a stream to a specific series, create an InfluxDB SERIES virtual table and create the stream from that table. See [InfluxDB SERIES column references](../../05-tdengine-sql/04-data-query/06-federated-query.md#influxdb-series-column-references).

`PRE_FILTER` affects only the trigger input. An explicit query of an external table needs its own `WHERE` clause. The stream can refresh series identities when a tag key is added. InfluxDB 1.8 triggers check the following conditions at creation.

| Condition | Supported | Rejected |
| --- | --- | --- |
| Regular fields | Compare with `=`, `!=`, `>`, `>=`, `<`, or `<=` and combine with `AND` or `OR` | Comparing two columns when either is a tag, such as `host != zone` |
| Tags | Compare with string constants using `host = 'unit1'` or `host != 'unit2'` | Comparisons with numbers such as `host = 1`, or ordering comparisons |
| Time column | Compare with constants and combine time bounds using `AND` | Using `!=`, comparing with another column, or placing a time condition in an `OR` branch |

[Full CREATE STREAM syntax](../reference/create-stream.md)

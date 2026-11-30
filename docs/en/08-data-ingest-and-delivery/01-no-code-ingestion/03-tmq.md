---
title: TDengine Subscription
---

import { Enterprise } from '../resources/_resources.mdx';

<Enterprise/>

This document describes how to use taosExplorer to subscribe to data from another cluster to this cluster.

## Preparation

Create the required Topic in the source cluster, which can subscribe to the entire database, supertable, or subtable. In this example, we demonstrate subscribing to a database named test.

### Step One: Enter the "Data Subscription" page

Open the taosExplorer interface of the source cluster, click the "Data Subscription" menu on the left, then click "Add New Topic".

![Add new topic](../../assets/tmq-01.webp)

### Step Two: Add a New Topic

Enter the topic name, select the database to subscribe to.

![Configure database subscription](../../assets/tmq-02.webp)

### Step Three: Copy the Topic's DSN

Click the "Create" button, return to the topic list and copy the **DSN** of the topic for later use.

![Copy topic DSN](../../assets/tmq-03.webp)

## Create Subscription Task

### Step One: Enter the "Add Data Source" page

1. Click the "Data Writing" menu on the left
2. Click "Add Data Source"

![Add data source](../../assets/tmq-04.webp)

### Step Two: Enter Data Source Information

1. Enter the task name
2. Select the task type "TDengine Data Subscription"
3. Select the target database
4. Paste the DSN copied in the preparation step into the **Topic DSN** field. For example: tmq+ws://root:taosdata@localhost:6041/topic
5. After completing the above steps, click the "Connectivity Check" button to test connectivity with the source

![Configure basic settings](../../assets/tmq-05.webp)

### Step Three: Fill in Subscription Settings and Submit Task

1. Choose the subscription start position. Configurable to start from the earliest or latest data, default is earliest
2. Set the timeout period. Supports units ms (milliseconds), s (seconds), m (minutes), h (hours), d (days), M (months), y (years)
3. Set the subscription group ID. The subscription group ID is an arbitrary string used to identify a subscription group, with a maximum length of 192. If not specified, a randomly generated group ID will be used.
4. Set the client ID. The client ID is an arbitrary string used to identify the client, with a maximum length of 192.
5. Synchronize data that has been written to disk. If enabled, it can synchronize data that has been written to the TSDB time-series data storage file (i.e., not in WAL). If disabled, only data that has not yet been written to disk (i.e., saved in WAL) will be synchronized.
6. Synchronize table deletion operations. If enabled, table deletion operations will be synchronized to the target database.
7. Synchronize data deletion operations. If enabled, data deletion operations will be synchronized to the target database.
8. Compression. Enable WebSocket compression support to reduce network bandwidth usage.
9. Click the "Submit" button to submit the task

![Configure subscription options](../../assets/tmq-06.webp)

## Transform Actions

**TDengine Data Subscription** supports **Transform Actions** when you create or edit a task. Transform actions adjust destination table metadata, such as table names, supertable names, and tags, before taosX writes the data. You can add multiple actions to a task.

![Transform Actions](../../assets/transform-actions-01.webp)

| Transform action | Effect | Configuration |
| --- | --- | --- |
| Rename super table by CSV map | Maps specified source supertables to destination supertable names and updates the `USING` supertable reference in child-table metadata. | Upload a CSV mapping file or enter the mapping file path. |
| Rename table by CSV map | Rewrites destination table names from the mapping file. For child tables, both the table name and its referenced supertable are updated. | Upload a CSV mapping file or enter the mapping file path. |
| Add table name prefix | Adds a fixed prefix to destination table names. | For example, `v1_` changes `meters` to `v1_meters`. |
| Add table name suffix | Adds a fixed suffix to destination table names. | For example, `_backup` changes `meters` to `meters_backup`. |
| Rename table by regex | Matches and replaces destination table names with a regular expression. | Enter `<regular_expression>::<replacement>`, for example, `^old(?<name>.*)$::new_$name`. |
| Custom action | Configures a valid taosX `-T` transform action that is not provided by the list. | For example, `add-tag:location=beijing` adds a tag named `location` with the value `beijing`. |

Each row in a CSV mapping file contains a source name and a destination name in the format `source_name,target_name`; do not include a header row. After you upload a mapping CSV file, taosExplorer fills in the file reference with the `@` prefix automatically.

## Monitor Task Execution

After submitting the task, return to the data source page to view the task status. The task will first be added to the execution queue and will start running shortly.

![Monitor task execution](../../assets/tmq-07.webp)

Click the "View" button to monitor the dynamic statistical information of the task.

![View current metrics](../../assets/tmq-08.webp)

You can also click the left collapse button to expand the task's activity information. If the task runs abnormally, detailed explanations can be seen here.

![View task activity](../../assets/tmq-09.webp)

## Advanced Usage

1. FROM DSN supports multiple Topics, with multiple Topic names separated by commas. For example: `tmq+ws://root:taosdata@localhost:6041/topic1,topic2,topic3`
2. In the FROM DSN, you can also use the database name, supertable name, or subtable name instead of the Topic name. For example: `tmq+ws://root:taosdata@localhost:6041/db1,db2,db3`, in this case, there is no need to create a Topic in advance, taosX will automatically recognize that a database name is used and automatically create a subscription Topic in the source cluster.
3. FROM DSN supports the group.id parameter, to explicitly specify the group ID used for subscription. If not specified, a randomly generated group ID will be used.

### Read Concurrency

**Number of Consumers** sets the consumer count per topic. In the FROM DSN, use `read_concurrency` or `num.of.consumers`. When the value is omitted or set to `0`, taosX divides the source database's vGroup count by four, rounds up, and starts at least one consumer. An explicit positive count is capped at the vGroup count of the source database.

Previous versions started one consumer per vGroup in automatic mode. After upgrading, newly planned tasks with multiple vGroups use fewer source connections and may have lower peak read throughput. XNode jobs that resume from a saved job configuration use the concurrency stored in that configuration. To keep one consumer per vGroup when a task is planned again, explicitly set the count to the number of vGroups in the source database.

### Write Concurrency

**Number of Writers** sets the write concurrency per consumer, with a minimum of `1`. Explorer fills in `1` for new tasks and omits the parameter when you save the field blank. In the FROM DSN, taosX checks `write_concurrency` first, then `num.of.writers`. If neither is set, taosX uses the service process's `TMQ_WRITE_CONCURRENCY` environment variable. If the variable is also unset, taosX uses `1`.

The write concurrency setting applies only in interlaced write mode or when concurrent polling (`enable.concurrent.polling`) is enabled and no transformation actions are configured. In all other cases, each consumer writes serially.

Existing tasks configured with `0` use `1` the next time they start. Previously, `0` selected write concurrency based on CPU count. After upgrading, these tasks may use fewer target write connections and have lower peak write throughput. Set an explicit positive integer if you need more than one writer per consumer.

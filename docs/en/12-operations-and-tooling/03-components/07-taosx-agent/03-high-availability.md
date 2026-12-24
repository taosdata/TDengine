---
title: taosX-Agent High Availability
sidebar_label: High Availability
toc_max_heading_level: 4
---

## Overview

taosX-Agent supports two high-availability deployments. A single Agent can connect to several taosX instances so tasks can move when a taosX instance fails. For OPC UA or OPC DA point collection, you can also [configure two Agents in hot standby](#opc-ua-agent-hot-standby) so the other Agent can take over when the current writer fails.

One taosX-Agent can connect to multiple taosX instances at the same time. Each taosX instance in the cluster is registered as an xnode, and xnoded schedules a task that collects through this Agent onto one of those taosX instances. When a taosX instance stops, the task moves to another taosX instance that the same Agent is connected to and continues collecting. The task configuration does not need to change.

```mermaid
graph LR
    subgraph OT["Plant side (OT network)"]
        DS["Data source<br/>PI / OPC UA / OPC DA"]
        AG["taosX-Agent"]
    end
    subgraph IT["Data center side"]
        TX1["taosX 1<br/>(xnode 1)"]
        TX2["taosX 2<br/>(xnode 2)"]
        TD["TDengine<br/>(xnoded)"]
    end
    DS --> AG
    AG -- "Running task" --> TX1
    AG -. "Standby connection" .-> TX2
    TX1 --> TD
    TX2 --> TD
```

## Typical Deployment

- Deploy at least two taosX instances and register each one in the same TDengine cluster with `CREATE XNODE`. See [Data Ingestion (Xnode)](../../../05-tdengine-sql/08-cluster-management/02-xnode.md).
- Deploy one taosX-Agent on the network where the data source is located, and set `endpoint` to the addresses of all taosX instances.
- When creating a collection task, select this Agent (choose it from the **Agent** drop-down in taosExplorer, or set the Agent ID with `VIA` in SQL).

:::warning
Deploying two Agents alone does not enable failover. A regular task stays bound to its selected Agent. To switch between Agents, connect both to the same taosX instance and configure hot standby on the same OPC UA or OPC DA point collection task.
:::

## Configuration

### Register xnodes Before Creating the Agent

When you create an Agent in taosExplorer, the system reads all currently registered xnodes and generates `endpoint` with their addresses separated by commas. Register every taosX instance before creating the Agent.

An xnode registered after the Agent is created is not added to the existing Agent configuration. Append the new address to `endpoint` in `agent.toml` and restart taosX-Agent.

### Example

```toml
# gRPC addresses of multiple taosX instances, separated by commas
endpoint = "http://taosx-1:6055,http://taosx-2:6055"

# Token generated when creating the Agent in taosExplorer
token = "<your_token>"
```

:::note

- The generated addresses come from the URL used in `CREATE XNODE`. If that URL is reachable only from the local host, such as `localhost`, change it to an address that the taosX-Agent host can reach.
- Addresses of registered xnodes that are currently offline are also included in the generated `endpoint`.
- taosX-Agent must be able to reach the gRPC port of every taosX instance (6055 by default).

:::

## Failover

1. After xnoded finds that a taosX instance has been offline for about 30 seconds, it starts reassigning the tasks on that instance.
2. For each task that collects through the Agent, xnoded starts the task on the connected taosX instance that has the most available memory.
3. taosX-Agent stops collection on the previous connection and starts it on the new connection only after the previous collection has exited. If that exit cannot be confirmed, the start fails and two copies do not run at the same time.
4. Stale start, stop, and cancel commands from the previous taosX instance, and late task status from that instance, are ignored. The task keeps running on the new taosX instance.

Only running tasks are reassigned. A task that is stopped or stopping is not reassigned.

## Scope and Limits

The following table applies to tasks bound to a single Agent.

| Scenario | Result |
| --- | --- |
| One taosX instance stops, and the Agent is still connected to another | The task moves to the other taosX instance and collection continues |
| taosX-Agent stops, or it disconnects from every taosX instance | Collection stops. The task is not reassigned to another Agent |
| Multiple Agents are deployed, and each Agent connects to only one taosX instance | This is not high availability. The task runs only on the Agent it is bound to |

Keep the following in mind:

- Failover does not guarantee that no data is lost, and it does not guarantee that data is written only once. For local caching and replay when the network between taosX-Agent and taosX is interrupted, see [Store and Forward](./02-store-and-forward.md).
- Confirming that the previous collection has exited before starting the new one takes effect only after taosX-Agent is upgraded. In a mixed deployment with older components, normal start and stop still work, but stale command replay is not strictly rejected.

## Agent Hot Standby for OPC UA and OPC DA {#opc-ua-agent-hot-standby}

When you configure two Agents for one point collection task, both collect continuously and buffer data on their own disks. Only the current writer can write to the target database. OPC UA hot standby supports point polling and subscriptions. Use a single Agent for Alarms & Events. OPC DA hot standby supports point polling only.

### Configure Hot Standby

Automatic cleanup of hot standby tasks that have been deleted from SQL requires xnoded to connect to TDengine as a superuser. This lets xnoded distinguish deleted tasks from tasks hidden by SQL permissions.

1. Deploy and register two Agents on separate hosts. Both must be able to reach the same OPC server and connect to the same taosX instance. For OPC DA, both hosts must run Windows, and each service account needs COM/DCOM permissions to read the configured points. Use compatible versions of taosX, taosX-Agent, and the OPC plugin that support hot standby.
2. In the OPC UA or OPC DA task configuration in taosExplorer, select different Agents for **Primary Agent** and **Standby Agent**. Selecting a standby turns on local disk queues on both Agents.
3. Set the **Replay window (seconds)** or leave it blank to use the default of 30 seconds. Save and start the task. Before granting write access for the first time, taosX waits for both Agents to connect over their control links and report no collector startup failures. It then grants write access to the primary Agent, even if OPC UA session or subscription setup is still in progress.

Each taosX-Agent stores its hot standby data under `<data_dir>/tasks/<task_id>/<job_id>/opc_ha/<agent_id>/`. The `registry/` directory identifies the queues. Within each `generation-<N>/` directory, `segments/` holds sample batches and `checkpoint/` tracks delivery progress and timestamps for removing old data. Hot standby uses the Agent's `data_dir`. Single-Agent tasks can still set a separate queue directory with `persist_data_dir`.

You cannot switch an existing task between single-Agent and hot standby modes. To switch modes, delete the existing task and create a new one in the desired mode. Hot standby and automatic discovery of new points (`auto_sync_new_points`) cannot be enabled together.

When you edit a hot standby task, the **Primary Agent** and **Standby Agent** fields are greyed out and read-only. To change either Agent, delete the task and recreate it with the desired pair. You can still edit the task name, connection and collection options, points, transforms, target database, and replay window (`ha_replay_window_seconds`). Saving applies the changes through `ALTER XNODE TASK` followed by `START XNODE TASK`, which restarts a running task or starts a stopped task.

To create a task with SQL, add `failover_agents=41,57&ha_replay_window_seconds=30` to the OPC UA or OPC DA source DSN in `FROM`. In this example, `41` and `57` are the primary and standby Agent IDs. Use two distinct registered Agent IDs and set `WITH VIA 41`. `ha_replay_window_seconds` accepts a positive integer and defaults to 30 seconds when omitted. Use `SHOW XNODE AGENTS` to find Agent IDs and `SHOW XNODE TASKS` to check the task status and `via`. See [Data Ingestion (Xnode)](../../../05-tdengine-sql/08-cluster-management/02-xnode.md) for syntax.

Task export preserves `failover_agents` and `ha_replay_window_seconds` and strips the runtime `via` and write epoch (`agent_write_epoch`). When importing, select two distinct Agents in the target environment as the new primary and standby. Set `ha_replay_window_seconds` in the data source parameters (`from.data`). A value in the `endpoint` query string is rejected, so move it to `from.data` before importing an older export that uses that format.

### Queue Capacity

Set `TAOSX_HOT_STANDBY_SEGMENT_BYTES` (default 128 MiB) and `TAOSX_HOT_STANDBY_MAX_BYTES` (default 2 GiB) in the taosX-Agent process environment. Both accept positive integer byte counts and apply to each managed hot standby queue on that Agent. Set the queue cap to at least twice the segment size.

Set `TAOSX_HOT_STANDBY_DELIVERY_TIMEOUT_SECS` to change the time the Agent allows to send a batch and receive its write receipt. It accepts positive integer seconds and defaults to 300. Set the same value on both Agents to use the same timeout.

If the next batch would exceed the queue cap, the Agent logs a warning and waits for space before acknowledging the append. The Agent reports health based on the collector rather than queue occupancy. Sustained queue pressure can stall or interrupt collection and affect its reported health. If a restart reports insufficient space to rotate the active segment, increase `TAOSX_HOT_STANDBY_MAX_BYTES` to at least the byte count indicated by the error and restart the Agent.

When taosX monitoring is enabled, the `taosx_opc_ha_queue` supertable records `taosx_opc_ha_queue_bytes`, `taosx_opc_ha_queue_limit_bytes`, and `taosx_opc_ha_queue_append_blocked` by `task_id` and `agent_id`. The last metric is `1` while a batch is waiting for queue space.

### Takeover and Replay

- If the current writer stays disconnected or unhealthy for 30 seconds and the standby is online and collecting without errors, xnoded advances the write epoch and switches the writer to the standby. taosX rejects new batches from the old epoch. When the former writer recovers, it resumes collection as the standby.
- The OPC DA collector reports its health based on polling results. A failed read or a poll that returns no points indicates unhealthy collection. Unchanged point values alone do not indicate a failure.
- In OPC UA subscription mode, taosX-Agent monitors the standard OPC UA node `Server_ServerStatus_CurrentTime` as a heartbeat when the server supports it. A point that stops changing does not by itself trigger a switch. If the server rejects the heartbeat node, only actual collection, connection, Publish, or monitored-item errors can make the subscription unhealthy.
- Check the current writer in the **Agent** column of the task list.
- If the receiver loses its local control journal and neither Agent can report a persisted write grant for the task, recovery waits for both Agents to be ready and then grants write access to the primary Agent. If either Agent remains unavailable, delivery stays paused.
- The standby Agent calculates its local pruning cutoff by subtracting `ha_replay_window_seconds` from the highest primary timestamp it has added to its own queue. It uses the primary timestamp configured for each point (`original_ts`, `request_ts`, or `received_ts`) and skips transformed primary timestamps when calculating watermarks. Starting at the head of the queue, it deletes consecutive sealed segments whose known maximum timestamp is strictly earlier than the cutoff. It keeps the active segment, segments that reach or cross the cutoff, and segments with unknown watermarks. If the writer falls behind the standby by more than the replay window before failing, segments already pruned by the standby cannot be replayed. The replay window is separate from the 30-second failure detection interval. A longer window typically uses more disk space.
- Whenever an Agent gains or regains write authority, it replays all retained batches from its persisted local queue checkpoint (`committed`) in queue order without confirmation from the other Agent. The replay includes retained batches older than the replay window. Delivery is at least once. When the target uses the source timestamp as its primary key, redelivery overwrites rows with the same key. Replaying a persisted batch preserves its **Request time** (`request_ts`) and **Received time** (`received_ts`). Two Agents collecting the same source event independently can assign different values, which can produce duplicate rows when either timestamp is the primary key. Hot standby uses the samples the two Agents collected. It cannot recover samples neither Agent observed, or guarantee lossless or exactly-once delivery during failover.

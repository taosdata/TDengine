---
title: Anode Management
sidebar_label: Anode Management
description: Start, configure, and register TDgpt Anodes
---

### Starting the TDgpt Service

The `taosanoded` service is created when you install an anode. You can use systemd to manage this service:

```bash
systemctl start  taosanoded
systemctl stop   taosanoded
systemctl status taosanoded
```

### Starting a Time-Series Foundation Model

Time-series foundation models require significant hardware resources. For this reason, they are not started automatically. To start a time-series foundation model manually, use the following procedure:

```bash
# Start TDtsfm
start-model tdtsfm

# Start Time-MoE
start-model timemoe
```

```bash
# Stop TDtsfm
stop-model tdtsfm

# Stop Time-MoE
stop-model timemoe
```

### Directory and Configuration Information

The directory structure of an anode is described in the following table:

|Directory or File|Description|
|---------------|------|
|/usr/local/taos/taosanode/bin|Directory containing executable files|
|/usr/local/taos/taosanode/resource|Directory containing resource files, linked to `/var/lib/taos/taosanode/resource/`|
|/usr/local/taos/taosanode/lib|Directory containing libraries|
|/usr/local/taos/taosanode/model|Directory containing models, linked to `/var/lib/taos/taosanode/model`|
|/var/log/taos/taosanode/|Log directory|
|/etc/taos/taosanode.config.py|Configuration file|

#### Configuration

Since `v3.4.1.0`, Linux Anodes use Gunicorn and read `/etc/taos/taosanode.config.py`. Earlier versions used uWSGI and `taosanode.ini`.

Two processes read the same file: Gunicorn loads it through the `-c` argument, and the Anode application reads it through the `TDGPT_CONF` environment variable. Restart `taosanoded` after changing it. The file is grouped by reader:

| Section | Read by | Contents |
| --- | --- | --- |
| Platform and install paths | Every process | `base_dir`, `log_dir`, `data_dir` |
| HTTP server | Gunicorn, or Waitress on Windows | Listener, process and thread count, request admission control, timeouts, logs, `waitress_config` |
| Application | Anode application | Application log, model directory, log level, `draw_result` |
| Service manager | Service management script | Startup, model readiness, and shutdown deadlines in `timeouts` |
| Time-series foundation models | Model services | `models`, model virtual environment directories, model timeouts |

The main configuration options are described as follows:

| Option | Default | Description |
| --- | --- | --- |
| `bind` | `0.0.0.0:6035` | Listening address and port |
| `workers` | `2` | Number of Gunicorn worker processes; ignored on Windows |
| `worker_class` | `sync` | Gunicorn switches to `gthread` when `threads` is greater than 1 |
| `threads` | Derived from the admission control settings | Threads per process; `waitress_config['threads']` reuses this value |
| `max_requests` | `1000` | Requests one worker handles before restarting to release memory |
| `max_requests_jitter` | `50` | Random spread added to `max_requests` so workers do not restart together |
| `timeout` | `1200` | Gunicorn worker liveness check, not a per-request deadline |
| `keepalive` | `1200` | How long an idle persistent connection stays open |
| `app_log` | `/var/log/taos/taosanode/taosanode.app.log` | Anode application log file |
| `model_dir` | `/usr/local/taos/taosanode/model/` | Directory in which models are stored |
| `log_level` | `DEBUG` | Application log level; valid values are `DEBUG`, `INFO`, `CRITICAL`, `ERROR`, and `WARN` |
| `draw_result` | `False` | Whether to draw analysis results |

##### Request admission control

Analysis endpoints support concurrency admission control, which is disabled by default. When enabled, no more than `max_concurrent_requests` analysis requests run at the same time in one process, and the rest wait in a first-in-first-out queue bounded by `max_queued_requests`.

| Option | Default | Description |
| --- | --- | --- |
| `request_limiter_enabled` | `False` | Whether admission control is enabled |
| `max_concurrent_requests` | `8` | Analysis requests that run at the same time in one process |
| `max_queued_requests` | `32` | Queue depth; each queued request holds a thread and its request payload |
| `queue_wait_ratio` | `0.9` | Share of the caller's timeout a request may spend queueing |
| `queue_wait_min` | `5` | Minimum queue wait in seconds |
| `caller_default_timeout` | `60` | Timeout assumed when the caller sets none, in seconds; keep it equal to `ANALY_DEFAULT_TIMEOUT` on the `taosd` side |
| `limit_reserve_threads` | `2` | Head-room kept beyond the concurrency cap and the queue |

The wait budget follows the caller's own timeout: the `timeout` request option, or `caller_default_timeout` when it is not set, multiplied by `queue_wait_ratio`. The ceiling follows the caller as well, at most 1200 × `queue_wait_ratio` (1080 seconds at the default 0.9), so no separate maximum has to be set. A `timeout` outside 1-1200 seconds, or one that cannot be parsed, also falls back to `caller_default_timeout`. A caller timeout that is not greater than `queue_wait_min` never queues: the request runs immediately on a free slot, and is rejected with `BUDGET_TOO_SMALL` only when every slot is busy. See [FAQ](./07-faq.md) for the `timeout` option.

The thread budget follows the same settings, and Windows reuses the result:

```python
# Admission control on: cover the cap, the queue, and the reserve
threads = max_concurrent_requests + max_queued_requests + limit_reserve_threads
# Admission control off: fall back to the CPU-based pool
threads = max(multiprocessing.cpu_count() // 8 + 1, 2)
```

The pool follows the switch that is actually in effect, including a `TDGPT_REQUEST_LIMITER` override: Gunicorn evaluates the config file at startup, so the file resolves that environment variable itself. A pool sized for the disabled switch is smaller than `max_concurrent_requests`, and then the limiter can never block a request at all. After an upgrade, merge `taosanode.config.py.new` into `/etc/taos/taosanode.config.py` first: the installer leaves an existing config file untouched and writes the new one beside it, so until it is merged the file does not read `TDGPT_REQUEST_LIMITER` and the pool stays sized for the disabled switch.

Because Gunicorn runs several worker processes, service-level concurrency is `workers × max_concurrent_requests` and service-level queue capacity is `workers × max_queued_requests`.

When a request is rejected, the Anode returns HTTP `503` with `msg`, `rows`, and `reason` fields plus a `Retry-After` header:

| `reason` | Cause | `Retry-After` |
| --- | --- | --- |
| `QUEUE_FULL` | The queue is full and the request never queued | `5` |
| `QUEUE_TIMEOUT` | The request waited the whole budget | The wait budget in seconds, capped at `60` |
| `BUDGET_TOO_SMALL` | The caller timeout is not greater than `queue_wait_min`, and every slot is busy | `5` |

To switch admission control off without editing the file, set `TDGPT_REQUEST_LIMITER=off` before starting `taosanoded`; `on` forces it on when the file disables it and resizes the thread pool to match. The startup log records whether admission control is enabled and lists the settings that no longer apply when it is disabled.

For additional Gunicorn settings, see the [Gunicorn documentation](https://gunicorn.org/reference/settings/).

Without admission control, requests beyond the thread count wait in Gunicorn's own queue, which has no depth limit, no wait timeout, and no log visibility, so enabling admission control is recommended in production.

### Managing Anodes

You manage anodes through the TDengine CLI. The following actions must be performed within the CLI on a client that is connected to your TDengine cluster.

#### Create an Anode

```sql
CREATE ANODE {node_url}
```

The `node_url` parameter determines the URL of the anode service. This information will be registered to your TDengine cluster. Do not register a single anode to multiple TDengine clusters.

**URL format requirements**

The URL must satisfy all of the following:

- The scheme must be `http://` or `https://`. Bare `host:port` strings and other schemes such as `file://` or `ftp://` are rejected.
- By default, URLs that resolve to private or internal network addresses are **allowed**. To block them, set `anodeAllowInternalUrl false` in `taos.cfg` and restart `taosd`. Blocked ranges include loopback (`127.0.0.0/8`, `::1`), link-local (`169.254.0.0/16`, `fe80::/10`), and RFC-1918 ranges (`10.0.0.0/8`, `172.16.0.0/12`, `192.168.0.0/16`).

Example:

```sql
CREATE ANODE 'http://192.168.1.50:6035'
```

**Restricting Anode URLs to public addresses**

In environments where the TDengine server should not connect to internal services (for example, multi-tenant or cloud deployments), set `anodeAllowInternalUrl` to `false` in `taos.cfg` and restart `taosd`:

```ini
anodeAllowInternalUrl false
```

| Parameter | Scope | Default | Description |
|-----------|-------|---------|-------------|
| `anodeAllowInternalUrl` | taosd | `true` | Allow `CREATE ANODE` with URLs that resolve to private or internal network addresses. Set to `false` to block loopback, link-local, and RFC-1918 addresses. Can be changed at runtime via `ALTER ALL DNODES 'anodeAllowInternalUrl' '0'`. |

#### View Anodes

You can run the following command to display the FQDN and status of the anodes in your cluster:

```sql
SHOW ANODES;
```

```sql
taos> SHOW anodes;
     id      |              url               |    status    |       create_time       |       update_time       |
==================================================================================================================
           1 | 192.168.0.1:6035               | ready        | 2024-11-28 18:44:27.089 | 2024-11-28 18:44:27.089 |
Query OK, 1 row(s) in set
```

#### View Advanced Analytics Services

```sql
SHOW ANODES FULL;
```

```sql
taos> SHOW anodes FULL;
     id      |            type            |              algo              | 
============================================================================ 
           1 | anomaly-detection          | grubbs                         | 
           1 | anomaly-detection          | lof                            | 
           1 | anomaly-detection          | shesd                          | 
           1 | anomaly-detection          | ksigma                         | 
           1 | anomaly-detection          | iqr                            | 
           1 | anomaly-detection          | sample_ad_model                | 
           1 | forecast                   | arima                          | 
           1 | forecast                   | holtwinters                    | 
           1 | forecast                   | tdtsfm_1                       | 
           1 | forecast                   | timemoe-fc                     | 
Query OK, 10 row(s) in set
```

The actual list depends on the models loaded by the Anode. Common built-in models include:

| Type | Name | Description |
|--------|--------|--------------------|
| Anomaly detection | `grubbs` | Statistical model |
| Anomaly detection | `lof` | Density-based model |
| Anomaly detection | `shesd` | Seasonal ESD model |
| Anomaly detection | `ksigma` | Statistical model |
| Anomaly detection | `iqr` | Statistical model |
| Forecasting | `arima` | Autoregressive moving average algorithm |
| Forecasting | `holtwinters` | Exponential smoothing algorithm |
| Forecasting | `tdtsfm_1` | TDtsfm v1.0 |
| Forecasting | `timemoe-fc` | Time-MoE |

These algorithms and models are described in detail in the relevant documentation.

#### Refresh the Algorithm Cache

```sql
UPDATE ANODE {anode_id}
UPDATE ALL ANODES
```

#### Delete an Anode

```sql
DROP ANODE {anode_id}
```

Deleting an anode only removes it from your TDengine cluster. To stop an anode, use systemctl on the machine where the anode is located. To remove an anode, run the `rmtaosanode` command on the machine where the anode is located.

### Windows Service and Model Management

Windows installations register the `Taosanode` service and provide scripts under `C:\TDengine\taosanode\bin`:

| Operation | Command |
| --- | --- |
| Start Anode | `start-taosanode.bat` or `net start Taosanode` |
| Stop Anode | `stop-taosanode.bat` or `net stop Taosanode` |
| Show Anode status | `status-taosanode.bat` or `sc query Taosanode` |
| Start one model | `start-model.bat tdtsfm` |
| Stop one model | `stop-model.bat tdtsfm` |
| Show model status | `status-model.bat` |

The Windows configuration file is `C:\TDengine\taosanode\cfg\taosanode.config.py`, and the service uses Waitress. Logs are stored in `C:\TDengine\taosanode\log`.

The settings are the same as on Linux apart from the default paths. The thread count is derived once in `threads`, and `waitress_config` reuses it:

```python
threads = max(multiprocessing.cpu_count() // 8 + 1, _queue_threads)

waitress_config = {
    'threads': threads,
    'channel_timeout': 1200,
    'connection_limit': 1000,
    'cleanup_interval': 30,
    'log_socket_errors': True,
}
```

Waitress serves from a single process, so service-level concurrency is `max_concurrent_requests` and service-level queue capacity is `max_queued_requests`.

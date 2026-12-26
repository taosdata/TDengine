---
title: Green deployment and operation
sidebar_label: Green deployment and operation
toc_max_heading_level: 3
---

Green deployment uses the full TDengine TSDB-Enterprise server distribution to run an independent TDengine TSDB instance on Linux. The instance uses the programs and client libraries in the package; configuration, data, and logs are stored per instance and can coexist with an existing TDengine TSDB installation. On each host, the launcher manages five components: taosd, taosAdapter, taosX, taosKeeper, and taosExplorer.

:::info

Green deployment is initialized from the `green/` directory in the extracted package. Run the launcher directly; do not run `install.sh`. The launcher does not register a system service or replace the system `taos`. Use the green command entry points described on this page to operate a green instance.

:::

## Deployment preparation

Prepare the TDengine TSDB-Enterprise full Linux server package that matches the host architecture, and Python 3.6 or later. The launcher depends only on the Python standard library. The host must still meet the distribution's system runtime library requirements and provide Bash, `/bin/sh`, and a `tar` that supports `.tar.xz`.

Use the same account to extract the package and start and stop the instance. A regular user account is recommended. Ensure that only trusted accounts maintain the program directory and instance directories. If the launcher and template are delivered separately, place `taos-instance.py` and `green.example.json` in the `green/` directory under the extraction root, so that `green/` is at the same level as `bin/` and `driver/`.

Run the following commands from the package's `green/` directory. Keep the instance directory outside the program directory so that instance data is preserved when replacing the package.

| Directory | Purpose |
| --- | --- |
| Extraction root | Stores the package programs and client libraries |
| `<extraction root>/green/` | Stores the launcher, first-deployment input files, and generated quick commands |
| Directory specified by `--instance-dir` | Stores instance configuration, default data, logs, and runtime files |

The instance directory must be created in advance and be writable by the runtime account. The instance directory and program directory must not be parent or child directories of each other. Use a short absolute path without spaces to avoid exceeding the Unix socket path length limit. When `--instance-dir` is omitted, the instance directory is the extraction root, not `green/`.

### Nodes and ports

Enter node keys in `nodes` consecutively from `node1` to `nodeN`; each node must have a distinct address. `--node` selects one of these keys. A single-node deployment can use `localhost`. A multi-node deployment uses hostnames or IPv4 addresses that the hosts can resolve and access across the network; do not use loopback addresses or IPv6 notation.

All six port numbers must be integers in the range `7000`–`7999` and must be distinct. Omitted port keys use the defaults in the table below. Confirm before deployment that these ports are available, and configure network rules according to access requirements.

| Configuration key | Default port | Purpose |
| --- | ---: | --- |
| `taosd` | 7030 | SQL connections and DNode networking |
| `adapter` | 7041 | REST / WebSocket |
| `taosx_http` | 7050 | taosX HTTP health check |
| `taosx_grpc` | 7055 | taosX gRPC, XNode registration |
| `keeper` | 7043 | Monitoring reporting |
| `explorer` | 7060 | taosExplorer page |

Node addresses, the `taosd` port in a single-node deployment, and the entire set of ports in a multi-node deployment are fixed at first deployment. An existing single-node instance can change the ports of other components and apply the changes by restarting the entire instance.

## Single-node deployment

In the `green/` directory, copy the template:

```bash
cp green.example.json green.json
```

Edit `green.json` according to the actual host address and ports. The following single-node example is for local access only:

```json
{
  "nodes": {
    "node1": "localhost"
  },
  "ports": {
    "taosd": 7030,
    "adapter": 7041,
    "taosx_http": 7050,
    "taosx_grpc": 7055,
    "keeper": 7043,
    "explorer": 7060
  },
  "taosd": {
    "supportVnodes": 128,
    "numOfCommitThreads": 32,
    "keepColumnName": 1,
    "timezone": "UTC-8",
    "audit": 0,
    "logKeepDays": 5,
    "numOfRpcSessions": 30000,
    "numOfRpcThreads": 30,
    "compressMsgSize": 512,
    "arbSetAssignedTimeoutMs": 14000
  },
  "env": {
    "explorer": {
      "EXPLORER_SKIP_REGISTER": "true"
    }
  },
  "resources": {}
}
```

Create a separate instance directory and start the instance for the first time. Replace the example path with a directory that the runtime account can write to:

```bash
mkdir -p /data/tsdb-green
python3 ./taos-instance.py start -i \
  --config ./green.json \
  --node node1 \
  --instance-dir /data/tsdb-green
```

During first deployment, specify `--config` and `--node` as a pair. `-i` (`--initialize`) checks for and creates the QNode, SNode, and XNode after startup; run it only on `node1`. A normal `start` or `restart` reuses the existing instance configuration and data and does not run initialization.

After startup, check from the same directory:

```bash
./taosctl status
./taosgreen -s 'SHOW DATABASES;'
./taosgreen -s 'SHOW QNODES;'
./taosgreen -s 'SHOW SNODES;'
./taosgreen -s 'SHOW XNODES;'
```

Confirm that all five components have status `active`, the SQL queries succeed, QNode and SNode have records, and XNode is `online`. Open `http://127.0.0.1:7060/` in a local browser. In a single-node deployment, taosExplorer listens only on the local address by default; use SSH port forwarding for remote access. If you changed ports, use the actual values.

:::note

When the launcher starts the entire instance, it attempts to start each component in turn. If some components fail to start, the components that are running and the background supervisor process can continue to run, and the start command returns a non-zero exit code; if `-i` was used, initialization is skipped for this run.

After resolving the component failure, run `./taosctl start -i` on `node1` to complete initialization.

:::

## Multi-node deployment

The following steps deploy a new TDengine TSDB cluster. On each host, prepare the package, a separate instance directory, and `green.json` with the same node topology and port configuration. The following three-node example changes `nodes` in the configuration to:

```json
{
  "nodes": {
    "node1": "green-node1.example.com",
    "node2": "green-node2.example.com",
    "node3": "green-node3.example.com"
  }
}
```

If the configuration already contains other fields, merge the node configuration above into the original configuration and keep the port, tuning, and resource settings.

1. On the `node1` host, start for the first time using the single-node deployment command, keep `-i`, and use the local instance directory.
2. On the `node1` host, run `./taosgreen` and register the remaining DNodes in the SQL client. Addresses and ports must match the JSON configuration:

   ```sql
   CREATE DNODE 'green-node2.example.com:7030';
   CREATE DNODE 'green-node3.example.com:7030';
   ```

3. On each remaining host, start for the first time, specifying that host's node key and instance directory and omitting `-i`. Example for `node2`:

   ```bash
   mkdir -p /data/tsdb-green
   python3 ./taos-instance.py start \
     --config ./green.json \
     --node node2 \
     --instance-dir /data/tsdb-green
   ```

4. In the `node1` SQL client, run `SHOW DNODES;` and confirm that all expected DNodes have status `ready`. Run `SHOW XNODES;` and confirm that the XNode corresponding to `node1` has status `online`. Then use a separate test database to verify cross-node writes and queries.

The client's initial connection endpoint `firstEp` points to `node1`, and `secondEp` in a multi-node configuration points to `node2`. This procedure registers the remaining DNodes but does not create additional MNodes; configuring a standby endpoint alone does not constitute management-node high availability. Running taosX on every host does not mean that each host's taosX is registered as an XNode. Scale existing clusters in or out according to the cluster operations procedure, preserving the original node identities and data directories.

## Daily start, stop, and connections

After the first startup, use the quick commands in the local `green/` directory. The quick commands are bound to the instance directory, so you do not need to specify `--config` or `--node` again in daily operations.

The following table maps common commands to green deployment commands. The green deployment column uses quick entry points in the current directory. After loading the aliases as described in [Shell aliases](#shell-aliases) below, `taosctl`, `taosgreen`, and `taosxgreen` can omit `./`.

| Operation | Standard installation command | Green deployment command |
| --- | --- | --- |
| Check taosd status | `systemctl status taosd` | `./taosctl status taosd` |
| Start taosd | `systemctl start taosd` | `./taosctl start taosd` |
| Stop taosd | `systemctl stop taosd` | `./taosctl stop taosd` |
| Restart taosd | `systemctl restart taosd` | `./taosctl restart taosd` |
| Open the SQL client | `taos` | `./taosgreen` |
| Use the taosX CLI | `taosx` | `./taosxgreen` |
| Export and restore data | `taosdump` | `./taosdumpgreen` |
| Run the benchmark tool | `taosBenchmark` | `./taosBenchmarkgreen` |
| Run the inspection tool | `taosk` | `./taoskgreen` |
| Run the data generation tool | `taosgen` | `./taosgengreen` |

`systemctl` manages system services, while `taosctl` manages the bound local green instance. The table maps operations by purpose; green deployment does not register system services. `taosxgreen` is the taosX CLI entry point. To start or stop the taosX service, use component management commands such as `taosctl start taosx` and `taosctl stop taosx`. Tool quick entry points are generated according to the tools actually included in the package.

Instance-wide management and other common operations are as follows:

| Operation | Command |
| --- | --- |
| View instance status | `./taosctl status` |
| Start components that are not running, keeping running components | `./taosctl start` |
| Stop all components and the background supervisor process, keeping data | `./taosctl stop` |
| Reload configuration and restart the entire instance | `./taosctl restart` |
| Single-component operations | `./taosctl status taosx`, `./taosctl start taosx`, `./taosctl stop taosx`, `./taosctl restart taosx` |
| Open the SQL client | `./taosgreen` |
| View taosX CLI usage | `./taosxgreen --help` |

Single-component operations use the component keys `taosd`, `adapter`, `taosx`, `keeper`, and `explorer`. When you stop or restart taosd alone, other components remain running, and requests that depend on taosd are affected. If a component exits unexpectedly, investigate the cause before running `start <component>` to restore it.

When starting an entire multi-node cluster, start `node1` first and then the remaining nodes; when stopping the entire cluster, use the reverse order. Each start or stop command manages only the local instance.

:::info

When some components are not running, the instance can show `degraded`. Even if `status` returns exit code `0`, only some components may be running, so health checks must verify the status of each component. `taosgreen` reads `firstEp` from the generated configuration by default. A successful SQL execution indicates only that the target cluster is reachable; confirm the local instance's running status and DNode membership separately with `status` and `SHOW DNODES;`.

:::

### Shell aliases

The launcher attempts to register `taosctl`, `taosgreen`, and `taosxgreen` aliases for the runtime account. With Bash or Zsh, run the following from the quick command directory to load the aliases immediately in the current terminal:

```bash
source <(./taosctl shell-aliases)
```

A normal start preserves the existing green instance alias bindings for the same account. After switching instances or completing verification of a package replacement, run the following commands to update the bindings in the shell startup file and verify the path the commands actually point to:

```bash
./taosctl shell-aliases --install
source <(./taosctl shell-aliases)
type taosctl
```

When reinstalling aliases, keep only one launcher-managed alias block and preserve shell settings outside the block. Scripts, scheduled tasks, and SSH remote commands should use absolute paths to the quick entry points.

### Backup, benchmark, and data generation tools

The launcher generates `taosdumpgreen`, `taosBenchmarkgreen`, `taoskgreen`, and `taosgengreen` based on the tools included in the package. These tool wrappers use the package programs and their matching client libraries. Relative input and output paths for all four tools are resolved against the working directory at invocation time.

The first three tools prefer an explicitly specified configuration directory. When the configuration directory parameter is omitted, they use `cfg/generated/taos.cfg` if the selected instance has generated it; otherwise they use the tool's own default configuration. Verify the target instance before execution.

For example, use the green instance's taosAdapter to export the structure and extended metadata of a test database. Use the actual address, port, and database name:

```bash
./taosdumpgreen -Z 1 -h 127.0.0.1 -P 7041 -D mydb -s -M all -o ./dump-mydb
```

To export data as well, omit `-s`. For restoration, use `-i <backup_directory>` and explicitly specify the target address and port. Use each tool's `--help` for the remaining parameters.

`-c` for `taosgengreen` specifies a YAML task file, and the target connection is set in `tdengine.dsn` in the YAML. This tool wrapper does not automatically pass the instance's `taos.cfg`:

```bash
./taosgengreen -c ./example.yaml
```

## Configuration management

On first startup, the file specified by `--config` is used as configuration input. Afterward, maintain `cfg/green.json` in the instance directory. The two files serve different purposes and are not synchronized automatically.

| Path in instance | Content |
| --- | --- |
| `cfg/green.json` | Instance configuration maintained for daily use |
| `cfg/generated/` | Generated component configurations and node identity file `node-identity.json` |
| `data/` | Default data directory; explicitly configuring `taosd.dataDir` replaces the taosd data directory |
| `log/` | Logs from the background supervisor process, initialization, and each component |
| `tmp/`, `run/` | Temporary files, instance lock, control sockets, and similar files |

Put taosd tuning parameters in the `taosd` object and taosExplorer environment variables in `env.explorer`. When merging the example fields below into the existing instance JSON configuration, preserve the original `nodes` and other settings:

```json
{
  "taosd": {
    "numOfLogLines": 1000000,
    "enableCoreFile": 1
  },
  "env": {
    "explorer": {
      "EXPLORER_SKIP_REGISTER": "true"
    }
  },
  "resources": {
    "cpu_cores": 4,
    "memory_gib": 8
  }
}
```

Set `taosd` parameters according to the requirements of the TDengine TSDB Enterprise version in use. Addresses, ports, log directories, and temporary directories are managed by the launcher. Generated configuration files are updated by the launcher; write daily configuration changes to `cfg/green.json`.

Environment variable values in `env.explorer` are strings, and variable names must be within the supported set; managed variables related to connections and directories are still set by the launcher. When `EXPLORER_SKIP_REGISTER` is the string `"true"`, the taosExplorer registration flow is skipped. When deploying from the template, check whether this setting meets your needs.

| Change | How it takes effect |
| --- | --- |
| taosd tuning parameters | `./taosctl restart taosd` |
| taosExplorer environment variables | `./taosctl restart explorer` |
| Configuration for multiple components | Restart the relevant components separately, or run `./taosctl restart` |
| Resource limits and shared ports allowed to be changed | `./taosctl restart` |

`restart <component>` rereads the instance JSON configuration and generates the configuration file for that component. A normal `start` keeps running components. To apply configuration changes, use the corresponding restart command.

### Multi-level storage

A new instance can set the `dataDir` array in the `taosd` object of the first-deployment configuration. The following example configures two level-0 data directories, with the first as the primary directory:

```json
{
  "nodes": {
    "node1": "localhost"
  },
  "taosd": {
    "dataDir": [
      "/mnt/data1 0 1",
      "/mnt/data2 0 0"
    ]
  }
}
```

Each entry contains, in order, an absolute path, a storage tier, and a flag indicating whether it is the primary directory. Storage tiers take the values `0`, `1`, and `2`, filled consecutively from 0, and there must be exactly one level-0 primary directory. When using multi-level storage, also follow the data retention policies and storage rules of the TDengine TSDB version in use.

Before first startup, prepare directories that already exist, are writable, are empty, and are not symbolic links. The directories must not be parent or child directories of one another and must be separate from the program directory, configuration directory, and log directory. This setting replaces only the taosd data directory; data and logs for the other components are still managed by the instance directory.

:::warning

After first startup, the data directory list is written to the node identity file. Existing instances must keep this list; modifications or deletion of the list are rejected. Plan separately for migrating existing data. Backups and package replacements must include all external data directories.

:::

### Resource limits

`resources.cpu_cores` and `resources.memory_gib` must be set together as positive integers. The values `4` and `8` above mean that the local instance's background components and their child processes may together use at most the equivalent of 4 logical CPUs of CPU time and 8 GiB of memory. This is a combined limit for the local instance, not a per-component limit or a total limit for the entire cluster; it does not bind CPUs or reserve resources. Set the memory limit according to the actual workload; exceeding it may trigger OOM.

Omitting `resources` or setting it to `{}` means the launcher does not set resource limits for the instance. Enabling limits requires systemd, `busctl`, available CPU and memory controllers, and permission to create transient scopes. The launcher starts new components only after creating a scope and reading back to confirm the limits. If this fails, check `log/supervisor.out`. After changing or disabling limits, restart the entire instance.

## Maintenance and troubleshooting

### Replacing the package within the same version

The following procedure is for replacing the package within the same TDengine TSDB version when the instance uses an external instance directory. For cross-version upgrades, rolling upgrades, and rollbacks, confirm compatibility and procedures in the release notes for the target version.

1. Pause writes, run `./taosctl stop` in the old package's quick command directory, and use `./taosctl status` to confirm that all components have stopped.
2. Back up the complete instance directory and any data directories specified through `taosd.dataDir`. Keep the old package and the backups.
3. Extract the new package to a new directory and start it from the new package's `green/` directory, specifying the original instance directory:

   ```bash
   python3 ./taos-instance.py start --instance-dir /data/tsdb-green
   ```

4. Check the running status of each component, cluster node status, and known data, then switch the command bindings as described in Shell aliases and resume writes after confirming the results.

When reusing the original instance, omit `--config`, `--node`, and `-i`; the launcher reads the existing configuration and node identity. For deployments that use the default instance directory, first back up the entire old extraction directory, then migrate the configuration, node identity file, and data offline to a separate directory according to the deployment plan.

### Updating the launcher

When replacing only `taos-instance.py`, preserve the instance configuration and data, replace the script in place, and run:

```bash
./taosctl status
./taosctl restart
./taosctl status
```

The first status check may report a mismatch between the background supervisor (`supervisor`) and the launcher on disk (`launcher on disk`). After restarting the entire instance, confirm that both versions and code fingerprints match and that all five components have status `active`. The code fingerprint is the first 12 characters of the script's SHA-256 value. `./taosctl -v` shows only the version of the launcher on disk. The launcher version and the TDengine TSDB product version are managed separately.

### Common issues

| Symptom | Check and resolution |
| --- | --- |
| Configuration or path validation fails | Check the `--config` file for first deployment or `cfg/green.json` in the instance directory, along with hostname resolution, directory permissions, and node identity, according to the terminal message |
| Some components fail to start or have exited | Check `log/supervisor.out` and the corresponding component logs, resolve the issue, then run `./taosctl start <component>` |
| First initialization fails | Check `log/initialize.out`, resolve the issue, then run `./taosctl start -i` on `node1` |
| Terminal cannot find green commands | Use entry points such as `./taosgreen` first, then check the shell aliases and their actual paths |
| Client connection fails | Check `firstEp` in the generated `taos.cfg`, address resolution, actual ports, and target service status |
| Resource limits fail | Check scope information in the background supervisor log, and verify systemd, controllers, and runtime account permissions |

To verify that a green instance coexists with an existing TDengine TSDB installation, query the existing instance with the original client and original connection address before the green instance starts, while it is running, and after it stops. Use separate test databases and data sources when verifying the green instance.

### Removing the instance

First stop the target instance and confirm that all components have stopped, then archive according to data retention requirements. External instance directories and program directories can be handled separately. With the default instance directory, both programs and instance data are in the extraction root, so verify data backups before removing programs.

Remove the `# BEGIN TSDB GREEN ALIASES` to `# END TSDB GREEN ALIASES` block that points to the instance from the runtime account's shell configuration, or switch the aliases to an instance still in use. When removing a green instance, handle only its own directories and preserve any existing system TDengine TSDB installation. Removing a single DNode from a running cluster still follows the cluster operations procedure.

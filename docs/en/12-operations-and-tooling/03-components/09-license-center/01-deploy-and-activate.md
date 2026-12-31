---
title: Deploy and Activate
sidebar_label: Deploy and Activate
toc_max_heading_level: 4
---

This page describes how to deploy CLS in the customer environment, complete online or offline licensing, and connect TDengine TSDB / IDMP instances to CLS. For architecture and the quota model, see [License Center Reference](./index.md) and [Quotas and Slots](./02-quota-and-slots.md).

## Deployment and Installation

Example package name:

```bash
license-center-cls-1.0.0-linux-amd64.tar.gz
```

After extraction, the deployment scripts are available:

```bash
scripts/
├── install.sh
├── start.sh
├── status.sh
├── stop.sh
└── uninstall.sh
```

Run `install.sh`, then `start.sh`, to start the service.

## Configuration

The default configuration file is `/etc/taoscls/taoscls.toml`:

```toml
[local]
# The address the service listens on. The default 0.0.0.0 means listening on all network interfaces.
listen = "0.0.0.0"
# The HTTP API service port.
http_port = 6059
# The P2P service port used for ELS synchronization and SDK connections.
rpc_port = 6058

[els]
# The address of the ELS service.
host = "license.tdengine.com"
# The port of the ELS service.
port = 8094
# Whether to enable communication with ELS.
enable = true

[database]
# The data storage path.
path = "/var/lib/taoscls"

[log]
# The log level.
level = "info"
# The log file path.
file = "/var/log/taoscls/taoscls.log"
# The maximum size of a single rolling log file.
max_size = "100MB"
# The number of rolling log files.
max_files = 2
# Optional fixed timezone offset for log timestamps. When omitted, the system local timezone is used.
# timezone = "+08:00"
```

The default values of `http_port` and `rpc_port` are 6059 and 6058, respectively. Omitting either setting retains its default; setting it to `0` disables the corresponding listener. Disabling inbound P2P listening does not prevent CLS from initiating connections to ELS. Setting `els.enable = false` only disables online ELS integration; local HTTP, the SDK P2P listener, and offline capabilities remain available.

## Command-Line Usage

Common commands:

```bash
# Initialize CLS and generate its ID and key pair; use the ELS address in host:port format
taoscls init --central-server <host:port>

# Check service status, effective configuration, and health
taoscls server status
taoscls server config
taoscls server health [--els]

# Show the local identity
taoscls identity signature

# Query, import, revoke, and delete licenses
taoscls license list
taoscls license show <license-id>
taoscls license import --token-file /path/to/offline-license.key
taoscls license import --from-els
taoscls license revoke <license-id> [--reason "..."]
taoscls license delete <license-id>

# View instances, clusters, usage, and statistics
taoscls instance list [--cluster-id <id>]
taoscls cluster list
taoscls usage [--cluster-id <id>]
taoscls dashboard

# Test ELS connectivity
taoscls els test [--identity]
```

Common global options include `-c, --config <file>` to specify a configuration file, `--data-dir <dir>` to override `[database].path`, `-o, --output table|json` to set the output format, and `--offline` to prevent connections to ELS. Run `taoscls <command> --help` to view all options for a command. The `serve` subcommand does not accept `--offline` or a non-default `--output` value.

## Local Access

- After starting CLS, open `http://localhost:6059` in a browser (adjust host and port as needed).
- Demo accounts used in this document:
  - Username: `root`
  - Password: `taosdata`

## Service Information

1. After the service starts, open the CLS console in a browser and log in.
2. On the **Local Information** page, view the **Public Key Token** and related details:

![Local information](../../../assets/license-center-01.webp)

## Offline Licensing

### Obtain a License

Provide the **Public Key Token** from the CLS **Local Information** page to the TDengine service provider. The provider returns a license file named `offline-license.key`.

### Import the License

On the CLS **License** page, click **Offline Import**, select `offline-license.key`, then click **Import**. After a successful import, the license appears in the list.

### View Quotas

Open the **Quota** page to view quotas and authorization items split from the license, including license ID, quota ID, authorization item, category, type, value, and expiration time.

![Quota details](../../../assets/license-center-02.webp)

For how slot count and per-slot quotas are adjusted, see [Quotas and Slots](./02-quota-and-slots.md).

## Online Licensing

Online licensing follows the same overall flow as offline licensing. The difference is how the license is obtained: if CLS is connected to ELS, licenses authorized on ELS sync to CLS automatically; offline mode requires importing a file or similar channel.

## Dongle Licensing

CLS supports dongle licensing starting from version 1.4.0. If you need this option, contact after-sales support to obtain the hardware device.

## Connecting to CLS

TSDB / IDMP clusters can communicate with CLS through configuration. After configuration succeeds, instance information appears on CLS cluster pages. For usage views, see [Usage and Availability](./03-usage-and-availability.md).

### TSDB Configuration

Configure via taosExplorer or SQL.

#### taosExplorer

On **System Management / License** in taosExplorer, click **Activate License**:

![Activate license](../../../assets/license-center-03.webp)

Field meanings match the SQL parameters below. After confirmation, the License page shows the CLS configuration:

![CLS configuration](../../../assets/license-center-04.webp)

#### SQL

Example:

```sql
ALTER ALL DNODES 'clsEnabled' '1';

ALTER ALL DNODES 'clsRefreshInterval' '15';

ALTER ALL DNODES 'clsUrl' 'http://192.168.2.158:6059';

ALTER ALL DNODES 'clsLicenseId' 'lic-53467044-2dad-4be2-9280-adacb201a644';

ALTER ALL DNODES 'clsQuotaSlotId' 'tsdb-1';
```

| Parameter | Description |
| --------- | ----------- |
| `clsEnabled` | Whether to enable CLS licensing |
| `clsRefreshInterval` | Interval for communicating with CLS |
| `clsUrl` | CLS service URL |
| `clsLicenseId` | License ID to use |
| `clsQuotaSlotId` | Quota slot ID (Slot) to use |

End users typically enter a License Key / ID (required) and a Slot (optional, depending on whether the license is split into slots). In multi-instance setups, use different `clsQuotaSlotId` values per instance, and keep the sum of slot quotas within the license total.

### IDMP Configuration

UI configuration for newer IDMP versions is still being improved. IDMP also connects to CLS with a license ID and quota slot; follow the UI for your product version.

### CLS Cluster Management

After TSDB / IDMP are configured for CLS, clusters appear on the CLS **Cluster** page:

![CLS cluster](../../../assets/license-center-05.webp)

The **Cluster Usage** page shows authorization-item usage:

![CLS cluster usage](../../../assets/license-center-06.webp)

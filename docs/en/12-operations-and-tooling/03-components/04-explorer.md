---
title: taosExplorer Reference
sidebar_label: taosExplorer
---

taosExplorer is a web service that provides users with a visual management interaction tool for TDengine instances. Although it is not open source, it is provided for free with the open source version installation package. This section mainly discusses its installation and deployment. All its features are based on a simple and easy-to-use graphical interface, which you can try directly. If needed, you can also refer to the related content in the advanced features and operation and maintenance guide. To ensure the best experience when accessing taosExplorer, please use Chrome version 79 or above, or Edge version 79 or above.

## Installation

taosExplorer does not require separate installation. Starting from TDengine version 3.3.0.0, it is released together with the TDengine installation package. After installation, you can see the `taos-explorer` service. If you compile the TDengine source code according to the steps on GitHub, the installation package generated does not include taosExplorer.

## Configuration

Before starting taosExplorer, please make sure the content in the configuration file is correct.

```toml
# This is a automacically generated configuration file for Explorer in [TOML](https://toml.io/) format.
#
# Here is a full list of available options.

# Explorer server port to listen on.
# Default is 6060.
#
port = 6060

# IPv4 listen address.
# Default is 0.0.0.0
addr = "0.0.0.0"

# IPv6 listen address.

# ipv6 = "::1"

# explorer server instance id
#
# The instanceId of each instance is unique on the host
# instanceId = 1

# Explorer server log level.
# Default is "info"
#
# Deprecated: use log.level instead
log_level = "info"

# All data files are stored in this directory
# data_dir = "/var/lib/taos/explorer" # Default for Linux
# data_dir = "C:\\TDengine\\data\\explorer" # Default for Windows

# Root directory containing external data source and parser plugins.
# Restart Explorer after changing this setting.
# plugins_home = "/usr/local/taos/plugins" # Default for Linux/macOS
# plugins_home = "C:\\TDengine\\plugins" # Default for Windows

# REST API endpoint to connect to the cluster.
# This configuration is also the target for data migration tasks.
#
# Default is "http://localhost:6041" - the default endpoint for REST API.
#
cluster = "http://localhost:6041"

# native endpoint to connect to the cluster.
# Default is disabled. To enable it, set it to the native API URL like "taos://localhost:6030" and uncomment it.
# If you enable it, you will get more performance for data migration tasks.
# If modify this config item, you must relogin to clear the cache in browser local storage.
#
# cluster_native = "taos://localhost:6030"

# API endpoint for data replication/backup/data sources. No default option.
#   Set it to API URL like "http://localhost:6050".
#
x_api = "http://localhost:6050"

# Please set it to same as the "grpc" parameter used by taosX Service;
# If "grpc" parameter is not set explicitly in taosX service, please set it to the default grpc address of taosX
grpc = "http://localhost:6055"

# CORS configuration switch, it allows cross-origin access
cors = true

# cloud open api.
# cloud_open_api = "https://cloud.taosdata.com/openapi"

# Local path of the shared RSA-2048 private key file (PKCS#8 PEM)
# used to decrypt protected SHOW XNODE TASKS/JOBS output.
# Empty (default) means no private key configured; only plaintext DSN values
# produced while protection is disabled can be processed in that case.
# Not re-loadable at runtime; restart Explorer after changing this value or
# replacing the key file.
# xnode_dsn_private_key_file = "/etc/taos/xnode-dsn-private.pem"

# Enable ssl
# If the following two files exist, enable ssl protocol
#
[ssl]

# SSL certificate
#
# certificate = "/path/to/ca.file" # on linux/macOS
# certificate = "C:\\path\\to\\ca.file" # on windows

# SSL certificate key
#
# certificate_key = "/path/to/key.file" # on linux/macOS
# certificate_key = "C:\\path\\to\\key.file" # on windows

# log configuration
[log]
# All log files are stored in this directory
#
# path = "/var/log/taos" # on linux/macOS
# path = "C:\\TDengine\\log" # on windows

# log filter level
#
# level = "info"

# Compress archived log files or not
#
# compress = false

# The number of log files retained by the current explorer server instance in the `path` directory
#
# rotationCount = 30

# Rotate when the log file reaches this size
#
# rotationSize = "1GB"

# Log downgrade when the remaining disk space reaches this size, only logging `ERROR` level logs
#
# reservedDiskSize = "1GB"

# The number of days log files are retained
#
# keepDays = 30

# integrated with Grafana
[grafana]
# The token of the Grafana server, which is used to access the Grafana server.
#token = ""

# The URL of the Grafana dashboard, which is used to display the monitoring data of the TDengine cluster.
# You can configure multiple Grafana dashboards.
[grafana.dashboards]
#TDengine3 = "http://localhost:3000/d/000000001/tdengine3"
#taosX = "http://localhost:3000/d/000000002/taosx"

# Configuration for monitoring with taosKeeper service
[monitor]
# FQDN of taosKeeper service
#fqdn = "localhost"
# Port of taosKeeper service
#port = 6043
# Monitor interval in seconds, minimum is 1, maximum is 10
#interval = 10

# Security configurations
#
#[security]
# Encryption key for sensitive data, must be 32 bytes in base64 format
#
#encryption_key = "your-base64-encoded-32-bytes-key"

# OAuth 2.0 SSO configuration
#
#[oauth]
# Enable OAuth 2.0 SSO
#enabled = true
# OAuth 2.0 provider type
#provider = "oidc" # choices: oidc/plain

# OAuth 2.0 provider display name
#
#[oauth.provider_display_name]
#zh = "统一认证平台"
#en = "OAuth 2.0"

# OIDC Standard Provider Example
#
#[oauth.oidc]
#client_id = "your-client-id"
#client_secret = "your-client-secret"
#issuer_url = "http://localhost:8080/realms/taosdata"
#scopes = ["openid", "profile", "email"]

# Redirect URI - adjust based on your test environment
#redirect_uri = "http://localhost:6060/api/-/oauth/callback"

# Example Plain OAuth 2.0 SSO with GitHub
#
#[oauth.plain]
#client_id = "github client id"
#client_secret = "github client secret"

#authorize_url = "https://github.com/login/oauth/authorize"
#token_url = "https://github.com/login/oauth/access_token"
#profile_url = "https://api.github.com/user"

# Redirect URI - adjust based on your test environment
#redirect_uri = "http://localhost:6060/api/-/oauth/callback"

# User attribute mapping
#
#[oauth.user_mapping]
#username = "username"
#email = "email"
```

Description:

- `port`: The port to which the taosExplorer service is bound.
- `addr`: The IPv4 address to which the taosExplorer service is bound, default is `0.0.0.0`. To modify, configure it to an address other than `localhost` to provide external service.
- `ipv6`: The IPv6 address to which the taosExplorer service is bound, by default no IPv6 address is bound.
- `instanceId`: The instance ID of the current explorer service. If multiple explorer instances are started on the same machine, it is necessary to ensure that the instance IDs of each instance are unique.
- `log_level`: Log level, options are "error", "warn", "info", "debug", "trace". This parameter is deprecated, please use `log.level` instead.
- `plugins_home`: Root directory containing external data source and parser plugins. Default is `/usr/local/taos/plugins` on Linux/macOS and `C:\TDengine\plugins` on Windows. Precedence: `--plugins-home` > `EXPLORER_PLUGINS_HOME` > `PLUGINS_HOME` > `plugins_home` in `explorer.toml` > platform default. Restart taosExplorer after modifying this value for changes to take effect.
- `cluster`: The taosAdapter address of the TDengine cluster.
- `cluster_native`: The native connection address of the TDengine cluster, off by default.
- `x_api`: The gRPC address of taosX.
- `grpc`: The gRPC address for taosX proxy to establish connection with taosX.
- `cors`: CORS configuration switch, default is `false`. When set to `true`, cross-origin access is allowed.
- `security.encryption_key`: The encryption key for sensitive data, which must be 32 bytes in base64 format. Key generation can be done using the command `openssl rand -base64 32`.
- `oauth.enabled`: Whether to enable OAuth 2.0 SSO authentication, default is `false`.
- `oauth.provider`: The OAuth 2.0 provider type, options are `oidc` and `plain`.
- `oauth.provider_display_name`: The display name of the OAuth 2.0 provider, supports multiple languages.
- `oauth.oidc`: The configuration parameters related to OpenID Connect (OIDC) providers.
- `oauth.plain`: The configuration parameters related to ordinary OAuth 2.0 providers.
- `oauth.user_mapping`: The user attribute mapping configuration for OAuth 2.0.
- `ssl.certificate`: SSL certificate (if both certificate and certificate_key parameters are set, HTTPS service is enabled, otherwise it is not).
- `ssl.certificate_key`: SSL certificate key.
- `log.path`: The directory where log files are stored.
- `log.level`: Log level, options are "error", "warn", "info", "debug", "trace".
- `log.compress`: Whether to compress the log files after rolling.
- `log.rotationCount`: The maximum number of files to keep in the log file directory, older files exceeding this number are deleted.
- `log.rotationSize`: The file size that triggers log file rolling (in bytes), a new file is generated when the log file exceeds this size, and new logs are written to the new file.
- `log.reservedDiskSize`: The threshold of remaining disk space to stop writing logs (in bytes), logging stops when the disk space reaches this size.
- `log.keepDays`: The number of days to keep log files, older log files exceeding this number of days are deleted.
- `monitor.fqdn`: The address of taosKeeper service.
- `monitor.port`: The port of taosKeeper service, default is `6043`.
- `monitor.interval`: The time interval for reporting metrics, default is `10` seconds.

### OAuth 2.0 SSO Configuration Description

taosExplorer supports integration with third-party identity authentication systems through the OAuth 2.0 protocol to achieve Single Sign-On (SSO) functionality. Supported OAuth 2.0 provider types include OpenID Connect (OIDC) and ordinary OAuth 2.0.

**OAuth 2.0 is supported starting from version 3.3.8.11**.

- For OIDC providers, you need to configure parameters such as `client_id`, `client_secret`, `issuer_url`, `scopes`, and `redirect_uri`.
  - `client_id`: The client ID registered on the OIDC provider side.
  - `client_secret`: The client secret registered on the OIDC provider side.
  - `issuer_url`: The issuer URL of the OIDC provider, taosExplorer will obtain OIDC configuration and public keys through this URL.
  - `scopes`: The requested permission scopes, usually including `openid`, `profile`, and `email`.
  - `redirect_uri`: The OAuth 2.0 authorization code callback address, which must be consistent with the callback address registered on the provider side.
- For ordinary OAuth 2.0 providers, you need to configure parameters such as `client_id`, `client_secret`, `authorize_url`, `token_url`, `profile_url`, and `redirect_uri`.

  - `client_id`: The client ID registered on the OAuth 2.0 provider side.
  - `client_secret`: The client secret registered on the OAuth 2.0 provider side.
  - `authorize_url`: OAuth 2.0 authorization endpoint URL.
  - `token_url`: OAuth 2.0 token endpoint URL.
  - `profile_url`: API URL for obtaining user information.
  - `redirect_uri`: OAuth 2.0 authorization code callback address, usually required to be consistent with the callback address registered on the provider side.

### OAuth 2.0 SSO Configuration Example

#### OIDC Provider Example

The following is a configuration example using Keycloak as the OIDC provider:

```toml
[oauth]
enabled = true
provider = "oidc"
[oauth.oidc]
client_id = "taos-explorer-client"
client_secret = "your-client-secret"
issuer_url = "http://keycloak.example.com/realms/taosdata"
scopes = ["openid", "profile", "email"]
redirect_uri = "http://explorer.example.com:6060/api/-/oauth/callback"
# User attribute mapping
[oauth.user_mapping]
username = "preferred_username"
email = "email"
```

#### Plain OAuth 2.0 Provider Example

The following is a configuration example using GitHub as the plain OAuth 2.0 provider:

```toml
[oauth]
enabled = true
provider = "plain"
[oauth.plain]
client_id = "your-github-client-id"
client_secret = "your-github-client-secret"
authorize_url = "https://github.com/login/oauth/authorize"
token_url = "https://github.com/login/oauth/access_token"
profile_url = "https://api.github.com/user"
redirect_uri = "http://explorer.example.com:6060/api/-/oauth/callback"
# User attribute mapping
[oauth.user_mapping]
username = "login"
email = "email"
```

## Start and Stop

Then start taosExplorer, you can directly execute taos-explorer in the command line or use the systemctl command:

```shell
systemctl start taos-explorer  # Linux
sc.exe start taos-explorer # Windows
```

Correspondingly, use the following command to stop

```shell
systemctl stop taos-explorer  # Linux
sc.exe stop taos-explorer # Windows
```

## Troubleshooting

1. When encountering the error message "This site can't be reached" while opening the Explorer site through a browser, log in to the machine where taosExplorer is located via command line, and use the command `systemctl status taos-explorer` to check the status of the service. If the returned status is `inactive`, use the command `systemctl start taos-explorer` to start the service.
2. If detailed logs of taosExplorer are needed, use the command `journalctl -u taos-explorer`.
3. When using Nginx or other tools for forwarding, pay attention to setting CORS or use `cors = true` in the configuration file.

   Here is an example of a CORS setting in an Nginx configuration file:

   ```nginx
   http {
     server {
           listen 6060;
           location ~* {
               proxy_pass http://explorer;

               if ($request_method = 'OPTIONS') {
                   add_header 'Access-Control-Allow-Origin' '*';

                   add_header 'Access-Control-Allow-Credentials' 'true';
                   add_header 'Access-Control-Allow-Methods' 'GET, POST, OPTIONS';

                   add_header 'Access-Control-Allow-Headers' 'DNT,X-CustomHeader,Keep-Alive,User-Agent,X-Requested-With,If-Modified-Since,Cache-Control,Content-Type';

                   add_header 'Access-Control-Max-Age' 86400;
                   add_header 'Content-Type' 'text/plain charset=UTF-8';
                   add_header 'Content-Length' 0;
                   return 204; break;
               }

               if ($request_method = 'POST') {
                   add_header 'Access-Control-Allow-Origin' '*';
                   add_header 'Access-Control-Allow-Credentials' 'true';
                   add_header 'Access-Control-Allow-Methods' 'GET, POST, OPTIONS';
                   add_header 'Access-Control-Allow-Headers' 'DNT,X-CustomHeader,Keep-Alive,User-Agent,X-Requested-With,If-Modified-Since,Cache-Control,Content-Type';
               }
               if ($request_method = 'GET') {
                   add_header 'Access-Control-Allow-Origin' '*';
                   add_header 'Access-Control-Allow-Credentials' 'true';
                   add_header 'Access-Control-Allow-Methods' 'GET, POST, OPTIONS';
                   add_header 'Access-Control-Allow-Headers' 'DNT,X-CustomHeader,Keep-Alive,User-Agent,X-Requested-With,If-Modified-Since,Cache-Control,Content-Type';
               }

               proxy_set_header Host      $host:$server_port;
               proxy_set_header X-Real-IP $remote_addr;

               #proxy_http_version 1.1;
               proxy_read_timeout 60s;
               proxy_next_upstream error  http_502 http_500  non_idempotent;
           }
       }
       upstream explorer{
           ip_hash;
           server 192.168.1.65:6060 ;
           server 192.168.1.68:6060 ;
       }
   }
   ```

## Registration and Login

Once installed, open your browser and by default access `http://ip:6060` to visit the taos-explorer service. If you have not registered yet, first enter the registration screen. Enter your mobile number to get a verification code, and after entering the correct verification code, you can register successfully.

When logging in, please use the database username and password. For first-time use, the default username is `root` and the password is `taosdata`. After a successful login, you will enter the `Data Browser` page, where you can use management functions such as viewing databases, creating databases, and creating supertables/subtables.

Other feature pages, such as `Data Writing - Data Source` and others, are exclusive to the TSDB-Enterprise. You can click to view and have a simple experience, but they cannot be actually used.

Since of network issues, if you cannot complete the registration process, you need to register in an environment with external network access, and then replace the registered `/etc/taos/explorer-register.cfg` file to the internal network environment.

From version 3.3.7.1, you can use the environment variable `EXPLORER_SKIP_REGISTER=true` to skip the registration process and log in directly with your account.

In Linux with systemd, you can add the environment variable in the environment file `/etc/default/taos-explorer` as follows:

```shell
EXPLORER_SKIP_REGISTER=true
```

In Windows, you can set the environment variable in the system environment variables.

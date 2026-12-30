---
title: taosExplorer 参考手册
sidebar_label: taosExplorer
toc_max_heading_level: 4
---

taosExplorer 是一个为用户提供 TDengine 实例的可视化管理交互工具的 Web 服务，虽然它没有开源，但随开源版安装包免费提供。本节主要讲述其安装和部署。它的各项功能都是基于简单易上手的图形界面，可以直接尝试，如果有需要也可以参考高级功能和运维指南中的相关内容。为了确保访问 taosExplorer 的最佳体验，请使用 Chrome 79 及以上版本，或 Edge 79 及以上版本。

## 安装

taosExplorer 无需单独安装，从 TDengine `v3.3.0.0` 开始，它随着 TDengine 安装包一起发布，安装完成后，就可以看到 `taos-explorer` 服务。如果按照 GitHub 里步骤自己编译 TDengine 源代码生成的安装包不包含 taosExplorer。

## 配置

在启动 taosExplorer 之前，请确保配置文件中的内容正确。

```TOML
# This is a automatically generated configuration file for Explorer in [TOML](https://toml.io/) format.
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

说明：

- `port`：taosExplorer 服务绑定的端口。
- `addr`：taosExplorer 服务绑定的 IPv4 地址，默认为 `0.0.0.0`。如需修改，请配置为 `localhost` 之外的地址以对外提供服务。
- `ipv6`：taosExplorer 服务绑定的 IPv6 地址，默认不绑定 IPv6 地址。
- `instanceId`：当前 explorer 服务的实例 ID，如果同一台机器上启动了多个 explorer 实例，必须保证各个实例的实例 ID 互不相同。
- `log_level`：日志级别，可选值为 "error"、"warn"、"info"、"debug"、"trace"。此参数已弃用，请使用 `log.level` 代替。
- `plugins_home`：外部数据源与解析器插件的根目录。Linux/macOS 默认值为 `/usr/local/taos/plugins`，Windows 默认值为 `C:\TDengine\plugins`。优先级：`--plugins-home` > `EXPLORER_PLUGINS_HOME` > `PLUGINS_HOME` > `explorer.toml` 中的 `plugins_home` > 平台默认值。修改后需重启 taosExplorer 生效。
- `cluster`：TDengine 集群的 taosAdapter 地址。
- `cluster_native`：TDengine 集群的原生连接地址，默认关闭。
- `x_api`：taosX 的 gRPC 地址。
- `grpc`：taosX 代理向 taosX 建立连接的 gRPC 地址。
- `cors`：CORS 配置开关，默认为 `false`。当为 `true` 时，允许跨域访问。
- `security.encryption_key`：用于加密存储在本地的数据的加密密钥，必须是经过 Base64 编码的 32 字节字符串。key 的生成可以使用如下命令：

  ```bash
  openssl rand -base64 32
  ```

- `oauth.enabled`：是否启用 OAuth 2.0 单点登录功能，默认为 `false`。
- `oauth.provider`：OAuth 2.0 提供商类型，可选值为 `oidc` 和 `plain`。
- `oauth.provider_display_name`：OAuth 2.0 提供商显示名称，支持多语言。
- `oauth.oidc`：OpenID Connect (OIDC) 提供商的相关配置参数。
- `oauth.plain`：普通 OAuth 2.0 提供商的相关配置参数。
- `oauth.user_mapping`：OAuth 2.0 用户属性映射配置。
- `ssl.certificate`：SSL 证书（如果同时设置了 certificate 与 certificate_key 两个参数，则启用 HTTPS 服务，否则不启用）。
- `ssl.certificate_key`：SSL 证书密钥。
- `log.path`：日志文件存放的目录。
- `log.level`：日志级别，可选值为 "error"、"warn"、"info"、"debug"、"trace"。
- `log.compress`：日志文件滚动后的文件是否进行压缩。
- `log.rotationCount`：日志文件目录下最多保留的文件数，超出数量的旧文件被删除。
- `log.rotationSize`：触发日志文件滚动的文件大小（单位为字节），当日志文件超出此大小后会生成一个新文件，新的日志会写入新文件。
- `log.reservedDiskSize`：日志所在磁盘停止写入日志的阈值（单位为字节），当磁盘剩余空间达到此大小后停止写入日志。
- `log.keepDays`：日志文件保存的天数，超过此天数的旧日志文件会被删除。
- `monitor.fqdn`：上报指标的 taosKeeper 服务地址。
- `monitor.port`：上报指标的 taosKeeper 服务端口，类型为整数。默认为：`6043`。
- `monitor.interval`：上报指标的时间间隔，类型为整数，单位为秒（s）。默认为：`10`。

### OAuth 2.0 单点登录配置说明

taosExplorer 支持通过 OAuth 2.0 协议与第三方身份认证系统集成，实现单点登录（SSO）功能。支持的 OAuth 2.0 提供商类型包括 OpenID Connect (OIDC) 和普通 OAuth 2.0。

**OAuth 2.0 从 `v3.3.8.11` 开始支持**。

- 对于 OIDC 提供商，需要配置 `client_id`、`client_secret`、`issuer_url`、`scopes` 和 `redirect_uri` 等参数。

  - `client_id`：在 OIDC 提供商端注册的客户端 ID。
  - `client_secret`：在 OIDC 提供商端注册的客户端密钥。
  - `issuer_url`：OIDC 提供商的发行者 URL，taosExplorer 会通过该 URL 获取 OIDC 配置和公钥。
  - `scopes`：请求的权限范围，通常包括 `openid`、`profile` 和 `email` 等。
  - `redirect_uri`：OAuth 2.0 授权码回调地址，必须与在提供商端注册的回调地址一致。

- 对于普通 OAuth 2.0 提供商，需要配置 `client_id`、`client_secret`、`authorize_url`、`token_url`、`profile_url` 和 `redirect_uri` 等参数。

  - `client_id`：在 OAuth 2.0 提供商端注册的客户端 ID。
  - `client_secret`：在 OAuth 2.0 提供商端注册的客户端密钥。
  - `authorize_url`：OAuth 2.0 授权端点 URL。
  - `token_url`：OAuth 2.0 令牌端点 URL。
  - `profile_url`：用于获取用户信息的 API URL。
  - `redirect_uri`：OAuth 2.0 授权码回调地址，通常要求必须与在提供商端注册的回调地址一致。

### OAuth 2.0 单点登录配置示例

#### OIDC 提供商示例

以下是使用 Keycloak 作为 OIDC 提供商的配置示例：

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

#### 普通 OAuth 2.0 提供商示例

以下是使用 GitHub 作为普通 OAuth 2.0 提供商的配置示例：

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

## 启动停止

然后启动 taosExplorer，可以直接在命令行执行 taos-explorer 或者使用 systemctl 命令：

```bash
systemctl start taos-explorer  # Linux
sc.exe start taos-explorer # Windows
```

相应地，用如下命令停止

```shell
systemctl stop taos-explorer  # Linux
sc.exe stop taos-explorer # Windows
```

## 问题排查

1. 当通过浏览器打开 taosExplorer 站点遇到“无法访问此网站”的错误信息时，请通过命令行登录 taosExplorer 所在机器，并使用命令 `systemctl status taos-explorer` 检查服务的状态，如果返回的状态是 `inactive`，请使用命令 `systemctl start taos-explorer` 启动服务。
2. 如果需要获取 taosExplorer 的详细日志，可通过命令 `journalctl -u taos-explorer`。
3. 当使用 Nginx 或其他工具进行转发时，注意进行 CORS 设置或在配置文件中使用 `cors = true`。

    这是一个 Nginx 配置文件 CORS 设置的例子：

    ```conf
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

4. 如果在使用 OAuth 2.0 单点登录功能时遇到问题，请检查配置文件中的相关参数是否正确，确保 `redirect_uri` 与在提供商端注册的回调地址一致，并检查网络连接是否正常。

## 注册登录

安装好，打开浏览器，默认访问 `http://ip:6060` 来访问 taos-explorer 服务。如果还没有注册过，则首先进入注册界面。输入手机号获取验证码，输入正确的验证码后，即可注册成功。

登录时，请使用数据库用户名和密码登录。首次使用，默认的用户名为 `root`，密码为 `taosdata`。登录成功后即可进入`数据浏览器`页面，你可以使用查看数据库、创建数据库、创建超级表/子表等管理功能。

其他功能页面，如 `数据写入-数据源` 等页面，为企业版特有功能，你可以点击查看和简单体验，并不能实际使用。

如果由于网络原因无法完成注册环节，则需要在有外网的环境注册完毕，然后把注册好的 `/etc/taos/explorer-register.cfg` 替换到内网环境。

3.3.7.1 版本后，可以使用环境变量 `EXPLORER_SKIP_REGISTER=true` 跳过注册环节，直接使用用户名登录。

在采用 systemd 的 Linux 系统中，你可以通过环境变量文件 `/etc/default/taos-explorer` 添加如下环境变量：

```shell
EXPLORER_SKIP_REGISTER=true
```

在 Windows 系统中，你可以通过系统环境变量设置界面添加该环境变量。

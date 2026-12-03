# TDGPT TLS/SSL 支持指南

本文档描述如何为 TDGPT 服务配置和使用 TLS/SSL 支持，支持开发环境和生产环境。

## 目录

1. [快速开始](#快速开始)
2. [开发环境配置](#开发环境配置)
3. [生产环境配置](#生产环境配置)
4. [配置方式](#配置方式)
5. [测试](#测试)
6. [故障排除](#故障排除)

---

## 快速开始

### 开发环境

1. **生成自签名证书**：

```bash
bash script/generate_dev_certs.sh
```

这会在 `tests/fixtures/certs/` 目录下生成 `server.crt` 和 `server.key`。

**注意**：开发用的自签名证书不会被提交到 git（已在 `.gitignore` 中排除）。每次克隆或拉取代码后，需要重新执行此命令生成本地证书。

2. **启动启用 TLS 的服务**：

```bash
python lib/app.py \
  --tls \
  --tls-cert tests/fixtures/certs/server.crt \
  --tls-key tests/fixtures/certs/server.key
```

3. **测试 HTTPS 连接**（忽略自签名证书警告）：

```bash
curl -k https://localhost:6035/status
```

---

## 开发环境配置

### 方法 1：命令行参数

```bash
python lib/app.py \
  --tls \
  --tls-cert /path/to/cert.pem \
  --tls-key /path/to/key.pem
```

**支持的参数**：
- `--tls` - 启用 TLS
- `--tls-cert <path>` - 证书文件路径（PEM 格式）
- `--tls-key <path>` - 私钥文件路径（PEM 格式）
- `--tls-ca <path>` - CA 证书文件（可选）

### 方法 2：配置文件

编辑 `cfg/taosanode.config.py` 中的 TLS 配置段（`TLS/SSL Configuration`）：

```python
# TLS 配置
tls_enabled = True
tls_cert_file = '/path/to/cert.pem'
tls_key_file = '/path/to/key.pem'
tls_ca_file = None  # 可选
```

然后启动应用：

```bash
python lib/app.py -c cfg/taosanode.config.py
```

或使用 Gunicorn：

```bash
python -m gunicorn -c cfg/taosanode.config.py lib.app:app
```

### 方法 3：环境变量

设置环境变量后启动应用：

```bash
export TDGPT_CONF=/path/to/tls_config.py
python lib/app.py
```

---

## 生产环境配置

### Linux 环境（使用 Gunicorn）

1. **获取 SSL 证书**（从 Let's Encrypt 或其他 CA）：

```bash
# 使用 Certbot（推荐）
sudo certbot certonly --standalone -d yourdomain.com

# 证书位置：
# - /etc/letsencrypt/live/yourdomain.com/fullchain.pem
# - /etc/letsencrypt/live/yourdomain.com/privkey.pem
```

2. **配置 TDGPT**（`cfg/taosanode.config.py`）：

```python
# TLS 配置
tls_enabled = True
tls_cert_file = '/etc/letsencrypt/live/yourdomain.com/fullchain.pem'
tls_key_file = '/etc/letsencrypt/live/yourdomain.com/privkey.pem'

# 确保 gunicorn 用户可以读取这些文件
# 通常通过符号链接或权限设置实现
```

gunicorn 只识别自己的 `certfile`、`keyfile`、`ca_certs` 和 `cert_reqs` 设置，不会读取 `tls_*` 参数。因此配置文件在 `tls_enabled = True` 时会把 `tls_cert_file` 和 `tls_key_file` 映射为 `certfile` 和 `keyfile`；同时配置了 `tls_ca_file` 时，还会映射为 `ca_certs` 并设置 `cert_reqs = ssl.CERT_REQUIRED`，即要求客户端证书。`tls_enabled = True` 但证书或私钥缺失时，服务会在启动时报错退出，而不会以明文 HTTP 启动。

升级安装后，请先将新的 `taosanode.config.py.new` 合并到 `/etc/taos/taosanode.config.py`，再重启服务；旧配置文件不包含这段映射，TLS 不会生效。

3. **启动服务**：

```bash
# 方式 1：直接使用 Gunicorn
python -m gunicorn -c cfg/taosanode.config.py lib.app:app

# 方式 2：通过系统服务
sudo systemctl restart taosanode
```

### Windows 环境（使用 Waitress + 反向代理）

Waitress 不支持直接 SSL/TLS，需要使用反向代理（如 nginx 或 IIS）。

1. **配置 Waitress 绑定本地端口**（`cfg/taosanode.config.py`）：

```python
bind = '127.0.0.1:6035'  # 仅监听本地
```

2. **配置 Nginx 反向代理**：

```nginx
server {
    listen 443 ssl http2;
    server_name yourdomain.com;
    
    # SSL 证书配置
    ssl_certificate /path/to/cert.pem;
    ssl_certificate_key /path/to/key.pem;
    ssl_protocols TLSv1.2 TLSv1.3;
    ssl_ciphers HIGH:!aNULL:!MD5;
    ssl_prefer_server_ciphers on;
    
    # 后端代理
    location / {
        proxy_pass http://127.0.0.1:6035;
        proxy_set_header Host $host;
        proxy_set_header X-Real-IP $remote_addr;
        proxy_set_header X-Forwarded-For $proxy_add_x_forwarded_for;
        proxy_set_header X-Forwarded-Proto https;
    }
}

# HTTP 重定向到 HTTPS
server {
    listen 80;
    server_name yourdomain.com;
    return 301 https://$server_name$request_uri;
}
```

3. **启动服务**：

```bash
# 启动 TDGPT（后台监听 127.0.0.1:6035）
python -m waitress --host=127.0.0.1 --port=6035 lib.app:app

# 启动 Nginx
sudo systemctl start nginx
```

---

## 配置方式

### 配置参数

所有 TLS 配置参数都可以通过以下方式设置：

| 参数 | 默认值 | 说明 |
|------|--------|------|
| `tls_enabled` | `False` | 是否启用 TLS |
| `tls_cert_file` | `None` | 服务器证书文件路径 |
| `tls_key_file` | `None` | 服务器私钥文件路径 |
| `tls_ca_file` | `None` | CA 证书文件路径（用于客户端验证，可选） |

### 优先级顺序

配置优先级从高到低：

1. 命令行参数（`--tls`, `--tls-cert`, 等）
2. 环境变量（`TDGPT_CONF` 指向的配置文件）
3. 配置文件（`cfg/taosanode.config.py`）
4. 默认值

### 示例配置文件

参见 `cfg/taosanode.config.py` 中的 `TLS/SSL Configuration` 段，其中包含完整的注释和示例。

---

## 测试

### 运行 TLS 测试套件

```bash
# 运行配置测试
pytest tests/tls_config_test.py -v

# 运行应用集成测试
pytest tests/tls_app_test.py -v

# 运行所有测试
pytest tests/tls_config_test.py tests/tls_app_test.py -v
```

### 手动测试

```bash
# 1. 生成证书
bash script/generate_dev_certs.sh

# 2. 启动服务
python lib/app.py \
  --tls \
  --tls-cert tests/fixtures/certs/server.crt \
  --tls-key tests/fixtures/certs/server.key

# 3. 测试 HTTPS 端点
curl -k https://localhost:6035/
curl -k https://localhost:6035/status
curl -k https://localhost:6035/list
curl -k https://localhost:6035/models

# 4. 验证响应
# 应该看到 200 状态码和 JSON 响应
```

---

## 故障排除

### 问题 1：证书文件不存在

**错误**：`FileNotFoundError: [Errno 2] No such file or directory: '/path/to/cert.pem'`

**解决**：
1. 检查证书文件路径是否正确
2. 运行 `bash script/generate_dev_certs.sh` 生成开发证书
3. 确保文件有读权限：`chmod 644 cert.pem`

### 问题 2：SSL 错误

**错误**：`ssl.SSLError: [SSL] PEM lib (_ssl.c:...)`

**解决**：
1. 证书格式无效 - 确保使用 PEM 格式
2. 证书和密钥不匹配 - 重新生成或使用正确的匹配对
3. 证书已过期 - 生成新证书

### 问题 3：权限错误

**错误**：`PermissionError: [Errno 13] Permission denied: '/etc/ssl/private/server.key'`

**解决**：
1. 确保运行 TDGPT 的用户可以读取证书文件
2. 设置正确的权限：
   ```bash
   sudo chmod 644 /path/to/cert.pem
   sudo chmod 600 /path/to/key.pem
   ```
3. 检查文件所有者是否正确

### 问题 4：端口被占用

**错误**：`OSError: [Errno 98] Address already in use`

**解决**：
1. 检查是否有其他进程在使用该端口：
   ```bash
   sudo lsof -i :6035
   ```
2. 杀死占用该端口的进程，或使用不同端口

### 问题 5：curl 自签名证书警告

**错误**：`curl: (60) SSL certificate problem: self signed certificate`

**解决**：
- 对于开发环境，使用 `-k` 或 `--insecure` 标志：
  ```bash
  curl -k https://localhost:6035/status
  ```
- 对于生产环境，应使用信任的 CA 证书

---

## 证书管理

### 自签名证书（开发用）

```bash
# 生成 365 天有效期的自签名证书
openssl req -x509 -newkey rsa:2048 \
  -keyout server.key \
  -out server.crt \
  -days 365 \
  -nodes \
  -subj "/CN=localhost"
```

### Let's Encrypt 证书（生产推荐）

```bash
# 安装 Certbot
sudo apt-get install certbot

# 获取证书
sudo certbot certonly --standalone -d yourdomain.com

# 自动续期（Certbot 默认配置）
sudo systemctl enable certbot.timer
sudo systemctl start certbot.timer
```

### 证书有效期检查

```bash
# 查看证书有效期
openssl x509 -in server.crt -text -noout

# 获取到期时间
openssl x509 -in server.crt -noout -enddate
```

---

## 性能考虑

- **开发环境**：使用 RSA 2048 位密钥足够
- **生产环境**：建议使用 RSA 4096 位或 ECDSA P-256
- **TLS 版本**：推荐使用 TLS 1.2 及以上
- **密码套件**：使用强密码套件（避免弱算法）

---

## 相关文件

| 文件 | 说明 |
|------|------|
| `lib/conf.py` | 配置管理，包含 TLS getter 方法 |
| `lib/app.py` | Flask 应用，包含 TLS 初始化 |
| `lib/util.py` | 命令行参数解析 |
| `cfg/taosanode.config.py` | TLS 配置段与示例 |
| `script/generate_dev_certs.sh` | 证书生成脚本 |
| `tests/tls_config_test.py` | TLS 配置单元测试 |
| `tests/tls_app_test.py` | TLS 应用集成测试 |

---

## 更多信息

- [Python ssl 模块文档](https://docs.python.org/3/library/ssl.html)
- [Gunicorn SSL 配置](https://docs.gunicorn.org/en/stable/settings.html#ssl-version)
- [Let's Encrypt](https://letsencrypt.org/)
- [OpenSSL 文档](https://www.openssl.org/docs/)

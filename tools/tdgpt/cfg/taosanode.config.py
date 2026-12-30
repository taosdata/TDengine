# Copyright (c) 2025 TAOS Data, Inc. <jhtao@taosdata.com>
#
# SPDX-License-Identifier: AGPL-3.0-or-later
#
# This program is free software: you can use, redistribute, and/or modify
# it under the terms of the GNU Affero General Public License, version 3
# or later ("AGPL"), as published by the Free Software Foundation.
#
# This program is distributed in the hope that it will be useful, but WITHOUT
# ANY WARRANTY; without even the implied warranty of MERCHANTABILITY or
# FITNESS FOR A PARTICULAR PURPOSE.
#
# You should have received a copy of the GNU Affero General Public License
# along with this program. If not, see <http://www.gnu.org/licenses/>.

import multiprocessing
import os as _os
import platform

# This file is loaded twice: gunicorn reads it with `-c`, and lib.app reads it through
# TDGPT_CONF. Sections are ordered by who consumes them, so a setting sits next to the
# others that share its lifetime and its reader.
#
#   1. platform and install paths   every consumer
#   2. HTTP server                  gunicorn, and waitress on Windows
#   3. application                  lib.conf / lib.app
#   4. service manager              script/taosanode_service.py
#   5. models                       TSFM services and their runtimes

# ==============================================================================
# 1. Platform and install paths
# ==============================================================================

on_windows = platform.system().lower() == "windows"
on_github_actions = bool(_os.environ.get("GITHUB_ACTIONS"))

# Auto-detect install directory from this config file's location:
# cfg/taosanode.config.py → parent dir is <install_dir>
_cfg_dir = _os.path.dirname(_os.path.abspath(__file__))

base_dir = _os.path.dirname(_cfg_dir) if (on_windows or on_github_actions) else '/usr/local/taos/taosanode/'
log_dir = _os.path.join(base_dir, 'log') if (on_windows or on_github_actions) else '/var/log/taos/taosanode/'
data_dir = _os.path.join(base_dir, 'data') if (on_windows or on_github_actions) else '/var/lib/taos/taosanode/'

# ==============================================================================
# 2. HTTP server — read by gunicorn with `-c`, and by waitress on Windows
# ==============================================================================

# --- listener and process model -----------------------------------------------
# list address and port
bind = '0.0.0.0:6035'

# Number of worker processes (typically recommended 2 * CPU cores + 1)
workers = 2

# Specify worker type, using default sync worker here.
# When threads > 1, gunicorn silently switches to 'gthread' (thread pool per worker).
# For IO-intensive applications, consider eventlet or gevent
worker_class = 'sync'

# --- admission control (lib.conf / lib.app read these, threads derives from them) ---
# Admission control is off by default. With request_limiter_enabled = False there is
# no queue and no 503, and the thread pool falls back to its pre-limiter size; overload
# then waits in gunicorn's own unbounded, invisible queue instead, so the service warns
# at startup. Set it to True to cap concurrency and queue analysis requests.
# TDGPT_REQUEST_LIMITER overrides this value in either direction, without editing this
# file.
request_limiter_enabled = False

# The override has to be resolved here too, not only in lib.conf: gunicorn evaluates this
# file when it starts, while lib.conf reads the environment long afterwards. A pool sized
# for the disabled switch stays below max_concurrent_requests, so the limiter could never
# block and every request would wait in gunicorn's own queue - the failure the thread
# budget below exists to remove.
# The word lists mirror lib.conf._REQUEST_LIMITER_*; gunicorn loads this file on its own,
# before lib is importable, so they cannot be shared.
_LIMITER_OFF_WORDS = frozenset({"off", "false", "0", "no", "disable", "disabled"})
_LIMITER_ON_WORDS = frozenset({"on", "true", "1", "yes", "enable", "enabled"})

_limiter_override = _os.environ.get("TDGPT_REQUEST_LIMITER", "").strip().lower()
if _limiter_override in _LIMITER_ON_WORDS:
    _request_limiter_enabled = True
elif _limiter_override in _LIMITER_OFF_WORDS:
    _request_limiter_enabled = False
elif _limiter_override:
    # Same message as lib.conf, so either startup path explains itself the same way.
    raise ValueError(f"TDGPT_REQUEST_LIMITER must be on or off, got: {_limiter_override!r}")
else:
    _request_limiter_enabled = request_limiter_enabled

max_concurrent_requests = 8

# Requests waiting for a slot. Each one holds a worker thread and its request
# payload, so this doubles as a memory bound.
max_queued_requests = 32

# A request may queue for queue_wait_ratio of its own timeout, at least queue_wait_min.
# taosd gives up after the request's timeout -- ANALY_DEFAULT_TIMEOUT (60s) unless the
# request sets ``timeout``, at most ANALY_MAX_TIMEOUT (1200s) -- and that budget covers
# queueing plus execution, so waiting much longer than this ratio leaves too little time
# to produce a result the caller still wants. The ceiling therefore follows the caller:
# ANALY_MAX_TIMEOUT * queue_wait_ratio, 1080s at 0.9. A caller that gives up does not
# cancel its queued request: the request is still admitted later and holds a concurrency
# slot until it finishes.
# A caller timeout at or below queue_wait_min never queues at all: the request runs on a
# free slot and is rejected (BUDGET_TOO_SMALL) only when every slot is busy.
# Keep ratio <= 1 - p90_seconds / caller_timeout: at 0.9 a default 60s caller queues
# at most 54s, leaving 6s to run.
queue_wait_ratio = 0.9
queue_wait_min = 5

# Timeout assumed for callers that set none, or set one outside 1..ANALY_MAX_TIMEOUT.
# Must match ANALY_DEFAULT_TIMEOUT in
# source/taos-community/include/common/tanalytics.h.
caller_default_timeout = 60

# Head-room kept beyond the concurrency cap and the queue, for the accept loop and for
# endpoints that hold a thread for their whole lifetime. lib.conf validates it at startup
# and lib.app compares the server pool against cap + queue + this value.
limit_reserve_threads = 2

# --- thread budget, derived from the limits above -----------------------------
# Number of threads per process. Must cover the concurrency cap and the queue above,
# so a queued request never waits in gunicorn's thread pool, outside the limiter.
# With workers=2, total concurrency across the service is workers * max_concurrent_requests,
# and total queued capacity is workers * max_queued_requests.
# Note: SSE streams (e.g., /api/v1/foundation-models/status/stream/all) hold a thread for
# their entire lifetime. Concurrent stream viewers consume the reserve; the formula assumes
# at most one SSE stream active. If multiple streams must be supported, raise threads further.
# The limits above live in this same file: gunicorn loads it with -c and lib.app reads it
# through TDGPT_CONF, so editing them also recomputes threads. lib.app reports an undersized
# pool at startup instead of trusting that the two files agree.
# When admission control is off, threads fall back to a CPU-based floor and give the queue
# threads back: one per 8 cores, at least two. While admission control is on that floor only
# takes effect above ~336 cores, where the pool would otherwise be larger than the limiter
# can ever fill.
_queue_threads = (
    max_concurrent_requests + max_queued_requests + limit_reserve_threads
    if _request_limiter_enabled
    else 2
)

threads = max(multiprocessing.cpu_count() // 8 + 1, _queue_threads)

# --- worker recycling and timeouts --------------------------------------------
# Maximum number of requests, worker will restart after reaching limit, helps release memory
max_requests = 1000

# Random jitter added to max_requests to avoid all workers restarting simultaneously
max_requests_jitter = 50

# Timeout settings
# Worker silence watchdog only: with threads > 1 gunicorn runs gthread workers, where
# this is not a per-request deadline. See graceful_timeout for worker restarts.
timeout = 1200

# keep-alive time
keepalive = 1200

# --- logs and process identity ------------------------------------------------
# Log Setting, only valid on Linux
accesslog = _os.path.join(log_dir, 'access.log')
errorlog = _os.path.join(log_dir, 'error.log')

# only valid on the Windows system.
waitresslog = _os.path.join(log_dir, 'taosanode-service.log')

# Set process name
proc_name = 'tdgpt_taosanode_app'

# set the pid file
pidfile = _os.path.join(base_dir, 'taosanode.pid')

# --- WSGI entry point ---------------------------------------------------------
# set the taosanoded basic python library directory
pythonpath = base_dir

# wsgi app name
wsgi_app = 'lib.app:app'

# Preload application before forking worker processes. This can improve startup time and save memory
preload_app = True

# --- waitress (Windows only) --------------------------------------------------
# Windows下waitress服务器配置（仅在Windows系统上使用）
# waitress serves from a single process while gunicorn runs `workers` of them, so this
# pool is the whole service's thread budget on Windows and one worker's on Linux.
# It reuses `threads` above, so both roles read the same number.
waitress_config = {
    'threads': threads,  # 工作线程数
    'channel_timeout': 1200,         # 通道超时（秒）
    'connection_limit': 1000,        # 最大连接数
    'cleanup_interval': 30,          # 清理间隔（秒）
    'log_socket_errors': True        # 记录socket错误
}

# ==============================================================================
# 3. Application — read by lib.conf / lib.app through TDGPT_CONF
# ==============================================================================

# virtual environment directory
virtualenv = _os.path.join(base_dir, 'venvs', 'venv') if (on_windows or on_github_actions) else '/var/lib/taos/taosanode/venv'

# [taosanode]
# The following configuration parameters are valid on both Windows and Linux system.
# default app log file
app_log = _os.path.join(log_dir, 'taosanode.app.log')

# model storage directory
model_dir = _os.path.join(base_dir, 'model') if (on_windows or on_github_actions) else _os.path.join(data_dir, 'model')

# User Python algorithms default to <data_dir>/custom; no separate setting is required.
# Uncomment only to override that location. Restart after code changes.
# custom_algo_dir = _os.path.join(data_dir, 'custom')

# dynamic load model directory, models in this directory will be loaded dynamically when the server is running,
# and can be added or removed at any time without restarting the server
dynamic_model_dir = _os.path.join(model_dir, 'dynamic')

img_dir = _os.path.join(base_dir, 'img', '') if (on_windows or on_github_actions) else _os.path.join(data_dir, 'img', '')

resource_dir = _os.path.join(data_dir, 'resource', '')

# default log level
log_level = 'DEBUG'

# draw the query results
draw_result = False

# ============================================================================
# TLS/SSL Configuration (Optional)
# ============================================================================
# Enable TLS/SSL for HTTPS support
# Set to True to enable HTTPS, False for HTTP-only (default: False)
tls_enabled = False

# TLS Certificate file path (PEM format)
# For development: use self-signed certificate from script/generate_dev_certs.sh
# For production: use certificate from trusted CA (e.g., Let's Encrypt)
# Examples:
#   - /etc/letsencrypt/live/yourdomain.com/fullchain.pem (Let's Encrypt)
#   - /etc/ssl/certs/server.crt (custom CA certificate)
#   - /path/to/cert.pem (development self-signed certificate)
# Leave as None to disable TLS
tls_cert_file = None

# TLS Private Key file path (PEM format)
# Must match the certificate file specified in tls_cert_file
# Examples:
#   - /etc/letsencrypt/live/yourdomain.com/privkey.pem (Let's Encrypt)
#   - /etc/ssl/private/server.key (custom CA private key)
#   - /path/to/key.pem (development self-signed private key)
# Leave as None to disable TLS
tls_key_file = None

# TLS CA Certificate file path (PEM format, optional)
# Use for client certificate verification (mTLS)
# Leave as None if not using client certificate authentication
# Example:
#   - /etc/ssl/certs/ca-bundle.crt
tls_ca_file = None

# gunicorn ignores the tls_* names above and only reads its own settings, so map them here.
# lib.app builds its own ssl_context from tls_* only when it is run directly (development).
# Fail at startup rather than silently serving plain HTTP when TLS is requested.
if tls_enabled:
    if not (tls_cert_file and tls_key_file):
        raise RuntimeError("tls_enabled is True but tls_cert_file/tls_key_file are not both set")
    certfile = tls_cert_file
    keyfile = tls_key_file
    if tls_ca_file:
        import ssl as _ssl
        ca_certs = tls_ca_file
        cert_reqs = _ssl.CERT_REQUIRED

# ============================================================================
# TLS/SSL Setup Examples
# ============================================================================
#
# Development Environment (Self-signed Certificate):
# 1. Generate self-signed certificates:
#    bash script/generate_dev_certs.sh
#
# 2. Update this config:
#    tls_enabled = True
#    tls_cert_file = '{}/tests/fixtures/certs/server.crt'.format(_os.path.dirname(_cfg_dir))
#    tls_key_file = '{}/tests/fixtures/certs/server.key'.format(_os.path.dirname(_cfg_dir))
#
#    Note: on Linux, base_dir points to /usr/local/taos/taosanode/ (installation directory),
#    not the source tree. The path above finds certificates in the source checkout.
#
# 3. Start the service:
#    python -m gunicorn -c cfg/taosanode.config.py lib.app:app
#
# Production Environment (Let's Encrypt or CA-signed Certificate):
# 1. Obtain certificate from Certificate Authority:
#    sudo certbot certonly --standalone -d yourdomain.com
#
# 2. Update this config:
#    tls_enabled = True
#    tls_cert_file = '/etc/letsencrypt/live/yourdomain.com/fullchain.pem'
#    tls_key_file = '/etc/letsencrypt/live/yourdomain.com/privkey.pem'
#
# 3. Ensure gunicorn user can read the certificate files:
#    sudo chown -R gunicorn:gunicorn /etc/letsencrypt/live/
#    sudo chmod 644 /etc/letsencrypt/live/yourdomain.com/fullchain.pem
#    sudo chmod 600 /etc/letsencrypt/live/yourdomain.com/privkey.pem
#
# 4. Start the service:
#    python -m gunicorn -c cfg/taosanode.config.py lib.app:app
#
# For testing HTTPS connection:
#    curl -k https://localhost:6035/status

# ==============================================================================
# 4. Service manager — read by script/taosanode_service.py
# ==============================================================================

# Lifecycle readiness deadlines in seconds
timeouts = {
    'service_startup': 180,
    'model_startup': 300,
    'shutdown': 30,
}

# ==============================================================================
# 5. Time-series foundation models and their runtimes
# ==============================================================================

# Dynamically installed TSFM models and their shared Python runtime.
tsfm_model_dir = _os.path.join(model_dir, 'tsfm')
model_venvs_dir = _os.path.join(base_dir, 'model_venvs') if (on_windows or on_github_actions) else _os.path.join(data_dir, 'model_venvs')
tsfm_venv = _os.path.join(model_venvs_dir, 'tsfm')

# tsfm execution time out
tsfm_resource_exec_timeout = 120

# timeout for outbound requests.post calls to tsfm inference services
tsfm_query_exec_timeout = 120

# Deadline (in seconds) for starting a tsfm model and waiting until it reports
# readiness. It is forwarded to `taosanodectl model start --timeout` and must be
# greater than the model readiness deadline (`timeouts['model_startup']`, default
# 180s), otherwise a slow-starting model could be treated as started too early.
tsfm_model_start_timeout = 300

# Model configuration - defines all available models
# Required models: tdtsfm, timemoe (must exist, error if missing)
# Optional models: moirai, chronos, timesfm, moment (skip if not found)
# Port and endpoint are the single source of truth for service URLs;
# conf.py auto-derives http://127.0.0.1:<port><endpoint> for each model.
models = {
    "tdtsfm": {
        "script": "tdtsfm_server.py",
        "default_model": None,
        "ip": "127.0.0.1",
        "port": 6061,
        "endpoint": "/tdtsfm",
        "algo_name": "tdtsfm_1",
        "required": True,  # Must exist
    },
    "timemoe": {
        "script": "timemoe_server.py",
        "default_model": "Maple728/TimeMoE-200M",
        "ip": "127.0.0.1",
        "port": 6062,
        "endpoint": "/ds_predict",
        "algo_name": "timemoe-fc",
        "required": True,  # Must exist
    },
    "moirai": {
        "script": "moirai_server.py",
        "default_model": "Salesforce/moirai-moe-1.0-R-small",
        "ip": "127.0.0.1",
        "port": 6064,
        "endpoint": "/ds_predict",
        "required": False,  # Optional
    },
    "chronos": {
        "script": "chronos_server.py",
        "default_model": "amazon/chronos-bolt-base",
        "ip": "127.0.0.1",
        "port": 6063,
        "endpoint": "/ds_predict",
        "required": False,  # Optional
    },
    "timesfm": {
        "script": "timesfm_server.py",
        "default_model": "google/timesfm-2.5-200m-pytorch",
        "ip": "127.0.0.1",
        "port": 6065,
        "endpoint": "/ds_predict",
        "required": False,  # Optional
    },
    "moment": {
        "script": "moment_server.py",
        "default_model": "AutonLab/MOMENT-1-base",
        "ip": "127.0.0.1",
        "port": 6066,
        "endpoint": "/imputation",
        "required": False,  # Optional
    },
}

timesfm_venv = virtualenv
moirai_venv = virtualenv
chronos_venv = virtualenv
momentfm_venv = virtualenv


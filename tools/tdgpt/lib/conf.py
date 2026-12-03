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

"""configuration model definition"""

import importlib.util
import logging
import os.path
import platform
from pathlib import Path
from typing import Optional

from lib.custom_algorithms import custom_directory
from lib.util import to_float, to_int

os.environ.setdefault("KERAS_BACKEND", "torch")
try:
    import torch
except Exception:  # pragma: no cover
    torch = None

try:
    import keras
except Exception:  # pragma: no cover
    keras = None


# Fallbacks for installations whose config file predates the request-limiter
# settings. An upgrade keeps the existing taosanode.config.py, so these must match
# cfg/taosanode.config.py: otherwise an upgraded install and a fresh one admit a
# different number of requests. tests/request_limiter_threads_test.py pins that.
DEFAULT_REQUEST_LIMITER_ENABLED = False
DEFAULT_MAX_CONCURRENT_REQUESTS = 8
DEFAULT_MAX_QUEUED_REQUESTS = 32
DEFAULT_QUEUE_WAIT_RATIO = 0.9
DEFAULT_QUEUE_WAIT_MIN = 5.0
DEFAULT_QUEUE_WAIT_MAX = 300.0
DEFAULT_CALLER_TIMEOUT = 60

# Head-room the shipped config keeps beyond the concurrency cap and the queue, for the
# accept loop and for endpoints that hold a thread for their whole lifetime.
DEFAULT_LIMIT_RESERVE_THREADS = 2

# Mirrors ANALY_MAX_TIMEOUT in source/taos-community/include/common/tanalytics.h:
# the largest per-request timeout taosd accepts, and therefore the largest caller
# tolerance this service can be asked to honour.
ANALY_MAX_TIMEOUT = 1200

# TDGPT_REQUEST_LIMITER turns admission control off without editing the config file,
# which is the fastest way out when a bad limit value should not be able to block the
# service from starting.
_REQUEST_LIMITER_OFF_VALUES = frozenset({"off", "false", "0", "no", "disable", "disabled"})
_REQUEST_LIMITER_ON_VALUES = frozenset({"on", "true", "1", "yes", "enable", "enabled"})


class Configure:
    """configuration class (singleton)"""

    _instance = None
    _lock = __import__("threading").Lock()

    def __new__(cls, conf_path: str | None = None):
        with cls._lock:
            if cls._instance is None:
                instance = super().__new__(cls)
                instance._conf = instance._get_default_conf()
                instance.custom_algo_explicit = False
                env_resource_base_url = os.environ.get("TDGPT_RESOURCE_BASE_URL", "").strip()
                if env_resource_base_url:
                    instance._conf["resource_base_url"] = env_resource_base_url
                instance.path = None

                if conf_path is not None and os.path.exists(conf_path):
                    instance.path = conf_path
                else:
                    instance.path = instance._conf["conf_path"]
                    if conf_path is not None:
                        print(
                            f"Input configuration file not available. Use default config file: {instance.path}"
                        )

                if os.path.exists(instance.path):
                    instance.reload()
                else:
                    print(
                        f"Configuration file {instance.path} is not available, start by using minimum config variables"
                    )

                cls._instance = instance
        return cls._instance

    @classmethod
    def init(cls, conf_path: str | None = None) -> "Configure":
        """Initialize the singleton with an explicit config path. Must be called before get_instance()."""
        with cls._lock:
            cls._instance = None
        return cls(conf_path)

    @classmethod
    def get_instance(cls) -> "Configure":
        """Return the singleton instance, creating it with defaults if not yet initialized."""
        if cls._instance is None:
            cls()
        return cls._instance


    def _get_default_conf_impl(self, base_path: str):
        return {
            "log_dir": os.path.join(base_path, "log"),
            "log_file": "taosanode.app.log",
            "model_dir": os.path.join(base_path, "model"),
            "dynamic_model_dir": os.path.join(base_path, "model", "dynamic"),
            "img_dir": os.path.join(base_path, "img"),
            "resource_dir": os.path.join(base_path, "data", "resource"),
            "data_dir": os.path.join(base_path, "data"),
            "install_dir": base_path,
            "conf_path": os.path.join(base_path, "cfg", "taosanode.config.py"),
            "log_level": logging.DEBUG,
            "draw_result": False,
            "host": "0.0.0.0",
            "port": 6035,
            "resource_base_url": "https://downloads.taosdata.com",
            "tsfm_resource_exec_timeout": 120,
            "tsfm_query_exec_timeout": 120,
            "tsfm_model_start_timeout": 300,
            "tls_enabled": False,
            "tls_cert_file": None,
            "tls_key_file": None,
            "tls_ca_file": None,
        }

    def _get_default_conf_linux(self):
        return {
            "log_dir": "/var/log/taos/taosanode/",
            "log_file": "taosanode.app.log",
            "model_dir": "/usr/local/taos/taosanode/model/",
            "dynamic_model_dir": "/usr/local/taos/taosanode/model/dynamic/",
            "img_dir": "/usr/local/taos/taosanode/img/",
            "resource_dir": "/var/lib/taos/taosanode/resource",
            "data_dir": "/var/lib/taos/taosanode",
            "install_dir": "/usr/local/taos/taosanode",
            "resource_base_url": "https://downloads.taosdata.com",
            "conf_path": "/etc/taos/taosanode.config.py",
            "log_level": logging.DEBUG,
            "draw_result": False,
            "host": "0.0.0.0",
            "port": 6035,
            "tsfm_resource_exec_timeout": 120,
            "tsfm_query_exec_timeout": 120,
            "tsfm_model_start_timeout": 300,
            "tls_enabled": False,
            "tls_cert_file": None,
            "tls_key_file": None,
            "tls_ca_file": None,
        }

    def _get_default_conf(self) -> dict:
        package_dir = Path(__file__).resolve().parent

        if platform.system().lower() == "windows":
            if package_dir.name == "lib":
                base_path = str(package_dir.parent).replace("\\", "/")
            elif package_dir.name == "taosanalytics" and package_dir.parent.name == "lib":
                base_path = str(package_dir.parent.parent).replace("\\", "/")
            else:
                # default installation directory in windows
                base_path = "c:/TDengine/taosanode"

            default = self._get_default_conf_impl(base_path)
        else:
            if os.environ.get("GITHUB_ACTIONS") and package_dir.name == "taosanalytics":
                base_path = str(package_dir.parent).replace("\\", "/")
                default = self._get_default_conf_impl(base_path)
            else:
                default = self._get_default_conf_linux()

        return default

    def get_log_path(self) -> str:
        """return log file full path"""
        return os.path.join(str(self._conf["log_dir"]), str(self._conf["log_file"]))

    def get_log_dir(self) -> str:
        return self._conf["log_dir"]

    def get_log_level(self):
        """return the log level specified by configuration file"""
        return self._conf["log_level"]

    def get_model_directory(self):
        """return model directory"""
        return os.environ.get("TDGPT_MODEL_DIR", self._conf["model_dir"])

    def get_custom_algo_directory(self):
        """Return the persistent Python plugin directory (environment overrides config)."""
        defaults = self._get_default_conf()
        return str(custom_directory(
            self._conf, os.path.join(defaults["data_dir"], "custom"),
            self._conf.get("base_dir", defaults["install_dir"]),
        ))

    def get_dynamic_model_directory(self):
        """return dynamic model directory, which is a subdirectory under model directory"""
        return os.path.join(self._conf["dynamic_model_dir"])

    def get_tsfm_service(self, service_name):
        return self._conf.get(service_name, None)

    def get_draw_result_option(self):
        """get the option for draw results or not"""
        return self._conf["draw_result"]

    def get_tsfm_exec_timeout(self) -> int:
        return int(self._conf.get("tsfm_query_exec_timeout", 120))

    def _get_int_setting(self, name: str, default: int) -> int:
        val = self._conf.get(name, default)
        return to_int(val, name, "an integer")

    def get_max_concurrent_requests(self) -> int:
        return self._get_int_setting("max_concurrent_requests", DEFAULT_MAX_CONCURRENT_REQUESTS)

    def get_max_queued_requests(self) -> int:
        return self._get_int_setting("max_queued_requests", DEFAULT_MAX_QUEUED_REQUESTS)

    def get_request_limiter_enabled(self) -> bool:
        """Return whether analysis requests are subject to admission control.

        ``TDGPT_REQUEST_LIMITER`` wins over the config file so the feature can be
        switched off without touching a file that may itself be the problem.
        """
        override = os.environ.get("TDGPT_REQUEST_LIMITER", "").strip().lower()
        if override:
            if override in _REQUEST_LIMITER_OFF_VALUES:
                return False
            if override in _REQUEST_LIMITER_ON_VALUES:
                return True
            raise ValueError(f"TDGPT_REQUEST_LIMITER must be on or off, got: {override!r}")

        value = self._conf.get("request_limiter_enabled", DEFAULT_REQUEST_LIMITER_ENABLED)
        if not isinstance(value, bool):
            raise ValueError(f"request_limiter_enabled must be a bool, got: {value!r}")
        return value

    def get_queue_wait_ratio(self) -> float:
        val = self._conf.get("queue_wait_ratio", DEFAULT_QUEUE_WAIT_RATIO)
        return to_float(val, "queue_wait_ratio")

    def get_queue_wait_min(self) -> float:
        val = self._conf.get("queue_wait_min", DEFAULT_QUEUE_WAIT_MIN)
        return to_float(val, "queue_wait_min")

    def get_queue_wait_max(self) -> float:
        val = self._conf.get("queue_wait_max", DEFAULT_QUEUE_WAIT_MAX)
        return to_float(val, "queue_wait_max")

    def get_caller_default_timeout(self) -> int:
        return self._get_int_setting("caller_default_timeout", DEFAULT_CALLER_TIMEOUT)

    def get_limit_reserve_threads(self) -> int:
        return self._get_int_setting("limit_reserve_threads", DEFAULT_LIMIT_RESERVE_THREADS)

    def get_legacy_queue_wait_timeout(self) -> float | None:
        """Return the deprecated ``queue_wait_timeout`` value, or None when unset.

        It used to be the waiting limit itself. A request's budget is now derived
        from its own tolerance, so an existing value is kept as an upper bound to
        honour the operator's original intent instead of silently widening it.
        """
        if "queue_wait_timeout" not in self._conf:
            return None
        return to_float(self._conf["queue_wait_timeout"], "queue_wait_timeout")

    def validate_request_limiter_settings(self) -> None:
        """Reject nonsense limits before the first request, not on the first burst.

        Only called when admission control is enabled: a disabled limiter must not
        keep the service from starting over values that no longer do anything.
        """
        if self.get_max_concurrent_requests() < 1:
            raise ValueError("max_concurrent_requests must be at least 1")
        if self.get_max_queued_requests() < 0:
            raise ValueError("max_queued_requests must not be negative")

        ratio = self.get_queue_wait_ratio()
        if not 0 < ratio < 1:
            raise ValueError(f"queue_wait_ratio must be between 0 and 1, got: {ratio}")

        wait_min = self.get_queue_wait_min()
        wait_max = self.get_queue_wait_max()
        if not 0 <= wait_min <= wait_max <= ANALY_MAX_TIMEOUT:
            raise ValueError(
                "expected 0 <= queue_wait_min <= queue_wait_max <= "
                f"{ANALY_MAX_TIMEOUT}, got: {wait_min} and {wait_max}"
            )

        caller_timeout = self.get_caller_default_timeout()
        if not 1 <= caller_timeout <= ANALY_MAX_TIMEOUT:
            raise ValueError(
                f"caller_default_timeout must be between 1 and {ANALY_MAX_TIMEOUT}, got: {caller_timeout}"
            )

        reserve = self.get_limit_reserve_threads()
        if reserve < 1:
            raise ValueError(f"limit_reserve_threads must be at least 1, got: {reserve}")

    def get_inert_request_limiter_settings(self) -> dict:
        """Raw request-limiter values, reported but never validated while disabled."""
        keys = (
            "max_concurrent_requests",
            "max_queued_requests",
            "queue_wait_ratio",
            "queue_wait_min",
            "queue_wait_max",
            "caller_default_timeout",
            "limit_reserve_threads",
            "queue_wait_timeout",
        )
        return {key: self._conf[key] for key in keys if key in self._conf}

    def get_server_threads(self) -> int | None:
        """Return the HTTP server thread-pool size declared by the config file.

        gunicorn reads the module-level ``threads``; waitress reads
        ``waitress_config['threads']``. Both are evaluated inside the config file
        from its own ``max_concurrent_requests`` and ``max_queued_requests``, so a
        change to those values in that file recomputes the pool as well. Returns
        ``None`` when the file declares no pool size, which keeps a bare config
        working.
        """
        if platform.system().lower() == "windows":
            waitress_conf = self._conf.get("waitress_config")
            value = waitress_conf.get("threads") if isinstance(waitress_conf, dict) else None
        else:
            value = self._conf.get("threads")

        if value is None:
            return None
        return to_int(value, "threads", "an integer")

    def get_server_bind(self) -> tuple:
        """return (host, port) for the HTTP server"""
        return self._conf["host"], self._conf["port"]

    def get_img_dir(self) -> str:
        return self._conf["img_dir"]

    def get_tls_enabled(self) -> bool:
        return self._conf.get('tls_enabled', False)

    def get_tls_cert_file(self) -> Optional[str]:
        return self._conf.get('tls_cert_file')

    def get_tls_key_file(self) -> Optional[str]:
        return self._conf.get('tls_key_file')

    def get_tls_ca_file(self) -> Optional[str]:
        return self._conf.get('tls_ca_file')

    def get_tls_config(self) -> dict:
        return {
            'enabled': self._conf.get('tls_enabled', False),
            'cert_file': self._conf.get('tls_cert_file'),
            'key_file': self._conf.get('tls_key_file'),
            'ca_file': self._conf.get('tls_ca_file'),
        }

    def override_tls(
        self,
        enabled: Optional[bool] = None,
        cert_file: Optional[str] = None,
        key_file: Optional[str] = None,
        ca_file: Optional[str] = None,
    ):
        """Override TLS settings with command line values.

        ``None`` means the option was not given on the command line, so the value
        loaded from the config file is kept.
        """
        if enabled is not None:
            self._conf['tls_enabled'] = bool(enabled)
        if cert_file is not None:
            self._conf['tls_cert_file'] = cert_file
        if key_file is not None:
            self._conf['tls_key_file'] = key_file
        if ca_file is not None:
            self._conf['tls_ca_file'] = ca_file

    def reload(self):
        """load the info from config file"""
        spec = importlib.util.spec_from_file_location("gunicorn_config", self.path)
        config_module = importlib.util.module_from_spec(spec)
        spec.loader.exec_module(config_module)

        conf_vars = {}
        for key in dir(config_module):
            if not key.startswith("__"):
                value = getattr(config_module, key)
                if not callable(value):  # exclude the Python functions
                    conf_vars[key] = value

        if "app_log" in conf_vars:
            self._conf["log_dir"] = os.path.dirname(conf_vars["app_log"])
            self._conf["log_file"] = os.path.basename(conf_vars["app_log"])
            conf_vars.pop("app_log")

        if "log_level" in conf_vars:
            log_flag = {
                "DEBUG": logging.DEBUG,
                "INFO": logging.INFO,
                "CRITICAL": logging.CRITICAL,
                "ERROR": logging.ERROR,
                "WARN": logging.WARNING,
            }

            log_level = conf_vars["log_level"].upper()
            if log_level in log_flag:
                self._conf["log_level"] = log_flag[log_level]

            conf_vars.pop("log_level")

        if "model_dir" in conf_vars:
            self._conf["model_dir"] = conf_vars["model_dir"]
            conf_vars.pop("model_dir")

        if "draw_result" in conf_vars:
            self._conf["draw_result"] = conf_vars["draw_result"]
            conf_vars.pop("draw_result")

        if "bind" in conf_vars:
            host, _, port = conf_vars["bind"].partition(":")
            if host:
                self._conf["host"] = host
            if port.isdigit():
                self._conf["port"] = int(port)
            conf_vars.pop("bind")

        tls_params = ['tls_enabled', 'tls_cert_file', 'tls_key_file', 'tls_ca_file']
        for param in tls_params:
            if param in conf_vars:
                self._conf[param] = conf_vars[param]
                conf_vars.pop(param)

        self.custom_algo_explicit = "custom_algo_dir" in conf_vars
        self._conf.update(conf_vars)

        # Container/deployment configuration must override stale persisted URLs.
        env_resource_base_url = os.environ.get("TDGPT_RESOURCE_BASE_URL", "").strip()
        if env_resource_base_url:
            self._conf["resource_base_url"] = env_resource_base_url

        # Auto-derive model service URLs from models configuration.
        # This makes models[x]["port"] + models[x]["endpoint"] the single
        # source of truth; no need to maintain separate URL constants.
        models = self._conf.get("models")
        if models:
            for model_name, model_cfg in models.items():
                port = model_cfg.get("port")
                endpoint = model_cfg.get("endpoint", "/ds_predict")
                ip = model_cfg.get("ip", "127.0.0.1")
                if port:
                    # Use algo_name as config key if specified (for SQL-visible names
                    # like tdtsfm_1, timemoe-fc), otherwise use the model key.
                    conf_key = model_cfg.get("algo_name", model_name)
                    self._conf[conf_key] = f"http://{ip}:{port}{endpoint}"

#!/usr/bin/env python3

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

"""
TDgpt Taosanode Unified Service Manager
Cross-platform service management for Linux and Windows

Usage:
    python taosanode_service.py [command] [options]

Commands:
    start               Start taosanode main service
    stop                Stop taosanode main service
    status              Show service status
    model-start [name]  Start model service (name: tdtsfm, timemoe, moirai, chronos, timesfm, moment, all)
    model-stop [name]   Stop model service
    model-status        Show model service status
    install             Install as system service (Windows: winsw, Linux: systemd)
    uninstall           Uninstall system service

Examples:
    python taosanode_service.py start
    python taosanode_service.py model-start tdtsfm
    python taosanode_service.py model-start all
    python taosanode_service.py model-stop all
"""

import argparse
import ast
import errno
import json
import logging
import os
import platform
import re
import signal
import socket
import subprocess
import sys
import time
import urllib.error
import urllib.request
from logging.handlers import RotatingFileHandler
from pathlib import Path
from typing import Dict, List, Optional

from resource_manager import (
    DynamicResourceManager,
    ResourceBusyError,
    ResourceImportError,
    lifecycle_lock,
)
from resource_manifest import (
    SHARED_RUNTIME_NAME,
    validate_tsfm_model,
    validate_tsfm_runtime,
)

# Exit codes the REST layer switches on (see _CLI_EXIT_* in
# lib/tsfm/mgmt/foundation_model.py -- the two modules are separate deployment
# units and cannot import each other).
#
#   0   success
#   75  transient: another resource operation holds the lifecycle lock, or the
#       manager lock is taken -- the operation should be retried later
#   3   permanent refusal: unsafe target, missing package, running workers, ...
#   1   any other failure
EXIT_TEMPFAIL = 75
EXIT_CONFLICT = 3

# Platform detection
IS_WINDOWS = platform.system().lower() == "windows"
IS_LINUX = platform.system().lower() == "linux"

def _resource_error_exit_code(exc: ResourceImportError) -> int:
    """Map a resource error to the exit code the REST layer acts on."""
    return EXIT_TEMPFAIL if isinstance(exc, ResourceBusyError) else EXIT_CONFLICT

# Default paths - will be overridden by config
# Auto-detect install dir from script location: <install_dir>/bin/taosanode_service.py
_script_dir = os.path.dirname(os.path.abspath(__file__))
_script_parent = os.path.dirname(_script_dir)
if IS_WINDOWS:
    # Script is in <install_dir>\bin\ when installed via Inno Setup
    DEFAULT_INSTALL_DIR = _script_parent if os.path.basename(_script_dir).lower() == "bin" else r"C:\TDengine\taosanode"
else:
    DEFAULT_INSTALL_DIR = _script_parent if os.path.basename(_script_dir) == "bin" else "/usr/local/taos/taosanode"
DEFAULT_DATA_DIR = os.path.join(DEFAULT_INSTALL_DIR, "data") if IS_WINDOWS else "/var/lib/taos/taosanode"
DEFAULT_LOG_DIR = os.path.join(DEFAULT_INSTALL_DIR, "log") if IS_WINDOWS else "/var/log/taos/taosanode"
SERVICE_LOG_FILE = os.path.join(DEFAULT_LOG_DIR, "taosanode-service.log")
WINSW_EXE_NAME = "taosanode-winsw.exe"
_redirect_stream = None
DEFAULT_MODEL_ORDER = ["tdtsfm", "timemoe", "moirai", "chronos", "timesfm", "moment"]
DEFAULT_TIMEOUTS = {
    "service_startup": 180,
    "model_startup": 300,
    "shutdown": 30,
}
TCP_CONNECT_TIMEOUT = 1


def _preferred_venv_path(install_dir: str, name: str) -> str:
    if IS_WINDOWS:
        return os.path.join(install_dir, "venvs", name)
    return os.path.join(DEFAULT_DATA_DIR, name)


def _legacy_venv_path(install_dir: str, name: str) -> str:
    return os.path.join(install_dir, name)


def _resolve_venv_path(preferred_path: str, legacy_path: Optional[str] = None) -> str:
    if preferred_path and os.path.exists(preferred_path):
        return preferred_path
    if legacy_path and os.path.exists(legacy_path):
        return legacy_path
    return preferred_path


def _default_model_dir(install_dir: str, data_dir: str) -> str:
    if IS_WINDOWS:
        return os.path.join(install_dir, "model")
    return os.path.join(data_dir, "model")


def _ensure_directory(path: str) -> None:
    if os.path.isdir(path):
        return
    if os.path.lexists(path):
        raise NotADirectoryError(errno.ENOTDIR, f"Path exists and is not a directory: {path}", path)
    os.makedirs(path, exist_ok=True)


def _read_log_tail(path: str, max_bytes: int = 32768) -> str:
    try:
        with open(path, "rb") as fh:
            fh.seek(0, os.SEEK_END)
            size = fh.tell()
            fh.seek(max(0, size - max_bytes), os.SEEK_SET)
            chunk = fh.read()
    except OSError:
        return ""
    return chunk.decode("utf-8", errors="replace")


def _ensure_directory_with_fallback(
    primary_path: str,
    fallback_path: Optional[str] = None,
    logger: Optional[logging.Logger] = None,
    label: str = "directory",
) -> str:
    candidates = [primary_path]
    if fallback_path and os.path.abspath(fallback_path) != os.path.abspath(primary_path):
        candidates.append(fallback_path)

    last_error: Optional[OSError] = None
    for index, candidate in enumerate(candidates):
        try:
            _ensure_directory(candidate)
            if index > 0 and logger is not None:
                logger.warning(f"Falling back to {label}: {candidate}")
            return candidate
        except OSError as exc:
            last_error = exc
            if logger is not None:
                logger.warning(f"Unable to use {label} {candidate}: {exc}")

    if last_error is not None:
        raise last_error
    raise OSError(f"Unable to prepare {label}: {primary_path}")

# PID file paths
PID_FILE = os.path.join(DEFAULT_INSTALL_DIR, "taosanode.pid")
MODEL_PID_DIR = os.path.join(DEFAULT_DATA_DIR, "pids")

# Model configurations - will be loaded from config file
MODELS = {}

# Global logger instance
_logger = None


def get_windows_friendly_log_encoding(log_file: str) -> str:
    """Use UTF-8 with BOM for new Windows log files so common editors detect Unicode correctly."""
    if platform.system().lower() != "windows":
        return "utf-8"
    try:
        if os.path.exists(log_file) and os.path.getsize(log_file) > 0:
            return "utf-8"
    except OSError:
        pass
    return "utf-8-sig"


# Log levels accepted by --log-level. An explicit table is used instead of
# logging.getLevelName() so a typo fails fast rather than becoming a pseudo-level.
_LOG_LEVEL_NAMES = {
    "critical": logging.CRITICAL,
    "error": logging.ERROR,
    "warning": logging.WARNING,
    "warn": logging.WARNING,
    "info": logging.INFO,
    "debug": logging.DEBUG,
}

# Level applied to every logger and handler this module creates. Handlers copy the
# level when they are constructed, so it must be set before the first setup_logger().
_log_level = logging.INFO


def _resolve_log_level(value: str) -> int:
    """Translate a --log-level value into a logging level."""
    name = str(value).strip().lower()
    if name in _LOG_LEVEL_NAMES:
        return _LOG_LEVEL_NAMES[name]
    try:
        return int(name)
    except ValueError:
        raise argparse.ArgumentTypeError(
            f"invalid log level {value!r}; expected one of "
            f"{', '.join(sorted(_LOG_LEVEL_NAMES))} or a numeric level"
        ) from None


def _set_log_level(level: int) -> None:
    """Set the level used by loggers created after this call."""
    global _log_level
    _log_level = level


# Library modules that publish only a module-level logger and deliberately leave
# handler setup to whichever entry point is running. Without this they would
# reach stderr (via logging's lastResort handler) and gunicorn's error.log, but
# never the taosanode service log written by this module.
_SHARED_LOG_LIBRARIES = ("resource_manifest",)


def _share_handlers_with_library_loggers(handlers: List[logging.Handler], level: int) -> None:
    """Attach the service handlers to library loggers that have none of their own.

    The same handler instances are reused on purpose: two RotatingFileHandlers
    pointing at one file would each rotate it independently and duplicate lines.
    """
    for library_name in _SHARED_LOG_LIBRARIES:
        library_logger = logging.getLogger(library_name)
        if library_logger.handlers:
            continue
        library_logger.setLevel(level)
        for handler in handlers:
            library_logger.addHandler(handler)


def setup_logger(name: str, log_file: str, level: Optional[int] = None) -> logging.Logger:
    """Create and configure a logger instance

    Args:
        name: Logger name (used to distinguish log sources)
        log_file: Log file path
        level: Log level; defaults to the level selected by --log-level

    Returns:
        Configured logger instance
    """
    if level is None:
        level = _log_level

    logger = logging.getLogger(name)

    # Avoid adding duplicate handlers
    if logger.handlers:
        return logger

    logger.setLevel(level)

    handlers: List[logging.Handler] = []

    # Prefer file logging, but do not fail if the default install path is not writable.
    log_dir = os.path.dirname(log_file)
    try:
        if log_dir:
            os.makedirs(log_dir, exist_ok=True)

        file_handler = RotatingFileHandler(
            log_file,
            maxBytes=10*1024*1024,  # 10MB
            backupCount=5,
            encoding=get_windows_friendly_log_encoding(log_file),
            errors="replace",
        )
        file_handler.setLevel(level)
        file_formatter = logging.Formatter(
            '%(asctime)s - %(name)s - %(levelname)s - %(message)s',
            datefmt='%Y-%m-%d %H:%M:%S'
        )
        file_handler.setFormatter(file_formatter)
        handlers.append(file_handler)
    except OSError:
        pass

    if os.environ.get("TAOSANODE_DISABLE_CONSOLE_LOG") != "1":
        console_handler = logging.StreamHandler()
        console_handler.setLevel(level)
        console_formatter = logging.Formatter('%(levelname)s: %(message)s')
        console_handler.setFormatter(console_formatter)
        handlers.append(console_handler)

    if not handlers:
        # Nothing to log to: leave library loggers untouched so their records
        # still surface on stderr through logging's lastResort handler.
        logger.addHandler(logging.NullHandler())
        return logger

    for handler in handlers:
        logger.addHandler(handler)

    _share_handlers_with_library_loggers(handlers, level)

    return logger


def redirect_stdio_if_needed():
    """Redirect stdout/stderr to a file when running under WinSW."""
    global _redirect_stream
    target = os.environ.get("TAOSANODE_REDIRECT_STDIO", "").strip()
    if not target or _redirect_stream is not None:
        return

    os.makedirs(os.path.dirname(target), exist_ok=True)
    _redirect_stream = open(
        target,
        "a",
        encoding=get_windows_friendly_log_encoding(target),
        errors="replace",
        buffering=1,
    )
    sys.stdout = _redirect_stream
    sys.stderr = _redirect_stream


def get_logger(name: str = "taosanode_service") -> logging.Logger:
    """Get global logger instance"""
    global _logger
    if _logger is None:
        log_file = SERVICE_LOG_FILE
        _logger = setup_logger(name, log_file)
    return _logger


def _prepend_pythonpath(env: Dict[str, str], install_dir: str) -> None:
    pythonpath = env.get("PYTHONPATH", "")
    if not pythonpath:
        env["PYTHONPATH"] = install_dir
    elif pythonpath.partition(os.pathsep)[0] != install_dir:
        env["PYTHONPATH"] = install_dir + os.pathsep + pythonpath


class Config:
    """Configuration manager"""

    def __init__(self, config_path: Optional[str] = None):
        self.install_dir = DEFAULT_INSTALL_DIR
        self.data_dir = DEFAULT_DATA_DIR
        self.log_dir = DEFAULT_LOG_DIR
        self.cfg_dir = os.path.join(self.install_dir, "cfg")

        # All management loggers write to the same service log.
        self.logger = setup_logger(
            'Config',
            SERVICE_LOG_FILE
        )

        # Try to load from taosanode.config.py
        self._load_config(config_path)

    def _load_config(self, config_path: Optional[str] = None):
        """从 taosanode.config.py 加载配置"""
        if config_path is None:
            config_path = os.path.join(self.cfg_dir, "taosanode.config.py")

        self.config_path = os.path.abspath(config_path)
        self.cfg_dir = os.path.dirname(self.config_path)
        config_path = self.config_path

        # Set attribute defaults so they always exist even if config file is missing
        self.pid_file = PID_FILE
        self.app_log = os.path.join(self.log_dir, "taosanode.app.log")
        self.model_dir = _default_model_dir(self.install_dir, self.data_dir)
        self.tsfm_model_dir = os.path.join(self.model_dir, "tsfm")
        self.model_venvs_dir = os.path.join(self.data_dir, "model_venvs")
        self.tsfm_venv = os.path.join(self.model_venvs_dir, "tsfm")
        self.resource_dir = os.path.join(self.data_dir, "resource")
        self.python_runtime_dir = None
        self.resource_base_url = os.environ.get(
            "TDGPT_RESOURCE_BASE_URL", "https://downloads.taosdata.com"
        )
        self.venv_dir = _preferred_venv_path(self.install_dir, "venv")
        self.bind = "0.0.0.0:6035"
        self.workers = 2
        self.timeouts = DEFAULT_TIMEOUTS.copy()
        self.timesfm_venv = self.venv_dir
        self.moirai_venv = self.venv_dir
        self.chronos_venv = self.venv_dir
        self.moment_venv = self.venv_dir
        self.models = self._get_default_models()
        self.enabled_models = None

        if not os.path.exists(config_path):
            self.logger.warning(f"Config file not found: {config_path}")
            return

        try:
            # Add cfg dir to path for import
            sys.path.insert(0, self.cfg_dir)

            # Import config module
            import importlib.util
            spec = importlib.util.spec_from_file_location("taosanode_config", config_path)
            config_module = importlib.util.module_from_spec(spec)
            spec.loader.exec_module(config_module)

            # Extract paths from config
            if hasattr(config_module, 'pidfile'):
                self.pid_file = config_module.pidfile
            else:
                self.pid_file = PID_FILE

            if hasattr(config_module, 'app_log'):
                self.app_log = config_module.app_log
            else:
                self.app_log = os.path.join(self.log_dir, "taosanode.app.log")

            if hasattr(config_module, 'model_dir'):
                self.model_dir = config_module.model_dir
            else:
                self.model_dir = _default_model_dir(self.install_dir, self.data_dir)

            self.tsfm_model_dir = getattr(
                config_module, 'tsfm_model_dir', os.path.join(self.model_dir, "tsfm")
            )
            self.model_venvs_dir = getattr(
                config_module, 'model_venvs_dir', os.path.join(self.data_dir, "model_venvs")
            )
            self.tsfm_venv = getattr(
                config_module,
                'tsfm_venv',
                os.path.join(self.model_venvs_dir, "tsfm"),
            )
            self.resource_dir = getattr(
                config_module,
                'resource_dir',
                os.path.join(self.data_dir, "resource"),
            )
            self.python_runtime_dir = getattr(config_module, "python_runtime_dir", None)
            self.resource_base_url = getattr(
                config_module, "resource_base_url", self.resource_base_url
            )
            # Deployment environment overrides a stale persisted config value.
            env_resource_base_url = os.environ.get("TDGPT_RESOURCE_BASE_URL", "").strip()
            if env_resource_base_url:
                self.resource_base_url = env_resource_base_url

            # Get virtualenv path
            if hasattr(config_module, 'virtualenv'):
                self.venv_dir = config_module.virtualenv
            else:
                self.venv_dir = _preferred_venv_path(self.install_dir, "venv")

            # Bind address
            if hasattr(config_module, 'bind'):
                self.bind = config_module.bind
            else:
                self.bind = "0.0.0.0:6035"

            # Workers
            if hasattr(config_module, 'workers'):
                self.workers = config_module.workers
            else:
                self.workers = 2

            configured_timeouts = getattr(config_module, "timeouts", {})
            if isinstance(configured_timeouts, dict):
                for name in DEFAULT_TIMEOUTS:
                    value = configured_timeouts.get(name)
                    if isinstance(value, int) and value > 0:
                        self.timeouts[name] = value

            # Model venv paths from config. Optional TSFM services share the main venv.
            self.timesfm_venv = getattr(config_module, "timesfm_venv", self.venv_dir)
            self.moirai_venv = getattr(config_module, "moirai_venv", self.venv_dir)
            self.chronos_venv = getattr(config_module, "chronos_venv", self.venv_dir)
            self.moment_venv = getattr(config_module, "momentfm_venv", self.venv_dir)

            # Load model configurations from config file
            if hasattr(config_module, 'models'):
                self.models = config_module.models
            else:
                # Fallback to default models if not in config
                self.models = self._get_default_models()

            enabled_models_file = os.path.join(self.cfg_dir, "enabled_models.txt")
            if os.path.exists(enabled_models_file):
                with open(enabled_models_file, "r", encoding="utf-8") as fh:
                    selected = [line.strip() for line in fh if line.strip()]
                self.enabled_models = [name for name in DEFAULT_MODEL_ORDER if name in selected and name in self.models]
            else:
                self.enabled_models = None

        except Exception as e:
            self.logger.error(
                f"Failed to load config {config_path}: {e}; falling back to built-in defaults",
                exc_info=True,
            )
            self.pid_file = PID_FILE
            self.app_log = os.path.join(self.log_dir, "taosanode.app.log")
            self.model_dir = _default_model_dir(self.install_dir, self.data_dir)
            self.tsfm_model_dir = os.path.join(self.model_dir, "tsfm")
            self.model_venvs_dir = os.path.join(self.data_dir, "model_venvs")
            self.tsfm_venv = os.path.join(self.model_venvs_dir, "tsfm")
            self.resource_dir = os.path.join(self.data_dir, "resource")
            self.venv_dir = _preferred_venv_path(self.install_dir, "venv")
            self.bind = "0.0.0.0:6035"
            self.workers = 2
            self.timeouts = DEFAULT_TIMEOUTS.copy()
            self.models = self._get_default_models()
            self.enabled_models = None

        self._resolve_venv_paths()

    def _resolve_venv_paths(self) -> None:
        self.venv_dir = _resolve_venv_path(
            self.venv_dir,
            _legacy_venv_path(self.install_dir, "venv"),
        )
        self.timesfm_venv = _resolve_venv_path(
            self.timesfm_venv,
            _legacy_venv_path(self.install_dir, "timesfm_venv"),
        )
        self.moirai_venv = _resolve_venv_path(
            self.moirai_venv,
            _legacy_venv_path(self.install_dir, "moirai_venv"),
        )
        self.chronos_venv = _resolve_venv_path(
            self.chronos_venv,
            _legacy_venv_path(self.install_dir, "chronos_venv"),
        )
        self.moment_venv = _resolve_venv_path(
            self.moment_venv,
            _legacy_venv_path(self.install_dir, "momentfm_venv"),
        )

    def _get_default_models(self) -> Dict:
        """Get default model configurations"""
        return {
            "tdtsfm": {
                "script": "tdtsfm_server.py",
                "default_model": None,
                "port": 6061,
                "endpoint": "/tdtsfm",
                "algo_name": "tdtsfm_1",
                "required": True,
            },
            "timemoe": {
                "script": "timemoe_server.py",
                "default_model": "Maple728/TimeMoE-200M",
                "port": 6062,
                "endpoint": "/ds_predict",
                "algo_name": "timemoe-fc",
                "required": True,
            },
            "moirai": {
                "script": "moirai_server.py",
                "default_model": "Salesforce/moirai-moe-1.0-R-small",
                "port": 6064,
                "endpoint": "/ds_predict",
                "required": False,
            },
            "chronos": {
                "script": "chronos_server.py",
                "default_model": "amazon/chronos-bolt-base",
                "port": 6063,
                "endpoint": "/ds_predict",
                "required": False,
            },
            "timesfm": {
                "script": "timesfm_server.py",
                "default_model": "google/timesfm-2.5-200m-pytorch",
                "port": 6065,
                "endpoint": "/ds_predict",
                "required": False,
            },
            "moment": {
                "script": "moment_server.py",
                "default_model": "AutonLab/MOMENT-1-base",
                "port": 6066,
                "endpoint": "/imputation",
                "required": False,
            },
        }


class ProcessManager:
    """Process lifecycle manager"""

    def __init__(self, config: Config):
        self.config = config
        self.model_pid_dir = os.path.join(self.config.data_dir, "pids")
        self.logger = logging.getLogger('ProcessManager')
        self._ensure_dirs()
        self.logger = setup_logger(
            'ProcessManager',
            os.path.join(config.log_dir, 'taosanode-service.log')
        )

    def _ensure_dirs(self):
        """Ensure required directories exist"""
        fallback_log_dir = DEFAULT_LOG_DIR if IS_LINUX else None
        self.config.log_dir = _ensure_directory_with_fallback(
            self.config.log_dir,
            fallback_path=fallback_log_dir,
            logger=self.config.logger,
            label="log directory",
        )
        os.makedirs(self.config.data_dir, exist_ok=True)
        self.model_pid_dir = os.path.join(self.config.data_dir, "pids")
        os.makedirs(self.model_pid_dir, exist_ok=True)

    def _get_python_exe(self, venv_dir: Optional[str] = None) -> str:
        """Get Python interpreter path"""
        if venv_dir is None:
            venv_dir = self.config.venv_dir

        if IS_WINDOWS:
            python_exe = os.path.join(venv_dir, "Scripts", "python.exe")
        else:
            python_exe = os.path.join(venv_dir, "bin", "python3")

        # Check if venv exists
        if not os.path.exists(python_exe):
            self.logger.error(f"Virtual environment not found: {venv_dir}")
            self.logger.error("Please run installation first or check configuration")
            raise FileNotFoundError(f"Python executable not found: {python_exe}")

        return python_exe

    def _get_pythonw_exe(self, venv_dir: Optional[str] = None) -> str:
        """Get pythonw.exe when available for background Windows processes."""
        python_exe = self._get_python_exe(venv_dir)
        if not IS_WINDOWS:
            return python_exe

        pythonw_exe = os.path.join(os.path.dirname(python_exe), "pythonw.exe")
        if os.path.exists(pythonw_exe):
            return pythonw_exe
        return python_exe

    def _get_pid_file(self, service_name: str = "taosanode") -> str:
        """Get PID file path"""
        if service_name == "taosanode":
            return self.config.pid_file
        else:
            return os.path.join(self.model_pid_dir, f"{service_name}.pid")

    def read_pid(self, service_name: str = "taosanode") -> Optional[int]:
        """Read PID from file"""
        pid_file = self._get_pid_file(service_name)
        try:
            if os.path.exists(pid_file):
                with open(pid_file, 'r') as f:
                    return int(f.read().strip())
        except (ValueError, IOError) as exc:
            # A corrupt or unreadable PID file makes the service look stopped.
            self.logger.warning(f"Unable to read PID file {pid_file}: {exc}")
        return None

    def write_pid(self, pid: int, service_name: str = "taosanode"):
        """Write PID to file"""
        pid_file = self._get_pid_file(service_name)
        os.makedirs(os.path.dirname(pid_file), exist_ok=True)
        with open(pid_file, 'w') as f:
            f.write(str(pid))

    def remove_pid(self, service_name: str = "taosanode"):
        """Remove PID file"""
        pid_file = self._get_pid_file(service_name)
        if os.path.exists(pid_file):
            os.remove(pid_file)

    def _get_windows_process_commandline(self, pid: int) -> str:
        """Return the command line for a Windows process when available."""
        ps_script = (
            f"$p = Get-CimInstance Win32_Process -Filter \\\"ProcessId = {pid}\\\" "
            f"-ErrorAction SilentlyContinue; if ($p) {{ $p.CommandLine }}"
        )
        try:
            result = subprocess.run(
                ["powershell", "-NoProfile", "-Command", ps_script],
                capture_output=True,
                text=True,
                timeout=8,
                check=False,
            )
            if result.returncode == 0:
                return (result.stdout or "").strip()
        except Exception:
            pass
        return ""

    def _matches_expected_process(self, service_name: str, pid: int) -> bool:
        """Best-effort validation that the PID belongs to the expected taosanode/model process."""
        if not IS_WINDOWS:
            return True

        commandline = self._get_windows_process_commandline(pid).lower()
        if not commandline:
            return True

        if service_name == "taosanode":
            markers = [
                "taosanode_service.py",
                "from waitress import serve",
                "lib.app",
                "gunicorn",
            ]
            return any(marker in commandline for marker in markers)

        if service_name.startswith("model-"):
            model_name = service_name[len("model-"):]
            model_config = self.config.models.get(model_name, {})
            script_name = str(model_config.get("script", "")).lower()
            markers = [script_name, model_name.lower(), "tsfm\\service", "tsfm/service"]
            if script_name and script_name in commandline:
                return True
            if any(marker and marker in commandline for marker in markers[1:]) and "python" in commandline:
                return True
            return False

        return True

    def is_running(self, service_name: str = "taosanode") -> bool:
        """Check if service is running"""
        pid = self.read_pid(service_name)
        if pid is None:
            return False

        try:
            if IS_WINDOWS:
                # Windows: use tasklist with precise parsing
                result = subprocess.run(
                    ["tasklist", "/FI", f"PID eq {pid}", "/NH"],
                    capture_output=True, text=True
                )
                # Parse output more precisely to avoid false positives
                # tasklist output format: "imagename.exe    PID    Session Name    Session#    Memory Usage"
                lines = result.stdout.strip().split('\n')
                for line in lines:
                    if line.strip():
                        # Split by whitespace and check if PID matches exactly
                        parts = line.split()
                        if len(parts) >= 2:
                            try:
                                line_pid = int(parts[1])
                                if line_pid == pid:
                                    return self._matches_expected_process(service_name, pid)
                            except ValueError:
                                continue
                return False
            else:
                # Unix: send signal 0
                os.kill(pid, 0)
                return True
        except (OSError, ProcessLookupError) as exc:
            # EPERM means the PID exists but belongs to another user, so "not
            # running" is ambiguous — say why instead of failing silently.
            self.logger.warning(
                f"Cannot verify PID {pid} for {service_name}: {exc}; treating as not running"
            )
            return False

    def wait_for_service(self, service_name: str, timeout: int = 10) -> bool:
        """Wait for service to start using polling"""
        start_time = time.time()
        while time.time() - start_time < timeout:
            if self.is_running(service_name):
                return True
            time.sleep(0.5)
        return False

    def wait_for_tcp_port(
        self, service_name: str, host: str, port: int, timeout: int = 30
    ) -> bool:
        """Wait until a model process both survives and listens on its TCP port."""
        deadline = time.time() + timeout
        while time.time() < deadline:
            if not self.is_running(service_name):
                return False
            try:
                with socket.create_connection((host, port), timeout=TCP_CONNECT_TIMEOUT):
                    return True
            except OSError:
                time.sleep(0.5)
        return False

    def kill_process(self, pid: int, force: bool = False):
        """Kill a process by PID"""
        try:
            if IS_WINDOWS:
                if force:
                    subprocess.run(["taskkill", "/F", "/T", "/PID", str(pid)],
                                 capture_output=True)
                else:
                    subprocess.run(["taskkill", "/T", "/PID", str(pid)],
                                 capture_output=True)
            else:
                sig = signal.SIGKILL if force else signal.SIGTERM
                try:
                    pgid = os.getpgid(pid)
                except (OSError, ProcessLookupError):
                    pgid = None

                if pgid and pgid > 0:
                    try:
                        os.killpg(pgid, sig)
                        return
                    except (OSError, ProcessLookupError):
                        pass

                os.kill(pid, sig)
        except (OSError, ProcessLookupError) as exc:
            # ESRCH means the process already exited (harmless); EPERM is the
            # interesting case because it explains a stop that appears to hang.
            self.logger.warning(f"Failed to kill PID {pid} (force={force}): {exc}")


class TaosanodeService:
    """Taosanode main service manager"""

    def __init__(self, config: Config, process_mgr: ProcessManager):
        self.config = config
        self.process_mgr = process_mgr
        self.logger = setup_logger(
            'TaosanodeService',
            os.path.join(config.log_dir, 'taosanode-service.log')
        )

    def _get_waitress_settings(self) -> tuple:
        """Build the waitress launch settings for Windows."""
        bind_host, bind_port = self.config.bind.split(':')
        wc = getattr(self.config, 'waitress_config', {
            'threads': 4,
            'channel_timeout': 1200,
            'connection_limit': 1000,
            'cleanup_interval': 30,
            'log_socket_errors': True
        })
        return bind_host, int(bind_port), wc

    def _ensure_waitress(self, python_exe: str):
        """Ensure waitress is available in the main virtual environment."""
        try:
            result = subprocess.run(
                [python_exe, "-c", "import waitress"],
                capture_output=True,
                text=True,
                encoding="utf-8",
                errors="replace",
                check=True
            )
            if (result.stdout or "").strip():
                self.logger.info(f"Waitress import probe stdout: {(result.stdout or '').strip()}")
            if (result.stderr or "").strip():
                self.logger.warning(f"Waitress import probe stderr: {(result.stderr or '').strip()}")
        except subprocess.CalledProcessError as exc:
            self.logger.info("Installing waitress...")
            if (exc.stdout or "").strip():
                self.logger.warning(f"Waitress import failed stdout: {(exc.stdout or '').strip()}")
            if (exc.stderr or "").strip():
                self.logger.warning(f"Waitress import failed stderr: {(exc.stderr or '').strip()}")
            install_result = subprocess.run(
                [python_exe, "-m", "pip", "install", "waitress"],
                capture_output=True,
                text=True,
                encoding="utf-8",
                errors="replace",
                check=False
            )
            if (install_result.stdout or "").strip():
                self.logger.info(f"Waitress install stdout: {(install_result.stdout or '').strip()}")
            if (install_result.stderr or "").strip():
                self.logger.warning(f"Waitress install stderr: {(install_result.stderr or '').strip()}")
            if install_result.returncode != 0:
                raise subprocess.CalledProcessError(
                    install_result.returncode,
                    install_result.args,
                    output=install_result.stdout,
                    stderr=install_result.stderr,
                )

    def _build_runtime_env(self) -> Dict[str, str]:
        """Build a consistent runtime environment for import checks and service start."""
        env = os.environ.copy()
        env["TDGPT_CONF"] = self.config.config_path
        _prepend_pythonpath(env, self.config.install_dir)
        env["PYTHONIOENCODING"] = "utf-8"
        env.setdefault("PYTHONUTF8", "1")
        return env

    @staticmethod
    def _format_exit_code(returncode: int) -> str:
        if returncode < 0:
            return str(returncode)
        return f"{returncode} (0x{returncode & 0xffffffff:08x})"

    def _run_python_probe(self, python_exe: str, env: Dict[str, str], cwd: str, label: str, code: str) -> subprocess.CompletedProcess:
        return subprocess.run(
            [python_exe, "-X", "faulthandler", "-c", code],
            env=env,
            cwd=cwd,
            capture_output=True,
            text=True,
            encoding="utf-8",
            errors="replace",
            check=False
        )

    def _log_probe_result(self, label: str, result: subprocess.CompletedProcess) -> None:
        stdout_text = (result.stdout or "").strip()
        stderr_text = (result.stderr or "").strip()
        if result.returncode == 0:
            self.logger.info(f"Diagnostic probe passed: {label}")
            if stdout_text:
                self.logger.info(f"{label} stdout: {stdout_text}")
            if stderr_text:
                self.logger.warning(f"{label} stderr: {stderr_text}")
            return

        self.logger.error(
            f"Diagnostic probe failed: {label} exited with {self._format_exit_code(result.returncode)}"
        )
        if stdout_text:
            self.logger.warning(f"{label} stdout: {stdout_text}")
        if stderr_text:
            self.logger.warning(f"{label} stderr: {stderr_text}")

    def _collect_preflight_diagnostics(self, python_exe: str, env: Dict[str, str], cwd: str) -> None:
        """Run focused import probes so startup failures identify the exact failing dependency."""
        self.logger.info("Collecting taosanode startup diagnostics...")
        lib_root = self.config.install_dir.replace("\\", "\\\\")
        discovered_modules = self._discover_runtime_dependencies("lib.app")
        fallback_modules = ["waitress", "numpy", "pandas", "flask", "torch", "tensorflow", "keras"]
        probe_modules = []
        for module_name in discovered_modules + fallback_modules:
            if module_name not in probe_modules:
                probe_modules.append(module_name)

        self.logger.info(
            "Dependency probes derived from lib.app: " +
            (", ".join(discovered_modules) if discovered_modules else "none discovered")
        )

        probes = [
            (f"import {module_name}", f"import {module_name}; print('{module_name} ok')")
            for module_name in probe_modules
        ]
        probes.extend([
            (
                "import lib.conf",
                f"import sys; sys.path.insert(0, r'{lib_root}'); import lib.conf; print('conf ok')"
            ),
            (
                "import lib.app",
                f"import sys; sys.path.insert(0, r'{lib_root}'); from lib.app import app; print('app ok')"
            ),
        ])
        for label, code in probes:
            try:
                result = self._run_python_probe(python_exe, env, cwd, label, code)
            except Exception as exc:
                self.logger.exception(f"Diagnostic probe failed to execute for {label}: {exc}")
                continue
            self._log_probe_result(label, result)

    @staticmethod
    def _env_flag_enabled(value: str) -> bool:
        return value.strip().lower() in {"1", "true", "yes", "on", "full"}

    def _get_startup_diagnostic_stamp_path(self) -> str:
        return os.path.join(self.config.log_dir, "taosanode-startup-diagnostics.json")

    def _get_startup_diagnostic_cooldown_seconds(self) -> int:
        raw_value = os.environ.get("TAOSANODE_STARTUP_DIAGNOSTIC_COOLDOWN", "300").strip()
        try:
            cooldown = int(raw_value)
        except ValueError:
            cooldown = 300
        return max(0, cooldown)

    def _collect_startup_failure_diagnostics(
        self,
        python_exe: str,
        env: Dict[str, str],
        cwd: str,
        reason: str,
    ) -> None:
        """Run one full diagnostic pass after startup failure, but suppress noisy repeats during auto-restart."""
        cooldown = self._get_startup_diagnostic_cooldown_seconds()
        stamp_path = self._get_startup_diagnostic_stamp_path()
        now = time.time()

        if cooldown > 0:
            try:
                with open(stamp_path, "r", encoding="utf-8") as fh:
                    last_run = json.load(fh)
                last_ts = float(last_run.get("timestamp", 0))
            except Exception:
                last_ts = 0.0

            if last_ts > 0 and now - last_ts < cooldown:
                remaining = max(0, int(cooldown - (now - last_ts)))
                self.logger.info(
                    "Skipping repeated startup diagnostics during restart cooldown "
                    f"({remaining}s remaining). Last reason: {last_run.get('reason', 'unknown')}"
                )
                return

        try:
            os.makedirs(self.config.log_dir, exist_ok=True)
            with open(stamp_path, "w", encoding="utf-8") as fh:
                json.dump(
                    {
                        "timestamp": now,
                        "reason": reason,
                        "recorded_at": time.strftime("%Y-%m-%d %H:%M:%S", time.localtime(now)),
                    },
                    fh,
                    ensure_ascii=True,
                    indent=2,
                )
        except OSError as exc:
            self.logger.warning(f"Failed to write startup diagnostic stamp: {exc}")

        self.logger.info(f"Collecting full startup diagnostics after failed start: {reason}")
        self._collect_preflight_diagnostics(python_exe, env, cwd)

    @staticmethod
    def _normalize_failure_text(*parts: Optional[str]) -> str:
        return "\n".join(part for part in parts if part).lower()

    def _read_log_tail(self, path: str, max_bytes: int = 32768) -> str:
        return _read_log_tail(path, max_bytes)

    def _is_import_or_native_failure(self, exc: Optional[BaseException], text: str, phase: str) -> bool:
        if isinstance(exc, (ModuleNotFoundError, ImportError)):
            return True

        if phase in {"bootstrap", "import"} and "waitress" in text and "failed" in text:
            return True

        native_markers = [
            "modulenotfounderror",
            "importerror",
            "dll load failed",
            "error loading",
            "windows fatal exception",
            "access violation",
            "0xc0000005",
            "vcruntime",
            "msvcp",
            "the specified module could not be found",
            "the specified procedure could not be found",
            "is not a valid win32 application",
            "one or more of its dependencies",
            "winerror 126",
            "winerror 127",
            "winerror 193",
            "winerror 1114",
            "libiomp5md.dll",
        ]
        return any(marker in text for marker in native_markers)

    def _is_bind_failure(self, exc: Optional[BaseException], text: str) -> bool:
        if isinstance(exc, OSError):
            if getattr(exc, "errno", None) in {errno.EADDRINUSE, errno.EACCES}:
                return True
            if getattr(exc, "winerror", None) in {10013, 10048}:
                return True

        bind_markers = [
            "address already in use",
            "only one usage of each socket address",
            "winerror 10048",
            "winerror 10013",
            "an attempt was made to access a socket in a way forbidden by its access permissions",
        ]
        return any(marker in text for marker in bind_markers)

    def _classify_startup_failure(
        self,
        phase: str,
        exc: Optional[BaseException] = None,
        detail_text: str = "",
    ) -> str:
        text = self._normalize_failure_text(str(exc) if exc else "", detail_text)
        if phase in {"serve", "background"} and self._is_bind_failure(exc, text):
            return "bind"
        if self._is_import_or_native_failure(exc, text, phase):
            return "import_native"
        if phase == "serve":
            return "serve"
        return "unknown"

    def _handle_startup_failure(
        self,
        python_exe: str,
        env: Dict[str, str],
        cwd: str,
        phase: str,
        reason: str,
        exc: Optional[BaseException] = None,
        detail_text: str = "",
    ) -> str:
        failure_kind = self._classify_startup_failure(phase, exc=exc, detail_text=detail_text)
        combined_text = "\n".join(part for part in [reason, str(exc) if exc else "", detail_text] if part)
        root_cause = self._extract_root_cause(combined_text)
        if root_cause:
            self.logger.error(f"Startup root cause: {root_cause}")

        should_collect_diagnostics = failure_kind == "import_native"
        if failure_kind == "unknown" and phase == "background":
            should_collect_diagnostics = True

        if should_collect_diagnostics:
            self._collect_startup_failure_diagnostics(python_exe, env, cwd, reason)
        else:
            self.logger.info(f"Skipping full startup diagnostics for failure category: {failure_kind}")
        return failure_kind

    def _get_requested_preflight_mode(self, full_preflight: bool = False) -> str:
        if full_preflight:
            return "full"

        mode = os.environ.get("TAOSANODE_PREFLIGHT_MODE", "").strip().lower()
        light_requested = False
        if mode:
            if mode in {"full", "heavy"}:
                return "full"
            if mode in {"light", "basic"}:
                light_requested = True
            if mode in {"off", "false", "0", "none"}:
                return "off"

        if self._env_flag_enabled(os.environ.get("TAOSANODE_FULL_PREFLIGHT", "")):
            return "full"
        if self._env_flag_enabled(os.environ.get("TAOSANODE_LIGHT_PREFLIGHT", "")):
            light_requested = True

        if light_requested:
            self.logger.warning(
                "Light preflight mode has been removed. "
                "Windows startup now uses direct start by default. "
                "Use --full-preflight or TAOSANODE_PREFLIGHT_MODE=full only for an explicit manual preflight."
            )
        return "off"

    def _extract_root_cause(self, stderr_text: str) -> Optional[str]:
        patterns = [
            r"ModuleNotFoundError: (.+)",
            r"ImportError: (.+)",
            r"OSError: (.+)",
            r"WinError \d+[^\\r\\n]*",
            r"Error loading [^\r\n]+",
        ]
        for pattern in patterns:
            match = re.search(pattern, stderr_text, re.MULTILINE)
            if match:
                return match.group(0).strip()
        return None

    def _is_stdlib_module(self, module_name: str) -> bool:
        stdlib_names = getattr(sys, "stdlib_module_names", set())
        return module_name in stdlib_names

    def _resolve_local_module_path(self, module_name: str, package_root: str) -> Optional[str]:
        if module_name != "lib" and not module_name.startswith("lib."):
            return None
        relative_parts = module_name.split(".")
        base_path = os.path.join(package_root, *relative_parts) if relative_parts else package_root
        file_candidate = base_path + ".py"
        init_candidate = os.path.join(base_path, "__init__.py")
        if os.path.isfile(file_candidate):
            return file_candidate
        if os.path.isfile(init_candidate):
            return init_candidate
        return None

    def _resolve_relative_module_name(self, current_module: str, level: int, module_name: str) -> Optional[str]:
        parts = current_module.split(".")
        if level > len(parts):
            return None
        prefix_parts = parts[:-level]
        if module_name:
            prefix_parts.extend(module_name.split("."))
        return ".".join(part for part in prefix_parts if part)

    def _discover_runtime_dependencies(self, entry_module: str = "lib.app") -> List[str]:
        package_root = self.config.install_dir
        entry_path = self._resolve_local_module_path(entry_module, package_root)
        if not entry_path:
            return []

        stdlib_exclusions = {"__future__"}
        external_modules = set()
        visited_modules = set()

        def visit(module_name: str):
            if module_name in visited_modules:
                return
            visited_modules.add(module_name)
            module_path = self._resolve_local_module_path(module_name, package_root)
            if not module_path or not os.path.isfile(module_path):
                return
            try:
                with open(module_path, "r", encoding="utf-8", errors="replace") as fh:
                    tree = ast.parse(fh.read(), filename=module_path)
            except Exception as exc:
                self.logger.warning(f"Unable to analyze imports for {module_name}: {exc}")
                return

            for node in ast.walk(tree):
                if isinstance(node, ast.Import):
                    for alias in node.names:
                        imported = alias.name
                        top_level = imported.split(".")[0]
                        if top_level == "lib":
                            visit(imported)
                        elif top_level not in stdlib_exclusions and not self._is_stdlib_module(top_level):
                            external_modules.add(top_level)
                elif isinstance(node, ast.ImportFrom):
                    if node.level > 0:
                        resolved = self._resolve_relative_module_name(module_name, node.level, node.module or "")
                    else:
                        resolved = node.module or ""
                    if not resolved:
                        continue
                    top_level = resolved.split(".")[0]
                    if top_level == "lib":
                        visit(resolved)
                    elif top_level not in stdlib_exclusions and not self._is_stdlib_module(top_level):
                        external_modules.add(top_level)

        visit(entry_module)
        return sorted(external_modules)

    def _preflight_app_import(self, python_exe: str, env: Dict[str, str], cwd: str) -> bool:
        """Validate that lib.app can be imported before starting the service."""
        self.logger.info("Running taosanode import preflight check...")
        check_script = (
            "from lib.app import app; "
            "print('lib.app import ok')"
        )

        try:
            result = subprocess.run(
                [python_exe, "-c", check_script],
                env=env,
                cwd=cwd,
                capture_output=True,
                text=True,
                encoding="utf-8",
                errors="replace",
                check=False
            )
        except Exception as exc:
            self.logger.exception(f"Taosanode import preflight failed to execute: {exc}")
            return False

        stdout_text = (result.stdout or "").strip()
        stderr_text = (result.stderr or "").strip()
        if stdout_text:
            self.logger.info(f"Preflight stdout: {stdout_text}")
        if stderr_text:
            self.logger.warning(f"Preflight stderr: {stderr_text}")

        if result.returncode != 0:
            self.logger.error(
                f"Taosanode import preflight failed with exit code {self._format_exit_code(result.returncode)}"
            )
            root_cause = self._extract_root_cause(stderr_text)
            if root_cause:
                self.logger.error(f"Preflight root cause: {root_cause}")
            self._collect_preflight_diagnostics(python_exe, env, cwd)
            return False

        self.logger.info("Taosanode import preflight succeeded")
        return True

    def _run_preflight(self, python_exe: str, env: Dict[str, str], cwd: str, full_preflight: bool = False) -> bool:
        mode = self._get_requested_preflight_mode(full_preflight)
        if mode == "full":
            self.logger.info("Selected preflight mode: full")
            return self._preflight_app_import(python_exe, env, cwd)
        self.logger.info("Selected preflight mode: off")
        return True

    def _run_windows_foreground(self, full_preflight: bool = False) -> bool:
        """Run taosanode in the current process for WinSW-managed service mode."""
        redirect_stdio_if_needed()
        python_exe = self.process_mgr._get_python_exe()
        lib_root = self.config.install_dir
        lib_dir = os.path.join(self.config.install_dir, "lib", "taosanalytics")
        env = self._build_runtime_env()
        try:
            self._ensure_waitress(python_exe)
        except Exception as e:
            self._handle_startup_failure(
                python_exe,
                env,
                lib_dir,
                phase="bootstrap",
                reason=f"foreground bootstrap failure: {e}",
                exc=e,
            )
            self.logger.exception(f"Error preparing taosanode runtime in foreground: {e}")
            return False
        if not self._run_preflight(python_exe, env, lib_dir, full_preflight=full_preflight):
            return False

        if lib_root not in sys.path:
            sys.path.insert(0, lib_root)
        os.environ.update(env)

        bind_host, bind_port, wc = self._get_waitress_settings()

        try:
            from waitress import serve

            from lib.app import app
        except Exception as e:
            self._handle_startup_failure(
                python_exe,
                env,
                lib_dir,
                phase="import",
                reason=f"foreground import/startup failure: {e}",
                exc=e,
            )
            self.logger.exception(f"Error starting taosanode in foreground: {e}")
            return False

        try:
            pid = os.getpid()
            self.process_mgr.write_pid(pid, "taosanode")
            self.logger.info(f"Taosanode started in foreground with PID {pid}")
            self.logger.info(f"Listening on {self.config.bind}")

            serve(
                app,
                host=bind_host,
                port=bind_port,
                threads=wc.get('threads', 4),
                channel_timeout=wc.get('channel_timeout', 1200),
                connection_limit=wc.get('connection_limit', 1000),
                cleanup_interval=wc.get('cleanup_interval', 30),
                log_socket_errors=wc.get('log_socket_errors', True),
            )
            return True
        except Exception as e:
            self._handle_startup_failure(
                python_exe,
                env,
                lib_dir,
                phase="serve",
                reason=f"foreground serve failure: {e}",
                exc=e,
            )
            self.logger.exception(f"Error while serving taosanode in foreground: {e}")
            return False
        finally:
            self.process_mgr.remove_pid("taosanode")

    def _run_linux_foreground(self, full_preflight: bool = False) -> bool:
        """Run taosanode in the current process for systemd-managed foreground mode."""
        python_exe = self.process_mgr._get_python_exe()
        lib_dir = os.path.join(self.config.install_dir, "lib", "taosanalytics")
        env = self._build_runtime_env()

        if not self._run_preflight(python_exe, env, lib_dir, full_preflight=full_preflight):
            self.logger.error("Taosanode startup aborted because the import preflight failed")
            return False

        cmd = [
            python_exe, "-m", "gunicorn",
            "-c", self.config.config_path,
            "--pythonpath", self.config.install_dir, "lib.app:app",
        ]

        try:
            self.process_mgr.write_pid(os.getpid(), "taosanode")
            self.logger.info(f"Taosanode starting in foreground with PID {os.getpid()}")
            self.logger.info(f"Listening on {self.config.bind}")
            os.chdir(lib_dir)
            os.execvpe(python_exe, cmd, env)
        except Exception as e:
            self._handle_startup_failure(
                python_exe,
                env,
                lib_dir,
                phase="serve",
                reason=f"foreground serve failure: {e}",
                exc=e,
            )
            self.logger.exception(f"Error while serving taosanode in foreground: {e}")
            self.process_mgr.remove_pid("taosanode")
            return False

    def start(self, foreground: bool = False, full_preflight: bool = False) -> bool:
        """Start taosanode service"""
        if self.process_mgr.is_running("taosanode"):
            self.logger.info("Taosanode is already running")
            return True

        self.logger.info("Starting taosanode service...")

        try:
            python_exe = self.process_mgr._get_python_exe()
            lib_dir = os.path.join(self.config.install_dir, "lib")
            env = self._build_runtime_env()

            if IS_LINUX and foreground:
                return self._run_linux_foreground(full_preflight=full_preflight)

            if IS_WINDOWS and foreground:
                return self._run_windows_foreground(full_preflight=full_preflight)

            if IS_WINDOWS and not self._run_preflight(python_exe, env, lib_dir, full_preflight=full_preflight):
                self.logger.error("Taosanode startup aborted because the import preflight failed")
                return False

            if IS_WINDOWS:
                try:
                    self._ensure_waitress(python_exe)
                except Exception as e:
                    self._handle_startup_failure(
                        python_exe,
                        env,
                        lib_dir,
                        phase="bootstrap",
                        reason=f"background bootstrap failure: {e}",
                        exc=e,
                    )
                    self.logger.exception(f"Error preparing taosanode runtime: {e}")
                    return False
                bind_host, bind_port, wc = self._get_waitress_settings()

                cmd = [
                    python_exe, "-c",
                    f"from waitress import serve; from lib.app import app; "
                    f"serve(app, "
                    f"host='{bind_host}', "
                    f"port={bind_port}, "
                    f"threads={wc.get('threads', 4)}, "
                    f"channel_timeout={wc.get('channel_timeout', 1200)}, "
                    f"connection_limit={wc.get('connection_limit', 1000)}, "
                    f"cleanup_interval={wc.get('cleanup_interval', 30)}, "
                    f"log_socket_errors={wc.get('log_socket_errors', True)})"
                ]
            else:
                # Linux: use gunicorn
                cmd = [
                    python_exe, "-m", "gunicorn",
                    "-c", self.config.config_path,
                    "--pythonpath", self.config.install_dir, "lib.app:app",
                    "-D",  # Daemon mode
                ]

            if IS_WINDOWS:
                # Windows: redirect output to log file for debugging
                log_file = os.path.join(self.config.log_dir, "taosanode-service.log")
                with open(log_file, 'a') as log:
                    proc = subprocess.Popen(
                        cmd,
                        env=env,
                        cwd=lib_dir,
                        stdout=log,
                        stderr=subprocess.STDOUT,
                        creationflags=(
                            getattr(subprocess, "DETACHED_PROCESS", 0) |
                            getattr(subprocess, "CREATE_BREAKAWAY_FROM_JOB", 0) |
                            getattr(subprocess, "CREATE_NEW_PROCESS_GROUP", 0) |
                            getattr(subprocess, "CREATE_NO_WINDOW", 0)
                        )
                    )
            else:
                # Linux: daemon mode handled by gunicorn
                # Gunicorn owns the daemon PID file. Clear stale state before
                # launch and never overwrite it with the short-lived launcher PID.
                self.process_mgr.remove_pid("taosanode")
                proc = subprocess.Popen(
                    cmd,
                    env=env,
                    cwd=lib_dir,
                    stdout=subprocess.DEVNULL,
                    stderr=subprocess.DEVNULL,
                    start_new_session=True,
                )

            if IS_WINDOWS:
                self.process_mgr.write_pid(proc.pid, "taosanode")
            else:
                # The launcher may exit successfully before the daemon writes
                # its PID; the polling below then waits for the actual master.
                exit_code = proc.wait(timeout=self.config.timeouts["service_startup"])
                if exit_code != 0:
                    self.logger.error(f"Gunicorn launcher exited with code {exit_code}")
                    return False

            # Wait for service to start using polling (process existence check)
            if self.process_mgr.wait_for_service(
                "taosanode", timeout=self.config.timeouts["service_startup"]
            ):
                pid = self.process_mgr.read_pid("taosanode")
                self.logger.info(f"Taosanode started with PID {pid}")
                self.logger.info(f"Listening on {self.config.bind}")
                return True
            else:
                exit_code = proc.poll()
                if exit_code is None:
                    self.logger.error("Failed to start taosanode - service did not start within timeout")
                else:
                    log_file = os.path.join(self.config.log_dir, "taosanode-service.log")
                    detail_text = self._read_log_tail(log_file)
                    self.logger.error(
                        f"Failed to start taosanode - child process exited early with code {exit_code}"
                    )
                    if IS_WINDOWS:
                        self._handle_startup_failure(
                            python_exe,
                            env,
                            lib_dir,
                            phase="background",
                            reason=f"background startup child exited early with code {exit_code}",
                            detail_text=detail_text,
                        )
                self.process_mgr.remove_pid("taosanode")
                return False

        except Exception as e:
            self.process_mgr.remove_pid("taosanode")
            self.logger.exception(f"Error starting taosanode: {e}")
            return False

    def stop(self) -> bool:
        """Stop taosanode service"""
        if IS_LINUX:
            try:
                subprocess.run(
                    ["systemctl", "stop", "taosanoded"],
                    capture_output=True,
                    timeout=self.config.timeouts["shutdown"],
                    check=False,
                )
            except Exception as exc:
                self.logger.warning(f"systemctl stop taosanoded failed: {exc}")

        if not self.process_mgr.is_running("taosanode"):
            self.logger.info("Taosanode is not running")
            self.process_mgr.remove_pid("taosanode")
            return True

        self.logger.info("Stopping taosanode service...")
        pid = self.process_mgr.read_pid("taosanode")

        if not pid:
            # is_running() reported the service as up but the PID file is
            # unreadable, so nothing can be signalled. Record it instead of
            # claiming a clean stop.
            self.logger.warning(
                "Taosanode is reported as running but has no readable PID file; "
                "clearing stale PID state only"
            )

        if pid:
            self.logger.info(f"Sending graceful shutdown to taosanode PID {pid}")
            # Try graceful shutdown first
            self.process_mgr.kill_process(pid, force=False)
            time.sleep(2)

            # Check if still running
            if self.process_mgr.is_running("taosanode"):
                self.logger.info("Force killing taosanode...")
                self.process_mgr.kill_process(pid, force=True)

        self.process_mgr.remove_pid("taosanode")
        self.logger.info("Taosanode stopped")
        return True

    def status(self) -> Dict:
        """Get service status"""
        is_running = self.process_mgr.is_running("taosanode")
        pid = self.process_mgr.read_pid("taosanode")
        if pid and not is_running:
            self.process_mgr.remove_pid("taosanode")
            pid = None

        return {
            "service": "taosanode",
            "running": is_running,
            "pid": pid,
            "bind": self.config.bind,
        }

    def wait_ready(self, timeout: int = 30, interval: float = 1.0) -> bool:
        """Wait until the taosanode HTTP status endpoint is reachable."""
        bind_host, bind_port, _ = self._get_waitress_settings()
        probe_host = "127.0.0.1" if bind_host in {"0.0.0.0", "::", "*", ""} else bind_host
        status_url = f"http://{probe_host}:{bind_port}/status"

        self.logger.info(f"Waiting for taosanode readiness on {status_url}")
        deadline = time.time() + max(1, timeout)
        last_service_state = None
        last_error = None
        while time.time() < deadline:
            try:
                with urllib.request.urlopen(status_url, timeout=3) as response:
                    body = response.read().decode("utf-8", errors="replace")
                    if response.status == 200 and "ready" in body.lower():
                        self.logger.info(f"Taosanode readiness check succeeded: {status_url}")
                        return True
            except Exception as exc:
                # Keep the newest probe failure: it is the only clue when the
                # timeout below is reached.
                last_error = exc

            if not self.process_mgr.is_running("taosanode"):
                service_state = self._query_windows_service_state()
                if service_state in {"START_PENDING", "RUNNING"}:
                    if service_state != last_service_state:
                        self.logger.info(
                            f"Taosanode Windows service state while waiting for readiness: {service_state}"
                        )
                        last_service_state = service_state
                    time.sleep(max(0.2, interval))
                    continue

                self.logger.warning(
                    "Taosanode process is not running while waiting for readiness"
                    + (f"; last probe error: {last_error}" if last_error else "")
                )
                return False
            time.sleep(max(0.2, interval))

        self.logger.warning(
            f"Taosanode readiness check timed out after {timeout} seconds: {status_url}"
            + (f"; last probe error: {last_error}" if last_error else "")
        )
        return False

    def _query_windows_service_state(self, service_name: str = "Taosanode") -> Optional[str]:
        """Best-effort SCM state lookup used while waiting for service readiness."""
        if not IS_WINDOWS:
            return None

        try:
            result = subprocess.run(
                ["sc", "query", service_name],
                capture_output=True,
                text=True,
                timeout=10,
                check=False,
            )
        except Exception:
            return None

        if result.returncode != 0:
            return None

        match = re.search(r"STATE\s*:\s*\d+\s+([A-Z_]+)", result.stdout or "", re.IGNORECASE)
        if not match:
            return None
        return match.group(1).upper()

    def install_service(self) -> bool:
        """Install Windows service"""
        if not IS_WINDOWS:
            self.logger.error("Service installation is only supported on Windows")
            return False

        service_exe = os.path.join(self.config.install_dir, "bin", WINSW_EXE_NAME)
        if not os.path.exists(service_exe):
            self.logger.error("ERROR: Service wrapper not found. Please reinstall.")
            return False

        try:
            query = subprocess.run(
                ["sc", "query", "Taosanode"],
                capture_output=True,
                text=True,
                check=False,
            )
            if query.returncode == 0:
                subprocess.run([service_exe, "stop"], capture_output=True, cwd=self.config.install_dir)
                self.logger.info("Service already installed; keeping existing registration.")
                self.logger.info("Updated XML settings will be picked up on the next service start.")
                return True

            subprocess.run([service_exe, "install"], check=True, cwd=self.config.install_dir)
            self.logger.info("Service installed successfully")
            self.logger.info("To start the service: net start Taosanode")
            self.logger.info("Or use: taosanode_service.py start-service")
            return True
        except subprocess.CalledProcessError as e:
            self.logger.error(f"ERROR: Failed to install service: {e}")
            return False

    def uninstall_service(self) -> bool:
        """Uninstall Windows service"""
        if not IS_WINDOWS:
            self.logger.error("Service uninstallation is only supported on Windows")
            return False

        try:
            service_exe = os.path.join(self.config.install_dir, "bin", WINSW_EXE_NAME)
            if os.path.exists(service_exe):
                subprocess.run([service_exe, "stop"], capture_output=True, check=False)
                subprocess.run(
                    [service_exe, "uninstall"],
                    capture_output=True,
                    check=False,
                    cwd=self.config.install_dir,
                )
            subprocess.run(["sc", "stop", "Taosanode"], capture_output=True, check=False)
            subprocess.run(["sc", "delete", "Taosanode"], capture_output=True, check=False)
            for _ in range(15):
                result = subprocess.run(
                    ["sc", "query", "Taosanode"], capture_output=True, check=False
                )
                if result.returncode != 0:
                    self.logger.info("Service uninstalled successfully")
                    return True
                time.sleep(1)
            self.logger.error("ERROR: Taosanode service still exists after uninstall")
            return False
        except OSError as e:
            self.logger.error(f"ERROR: Failed to uninstall service: {e}")
            return False

    def start_service(self) -> bool:
        """Start Windows service"""
        if not IS_WINDOWS:
            self.logger.error("Service management is only supported on Windows")
            return False

        try:
            subprocess.run(["net", "start", "Taosanode"], check=True)
            self.logger.info("Service started successfully")
            return True
        except subprocess.CalledProcessError:
            self.logger.error("ERROR: Failed to start service")
            return False

    def stop_service(self) -> bool:
        """Stop Windows service"""
        if not IS_WINDOWS:
            self.logger.error("Service management is only supported on Windows")
            return False

        try:
            subprocess.run(["net", "stop", "Taosanode"], check=True)
            self.logger.info("Service stopped successfully")
            return True
        except subprocess.CalledProcessError:
            self.logger.error("ERROR: Failed to stop service")
            return False


class ModelService:
    """Model service manager"""

    def __init__(self, config: Config, process_mgr: ProcessManager):
        self.config = config
        self.process_mgr = process_mgr
        self.logger = setup_logger(
            'ModelService',
            os.path.join(config.log_dir, 'taosanode-service.log')
        )
        self._tsfm_runtime = None

    def _get_dynamic_tsfm_runtime(self):
        if self._tsfm_runtime is not None:
            return self._tsfm_runtime
        runtime_dir = self.config.tsfm_venv
        try:
            manifest, python_exe = validate_tsfm_runtime(Path(runtime_dir))
            self._tsfm_runtime = (manifest, str(python_exe))
            return self._tsfm_runtime
        except (OSError, ValueError, json.JSONDecodeError, subprocess.SubprocessError) as exc:
            self.logger.warning(f"TSFM runtime is unavailable: {exc}")
            return None

    def _resolve_dynamic_model(self, model_name: str):
        model_dir = os.path.join(self.config.tsfm_model_dir, model_name)
        if not os.path.isdir(model_dir):
            return None
        runtime = self._get_dynamic_tsfm_runtime()
        if runtime is None:
            self.logger.info(
                f"Skipping model {model_name} - shared TSFM runtime is unavailable"
            )
            return False
        runtime_manifest, python_exe = runtime
        try:
            validate_tsfm_model(Path(model_dir), model_name, runtime_manifest)
        except (OSError, ValueError, json.JSONDecodeError) as exc:
            self.logger.warning(f"Skipping model {model_name} - invalid resource: {exc}")
            return False
        return model_dir, python_exe

    def _get_model_venv(self) -> str:
        """Get virtual environment path for models"""
        return self.config.venv_dir

    def _ordered_model_names(self) -> List[str]:
        return [name for name in DEFAULT_MODEL_ORDER if name in self.config.models]

    def _model_directory_exists(self, model_name: str) -> bool:
        """Report whether a dynamic model directory is present for result classification.

        Deliberately checks existence, not completeness: `start()`/`_resolve_dynamic_model()`
        already run `validate_tsfm_model` and report real validation failures as failed,
        not skipped.
        """
        return os.path.isdir(os.path.join(self.config.tsfm_model_dir, model_name))

    def _build_model_args(self, model_name: str, model_dir: Optional[str] = None) -> List[str]:
        """构建模型启动参数"""
        model_config = self.config.models.get(model_name)
        if not model_config:
            raise ValueError(f"Unknown model: {model_name}")

        if model_dir is None:
            # Callers that already resolved the resource pass its directory in
            # (Models.start does). The fallback has to mean the same thing: a
            # dynamically installed model lives in `tsfm_model_dir`, and the flat
            # root is only where a hand-copied model would sit.
            tsfm_dir = os.path.join(self.config.tsfm_model_dir, model_name)
            model_dir = (
                tsfm_dir
                if os.path.isdir(tsfm_dir)
                else os.path.join(self.config.model_dir, model_name)
            )
        args: List[str] = []

        # tdtsfm_server.py loads its own fixed weights and has no model-name or
        # model-index flag, but it does need to be told *where* they are:
        # Configure.get_model_directory() cannot answer that on its own, because a
        # dynamic resource is installed under the `tsfm` subdirectory of the model
        # root while that call may return either the root or the subdirectory
        # (see _resolve_dynamic_model).
        if model_name == "tdtsfm":
            args.extend(["--model-folder", model_dir])
        else:
            default_model = model_config.get("default_model")
            if default_model:
                args.extend(["--model-folder", model_dir, "--model-name", str(default_model)])
            else:
                args.extend(["--model-index", "0"])

        port = model_config.get("port")
        if port:
            args.extend(["--port", str(port)])

        return args

    def _log_start_failure(
        self,
        model_name: str,
        host: str,
        port: Optional[int],
        timeout: int,
        log_file: str,
        process_running: bool,
    ) -> None:
        if process_running:
            self.logger.error(
                f"Model startup timed out after {timeout} seconds: {model_name} "
                f"is still running, but port {host}:{port} is not ready"
            )
        else:
            self.logger.error(
                f"Failed to start model {model_name}: process exited before "
                f"port {host}:{port} became ready"
            )
        self.logger.error(f"Model log: {log_file}")
        detail = _read_log_tail(log_file).strip()
        if detail:
            self.logger.error(f"Last model output:\n{detail}")

    def _resolve_model_script(self, model_name: str, service_dir: str) -> str:
        """Honor configured entrypoints, with aliases for legacy built-in names."""
        script = self.config.models[model_name]["script"]
        script_path = os.path.join(service_dir, script)
        if os.path.exists(script_path):
            return script_path

        # Only historical built-in basenames are aliases. Never rewrite custom
        # entrypoints, explicit paths, or names belonging to another model.
        if model_name in DEFAULT_MODEL_ORDER and script == f"{model_name}-server.py":
            current_path = os.path.join(service_dir, f"{model_name}_server.py")
            if os.path.isfile(current_path):
                self.logger.info(
                    f"Using compatible model entrypoint for {model_name}: "
                    f"{script} -> {os.path.basename(current_path)}"
                )
                return current_path
        return script_path

    def start(self, model_name: str, timeout: Optional[int] = None) -> bool:
        """Start model service"""
        if model_name == "all":
            return self._start_all(timeout)

        startup_timeout = timeout
        if startup_timeout is None:
            startup_timeout = int(self.config.timeouts["model_startup"])
        if startup_timeout <= 0:
            self.logger.error("Model startup timeout must be greater than zero")
            return False

        if model_name not in self.config.models:
            self.logger.error(f"Unknown model: {model_name}")
            self.logger.error(f"Supported models: {', '.join(self.config.models.keys())}")
            return False

        if self.process_mgr.is_running(f"model-{model_name}"):
            self.logger.info(f"Model {model_name} is already running")
            return True

        dynamic_model = self._resolve_dynamic_model(model_name)
        if dynamic_model is False:
            return False
        if dynamic_model is None:
            if model_name in DEFAULT_MODEL_ORDER:
                self.logger.info(
                    f"Skipping model {model_name} - dynamic resource is not installed"
                )
                return True
            model_dir = os.path.join(self.config.model_dir, model_name)
            python_exe = None
        else:
            model_dir, python_exe = dynamic_model
        if not os.path.exists(model_dir):
            self.logger.info(f"Skipping model {model_name} - directory not found: {model_dir}")
            return True

        self.logger.info(f"Starting model service: {model_name}")

        # Get configuration
        if python_exe is None:
            venv_dir = self._get_model_venv()
            python_exe = self.process_mgr._get_pythonw_exe(venv_dir)
        model_config = self.config.models[model_name]

        self.logger.info(
            f"Model {model_name} resolved: dir={model_dir}, python={python_exe}, "
            f"port={model_config.get('port')}, timeout={startup_timeout}s"
        )

        # Build command
        service_dir = os.path.join(
            self.config.install_dir, "lib", "tsfm", "service"
        )
        script_path = self._resolve_model_script(model_name, service_dir)

        if not os.path.exists(script_path):
            self.logger.error(f"Script not found: {script_path}")
            return False

        args = self._build_model_args(model_name, model_dir)
        cmd = [python_exe, script_path] + args
        worker_env = os.environ.copy()
        worker_env["TDGPT_MODEL_DIR"] = os.path.dirname(model_dir)
        _prepend_pythonpath(worker_env, self.config.install_dir)

        # Log file with rotation
        log_file = os.path.join(
            self.config.log_dir, f"model_{model_name}.log"
        )

        # Setup rotating file handler for logging
        logger = logging.getLogger(f"model-{model_name}")
        logger.setLevel(logging.DEBUG)

        # Remove existing handlers to avoid duplicates
        logger.handlers.clear()

        # Create rotating file handler (10MB per file, keep 5 backups)
        handler = RotatingFileHandler(
            log_file,
            maxBytes=10*1024*1024,  # 10MB
            backupCount=5,
            encoding=get_windows_friendly_log_encoding(log_file),
            errors="replace",
        )
        formatter = logging.Formatter('%(asctime)s - %(levelname)s - %(message)s')
        handler.setFormatter(formatter)
        logger.addHandler(handler)

        try:
            # Start process
            with open(
                log_file,
                'a',
                encoding=get_windows_friendly_log_encoding(log_file),
                errors="replace",
            ) as log:
                if IS_WINDOWS:
                    startupinfo = subprocess.STARTUPINFO()
                    startupinfo.dwFlags |= subprocess.STARTF_USESHOWWINDOW
                    startupinfo.wShowWindow = 0
                    creation_flags = (
                        getattr(subprocess, "DETACHED_PROCESS", 0) |
                        getattr(subprocess, "CREATE_BREAKAWAY_FROM_JOB", 0) |
                        getattr(subprocess, "CREATE_NEW_PROCESS_GROUP", 0) |
                        getattr(subprocess, "CREATE_NO_WINDOW", 0)
                    )
                    proc = subprocess.Popen(
                        cmd,
                        cwd=service_dir,
                        env=worker_env,
                        stdout=log,
                        stderr=subprocess.STDOUT,
                        creationflags=creation_flags,
                        startupinfo=startupinfo,
                    )
                else:
                    proc = subprocess.Popen(
                        cmd,
                        cwd=service_dir,
                        env=worker_env,
                        stdout=log,
                        stderr=subprocess.STDOUT,
                        start_new_session=True,
                    )

                # Write initial PID immediately after process creation
                service_name = f"model-{model_name}"
                self.process_mgr.write_pid(proc.pid, service_name)

            port = model_config.get("port")
            host = model_config.get("ip", "127.0.0.1")
            self.logger.info(
                f"Waiting up to {startup_timeout} seconds for model {model_name} "
                f"readiness on {host}:{port}"
            )
            ready = (
                self.process_mgr.wait_for_tcp_port(
                    service_name, host, int(port), timeout=startup_timeout
                )
                if port
                else self.process_mgr.wait_for_service(
                    service_name, timeout=startup_timeout
                )
            )
            if ready:
                pid = self.process_mgr.read_pid(service_name)
                self.logger.info(
                    f"Model {model_name} started with PID {pid} and is listening on {host}:{port}"
                )
                return True
            else:
                self._log_start_failure(
                    model_name,
                    host,
                    port,
                    startup_timeout,
                    log_file,
                    self.process_mgr.is_running(service_name),
                )
                self.stop(model_name)
                return False

        except Exception as e:
            self.logger.error(f"Error starting model {model_name}: {e}", exc_info=True)
            return False

    def _start_all(self, timeout: Optional[int] = None) -> bool:
        """Start all models concurrently and skip ones without model directories."""
        from concurrent.futures import ThreadPoolExecutor, as_completed

        self.logger.info("Starting all models...")
        results = {}
        started_models = []
        failed_models = []
        skipped_models = []

        with ThreadPoolExecutor(max_workers=3) as executor:
            future_to_model = {
                executor.submit(self.start, model_name, timeout): model_name
                for model_name in self._ordered_model_names()
            }

            for future in as_completed(future_to_model):
                model_name = future_to_model[future]
                try:
                    result = future.result()
                    results[model_name] = result

                    if not self._model_directory_exists(model_name):
                        skipped_models.append(model_name)
                    elif result:
                        started_models.append(model_name)
                    else:
                        failed_models.append(model_name)
                except Exception as e:
                    self.logger.error(f"Error starting model {model_name}: {e}")
                    results[model_name] = False
                    failed_models.append(model_name)

        started = len(started_models)
        total = len(results)
        summary_lines = [
            "=" * 50,
            "Model Startup Summary:",
            "=" * 50,
        ]

        if skipped_models:
            summary_lines.append(f"✓ Skipped (optional): {', '.join(skipped_models)}")
        if failed_models:
            summary_lines.append(f"✗ Failed: {', '.join(failed_models)}")

        summary_lines.append(f"✓ Started: {started}/{total - len(skipped_models)} models")
        summary_lines.append("=" * 50)

        if started_models:
            summary_lines.append(f"Started: {', '.join(started_models)}")
        else:
            summary_lines.append("Started: none")
        if skipped_models:
            summary_lines.append(f"Skipped (missing model directory): {', '.join(skipped_models)}")
        if failed_models:
            summary_lines.append(f"Failed: {', '.join(failed_models)}")
        summary_lines.append(f"Started: {started}/{max(0, total - len(skipped_models))} models")
        summary_lines.append("=" * 50)

        summary_lines = [
            "=" * 50,
            "Model Startup Summary:",
            "=" * 50,
        ]
        if started_models:
            summary_lines.append(f"Started: {', '.join(started_models)}")
        else:
            summary_lines.append("Started: none")
        if skipped_models:
            summary_lines.append(f"Skipped (missing model directory): {', '.join(skipped_models)}")
        if failed_models:
            summary_lines.append(f"Failed: {', '.join(failed_models)}")
        summary_lines.append(
            f"Summary: {len(started_models)} started, {len(skipped_models)} skipped, {len(failed_models)} failed"
        )
        summary_lines.append("=" * 50)

        for line in summary_lines:
            self.logger.info(line)

        return len(failed_models) == 0

    def stop(self, model_name: str) -> bool:
        """Stop model service"""
        if model_name == "all":
            return self._stop_all()

        if model_name not in self.config.models:
            self.logger.error(f"Unknown model: {model_name}")
            return False

        service_name = f"model-{model_name}"

        if not self.process_mgr.is_running(service_name):
            self.logger.info(f"Model {model_name} is not running")
            self.process_mgr.remove_pid(service_name)
            return True

        self.logger.info(f"Stopping model service: {model_name}")
        pid = self.process_mgr.read_pid(service_name)

        if not pid:
            # Reported as running but nothing to signal: record it instead of
            # claiming a clean stop.
            self.logger.warning(
                f"Model {model_name} is reported as running but has no readable PID file; "
                "clearing stale PID state only"
            )

        if pid:
            self.logger.info(f"Sending graceful shutdown to model {model_name} PID {pid}")
            # Try graceful shutdown first
            self.process_mgr.kill_process(pid, force=False)
            time.sleep(3)

            # Check if still running
            if self.process_mgr.is_running(service_name):
                self.logger.info(f"Force killing model {model_name}...")
                self.process_mgr.kill_process(pid, force=True)

                deadline = time.monotonic() + 5
                while self.process_mgr.is_running(service_name):
                    if time.monotonic() >= deadline:
                        self.logger.error(f"Model {model_name} PID {pid} did not stop")
                        return False
                    time.sleep(0.1)

        self.process_mgr.remove_pid(service_name)
        self.logger.info(f"Model {model_name} stopped")
        return True

    def _stop_all(self) -> bool:
        """Stop all models concurrently"""
        from concurrent.futures import ThreadPoolExecutor, as_completed

        self.logger.info("Stopping all models...")
        results = {}
        running_before = {
            model_name: self.process_mgr.is_running(f"model-{model_name}")
            for model_name in self._ordered_model_names()
        }
        stopped_models = []
        already_stopped_models = []
        failed_models = []

        # Use ThreadPoolExecutor for concurrent shutdown
        with ThreadPoolExecutor(max_workers=3) as executor:
            # Submit all model stop tasks
            future_to_model = {
                executor.submit(self.stop, model_name): model_name
                for model_name in self._ordered_model_names()
            }

            # Collect results as they complete
            for future in as_completed(future_to_model):
                model_name = future_to_model[future]
                try:
                    result = future.result()
                    results[model_name] = result
                    if result:
                        if running_before.get(model_name, False):
                            stopped_models.append(model_name)
                        else:
                            already_stopped_models.append(model_name)
                    else:
                        failed_models.append(model_name)
                except Exception as e:
                    self.logger.error(f"Error stopping model {model_name}: {e}")
                    results[model_name] = False
                    failed_models.append(model_name)

        summary_lines = [
            "=" * 50,
            "Model Stop Summary:",
            "=" * 50,
        ]
        if stopped_models:
            summary_lines.append(f"Stopped: {', '.join(stopped_models)}")
        else:
            summary_lines.append("Stopped: none")
        if already_stopped_models:
            summary_lines.append(f"Already stopped: {', '.join(already_stopped_models)}")
        if failed_models:
            summary_lines.append(f"Failed: {', '.join(failed_models)}")
        summary_lines.append(
            f"Summary: {len(stopped_models)} stopped, {len(already_stopped_models)} already stopped, {len(failed_models)} failed"
        )
        summary_lines.append("=" * 50)
        for line in summary_lines:
            self.logger.info(line)
        return all(results.values())

    def status(self) -> List[Dict]:
        """Get all model statuses"""
        statuses = []
        for model_name in self._ordered_model_names():
            service_name = f"model-{model_name}"
            is_running = self.process_mgr.is_running(service_name)
            pid = self.process_mgr.read_pid(service_name)
            if pid and not is_running:
                self.process_mgr.remove_pid(service_name)
                pid = None
            model_config = self.config.models.get(model_name, {})
            port = model_config.get("port", 0)

            statuses.append({
                "model": model_name,
                "running": is_running,
                "pid": pid,
                "port": port if port else None,
            })

        return statuses



def print_status(status):
    """Print service status"""
    if isinstance(status, list):
        print("-" * 50)
        print(f"{'Model':<15} {'Status':<10} {'PID':<10} {'Port':<8}")
        print("-" * 50)
        for s in status:
            state = "Running" if s["running"] else "Stopped"
            pid = str(s["pid"]) if s["pid"] else "-"
            port = str(s.get("port")) if s.get("port") else "-"
            print(f"{s['model']:<15} {state:<10} {pid:<10} {port:<8}")
        print("-" * 50)
    else:
        print("-" * 50)
        print(f"Service: {status['service']}")
        print(f"Status: {'Running' if status['running'] else 'Stopped'}")
        if status['pid']:
            print(f"PID: {status['pid']}")
        print(f"Bind: {status['bind']}")
        print("-" * 50)


def print_resource_table(result, check=False):
    resources = result.get("resources", []) if check else result.get("models", [])
    if check:
        print(f"Release: {result.get('release', '-')}")
        headers = ("NAME", "STATE", "MODEL_VERSION", "RESOURCE_VERSION", "SIZE", "DIGEST", "NOTE")
        rows = [(item.get("name", "-"), item.get("state", "-"),
                 ("-" if item.get("kind") == "runtime" else item.get("model_version") or "unknown"),
                 item.get("version", "-"),
                 str(item.get("size") or "-"), (item.get("digest") or "-")[:20], item.get("note", ""))
                for item in resources]
    else:
        headers = ("NAME", "STATUS", "SERVICE", "MODEL_VERSION", "RESOURCE_VERSION", "SIZE", "PROGRESS", "NOTE")
        rows = []
        for item in resources:
            done, total = item.get("bytes_done"), item.get("bytes_total")
            progress = f"{done}/{total}" if done and total else "-"
            rows.append((item.get("name", "-"), item.get("status", "-"), item.get("service_status", "-"),
                         item.get("model_version") or "unknown",
                         item.get("version", "-"), str(item.get("size") or "-"), progress, item.get("note", "")))
    print("  ".join(headers))
    print("  ".join("-" * len(header) for header in headers))
    for row in rows:
        print("  ".join(str(value) for value in row))


def main():
    parser = argparse.ArgumentParser(
        description="TDgpt Taosanode Service Manager",
        formatter_class=argparse.RawDescriptionHelpFormatter,
        epilog="""
Examples:
    %(prog)s start                    # Start taosanode
    %(prog)s stop                     # Stop taosanode
    %(prog)s status                   # Show status
    %(prog)s model-start tdtsfm       # Start tdtsfm model
    %(prog)s model-start all          # Start all models
    %(prog)s model-stop all           # Stop all models
    %(prog)s wait-ready               # Wait until taosanode /status reports ready
    %(prog)s install-service          # Install Windows service
    %(prog)s uninstall-service        # Uninstall Windows service
    %(prog)s start-service            # Start Windows service
    %(prog)s stop-service             # Stop Windows service
        """
    )

    parser.add_argument(
        "command",
        choices=["start", "stop", "status", "model-start", "model-stop", "model-status", "wait-ready",
                 "resource-import", "resource-check", "resource-updates", "resource-apply",
                 "resource-list", "resource-verify", "resource-delete", "install-service",
                 "uninstall-service", "start-service", "stop-service", "runtime-status",
                 "runtime-upgrade", "runtime-upgrade-status", "runtime-upgrade-recover", "runtime-upgrade-run",
                 "runtime-maintenance-status", "runtime-snapshots", "runtime-snapshots-cleanup"],
        help="Command to execute"
    )
    parser.add_argument(
        "target",
        nargs="?",
        help="Target for model commands (model name or 'all')"
    )
    parser.add_argument(
        "-c", "--config",
        help="Path to taosanode.config.py"
    )
    parser.add_argument(
        "--foreground",
        action="store_true",
        help="Run in foreground (for service mode)"
    )
    parser.add_argument(
        "--full-preflight",
        action="store_true",
        help="Run the full lib.app import preflight before startup"
    )
    parser.add_argument(
        "--timeout",
        type=int,
        default=None,
        help="Timeout in seconds for service readiness or model startup"
    )
    parser.add_argument(
        "--package",
        action="append",
        default=[],
        help="Local TSFM runtime or single-model resource archive for resource-import"
    )
    parser.add_argument(
        "--expected-sha256",
        default="",
        help="Expected SHA-256 for a single resource archive"
    )
    parser.add_argument(
        "--replace",
        action="store_true",
        help="Replace an existing dynamic resource after staging validation"
    )
    parser.add_argument(
        "--python-runtime-dir",
        help="Host Python runtime directory used to relocate imported TSFM venvs",
    )
    parser.add_argument("--apply", action="store_true", help="Delete eligible historical runtime snapshots")
    parser.add_argument("--release", default=None, help="Resource release version or manifest URL")
    parser.add_argument(
        "--resource-base-url",
        default=None,
        help="Base URL hosting TDgpt TSFM releases",
    )
    parser.add_argument("--format", choices=["table", "json"], default="table")
    parser.add_argument(
        "--log-level",
        type=_resolve_log_level,
        default=logging.INFO,
        metavar="{debug,info,warning,error,critical}",
        help="Log level for the service log and stderr (default: info)",
    )


    args = parser.parse_args()

    # Handlers copy the level when they are constructed, so install the requested
    # level before the first logger (and therefore the first handler) exists.
    _set_log_level(args.log_level)

    # Log the request before anything else, so even a config-loading failure is
    # traceable back to the invocation that caused it.
    logger = get_logger()
    logger.info(
        "Invoked: command=%s target=%s config=%s argv=%s",
        args.command,
        args.target or "-",
        args.config or "<default>",
        " ".join(sys.argv[1:]),
    )

    # Initialize
    config = Config(args.config)
    try:
        if args.command == "runtime-upgrade-run":
            from runtime_upgrade import run_upgrade_task
            model_service = ModelService(config, ProcessManager(config))
            result = run_upgrade_task(config, args.target, model_service)
            print(json.dumps(result, indent=2))
        elif args.command in {"model-start", "model-stop", "resource-import", "resource-apply", "resource-delete",
                              "runtime-upgrade", "runtime-upgrade-recover", "runtime-snapshots", "runtime-snapshots-cleanup"}:
            with lifecycle_lock(config.resource_dir):
                if args.command not in {"runtime-upgrade", "runtime-upgrade-recover"}:
                    from runtime_upgrade import RuntimeUpgrade
                    RuntimeUpgrade(config).guard()
                execute_command(args, config)
        else:
            execute_command(args, config)
        # Report-only commands (status/model-status/resource-list) return normally
        # instead of exiting, so record their outcome here.
        logger.info("Command %s completed (target=%s)", args.command, args.target or "-")
    except ResourceBusyError as exc:
        # Transient by definition: report the retryable code before the generic
        # resource-error handler turns it into a plain failure.
        logger.error("Command %s aborted (busy): %s", args.command, exc)
        sys.exit(EXIT_TEMPFAIL)
    except ResourceImportError as exc:
        logger.error("Command %s aborted: %s", args.command, exc)
        sys.exit(EXIT_CONFLICT)
    except SystemExit as exc:
        # One standardized outcome line per command: a failing invocation used to
        # leave nothing but an exit code in the log.
        if exc.code in (None, 0):
            logger.info("Command %s succeeded (target=%s)", args.command, args.target or "-")
        else:
            logger.error(
                "Command %s failed with exit code %s (target=%s)",
                args.command,
                exc.code,
                args.target or "-",
            )
        raise
    except Exception:
        logger.exception("Command %s crashed (target=%s)", args.command, args.target or "-")
        raise


def execute_command(args, config):
    process_mgr = ProcessManager(config)
    taosanode = TaosanodeService(config, process_mgr)
    models = ModelService(config, process_mgr)
    logger = get_logger()

    # Execute command
    if args.command.startswith("runtime-"):
        from runtime_upgrade import RuntimeUpgrade
        upgrade = RuntimeUpgrade(config, models)
        if args.command == "runtime-maintenance-status":
            task = upgrade.latest()
            result = {"task": upgrade.status(task["task_id"]) if task else None}
        elif args.command == "runtime-status":
            result = upgrade.inventory(args.release or "", args.resource_base_url or config.resource_base_url)
        elif args.command == "runtime-upgrade-status":
            result = upgrade.status(args.target)
        elif args.command in {"runtime-snapshots", "runtime-snapshots-cleanup"}:
            result = upgrade.snapshots(apply=args.command == "runtime-snapshots-cleanup" and args.apply)
        else:
            if args.command == "runtime-upgrade-recover":
                result = upgrade.queue_recovery(args.target)
            else:
                if not args.expected_sha256:
                    raise ResourceImportError("--expected-sha256 from runtime-status is required")
                result = upgrade.queue(args.release, args.resource_base_url or config.resource_base_url,
                                       args.expected_sha256)
            if result["status"] != "queued":
                print(json.dumps(result, indent=2))
                return
            child = [sys.executable, str(Path(__file__).resolve()), "runtime-upgrade-run", result["task_id"]]
            if args.config:
                child.extend(["--config", args.config])
            options = {"start_new_session": True} if os.name != "nt" else {
                "creationflags": subprocess.DETACHED_PROCESS | subprocess.CREATE_NEW_PROCESS_GROUP,
            }
            try:
                subprocess.Popen(child, stdin=subprocess.DEVNULL, stdout=subprocess.DEVNULL,
                                 stderr=subprocess.DEVNULL, **options)
            except OSError as exc:
                upgrade.save(result, status="interrupted", phase="manual_intervention", error=str(exc))
                raise
        print(json.dumps(result, indent=2))
        return

    elif args.command == "start":
        success = taosanode.start(foreground=args.foreground, full_preflight=args.full_preflight)
        sys.exit(0 if success else 1)

    elif args.command == "stop":
        success = taosanode.stop()
        sys.exit(0 if success else 1)

    elif args.command == "status":
        status = taosanode.status()
        print_status(status)

    elif args.command == "model-start":
        if not args.target:
            logger.error("model-start requires a target (model name or 'all')")
            logger.error(f"Supported models: {', '.join(config.models.keys())}")
            sys.exit(1)
        success = models.start(args.target, timeout=args.timeout)
        sys.exit(0 if success else 1)

    elif args.command == "model-stop":
        if not args.target:
            logger.error("model-stop requires a target (model name or 'all')")
            sys.exit(1)
        success = models.stop(args.target)
        sys.exit(0 if success else 1)

    elif args.command == "model-status":
        status = models.status()
        # `--format json` keeps this usable as a machine-readable liveness
        # source (the RESTful service probes it before removing the shared
        # runtime, so it must not have to parse a table).
        if args.format == "json":
            print(json.dumps(status, indent=2))
        else:
            print_status(status)

    elif args.command == "resource-list":
        result = DynamicResourceManager(config).list_resources(args.target or "all")
        model_status = {item["model"]: item for item in models.status()}
        for item in result["models"]:
            status = model_status.get(item["name"], {})
            item["service_status"] = "running" if status.get("running") else "stopped"
            operation_status = item.get("operation_status")
            item["status"] = operation_status if operation_status in {
                "downloading", "verifying", "importing", "failed"
            } else (
                item["service_status"]
                if item["install_status"] == "installed"
                else item["install_status"]
            )
            item["pid"] = status.get("pid")
            item["port"] = status.get("port")
        if args.format == "json":
            print(json.dumps(result, indent=2))
        else:
            print_resource_table(result)

    elif args.command == "resource-updates":
        result = DynamicResourceManager(config).check_updates(args.release, args.resource_base_url or config.resource_base_url)
        if args.format == "json":
            print(json.dumps(result, indent=2))
        else:
            print(f"Release: {result['release']}")
            print("RESOURCE  LOCAL_STATE  LOCAL_VERSION  TARGET_VERSION  COMPARISON")
            for item in result["resources"]:
                local, target = item["installed"], item["target"] or {}
                print(item["name"], local["state"], local["version"] or "-", target.get("version") or "-", item["comparison"], sep="  ")

    elif args.command == "resource-check":
        try:
            result = DynamicResourceManager(config).check_release(
                args.release, args.resource_base_url or config.resource_base_url, args.target or "all"
            )
            if args.format == "json":
                print(json.dumps(result, indent=2))
            else:
                print_resource_table(result, check=True)
        except ResourceImportError as exc:
            logger.error(f"Dynamic resource check failed: {exc}")
            sys.exit(1)

    elif args.command == "resource-apply":
        try:
            if args.python_runtime_dir:
                config.python_runtime_dir = args.python_runtime_dir
            manager = DynamicResourceManager(config)
            target = args.target or "all"
            release = args.release
            if args.replace:
                running = {item["model"] for item in models.status() if item["running"]}
                base_url = args.resource_base_url or config.resource_base_url
                runtime_replace = not args.expected_sha256 and manager.requires_runtime_replacement(release, base_url, target)
                blocked = running if runtime_replace or target == "all" else running.intersection({target})
                if blocked:
                    scope = "all" if runtime_replace or target == "all" else ", ".join(sorted(blocked))
                    raise ResourceImportError(f"resource replacement requires stopped model workers: {scope}")
            result = manager.apply_release(
                release, args.resource_base_url or config.resource_base_url, target, args.replace,
                **({"expected_sha256": args.expected_sha256} if args.expected_sha256 else {}),
            )
            print(json.dumps(result, indent=2))
        except ResourceImportError as exc:
            logger.error(f"Dynamic resource apply failed: {exc}")
            sys.exit(_resource_error_exit_code(exc))

    elif args.command == "resource-verify":
        result = DynamicResourceManager(config).verify_resources(args.target or "all")
        print(json.dumps(result, indent=2))
        sys.exit(0 if result["valid"] else 1)

    elif args.command == "resource-delete":
        target = args.target or ""
        if not target:
            logger.error(f"resource-delete requires a model name or {SHARED_RUNTIME_NAME}")
            sys.exit(1)
        running = {item["model"] for item in models.status() if item["running"]}
        is_runtime_target = target in (SHARED_RUNTIME_NAME, "runtime")
        if is_runtime_target and running:
            logger.error(
                "cannot delete shared TSFM runtime while model workers are running: "
                + ", ".join(sorted(running))
            )
            sys.exit(EXIT_CONFLICT)
        if not is_runtime_target and target in running:
            logger.error(f"cannot delete running model worker: {target}")
            sys.exit(EXIT_CONFLICT)
        # No download check here: reaching this branch means we already hold the
        # lifecycle lock, and `resource apply` holds that same lock for its whole
        # run. So nothing can be mid-download, and any task file still marked
        # downloading/verifying/importing is residue from a dead operation (it is
        # cleared by the deletion below, see _clear_deleted_state).
        try:
            result = DynamicResourceManager(config).delete_resource(target)
            print(json.dumps(result, indent=2))
        except ResourceImportError as exc:
            logger.error(f"Dynamic resource deletion failed: {exc}")
            sys.exit(_resource_error_exit_code(exc))
        sys.exit(0)

    elif args.command == "resource-import":
        if not args.package:
            logger.error("resource-import requires at least one --package")
            sys.exit(1)
        if args.expected_sha256 and len(args.package) != 1:
            logger.error("--expected-sha256 requires exactly one --package")
            sys.exit(1)
        try:
            if args.replace:
                manager = DynamicResourceManager(config)
                running = {item["model"] for item in models.status() if item["running"]}
                replacement_names = set()
                replace_runtime = False
                for package in args.package:
                    kind, name = manager._classify(Path(package))
                    replace_runtime = replace_runtime or kind == "runtime"
                    replacement_names.add(name)
                blocked = running if replace_runtime else running.intersection(replacement_names)
                if blocked:
                    scope = "all" if replace_runtime else ", ".join(sorted(blocked))
                    raise ResourceImportError(f"resource replacement requires stopped model workers: {scope}")
            if args.python_runtime_dir:
                config.python_runtime_dir = args.python_runtime_dir
            result = DynamicResourceManager(config).import_packages(
                args.package, args.expected_sha256, args.replace
            )
            print(json.dumps(result, indent=2))
            sys.exit(0)
        except ResourceImportError as exc:
            logger.error(f"Dynamic resource import failed: {exc}")
            sys.exit(1)

    elif args.command == "wait-ready":
        success = taosanode.wait_ready(
            timeout=args.timeout or config.timeouts["service_startup"]
        )
        sys.exit(0 if success else 1)

    elif args.command == "install-service":
        success = taosanode.install_service()
        sys.exit(0 if success else 1)

    elif args.command == "uninstall-service":
        success = taosanode.uninstall_service()
        sys.exit(0 if success else 1)

    elif args.command == "start-service":
        success = taosanode.start_service()
        sys.exit(0 if success else 1)

    elif args.command == "stop-service":
        success = taosanode.stop_service()
        sys.exit(0 if success else 1)


if __name__ == "__main__":
    main()

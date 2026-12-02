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

"""Keep the server thread pool large enough to feed the request limiter queue."""

import importlib.util
import logging
import multiprocessing
import os
import re
import sys
from unittest import mock

import pytest

sys.path.append(os.path.join(os.path.dirname(os.path.abspath(__file__)), ".."))

import lib.app as app_module
from lib import conf as conf_module
from lib.conf import Configure


class _StubConf:
    """Minimal Configure stand-in exposing only what the capacity check reads."""

    path = "/etc/taos/taosanode.config.py"

    def __init__(self, threads):
        self._threads = threads

    def get_server_threads(self):
        return self._threads

    def get_limit_reserve_threads(self):
        return 2


@pytest.fixture
def restore_configure():
    """Restore the Configure singleton so a temporary config file cannot leak."""
    previous_path = Configure.get_instance().path
    try:
        yield
    finally:
        Configure.init(previous_path)


def _write_config(tmp_path, body):
    path = tmp_path / "taosanode.config.py"
    path.write_text(body, encoding="utf-8")
    return str(path)


def test_get_server_threads_reads_gunicorn_threads(tmp_path, restore_configure):
    config_path = _write_config(
        tmp_path,
        "max_concurrent_requests = 8\n"
        "max_queued_requests = 64\n"
        "queue_wait_timeout = 30\n"
        "threads = 74\n",
    )

    with mock.patch("platform.system", return_value="Linux"):
        conf = Configure.init(config_path)

        assert conf.get_server_threads() == 74


def test_get_server_threads_reads_waitress_threads_on_windows(tmp_path, restore_configure):
    config_path = _write_config(
        tmp_path,
        "max_concurrent_requests = 8\n"
        "max_queued_requests = 64\n"
        "threads = 10\n"
        "waitress_config = {'threads': 74, 'channel_timeout': 1200}\n",
    )

    with mock.patch("platform.system", return_value="Windows"):
        conf = Configure.init(config_path)

        assert conf.get_server_threads() == 74


def test_get_server_threads_returns_none_when_not_declared(tmp_path, restore_configure):
    config_path = _write_config(tmp_path, "max_concurrent_requests = 8\n")

    with mock.patch("platform.system", return_value="Linux"):
        conf = Configure.init(config_path)

        assert conf.get_server_threads() is None


def test_capacity_check_reports_undersized_thread_pool(caplog):
    with caplog.at_level(logging.ERROR):
        app_module._check_server_thread_capacity(_StubConf(threads=4), max_concurrent=8, max_queued=64)

    assert "server threads (4)" in caplog.text


def test_capacity_check_is_quiet_when_thread_pool_fits(caplog, monkeypatch):
    monkeypatch.delenv("SERVER_SOFTWARE", raising=False)
    monkeypatch.delenv("TDGPT_CONF", raising=False)

    with caplog.at_level(logging.DEBUG):
        app_module._check_server_thread_capacity(_StubConf(threads=74), max_concurrent=8, max_queued=64)

    assert caplog.text == ""


def test_capacity_check_warns_when_gunicorn_config_file_is_unknown(caplog, monkeypatch):
    monkeypatch.setenv("SERVER_SOFTWARE", "gunicorn/23.0.0")
    monkeypatch.delenv("TDGPT_CONF", raising=False)

    with caplog.at_level(logging.WARNING):
        app_module._check_server_thread_capacity(_StubConf(threads=74), max_concurrent=8, max_queued=64)

    assert "TDGPT_CONF is unset" in caplog.text


def test_capacity_check_accepts_missing_threads_setting(caplog, monkeypatch):
    """A bare config declares no pool size; that must not be reported as a fault."""
    monkeypatch.delenv("SERVER_SOFTWARE", raising=False)
    monkeypatch.delenv("TDGPT_CONF", raising=False)

    with caplog.at_level(logging.DEBUG):
        app_module._check_server_thread_capacity(_StubConf(threads=None), max_concurrent=8, max_queued=64)

    assert caplog.text == ""


def _load_config_module(config_path):
    spec = importlib.util.spec_from_file_location("taosanode_config_loaded", config_path)
    config_module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(config_module)
    return config_module


def _load_shipped_config():
    config_path = os.path.join(os.path.dirname(__file__), "..", "cfg", "taosanode.config.py")
    return _load_config_module(config_path)


def test_fallbacks_match_shipped_config_defaults():
    """An upgrade keeps the old config file, so its missing keys fall back to these values."""
    shipped = _load_shipped_config()

    assert conf_module.DEFAULT_REQUEST_LIMITER_ENABLED == shipped.request_limiter_enabled
    assert conf_module.DEFAULT_MAX_CONCURRENT_REQUESTS == shipped.max_concurrent_requests
    assert conf_module.DEFAULT_MAX_QUEUED_REQUESTS == shipped.max_queued_requests
    assert conf_module.DEFAULT_QUEUE_WAIT_RATIO == shipped.queue_wait_ratio
    assert conf_module.DEFAULT_QUEUE_WAIT_MIN == shipped.queue_wait_min
    assert conf_module.DEFAULT_QUEUE_WAIT_MAX == shipped.queue_wait_max
    assert conf_module.DEFAULT_CALLER_TIMEOUT == shipped.caller_default_timeout
    assert conf_module.DEFAULT_LIMIT_RESERVE_THREADS == shipped.limit_reserve_threads


def test_getters_use_fallbacks_when_config_omits_limits(tmp_path, restore_configure):
    config_path = _write_config(tmp_path, "log_level = 'INFO'\n")

    conf = Configure.init(config_path)

    assert conf.get_request_limiter_enabled() == conf_module.DEFAULT_REQUEST_LIMITER_ENABLED
    assert conf.get_max_concurrent_requests() == conf_module.DEFAULT_MAX_CONCURRENT_REQUESTS
    assert conf.get_max_queued_requests() == conf_module.DEFAULT_MAX_QUEUED_REQUESTS
    assert conf.get_queue_wait_ratio() == conf_module.DEFAULT_QUEUE_WAIT_RATIO
    assert conf.get_queue_wait_min() == conf_module.DEFAULT_QUEUE_WAIT_MIN
    assert conf.get_queue_wait_max() == conf_module.DEFAULT_QUEUE_WAIT_MAX
    assert conf.get_caller_default_timeout() == conf_module.DEFAULT_CALLER_TIMEOUT
    assert conf.get_legacy_queue_wait_timeout() is None


def test_queue_wait_ratio_rejects_a_boolean(tmp_path, restore_configure):
    """A bool must not pass as 1.0 when the integer getters already refuse it."""
    config_path = _write_config(tmp_path, "queue_wait_ratio = True\n")

    conf = Configure.init(config_path)

    with pytest.raises(ValueError, match="got bool"):
        conf.get_queue_wait_ratio()


def test_queue_wait_range_is_validated(tmp_path, restore_configure):
    config_path = _write_config(
        tmp_path,
        "queue_wait_min = 200\nqueue_wait_max = 100\n",
    )

    conf = Configure.init(config_path)

    with pytest.raises(ValueError, match="queue_wait_min"):
        conf.validate_request_limiter_settings()


def test_legacy_queue_wait_timeout_is_reported_separately(tmp_path, restore_configure):
    config_path = _write_config(tmp_path, "queue_wait_timeout = 30\n")

    conf = Configure.init(config_path)

    assert conf.get_legacy_queue_wait_timeout() == 30


def test_disabled_init_skips_validation(caplog):
    """A kill switch must not be blocked by the values it turns off."""

    class _DisabledConf:
        def get_request_limiter_enabled(self):
            return False

        def validate_request_limiter_settings(self):
            raise AssertionError("must not validate settings while disabled")

        def get_inert_request_limiter_settings(self):
            return {"max_concurrent_requests": 0}

    original_limiter = app_module._request_limiter
    try:
        with caplog.at_level(logging.WARNING):
            app_module._init_request_limiter(_DisabledConf())
        assert app_module._request_limiter is None
    finally:
        app_module._request_limiter = original_limiter

    assert "admission control is disabled" in caplog.text
    assert "max_concurrent_requests=0" in caplog.text


def test_request_limiter_env_override_wins(tmp_path, restore_configure, monkeypatch):
    config_path = _write_config(tmp_path, "request_limiter_enabled = True\n")
    conf = Configure.init(config_path)

    monkeypatch.setenv("TDGPT_REQUEST_LIMITER", "off")
    assert conf.get_request_limiter_enabled() is False

    monkeypatch.setenv("TDGPT_REQUEST_LIMITER", "on")
    assert conf.get_request_limiter_enabled() is True

    monkeypatch.setenv("TDGPT_REQUEST_LIMITER", "sometimes")
    with pytest.raises(ValueError, match="on or off"):
        conf.get_request_limiter_enabled()


@pytest.mark.parametrize("enabled", [True, False])
def test_thread_pool_follows_the_switch(tmp_path, enabled):
    """The pool covers the queue when on, and returns to its pre-limiter size when off."""
    shipped = os.path.join(os.path.dirname(__file__), "..", "cfg", "taosanode.config.py")
    source = os.path.join(tmp_path, "taosanode.config.py")
    with open(shipped, encoding="utf-8") as handle:
        body = handle.read()
    body, replaced = re.subn(
        r"^request_limiter_enabled = (?:True|False)$",
        f"request_limiter_enabled = {enabled}",
        body,
        flags=re.MULTILINE,
    )
    assert replaced == 1, "the shipped config must declare request_limiter_enabled once"
    with open(source, "w", encoding="utf-8") as handle:
        handle.write(body)

    config_module = _load_config_module(source)

    assert config_module.request_limiter_enabled is enabled
    if enabled:
        required = (
            config_module.max_concurrent_requests
            + config_module.max_queued_requests
            + config_module.limit_reserve_threads
        )
        assert config_module.threads >= required
    else:
        # Disabled means the pre-limiter size, otherwise switching the limiter off
        # keeps paying for a thread pool it no longer has a queue to feed.
        assert config_module.threads == max(multiprocessing.cpu_count() // 8 + 1, 2)

    # Windows and Linux must not disagree: both derive their pool from the same
    # expression, so one number covers both platform roles.
    assert config_module.waitress_config["threads"] == config_module.threads

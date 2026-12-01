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

import contextlib
import importlib.util
import logging
import os
import sys
import threading
import time
from unittest import mock

import pytest

sys.path.append(os.path.join(os.path.dirname(os.path.abspath(__file__)), ".."))

import lib.app as app_module
from lib.app import app
from lib.request_limiter import RequestLimiter


@contextlib.contextmanager
def _client_with_limiter(max_concurrent, max_queued, wait=0):
    original_limiter = app_module._request_limiter
    original_testing = app.testing
    app.testing = True
    app_module._request_limiter = RequestLimiter(max_concurrent, max_queued, wait)
    try:
        yield app.test_client()
    finally:
        app_module._request_limiter = original_limiter
        app.testing = original_testing


def test_saturated_analysis_route_returns_503_with_retry_after():
    with _client_with_limiter(max_concurrent=1, max_queued=0, wait=0) as client:
        assert app_module._request_limiter.acquire()
        try:
            resp = client.post("/series-diagnosis", json={"algo": "mad", "data": []})
            assert resp.status_code == 503
            assert resp.headers["Retry-After"] == "5"
            assert resp.json["rows"] == -1
            assert "busy" in resp.json["msg"]
        finally:
            app_module._request_limiter.release()


def test_queue_full_rejection_reports_no_wait(caplog):
    """A full queue rejects without waiting, so the short retry hint is honest."""
    with _client_with_limiter(max_concurrent=1, max_queued=0, wait=0) as client:
        assert app_module._request_limiter.acquire()
        try:
            with caplog.at_level(logging.WARNING):
                resp = client.post("/series-diagnosis", json={"algo": "mad", "data": []})
        finally:
            app_module._request_limiter.release()

    assert resp.status_code == 503
    assert resp.headers["Retry-After"] == "5"
    assert "request queue is full" in caplog.text


def test_wait_timeout_rejection_reports_the_spent_budget(caplog):
    """A request that waited the whole budget is not told to retry in 5s."""
    with _client_with_limiter(max_concurrent=1, max_queued=1, wait=0.4) as client:
        assert app_module._request_limiter.acquire()
        try:
            with caplog.at_level(logging.WARNING):
                resp = client.post("/series-diagnosis", json={"algo": "mad", "data": []})
        finally:
            app_module._request_limiter.release()

    assert resp.status_code == 503
    assert resp.headers["Retry-After"] == "1"
    assert "after waiting 0.4s" in caplog.text


def test_status_answers_while_analysis_cap_is_full():
    with _client_with_limiter(max_concurrent=1, max_queued=0, wait=0) as client:
        assert app_module._request_limiter.acquire()
        try:
            assert client.get("/status").status_code == 200
        finally:
            app_module._request_limiter.release()


def test_slot_is_released_after_handler_raises():
    with _client_with_limiter(max_concurrent=1, max_queued=0, wait=0) as client:
        with mock.patch.object(app_module, "handle_series_diagnosis", side_effect=RuntimeError("boom")):
            app.config["PROPAGATE_EXCEPTIONS"] = False
            try:
                client.post("/series-diagnosis", json={"algo": "mad", "data": []})
            finally:
                app.config["PROPAGATE_EXCEPTIONS"] = True
        assert app_module._request_limiter.acquire()
        app_module._request_limiter.release()


def test_slot_is_released_after_successful_request():
    with _client_with_limiter(max_concurrent=1, max_queued=0, wait=0) as client:
        client.post("/series-diagnosis", json={"algo": "mad", "data": []})
        assert app_module._request_limiter.acquire()
        app_module._request_limiter.release()


def test_rejected_request_does_not_release_a_held_slot():
    with _client_with_limiter(max_concurrent=1, max_queued=0, wait=0) as client:
        limiter = app_module._request_limiter
        assert limiter.acquire()
        try:
            assert client.post("/series-diagnosis", json={}).status_code == 503
            assert not limiter.acquire()
        finally:
            limiter.release()


def test_concurrent_requests_are_capped_at_limit():
    with _client_with_limiter(max_concurrent=2, max_queued=5, wait=10) as client:
        gate = threading.Event()
        peak = {"now": 0, "max": 0}
        lock = threading.Lock()
        barrier = threading.Barrier(5)

        def slow_handler(_request):
            with lock:
                peak["now"] += 1
                peak["max"] = max(peak["max"], peak["now"])
            gate.wait(2)
            with lock:
                peak["now"] -= 1
            return {"rows": 1}

        results = []
        with mock.patch.object(app_module, "handle_series_diagnosis", side_effect=slow_handler):

            def call():
                barrier.wait()
                results.append(client.post("/series-diagnosis", json={}).status_code)

            threads = [threading.Thread(target=call) for _ in range(5)]
            for t in threads:
                t.start()
            for _ in range(50):
                with lock:
                    if peak["now"] == 2:
                        break
                time.sleep(0.02)
            gate.set()
            for t in threads:
                t.join(5)

        assert peak["max"] == 2
        assert results.count(503) == 0
        assert results.count(200) == 5


def _load_config_module(config_path):
    spec = importlib.util.spec_from_file_location("config", config_path)
    config_module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(config_module)
    return config_module


def test_limiter_config_mapping():
    config_path = os.path.join(os.path.dirname(__file__), "..", "cfg", "taosanode.config.py")
    config_module = _load_config_module(config_path)

    with _client_with_limiter(
        max_concurrent=config_module.max_concurrent_requests,
        max_queued=config_module.max_queued_requests,
        wait=config_module.queue_wait_timeout,
    ):
        assert app_module._request_limiter._max_concurrent == config_module.max_concurrent_requests
        assert app_module._request_limiter._max_queued == config_module.max_queued_requests
        assert app_module._request_limiter._queue_wait_timeout == config_module.queue_wait_timeout


def test_config_rejects_non_finite_timeout(monkeypatch):
    from lib.conf import Configure

    conf = Configure.get_instance()
    monkeypatch.setitem(conf._conf, "queue_wait_timeout", float('nan'))
    with pytest.raises(ValueError, match="a number"):
        conf.get_queue_wait_timeout()

    monkeypatch.setitem(conf._conf, "queue_wait_timeout", float('inf'))
    with pytest.raises(ValueError, match="a number"):
        conf.get_queue_wait_timeout()


def test_config_rejects_non_finite_concurrent(monkeypatch):
    from lib.conf import Configure

    conf = Configure.get_instance()
    monkeypatch.setitem(conf._conf, "max_concurrent_requests", float('inf'))
    with pytest.raises(ValueError, match="an integer"):
        conf.get_max_concurrent_requests()


def test_config_rejects_bool(monkeypatch):
    from lib.conf import Configure

    conf = Configure.get_instance()
    monkeypatch.setitem(conf._conf, "max_concurrent_requests", True)
    with pytest.raises(ValueError, match="bool"):
        conf.get_max_concurrent_requests()

    monkeypatch.setitem(conf._conf, "max_queued_requests", False)
    with pytest.raises(ValueError, match="bool"):
        conf.get_max_queued_requests()


# POST routes deliberately exempt from admission control: they orchestrate model
# lifecycle instead of running an analysis. A new POST route must either carry
# @_limited or be listed here, which makes a forgotten decorator fail below.
_NON_ANALYSIS_POST_ENDPOINTS = {
    "deploy_model",
    "undeploy_model",
    "handle_delete_foundation_model_req",
    "handle_download_foundation_model_req",
    "handle_download_start_foundation_model_req",
    "handle_delete_foundation_runtime_req",
    "handle_download_foundation_runtime_req",
    "handle_start_foundation_model_req",
    "handle_stop_foundation_model_req",
    "handle_upgrade_foundation_runtime_req",
    "handle_recover_runtime_upgrade_req",
}


def test_every_analysis_route_is_limited():
    """Every POST route is either @_limited or explicitly exempt.

    12 handlers serve 13 analysis rules: ``/tool/batch`` and
    ``/api/v1/analysis/batch`` share ``handle_batch_req``. Walking the URL map
    instead of comparing against a hardcoded set is what catches a route added
    later without the decorator, where both sets would stay unchanged.
    """
    analysis_endpoints = set()
    for rule in app.url_map.iter_rules():
        if "POST" not in rule.methods or rule.endpoint in _NON_ANALYSIS_POST_ENDPOINTS:
            continue

        analysis_endpoints.add(rule.endpoint)
        assert rule.endpoint in app_module._limited_endpoints, (
            f"POST {rule} ({rule.endpoint}) is not marked @_limited"
        )

    assert analysis_endpoints == app_module._limited_endpoints


def test_all_maintenance_routes_are_decorated():
    """Contract test: all 7 foundation-model maintenance routes must be in _maintenance_endpoints."""
    expected_endpoints = {
        "handle_download_foundation_model_req",
        "handle_download_start_foundation_model_req",
        "handle_start_foundation_model_req",
        "handle_stop_foundation_model_req",
        "handle_delete_foundation_model_req",
        "handle_download_foundation_runtime_req",
        "handle_delete_foundation_runtime_req",
    }
    assert app_module._maintenance_endpoints == expected_endpoints

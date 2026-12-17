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
import lib.request_limiter as limiter_module
from lib.app import app
from lib.conf import ANALY_MAX_TIMEOUT
from lib.request_limiter import RequestLimiter


class _StubConf:
    """Configure stand-in so route tests pin the budget knobs instead of the file."""

    path = "/etc/taos/taosanode.config.py"

    def __init__(
        self,
        ratio=0.9,
        wait_min=5.0,
        caller_default=60,
        legacy=None,
        enabled=True,
        max_concurrent=8,
        max_queued=32,
        threads=None,
        reserve=2,
    ):
        self._ratio = ratio
        self._wait_min = wait_min
        self._caller_default = caller_default
        self._legacy = legacy
        self._enabled = enabled
        self._max_concurrent = max_concurrent
        self._max_queued = max_queued
        self._threads = threads
        self._reserve = reserve

    def get_request_limiter_enabled(self):
        return self._enabled

    def validate_request_limiter_settings(self):
        return None

    def get_inert_request_limiter_settings(self):
        return {}

    def get_max_concurrent_requests(self):
        return self._max_concurrent

    def get_max_queued_requests(self):
        return self._max_queued

    def get_server_threads(self):
        return self._threads

    def get_limit_reserve_threads(self):
        return self._reserve

    def get_caller_default_timeout(self):
        return self._caller_default

    def get_queue_wait_ratio(self):
        return self._ratio

    def get_queue_wait_min(self):
        return self._wait_min

    def get_legacy_queue_wait_timeout(self):
        return self._legacy


class _StubConfigure:
    def __init__(self, conf):
        self._conf = conf

    def get_instance(self):
        return self._conf


@contextlib.contextmanager
def _client_with_limiter(max_concurrent, max_queued, wait=0, conf=None):
    original_limiter = app_module._request_limiter
    original_testing = app.testing
    app.testing = True
    app_module._request_limiter = RequestLimiter(max_concurrent, max_queued, wait)
    with mock.patch.object(app_module, "Configure", _StubConfigure(conf or _StubConf())):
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
            assert resp.json["reason"] == "QUEUE_FULL"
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
    assert resp.json["reason"] == "QUEUE_FULL"
    assert "request queue is full" in caplog.text


def test_wait_timeout_rejection_reports_the_spent_budget(caplog):
    """A request that waited the whole budget is not told to retry in 5s."""
    tight = _StubConf(caller_default=1, wait_min=0.0)
    with _client_with_limiter(max_concurrent=1, max_queued=1, wait=0, conf=tight) as client:
        assert app_module._request_limiter.acquire()
        try:
            with caplog.at_level(logging.WARNING):
                resp = client.post("/series-diagnosis", json={"algo": "mad", "data": []})
        finally:
            app_module._request_limiter.release()

    assert resp.status_code == 503
    assert resp.headers["Retry-After"] == "1"
    assert resp.json["reason"] == "QUEUE_TIMEOUT"
    assert "after waiting 0.9s" in caplog.text


def test_small_budget_is_admitted_when_a_slot_is_free():
    """A caller that cannot wait still runs while nothing else is running."""
    with _client_with_limiter(max_concurrent=1, max_queued=8, wait=1) as client:
        resp = client.post("/series-diagnosis", json={"algo": "mad", "data": [], "option": "timeout=3"})
        in_flight = app_module._request_limiter.snapshot()["in_flight"]

    assert resp.status_code == 200
    assert resp.json.get("reason") is None
    # The slot is released by the teardown hook, so a free slot must not leak a lease.
    assert in_flight == 0


def test_budget_too_small_is_rejected_when_every_slot_is_busy(caplog):
    """Only a caller that cannot queue and finds no free slot is refused outright."""
    with _client_with_limiter(max_concurrent=1, max_queued=8, wait=1) as client:
        assert app_module._request_limiter.acquire()
        try:
            with caplog.at_level(logging.WARNING):
                resp = client.post("/series-diagnosis", json={"algo": "mad", "data": [], "option": "timeout=3"})
            queued = app_module._request_limiter.snapshot()["queued"]
        finally:
            app_module._request_limiter.release()

    assert resp.status_code == 503
    assert resp.headers["Retry-After"] == "5"
    assert resp.json["reason"] == "BUDGET_TOO_SMALL"
    assert queued == 0
    assert "every slot is busy" in caplog.text


def test_out_of_range_caller_timeout_is_not_rejected_as_too_small():
    """taosd reads timeout=0 as the default, so it must not become a sub-floor budget."""
    with _client_with_limiter(max_concurrent=1, max_queued=8, wait=1) as client:
        resp = client.post("/series-diagnosis", json={"algo": "mad", "data": [], "option": "timeout=0"})

    assert resp.status_code == 200
    assert resp.json["rows"] == -1
    assert resp.json["msg"] == "missing required field: data"


@pytest.mark.parametrize("option", [{"timeout": "120"}, ["timeout=120"], 120, 120.5, True])
def test_non_string_option_is_reported_by_the_handler_not_the_limiter(option):
    """The limiter must not turn a payload the handler can explain into an HTTP 500."""
    with _client_with_limiter(max_concurrent=1, max_queued=8, wait=1) as client:
        resp = client.post("/series-diagnosis", json={"algo": "mad", "data": [[0]], "option": option})

    assert resp.status_code == 200
    assert resp.json["rows"] == -1
    assert resp.json["msg"] == "option must be a string"


@pytest.mark.parametrize(
    "payload,expected",
    [
        (None, 60),
        ({}, 60),
        ({"option": "algo=mad"}, 60),
        ({"option": "algo=mad,timeout=120"}, 120),
        ({"option": "algo=mad,timeout=1200"}, 1200),
        # taosd falls back to ANALY_DEFAULT_TIMEOUT outside 1..ANALY_MAX_TIMEOUT, so
        # these must not be clamped into a short or a very long budget.
        ({"option": "algo=mad,timeout=999999"}, 60),
        ({"option": "algo=mad,timeout=1201"}, 60),
        ({"option": "algo=mad,timeout=0"}, 60),
        ({"option": "algo=mad,timeout=-5"}, 60),
        # strtoll stops at the first unusable character, so 1.5 is the same 1 taosd uses.
        ({"option": "algo=mad,timeout=1.5"}, 1),
        ({"option": "algo=mad,timeout=abc"}, 60),
        ({"option": "algo=mad,timeout=true"}, 60),
        # parse_options splits a string, so a non-string option must not raise before
        # the handler can reject the payload on its own terms.
        ({"option": {"timeout": "120"}}, 60),
        ({"option": ["timeout=120"]}, 60),
        ({"option": 120}, 60),
        ({"option": 120.5}, 60),
        ({"option": True}, 60),
    ],
)
def test_caller_budget_is_read_from_the_option_string(payload, expected):
    """The budget only decides queueing, so a bad value falls back instead of failing."""
    option = payload.get("option") if isinstance(payload, dict) else None

    assert limiter_module.caller_budget(option, 60, ANALY_MAX_TIMEOUT) == expected


@pytest.mark.parametrize(
    "caller_budget,expected",
    [
        (60, 54.0),
        (10, 9.0),
        (120, 108.0),
        (1200, 1080.0),
        (6, 5.4),
        # At or below the floor the caller may not queue at all, so it gets no budget.
        (5, None),
        (1, None),
    ],
)
def test_wait_budget_follows_the_caller_budget(caller_budget, expected):
    budget = limiter_module.wait_budget(caller_budget, 0.9, 5.0)

    if expected is None:
        assert budget is None
    else:
        assert budget == pytest.approx(expected)


def test_legacy_queue_wait_timeout_caps_the_budget():
    assert limiter_module.wait_budget(60, 0.9, 5.0, 30.0) == pytest.approx(30.0)
    assert limiter_module.wait_budget(60, 0.9, 5.0, 10.0) == pytest.approx(10.0)


@pytest.mark.parametrize(
    "wait_budget,expected",
    [
        (0.0, "1"),
        (0.4, "1"),
        (54.0, "54"),
        (60.0, "60"),
        # A 1200s caller waits 1080s, which is not a useful retry hint.
        (1080.0, "60"),
    ],
)
def test_queue_timeout_retry_hint_is_capped(wait_budget, expected):
    assert limiter_module.queue_timeout_retry_after(wait_budget) == expected


def test_disabled_limiter_never_rejects():
    """With the kill switch on, an analysis request runs without admission control."""
    original_limiter = app_module._request_limiter
    app.testing = True
    app_module._request_limiter = None
    try:
        with mock.patch.object(app_module, "handle_series_diagnosis", return_value={"rows": 1}):
            resp = app.test_client().post("/series-diagnosis", json={"algo": "mad", "data": []})
    finally:
        app_module._request_limiter = original_limiter

    assert resp.status_code == 200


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


def test_init_request_limiter_reflects_the_config_file():
    """The limiter must be built from the shipped limits and the derived budget."""
    config_path = os.path.join(os.path.dirname(__file__), "..", "cfg", "taosanode.config.py")
    config_module = _load_config_module(config_path)
    stub = _StubConf(
        ratio=config_module.queue_wait_ratio,
        wait_min=config_module.queue_wait_min,
        caller_default=config_module.caller_default_timeout,
        max_concurrent=config_module.max_concurrent_requests,
        max_queued=config_module.max_queued_requests,
        threads=config_module.threads,
    )
    expected_budget = config_module.caller_default_timeout * config_module.queue_wait_ratio

    original_limiter = app_module._request_limiter
    try:
        app_module._init_request_limiter(stub)
        limiter = app_module._request_limiter
        assert limiter._max_concurrent == config_module.max_concurrent_requests
        assert limiter._max_queued == config_module.max_queued_requests
        assert limiter._queue_wait_timeout == pytest.approx(expected_budget)
    finally:
        app_module._request_limiter = original_limiter


def test_config_rejects_non_finite_wait_settings(monkeypatch):
    from lib.conf import Configure

    conf = Configure.get_instance()
    for key in ("queue_wait_ratio", "queue_wait_min"):
        monkeypatch.setitem(conf._conf, key, float("nan"))
        with pytest.raises(ValueError, match="a number"):
            getattr(conf, f"get_{key}")()

        monkeypatch.setitem(conf._conf, key, float("inf"))
        with pytest.raises(ValueError, match="a number"):
            getattr(conf, f"get_{key}")()
        monkeypatch.delitem(conf._conf, key, raising=False)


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
    "handle_cleanup_runtime_snapshots_req",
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


@pytest.mark.parametrize(("payload", "options"), [({}, []), ({"apply": True}, ["--apply"])])
def test_runtime_snapshot_cleanup_route(payload, options):
    with mock.patch(
        "lib.tsfm.mgmt.foundation_model._runtime_upgrade_cli",
        return_value=({"status": "success"}, 200),
    ) as command:
        response = app.test_client().post("/api/v1/foundation-models/runtime/snapshots/cleanup", json=payload)

    assert response.status_code == 200
    command.assert_called_once_with("snapshots-cleanup", options=options)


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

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

"""the main route definition for restful service"""

import os
import os.path
import ssl
import sys

sys.path.append(os.path.dirname(os.path.abspath(__file__)) + "/../")

from flask import Flask, g, request

from lib.conf import ANALY_MAX_TIMEOUT, Configure
from lib.log import AppLogger
from lib.request_limiter import (
    QUEUE_FULL_RETRY_AFTER_SECONDS,
    REASON_BUDGET_TOO_SMALL,
    REASON_QUEUE_FULL,
    REASON_QUEUE_TIMEOUT,
    AcquireResult,
    RequestLimiter,
    busy_response,
    caller_budget,
    check_server_thread_capacity,
    queue_timeout_retry_after,
    report_disabled_limiter,
    wait_budget,
)
from lib.service_registry import loader
from lib.taosanalytics import ANODE_VER
from lib.taosanalytics.handlers.anomaly import handle_anomaly
from lib.taosanalytics.handlers.assoc import handle_association
from lib.taosanalytics.handlers.classification import handle_classification
from lib.taosanalytics.handlers.clustering import handle_clustering
from lib.taosanalytics.handlers.correlation import handle_correlation
from lib.taosanalytics.handlers.forecast import handle_forecast
from lib.taosanalytics.handlers.imputation import handle_imputation
from lib.taosanalytics.handlers.misc import (
    do_profile_search,
    handle_build_batch_env,
    handle_list_batch_algos,
    handle_pearsonr,
)
from lib.taosanalytics.handlers.model_mgmt import (
    do_deploy_dynamic_model,
    do_undeploy_dynamic_model,
)
from lib.taosanalytics.handlers.regression import handle_regression
from lib.taosanalytics.handlers.series_diagnosis import handle_series_diagnosis
from lib.taosanalytics.model_cache import ModelFileManager
from lib.tsfm.mgmt.foundation_model import (
    cleanup_runtime_snapshots,
    delete_foundation_model,
    delete_foundation_runtime,
    download_and_start_foundation_model,
    download_foundation_model,
    download_foundation_runtime,
    ensure_pending_deletes_resumed,
    get_foundation_runtime,
    get_foundation_updates,
    get_model_info,
    get_runtime_snapshots,
    get_runtime_upgrade,
    init_models_db,
    list_all_tsfm,
    recover_runtime_upgrade,
    resume_due_downloads,
    runtime_maintenance_guard,
    start_foundation_model,
    stop_foundation_model,
    upgrade_foundation_runtime,
)
from lib.tsfm.mgmt.response_event import (
    get_all_operations_stream,
    get_operation_status,
)


def _init_app():
    """Initialize configuration, logger, and load services. Called on module import."""
    # Read config path from environment variable or use default
    conf_path = os.environ.get("TDGPT_CONF")

    # Init configuration
    conf = Configure.init(conf_path)

    # Set log parameters
    AppLogger.set_handler(conf.get_log_path())
    AppLogger.set_log_level(conf.get_log_level())

    _init_request_limiter(conf)

    # Load all services
    loader.load_all_services()

    # Initialize foundation models catalog in database
    init_models_db()

    AppLogger.info("TDgpt service initialized (config: %s)", conf.path)


# Create Flask app
app = Flask(__name__)
app.config["PROPAGATE_EXCEPTIONS"] = True

_limited_endpoints = set()
_maintenance_endpoints = set()

_request_limiter = None


def _init_request_limiter(conf):
    global _request_limiter

    if not conf.get_request_limiter_enabled():
        _request_limiter = None
        report_disabled_limiter(conf)
        return

    conf.validate_request_limiter_settings()

    max_concurrent = conf.get_max_concurrent_requests()
    max_queued = conf.get_max_queued_requests()
    default_wait = wait_budget(
        conf.get_caller_default_timeout(),
        conf.get_queue_wait_ratio(),
        conf.get_queue_wait_min(),
        conf.get_legacy_queue_wait_timeout(),
    )
    _request_limiter = RequestLimiter(
        max_concurrent=max_concurrent,
        max_queued=max_queued,
        # A default caller below the floor never queues, so its fallback budget is 0.
        queue_wait_timeout=0.0 if default_wait is None else default_wait,
    )
    check_server_thread_capacity(conf, max_concurrent, max_queued)

    legacy_wait = conf.get_legacy_queue_wait_timeout()
    if legacy_wait is not None:
        AppLogger.warning(
            "queue_wait_timeout is deprecated; it now only caps the wait budget at %.1fs. "
            "Use queue_wait_ratio / queue_wait_min instead",
            legacy_wait,
        )


def _limited(view):
    """Mark a route as subject to concurrency admission control."""
    _limited_endpoints.add(view.__name__)
    return view


def _maintenance_guard_required(view):
    """Mark a route as subject to foundation-model maintenance guards."""
    _maintenance_endpoints.add(view.__name__)
    return view


@app.before_request
def _limit_analysis_requests():
    if _request_limiter is None:
        return None

    if request.method != "POST" or request.endpoint not in _limited_endpoints:
        return None

    conf = Configure.get_instance()
    payload = request.get_json(silent=True)
    option = payload.get("option") if isinstance(payload, dict) else None
    budget = caller_budget(option, conf.get_caller_default_timeout(), ANALY_MAX_TIMEOUT)
    # A caller that cannot wait may still run on a free slot, so its budget only decides
    # whether it may queue: with no room it is admitted now or rejected now, never queued
    # for a share of a budget that is too short to be worth spending.
    queue_wait = wait_budget(
        budget,
        conf.get_queue_wait_ratio(),
        conf.get_queue_wait_min(),
        conf.get_legacy_queue_wait_timeout(),
    )

    result = _request_limiter.try_acquire(0.0 if queue_wait is None else queue_wait)
    if result is AcquireResult.ADMITTED:
        g.request_slot_held = True
        return None

    state = _request_limiter.snapshot()

    # All rejections share the 503, but not the cause: a full queue never waited, a
    # timeout already spent the whole wait budget, and a caller too impatient to queue
    # was refused a slot that was busy. Keeping them apart is what tells an operator
    # whether to raise the cap, the wait budget or the caller timeout, and what keeps
    # the retry hint honest for a client that just waited the budget out.
    waited = 0.0 if queue_wait is None else queue_wait
    if result is AcquireResult.QUEUE_FULL:
        AppLogger.warning(
            "analysis request rejected, request queue is full: "
            "caller_budget=%ds wait_budget=%.1fs queued=%d/%d %s",
            budget,
            waited,
            state["queued"],
            state["max_queued"],
            request.path,
        )
        retry_after = QUEUE_FULL_RETRY_AFTER_SECONDS
        reason = REASON_QUEUE_FULL
    elif result is AcquireResult.TIMED_OUT and queue_wait is None:
        AppLogger.warning(
            "analysis request rejected, caller budget too small to queue and every slot is busy: "
            "caller_budget=%ds in_flight=%d/%d %s",
            budget,
            state["in_flight"],
            state["max_concurrent"],
            request.path,
        )
        retry_after = QUEUE_FULL_RETRY_AFTER_SECONDS
        reason = REASON_BUDGET_TOO_SMALL
    elif result is AcquireResult.TIMED_OUT:
        AppLogger.warning(
            "analysis request rejected after waiting %.1fs for a free slot: "
            "caller_budget=%ds in_flight=%d/%d %s",
            waited,
            budget,
            state["in_flight"],
            state["max_concurrent"],
            request.path,
        )
        retry_after = queue_timeout_retry_after(waited)
        reason = REASON_QUEUE_TIMEOUT
    else:  # pragma: no cover - a new AcquireResult member must choose a rejection policy
        raise RuntimeError(f"unhandled admission result: {result!r}")

    return busy_response(retry_after, reason)


@app.teardown_request
def _release_analysis_slot(_exc):
    if g.pop("request_slot_held", False):
        _request_limiter.release()


@app.before_request
def _resume_interrupted_deletes():
    """Re-arm the deletes a service restart interrupted (once per process).

    Done here rather than in a server hook so the recovery stays inside the app,
    which is where the executor queues that run the tasks live and is the only
    place that works for both gunicorn and waitress. Every request calls in, but
    only the first one in each process does any work.
    """
    try:
        ensure_pending_deletes_resumed()
    except Exception as exc:  # recovery is best-effort; never break the request
        AppLogger.error("Failed to resume interrupted model deletes: %s", exc)


@app.before_request
def _guard_runtime_maintenance():
    if request.method == "POST" and request.endpoint in _maintenance_endpoints:
        return runtime_maintenance_guard()
    return None


@app.route("/")
def index():
    """default rsp"""
    return ANODE_VER


@app.route("/status")
def server_status():
    """return server status"""
    return {"protocol": 1.0, "status": "ready"}


@app.route("/list")
def list_all_services():
    """
    API function to return all available services, including both fc and anomaly detection
    """
    AppLogger.info("Received request to list all services, ip:%s", request.remote_addr)
    return loader.get_service_list()


@app.route("/models")
def list_all_models():
    """list all available models"""
    AppLogger.info("Received request to list all models, ip:%s", request.remote_addr)
    return ModelFileManager.get_instance().get_model_list()


@app.route("/anomaly-detect", methods=["POST"])
@_limited
def handle_ad_request():
    """handle the anomaly detection requests"""
    AppLogger.info("recv ad request from %s", request.remote_addr)
    return handle_anomaly(request)


@app.route("/forecast", methods=["POST"])
@_limited
def handle_forecast_req():
    """handle the fc request"""
    AppLogger.info("recv forecast request from %s", request.remote_addr)
    return handle_forecast(request)


@app.route("/imputation", methods=["POST"])
@_limited
def handle_imputation_req():
    """handle the imputation request"""
    return handle_imputation(request)


@app.route("/correlation", methods=["POST"])
@_limited
def handle_correlation_req():
    """handle the correlation request"""
    AppLogger.info("recv correlation from %s", request.remote_addr)
    return handle_correlation(request)


@app.route("/regression", methods=["POST"])
@_limited
def handle_regression_req():
    """handle the regression request"""
    AppLogger.info("recv regression request from %s", request.remote_addr)
    return handle_regression(request)


@app.route("/classification", methods=["POST"])
@_limited
def handle_classification_req():
    """handle the classification request"""
    AppLogger.info("recv classification request from %s", request.remote_addr)
    return handle_classification(request)


@app.route("/series-diagnosis", methods=["POST"])
@_limited
def handle_series_diagnosis_req():
    """handle the sequence diagnosis request"""
    AppLogger.info("recv sequence diagnosis request from %s", request.remote_addr)
    return handle_series_diagnosis(request)


@app.route("/clustering", methods=["POST"])
@_limited
def handle_clustering_req():
    """handle the clustering request"""
    AppLogger.info("recv clustering request from %s", request.remote_addr)
    return handle_clustering(request)


# Keep both routes mapped to this handler so existing clients using the legacy endpoint continue to work, while
# the new integration uses the versioned one.
@app.route("/api/v1/analysis/batch", methods=["POST"])
@app.route("/tool/batch", methods=["POST"])
@_limited
def handle_batch_req():
    """handle the batch request request"""
    return handle_build_batch_env(request)


@app.route("/api/v1/analysis/batch/algos", methods=["GET"])
@app.route("/tool/batch/algos", methods=["GET"])
def list_batch_algos():
    """list the batch envelope algorithms accepted by the batch endpoint"""
    AppLogger.info("Received request to list batch algorithms, ip:%s", request.remote_addr)
    return handle_list_batch_algos()


@app.route("/deploy", methods=["POST"])
def deploy_model():
    """deploy model to production environment, e.g. load model to memory, etc."""
    return do_deploy_dynamic_model(request)


@app.route("/undeploy", methods=["POST"])
def undeploy_model():
    return do_undeploy_dynamic_model(request)


@app.route("/api/v1/analysis/pearsonr", methods=["POST"])
@_limited
def handle_pearsonr_req():
    """handle the pearsonr correlation request"""
    AppLogger.info("recv pearsonr correlation request from %s", request.remote_addr)
    return handle_pearsonr(request, api_version="v1")


@app.route("/api/v1/analysis/profile-search", methods=["POST"])
@_limited
def handle_profile_search_req():
    """handle the profile search request"""
    AppLogger.info("recv profile search request from %s", request.remote_addr)
    return do_profile_search(request, api_version="v1")


@app.route("/api/v1/analysis/association", methods=["POST"])
@_limited
def handle_association_req():
    """handle the association rule mining request"""
    AppLogger.info("recv association analysis request from %s", request.remote_addr)
    return handle_association(request, api_version="v1")


# Foundation Model Management APIs
@app.route("/api/v1/foundation-models", methods=["GET"])
def handle_list_foundation_models_req():
    """Get list of foundation models with their status"""
    return list_all_tsfm(request)


@app.route("/api/v1/foundation-models/updates", methods=["GET"])
def handle_foundation_updates_req():
    return get_foundation_updates(request)


@app.route("/api/v1/foundation-models/<model_name>", methods=["GET"])
def handle_get_model_info_req(model_name):
    """Get information about a specific foundation model"""
    return get_model_info(request, model_name)

@app.route("/api/v1/foundation-models/download", methods=["POST"])
@_maintenance_guard_required
def handle_download_foundation_model_req():
    """Download a foundation model (async operation)"""
    return download_foundation_model(request)


@app.route("/api/v1/foundation-models/download-start", methods=["POST"])
@_maintenance_guard_required
def handle_download_start_foundation_model_req():
    """Download a foundation model and auto-start it once the download completes (async operation)"""
    return download_and_start_foundation_model(request)


@app.route("/api/v1/foundation-models/start", methods=["POST"])
@_maintenance_guard_required
def handle_start_foundation_model_req():
    """Start a foundation model service (async operation)"""
    return start_foundation_model(request)


@app.route("/api/v1/foundation-models/stop", methods=["POST"])
@_maintenance_guard_required
def handle_stop_foundation_model_req():
    """Stop a foundation model service (async operation)"""
    return stop_foundation_model(request)


@app.route("/api/v1/foundation-models/delete", methods=["POST"])
@_maintenance_guard_required
def handle_delete_foundation_model_req():
    """Delete a foundation model (async operation)"""
    return delete_foundation_model(request)


@app.route("/api/v1/foundation-models/runtime/download", methods=["POST"])
@_maintenance_guard_required
def handle_download_foundation_runtime_req():
    """Install or refresh the shared TSFM runtime (venv) on its own (async operation)"""
    return download_foundation_runtime(request)


@app.route("/api/v1/foundation-models/runtime/delete", methods=["POST"])
@_maintenance_guard_required
def handle_delete_foundation_runtime_req():
    """Destroy the shared TSFM runtime (venv) environment (async operation)"""
    return delete_foundation_runtime(request)


@app.route("/api/v1/foundation-models/runtime", methods=["GET"])
def handle_get_foundation_runtime_req():
    return get_foundation_runtime(request)


@app.route("/api/v1/foundation-models/runtime/upgrade", methods=["POST"])
def handle_upgrade_foundation_runtime_req():
    return upgrade_foundation_runtime(request)


@app.route("/api/v1/foundation-models/runtime/upgrades/<task_id>", methods=["GET"])
def handle_get_runtime_upgrade_req(task_id):
    return get_runtime_upgrade(request, task_id)


@app.route("/api/v1/foundation-models/runtime/upgrades/<task_id>/recover", methods=["POST"])
def handle_recover_runtime_upgrade_req(task_id):
    return recover_runtime_upgrade(request, task_id)


@app.route("/api/v1/foundation-models/runtime/snapshots", methods=["GET"])
def handle_get_runtime_snapshots_req():
    return get_runtime_snapshots(request)


@app.route("/api/v1/foundation-models/runtime/snapshots/cleanup", methods=["POST"])
def handle_cleanup_runtime_snapshots_req():
    return cleanup_runtime_snapshots(request)


@app.route("/api/v1/foundation-models/<task_id>/status", methods=["GET"])
def handle_get_operation_status_req(task_id):
    """Get status of async operation by task_id"""
    # A client polling a task is the reliable signal that somebody still wants
    # it, so this is where a queued download whose retry timer was lost gets
    # re-armed. Best-effort: recovery must never break the status answer.
    try:
        resume_due_downloads()
    except Exception as exc:
        AppLogger.error("Failed to resume due model downloads: %s", exc)
    return get_operation_status(request, task_id)


@app.route("/api/v1/foundation-models/status/stream/all", methods=["GET"])
def handle_get_all_operations_stream_req():
    """Stream all foundation model operations status via SSE"""
    return get_all_operations_stream(request)


def _create_ssl_context(conf):
    """Build the server SSL context from the effective TLS configuration.

    Returns ``None`` when TLS is disabled. A TLS configuration that cannot be
    used raises instead of silently downgrading the server to plain HTTP.
    """
    if not conf.get_tls_enabled():
        return None

    cert_file = conf.get_tls_cert_file()
    key_file = conf.get_tls_key_file()
    ca_file = conf.get_tls_ca_file()
    if not cert_file or not key_file:
        raise RuntimeError(
            "TLS is enabled but tls_cert_file/tls_key_file are not configured"
        )

    ssl_context = ssl.SSLContext(ssl.PROTOCOL_TLS_SERVER)
    ssl_context.load_cert_chain(cert_file, key_file)
    if ca_file:
        # A CA file turns on client certificate verification (mTLS).
        ssl_context.load_verify_locations(ca_file)
        ssl_context.verify_mode = ssl.CERT_REQUIRED
    return ssl_context


if __name__ == "__main__":
    # Parse args before initializing so the correct config file is used from
    # the start; services are loaded only once, with the final configuration.
    from util import parse_args

    args = parse_args()

    if args.conf_path:
        os.environ["TDGPT_CONF"] = args.conf_path

    _init_app()

    # Run development server
    conf = Configure.get_instance()

    # Command line TLS options take precedence over the config file, as stated in
    # TLS_SETUP.md. Supplying any of them implies TLS is requested.
    if args.tls_enabled or args.tls_cert_file or args.tls_key_file or args.tls_ca_file:
        conf.override_tls(
            enabled=True,
            cert_file=args.tls_cert_file,
            key_file=args.tls_key_file,
            ca_file=args.tls_ca_file,
        )

    host, port = conf.get_server_bind()

    try:
        ssl_context = _create_ssl_context(conf)
    except Exception as e:
        AppLogger.error("Failed to set up TLS: %s", str(e))
        raise

    if ssl_context is None:
        AppLogger.info("Starting development server on %s:%d", host, port)
    else:
        AppLogger.info("TLS enabled. Starting development server on %s:%d", host, port)

    app.run(host=host, port=port, ssl_context=ssl_context)
else:
    # Initialize on module import when used as a WSGI module (e.g. gunicorn).
    # When running as __main__, initialization is deferred until after argument
    # parsing so that a -c/--config path is applied before services are loaded.
    _init_app()

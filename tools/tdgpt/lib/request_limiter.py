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

"""Per-process cap on concurrently running requests, with a bounded wait queue."""

import enum
import math
import os
import re
import threading
import time

from lib.log import AppLogger
from lib.util import parse_options


class AcquireResult(enum.Enum):
    """Outcome of one admission attempt.

    The two rejections need different handling: ``QUEUE_FULL`` never waited, so an
    immediate retry can succeed, while ``TIMED_OUT`` already burned the whole
    ``queue_wait_timeout`` budget and the caller should back off harder. Keeping
    them apart also keeps the reason out of the log message alone.
    """

    ADMITTED = enum.auto()
    QUEUE_FULL = enum.auto()
    TIMED_OUT = enum.auto()


# Reasons a caller can see, so an operator reads the cause out of the response
# instead of guessing it from the retry hint alone.
REASON_QUEUE_FULL = "QUEUE_FULL"
REASON_QUEUE_TIMEOUT = "QUEUE_TIMEOUT"
REASON_BUDGET_TOO_SMALL = "BUDGET_TOO_SMALL"

# Retry-After for a rejection that never waited: the queue was full, so a short
# pause can be enough. A rejection that timed out already spent the whole queue
# budget, so it answers with that budget instead, capped by RETRY_AFTER_MAX_SECONDS.
QUEUE_FULL_RETRY_AFTER_SECONDS = "5"
RETRY_AFTER_MAX_SECONDS = 60

# taosd reads the timeout option with strtoll, which stops at the first character
# it cannot use, so "1.5" is 1 and "abc" is 0.
_TIMEOUT_PREFIX = re.compile(r"^[+-]?\d+")


def caller_budget(option, default: int, max_timeout: int) -> int:
    """Return the caller's own tolerance in seconds, read the way taosd reads it.

    ``timeout`` travels inside the ``option`` string, and taosd falls back to its
    default whenever the parsed value is not in 1..``max_timeout``. Mirror that rule
    rather than clamping: clamping turns ``timeout=0`` into a 1s budget, which then
    gets rejected before it can queue, and turns an out-of-range value into a long
    wait after the caller has already given up.

    A payload whose ``option`` is not a string keeps the default: validating the
    payload stays the handler's job, and raising here would answer HTTP 500 before
    the handler could explain the problem.
    """
    if not isinstance(option, str):
        return default

    raw = parse_options(option).get("timeout")
    if raw is None:
        return default

    match = _TIMEOUT_PREFIX.match(str(raw).strip())
    if match is None:
        return default

    try:
        budget = int(match.group(0))
    except ValueError:
        # Python caps int-str conversion at 4300 digits; taosd's strtoll saturates and falls back too.
        return default
    if budget <= 0 or budget > max_timeout:
        return default
    return budget


def wait_budget(caller_budget: int, ratio: float, wait_min: float, legacy_cap: float | None = None):
    """Return how long this caller may queue, or None when it must not queue at all.

    A share of the caller's own budget keeps waiting proportional to what the caller
    said it would tolerate. The caller budget is already limited by its own timeout,
    so the ceiling follows from the ratio instead of a separate setting, while the
    floor keeps tiny budgets out of the queue: below the floor a request is either run
    immediately on a free slot or rejected, never queued.
    """
    if caller_budget <= wait_min:
        return None

    budget = max(caller_budget * ratio, wait_min)
    if legacy_cap is not None:
        budget = min(budget, legacy_cap)
    return budget


def queue_timeout_retry_after(budget: float) -> str:
    """Return the retry hint for a rejection that already waited its whole budget.

    The budget scales with the caller's own timeout and reaches 1080s for a 1200s
    caller, so the hint is capped: asking a client to wait another 18 minutes says
    nothing about when a slot is likely to free up.
    """
    waited = max(1, int(round(budget)))
    return str(min(waited, RETRY_AFTER_MAX_SECONDS))


def required_threads(max_concurrent: int, max_queued: int, reserve: int) -> int:
    """Return the thread count that can hold the running cap, the queue and the reserve."""
    return max_concurrent + max_queued + reserve


def check_server_thread_capacity(conf, max_concurrent, max_queued):
    """Report a server thread pool too small to hold every running and queued request.

    A request reaches the limiter only while one of the server's threads is running the
    before-request hook. When the pool is smaller than the cap plus the queue, the
    surplus waits in the server's own queue, outside the limiter: the 503 path never
    runs and the queue bound is not enforced. A pool smaller than the cap alone is
    worse, because the limiter can then never reach its own limit and admits
    everything. The pool size is read from the same config file as the limits, and that
    file resolves ``TDGPT_REQUEST_LIMITER`` itself, so both follow the same switch; the
    remaining risk is a server started with a different file, hence the extra report
    when gunicorn runs without ``TDGPT_CONF``.
    """
    required = required_threads(max_concurrent, max_queued, conf.get_limit_reserve_threads())
    threads = conf.get_server_threads()
    if threads is not None and threads < max_concurrent:
        # Worse than a pool merely too small for the queue: with fewer threads than the
        # cap, the limiter can never reach its own limit, so it admits every request and
        # neither the 503 path nor the queue bound can ever run.
        AppLogger.error(
            "server threads (%d) is below max_concurrent_requests (%d), so the request limiter "
            "can never reject a request and the queue bound is inert; raise threads to at least "
            "%d (max_concurrent_requests + max_queued_requests + limit_reserve_threads)",
            threads,
            max_concurrent,
            required,
        )
    elif threads is not None and threads < required:
        AppLogger.error(
            "server threads (%d) is below max_concurrent_requests (%d) + max_queued_requests (%d) "
            "+ limit_reserve_threads (%d); "
            "excess requests wait in the server thread pool, outside the request limiter",
            threads,
            max_concurrent,
            max_queued,
            conf.get_limit_reserve_threads(),
        )

    if os.environ.get("SERVER_SOFTWARE", "").startswith("gunicorn") and not os.environ.get("TDGPT_CONF"):
        AppLogger.warning(
            "TDGPT_CONF is unset under gunicorn, so the -c config file gunicorn loaded is not known to be %s; "
            "check that its threads value covers the configured concurrency cap and queue",
            conf.path,
        )


def busy_response(retry_after: str, reason: str):
    """Return the body, status and retry hint of a rejection."""
    body = {
        "msg": "server busy, too many concurrent requests, retry later",
        "rows": -1,
        "reason": reason,
    }
    return body, 503, {"Retry-After": retry_after}


def report_disabled_limiter(conf):
    """Say loudly that overload protection is gone, and which settings are dead."""
    AppLogger.warning("request admission control is disabled; analysis endpoints are unbounded")

    inert = conf.get_inert_request_limiter_settings()
    if inert:
        AppLogger.warning(
            "request admission control is disabled, so these settings have no effect: %s",
            ", ".join(f"{key}={value!r}" for key, value in sorted(inert.items())),
        )


class RequestLimiter:
    def __init__(self, max_concurrent: int, max_queued: int, queue_wait_timeout: float):
        if max_concurrent < 1:
            raise ValueError("max_concurrent must be at least 1")
        if max_queued < 0:
            raise ValueError("max_queued must not be negative")
        if queue_wait_timeout < 0:
            raise ValueError("queue_wait_timeout must not be negative")
        if not math.isfinite(queue_wait_timeout):
            raise ValueError("queue_wait_timeout must be a finite number")

        self._max_concurrent = max_concurrent
        self._max_queued = max_queued
        self._queue_wait_timeout = queue_wait_timeout
        self._cond = threading.Condition()
        self._in_flight = 0
        self._queue = []

    @property
    def queue_wait_timeout(self) -> float:
        """Seconds a queued request waits when the caller passes no budget."""
        return self._queue_wait_timeout

    def snapshot(self) -> dict:
        """Return the counters a rejection log wants, under the same lock."""
        with self._cond:
            return {
                "in_flight": self._in_flight,
                "queued": len(self._queue),
                "max_concurrent": self._max_concurrent,
                "max_queued": self._max_queued,
            }

    def acquire(self, wait_budget: float | None = None) -> bool:
        """Take a slot, waiting in FIFO order if needed. Returns False when rejected."""
        return self.try_acquire(wait_budget) is AcquireResult.ADMITTED

    def try_acquire(self, wait_budget: float | None = None) -> AcquireResult:
        """Take a slot, reporting whether a rejection was immediate or timed out.

        ``wait_budget`` is how long this particular caller may queue, normally a
        share of its own timeout. It falls back to the configured budget so direct
        callers and tests keep the previous behaviour.
        """
        if wait_budget is None:
            wait_budget = self._queue_wait_timeout
        elif wait_budget < 0 or not math.isfinite(wait_budget):
            raise ValueError("wait_budget must be a non-negative finite number")

        with self._cond:
            if not self._queue and self._in_flight < self._max_concurrent:
                self._in_flight += 1
                return AcquireResult.ADMITTED

            if len(self._queue) >= self._max_queued:
                return AcquireResult.QUEUE_FULL

            ticket = object()
            self._queue.append(ticket)
            deadline = time.monotonic() + wait_budget
            try:
                while self._queue[0] is not ticket or self._in_flight >= self._max_concurrent:
                    remaining = deadline - time.monotonic()
                    if remaining <= 0:
                        return AcquireResult.TIMED_OUT
                    self._cond.wait(remaining)
                self._in_flight += 1
                return AcquireResult.ADMITTED
            finally:
                self._queue.remove(ticket)
                self._cond.notify_all()

    def release(self) -> None:
        with self._cond:
            if self._in_flight <= 0:
                raise RuntimeError("release() called without a matching acquire()")
            self._in_flight -= 1
            self._cond.notify_all()

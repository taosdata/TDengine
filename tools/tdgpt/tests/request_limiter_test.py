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

import os
import sys
import threading
import time

import pytest

sys.path.append(os.path.join(os.path.dirname(os.path.abspath(__file__)), ".."))

from lib.request_limiter import AcquireResult, RequestLimiter


def test_admits_up_to_max_concurrent_immediately():
    limiter = RequestLimiter(max_concurrent=2, max_queued=0, queue_wait_timeout=0)
    assert limiter.acquire()
    assert limiter.acquire()
    assert not limiter.acquire()


def test_try_acquire_reports_a_full_queue_without_waiting():
    limiter = RequestLimiter(max_concurrent=1, max_queued=0, queue_wait_timeout=30)
    assert limiter.try_acquire() is AcquireResult.ADMITTED

    started = time.monotonic()
    assert limiter.try_acquire() is AcquireResult.QUEUE_FULL
    assert time.monotonic() - started < 1


def test_try_acquire_reports_a_wait_timeout():
    limiter = RequestLimiter(max_concurrent=1, max_queued=1, queue_wait_timeout=0.2)
    assert limiter.try_acquire() is AcquireResult.ADMITTED

    started = time.monotonic()
    assert limiter.try_acquire() is AcquireResult.TIMED_OUT
    assert 0.15 <= time.monotonic() - started < 2


def test_acquire_keeps_the_boolean_contract():
    limiter = RequestLimiter(max_concurrent=1, max_queued=0, queue_wait_timeout=0)
    assert limiter.acquire() is True
    assert limiter.acquire() is False


def test_rejects_immediately_when_queue_is_full():
    limiter = RequestLimiter(max_concurrent=1, max_queued=0, queue_wait_timeout=30)
    assert limiter.acquire()
    started = time.monotonic()
    assert not limiter.acquire()
    assert time.monotonic() - started < 1


def test_queued_request_runs_after_release():
    limiter = RequestLimiter(max_concurrent=1, max_queued=1, queue_wait_timeout=5)
    assert limiter.acquire()

    result = {}

    def waiter():
        result["ok"] = limiter.acquire()

    t = threading.Thread(target=waiter)
    t.start()
    time.sleep(0.1)
    limiter.release()
    t.join(5)

    assert result["ok"] is True


def test_queued_request_times_out_and_is_rejected():
    limiter = RequestLimiter(max_concurrent=1, max_queued=1, queue_wait_timeout=0.2)
    assert limiter.acquire()
    started = time.monotonic()
    assert not limiter.acquire()
    assert 0.15 <= time.monotonic() - started < 2


def test_in_flight_never_exceeds_cap_under_contention():
    cap = 3
    limiter = RequestLimiter(max_concurrent=cap, max_queued=50, queue_wait_timeout=10)
    lock = threading.Lock()
    state = {"in_flight": 0, "peak": 0, "admitted": 0}

    def worker():
        if not limiter.acquire():
            return
        with lock:
            state["in_flight"] += 1
            state["admitted"] += 1
            state["peak"] = max(state["peak"], state["in_flight"])
        time.sleep(0.01)
        with lock:
            state["in_flight"] -= 1
        limiter.release()

    threads = [threading.Thread(target=worker) for _ in range(40)]
    for t in threads:
        t.start()
    for t in threads:
        t.join(20)

    assert state["peak"] == cap
    assert state["admitted"] == 40


def test_rejected_request_does_not_free_a_slot():
    limiter = RequestLimiter(max_concurrent=1, max_queued=0, queue_wait_timeout=0)
    assert limiter.acquire()
    assert not limiter.acquire()
    assert not limiter.acquire()
    limiter.release()
    assert limiter.acquire()
    assert not limiter.acquire()


def test_unmatched_release_raises_and_keeps_the_cap():
    limiter = RequestLimiter(max_concurrent=1, max_queued=0, queue_wait_timeout=0)
    with pytest.raises(RuntimeError):
        limiter.release()
    assert limiter.acquire()
    assert not limiter.acquire()


def test_new_arrival_does_not_barge_ahead_of_a_queued_waiter():
    limiter = RequestLimiter(max_concurrent=1, max_queued=2, queue_wait_timeout=0.3)
    assert limiter.acquire()
    result = {}

    t = threading.Thread(target=lambda: result.update(waiter=limiter.acquire()))
    t.start()
    time.sleep(0.1)

    with limiter._cond:
        limiter.release()
        arrival = limiter.acquire()

    t.join(5)
    assert result["waiter"] is True
    assert arrival is False


def test_waiters_are_admitted_in_arrival_order():
    limiter = RequestLimiter(max_concurrent=1, max_queued=5, queue_wait_timeout=5)
    assert limiter.acquire()
    order = []

    def waiter(n):
        if limiter.acquire():
            order.append(n)
            limiter.release()

    threads = []
    for n in range(4):
        t = threading.Thread(target=waiter, args=(n,))
        t.start()
        threads.append(t)
        time.sleep(0.05)

    limiter.release()
    for t in threads:
        t.join(5)

    assert order == [0, 1, 2, 3]


@pytest.mark.parametrize(
    "kwargs",
    [
        {"max_concurrent": 0, "max_queued": 0, "queue_wait_timeout": 0},
        {"max_concurrent": 1, "max_queued": -1, "queue_wait_timeout": 0},
        {"max_concurrent": 1, "max_queued": 0, "queue_wait_timeout": -1},
    ],
)
def test_invalid_settings_are_rejected(kwargs):
    with pytest.raises(ValueError):
        RequestLimiter(**kwargs)

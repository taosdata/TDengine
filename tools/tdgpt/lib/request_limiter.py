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
import threading
import time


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

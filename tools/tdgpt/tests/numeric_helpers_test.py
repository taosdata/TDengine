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

"""to_float and to_int must judge the same values the same way."""

import math
import os
import sys

import pytest

sys.path.append(os.path.join(os.path.dirname(os.path.abspath(__file__)), ".."))

from lib.util import to_float, to_int


@pytest.mark.parametrize("value", [True, False])
def test_to_float_rejects_booleans(value):
    """float(True) is 1.0, but a stray flag must not become a numeric setting."""
    with pytest.raises(ValueError, match="got bool"):
        to_float(value, "queue_wait_timeout")


@pytest.mark.parametrize("value", [True, False])
def test_to_int_rejects_booleans(value):
    with pytest.raises(ValueError, match="got bool"):
        to_int(value, "max_queued_requests")


def test_both_helpers_accept_numbers_and_numeric_text():
    assert to_float(30, "queue_wait_timeout") == 30.0
    assert to_float("2.5", "parameter 'gamma'") == 2.5
    assert to_int(8, "max_concurrent_requests") == 8
    assert to_int("64", "max_queued_requests") == 64


@pytest.mark.parametrize("value", [float("nan"), float("inf"), float("-inf")])
def test_to_float_rejects_non_finite_values(value):
    with pytest.raises(ValueError):
        to_float(value, "parameter 'gamma'")


def test_to_float_rejects_an_int_too_wide_for_float():
    with pytest.raises(ValueError):
        to_float(2**1024, "parameter 'gamma'")


def test_to_float_rejects_non_numeric_values():
    for value in (None, "auto", [1], {"a": 1}):
        with pytest.raises(ValueError):
            to_float(value, "parameter 'gamma'")


def test_to_float_reports_the_expected_hint():
    with pytest.raises(ValueError, match="'scale' or 'auto'"):
        to_float("bogus", "parameter 'gamma'", "'scale' or 'auto'")


def test_to_float_accepts_an_integral_float():
    assert math.isclose(to_float("1e3", "parameter 'nu'"), 1000.0)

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

"""Parsers for numeric algorithm parameters taken from a request payload."""

import math


def to_float(value, name, expected="a number"):
    """Return ``value`` as a finite float, or raise one consistent ValueError.

    Parameters arrive either as JSON numbers or as text parsed from the
    ``option`` string, so every caller needs the same TypeError/ValueError
    handling. ``expected`` keeps keyword parameters readable in the message,
    for example ``to_float(raw, "parameter 'gamma'", "'scale' or 'auto'")``.

    NaN and +/-Inf are rejected here: callers range-check the result with a
    comparison, and every comparison against NaN is False, so a non-finite
    value would pass those bounds silently.
    """
    try:
        result = float(value)
    except (TypeError, ValueError, OverflowError):
        # OverflowError covers an int too wide for float, such as ``2 ** 1024``,
        # which JSON can carry because Python integers are unbounded.
        raise ValueError("%s must be %s, got: %r" % (name, expected, value))
    if not math.isfinite(result):
        raise ValueError("%s must be %s, got: %r" % (name, expected, value))
    return result

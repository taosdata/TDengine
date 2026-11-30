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

"""Built-in whole-series diagnosis algorithms.

These are statistical deviation scores: they need no deployment, no model
artifact and no third-party package beyond numpy, so they work on every
supported installation. A dynamic model deployed through ``/deploy`` keeps
working alongside them; the request format is identical and ``algo`` selects
either one.
"""

import numpy as np

from lib.base import AbstractSeriesDiagnosisService

DEFAULT_MIN_POINTS = 50
MIN_POINTS_FLOOR = 10


def deviation_score(series, mode, clip=0.0):
    """Return the largest standardised deviation of ``series``, as a raw value.

    ``mad`` uses the median and the scaled median absolute deviation, which
    tolerates up to half the points being outliers. A flat baseline with a few
    spikes has MAD == 0, which would report no anomaly at all, so the deviation
    is then scaled by the standard deviation instead. ``zscore`` uses the mean
    and standard deviation. Only a constant series scores 0.0.
    """
    values = np.asarray(series, dtype=float)

    if mode == "zscore":
        center = values.mean()
        scale = values.std()
    else:
        center = np.median(values)
        scale = 1.4826 * float(np.median(np.abs(values - center)))
        if not np.isfinite(scale) or scale <= 0.0:
            # MAD is zero for a flat baseline whose points are all equal; the
            # standard deviation still separates the spikes from the baseline
            # and stays zero for a truly constant series.
            scale = values.std()

    if not np.isfinite(scale) or scale <= 0.0:
        return 0.0

    with np.errstate(over="ignore", invalid="ignore"):
        score = float(np.max(np.abs(values - center)) / scale)

    # A finite but tiny scale can make the quotient overflow. Returning that
    # would put Infinity into the JSON response, which is not valid JSON and
    # breaks strict parsers, so report no deviation instead.
    if not np.isfinite(score):
        return 0.0

    if clip > 0.0:
        score = min(score, clip)
    return score


class SeriesDeviationBase(AbstractSeriesDiagnosisService):
    """Shared parameter handling and validation for the built-in diagnosers.

    The class name does not start with ``_`` on purpose: the service loader
    only registers private classes, so this base is never instantiated.
    """

    name = ""
    desc = ""
    _builtins = True
    _mode = "mad"

    def __init__(self):
        super().__init__()
        self.min_points = DEFAULT_MIN_POINTS
        self.clip = 0.0

    def _validate_series(self):
        if not self.series:
            raise ValueError("series is empty, diagnosis needs at least %d points" % self.min_points)

        n = len(self.series)
        if n < self.min_points:
            raise ValueError(
                "series too short for diagnosis: got %d, need >= %d" % (n, self.min_points)
            )

        for value in self.series:
            if value is None or not np.isfinite(value):
                raise ValueError("series contains NaN, ±Inf, or None values")

    def execute(self):
        self._validate_series()
        return deviation_score(self.series, self._mode, self.clip)

    def set_params(self, params):
        super().set_params(params)
        if not params:
            return

        if "min_points" in params:
            raw = params["min_points"]
            # Only integers are accepted: int("50.99") would raise, while
            # int(50.99) would silently truncate to 50 and weaken the bound.
            if isinstance(raw, bool) or not isinstance(raw, (int, str)):
                raise ValueError("parameter 'min_points' must be an integer")
            try:
                min_points = int(raw)
            except (TypeError, ValueError):
                raise ValueError("parameter 'min_points' must be an integer")
            if min_points < MIN_POINTS_FLOOR:
                raise ValueError(
                    "parameter 'min_points' must be >= %d" % MIN_POINTS_FLOOR
                )
            self.min_points = min_points

        if "clip" in params:
            try:
                clip = float(params["clip"])
            except (TypeError, ValueError):
                raise ValueError("parameter 'clip' must be a number")
            if clip < 0:
                raise ValueError("parameter 'clip' must be >= 0")
            self.clip = clip

    def get_params(self):
        return {"min_points": self.min_points, "clip": self.clip}


class _MADDiagnosisService(SeriesDeviationBase):
    """Robust deviation score based on the median absolute deviation."""

    name = "diagnosis_mad"
    desc = (
        "whole-series anomaly score: the largest |x - median| divided by the "
        "scaled median absolute deviation (1.4826 * MAD), with the standard "
        "deviation as the scale when MAD is zero; higher is more anomalous"
    )
    _mode = "mad"


class _ZScoreDiagnosisService(SeriesDeviationBase):
    """Classic deviation score based on the mean and standard deviation."""

    name = "diagnosis_zscore"
    desc = (
        "whole-series anomaly score: the largest |x - mean| divided by the "
        "standard deviation; higher is more anomalous"
    )
    _mode = "zscore"

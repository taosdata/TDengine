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

"""Shared validation and parameters for the built-in series diagnosis models.

Each series is one sample and the request carries a dataset of them, so every
built-in returns one score per series. A dynamic model deployed through
``/deploy`` keeps working alongside them on the single-series path.
"""

import numpy as np

from lib.base import MIN_SERIES, AbstractSeriesDiagnosisDatasetService
from lib.taosanalytics.algo.diagnosis.features import MIN_SERIES_LENGTH
from lib.util import to_float

# One minimum length for every built-in and deployed diagnosis model.
DEFAULT_MIN_POINTS = MIN_SERIES_LENGTH
MIN_POINTS_FLOOR = MIN_SERIES_LENGTH


class SeriesDeviationBase(AbstractSeriesDiagnosisDatasetService):
    """Shared parameter handling and validation for the built-in diagnosers.

    The class name does not start with ``_`` on purpose: the service loader
    only registers private classes, so this base is never instantiated.
    """

    name = ""
    desc = ""
    _builtins = True

    def __init__(self):
        super().__init__()
        self.min_points = DEFAULT_MIN_POINTS
        self.clip = 0.0

    def _validate_dataset(self):
        count = len(self.series_list)
        if count < MIN_SERIES:
            raise ValueError(
                "series diagnosis needs at least %d series, got %d" % (MIN_SERIES, count)
            )

        for index, series in enumerate(self.series_list, start=1):
            if not series:
                raise ValueError("series %d is empty" % index)
            if len(series) < self.min_points:
                raise ValueError(
                    "series %d too short for diagnosis: got %d points, need >= %d"
                    % (index, len(series), self.min_points)
                )
            for value in series:
                if value is None or not np.isfinite(value):
                    raise ValueError(
                        "series %d contains NaN, ±Inf, or None values" % index
                    )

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
            clip = to_float(params["clip"], "parameter 'clip'")
            if clip < 0:
                raise ValueError("parameter 'clip' must be >= 0")
            self.clip = clip

    def get_params(self):
        return {"min_points": self.min_points, "clip": self.clip}

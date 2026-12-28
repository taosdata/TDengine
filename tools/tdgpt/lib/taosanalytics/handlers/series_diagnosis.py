# Copyright (c) 2019 TAOS Data, Inc. <jhtao@taosdata.com>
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

"""series_diagnosis: request handler for whole-series anomaly scoring."""

import math

from lib.base import MAX_SERIES, MIN_SERIES
from lib.errors import failed_load_model_except
from lib.log import AppLogger
from lib.service_registry import loader
from lib.util import do_initial_check, get_algo, parse_options

_MAX_SERIES_LENGTH = 40000
# A dataset request carries up to MAX_SERIES series, and catch22 costs about
# 0.2s per 40k-point series, so the total is capped to bound the CPU one
# request can take.
_MAX_TOTAL_POINTS = 400000


def do_series_diagnosis(service, series_list, params):
    """Feed the dataset to the resolved service and return its raw result."""
    service.set_params(params)
    if getattr(service, "dataset_input", False):
        service.set_input_data(series_list)
    else:
        service.set_input_data(series_list[0])
    return service.execute()


def handle_series_diagnosis(request):
    """
    Score an entire time series with a deployed diagnosis model.

    The ``algo`` field is the **deployed model name** (the name given at
    ``/deploy`` time, matching the config file stem), not the algorithm type.
    Use ``/list`` to see which models are currently registered under
    ``type=series_diagnosis``.

    Request format for the built-in algorithms (one series = one sample):
    {
        "algo": "diagnosis_iforest",
        "data": [[v1, v2, ...], [v1, v2, ...], ...],  # 5..256 series, <= 400000 points in total
        "schema": [["ts", "TIMESTAMP", 8], ["val", "DOUBLE", 8]],
        "option": "..."
    }

    Response for the built-in algorithms, one score per input series:
    {
        "algo": "diagnosis_iforest",
        "res": [<float>, ...],
        "rows": <number of series>
    }

    A deployed model keeps the single-series path and its ``score`` field:
    {
        "algo": "<deployed-model-name>",
        "score": <float>,
        "rows": 1
    }

    Every algorithm reports higher = more anomalous and the caller owns the
    threshold. Built-ins need at least ``MIN_SERIES`` series because they are
    scored as a dataset.
    """
    try:
        req_json = do_initial_check(request)
    except Exception as e:
        AppLogger.error("failed to parse series diagnosis request: %s", e)
        return {"msg": str(e), "rows": -1}

    if not isinstance(req_json, dict):
        return {"msg": "request body must be a JSON object", "rows": -1}

    try:
        algo = get_algo(req_json, "")
    except ValueError as e:
        return {"msg": str(e), "rows": -1}
    if not algo:
        return {"msg": "missing required field: algo", "rows": -1}

    payload = req_json.get("data")
    if not payload:
        return {"msg": "missing required field: data", "rows": -1}
    if not isinstance(payload, list):
        return {"msg": "data must be a list of series", "rows": -1}

    options = req_json.get("option")
    # parse_options splits a string, so any other JSON type would raise a
    # TypeError here and turn into an HTTP 500.
    if options is not None and not isinstance(options, str):
        return {"msg": "option must be a string", "rows": -1}
    params = parse_options(options)

    service = None
    try:
        service = loader.get_service(algo)
        if service is None:
            AppLogger.error("specified series diagnosis model not found: %s", algo)
            failed_load_model_except(algo)
    except Exception as e:
        return {"msg": str(e), "rows": -1}

    dataset_input = getattr(service, "dataset_input", False)

    series_list = []
    total_points = 0
    for index, column in enumerate(payload, start=1):
        if not isinstance(column, list) or not column:
            return {
                "msg": "series %d must be a non-empty list of numbers" % index,
                "rows": -1,
            }
        # Both limits are checked on the raw length, before the float() copy.
        if len(column) > _MAX_SERIES_LENGTH:
            return {
                "msg": "series %d too long: got %d points, max is %d"
                % (index, len(column), _MAX_SERIES_LENGTH),
                "rows": -1,
            }
        total_points += len(column)
        if dataset_input and total_points > _MAX_TOTAL_POINTS:
            return {
                "msg": "dataset too large: more than %d points in total by series %d, "
                "max is %d" % (_MAX_TOTAL_POINTS, index, _MAX_TOTAL_POINTS),
                "rows": -1,
            }
        try:
            series = [float(value) for value in column]
        except (TypeError, ValueError, OverflowError) as e:
            return {"msg": "invalid data values in series %d: %s" % (index, e), "rows": -1}
        series_list.append(series)

    if dataset_input:
        if not MIN_SERIES <= len(series_list) <= MAX_SERIES:
            return {
                "msg": "series diagnosis needs between %d and %d series, got %d"
                % (MIN_SERIES, MAX_SERIES, len(series_list)),
                "rows": -1,
            }
    elif len(series_list) != 1:
        return {
            "msg": "a deployed model accepts exactly 1 series, got %d"
            % len(series_list),
            "rows": -1,
        }

    try:
        result = do_series_diagnosis(service, series_list, params)
        if dataset_input:
            scores = [float(score) for score in result]
            if len(scores) != len(series_list):
                return {
                    "msg": "%s returned %d scores for %d series"
                    % (algo, len(scores), len(series_list)),
                    "rows": -1,
                }
            if not all(math.isfinite(score) for score in scores):
                return {"msg": "series diagnosis produced a non-finite score", "rows": -1}
            return {"algo": algo, "res": scores, "rows": len(scores)}

        score = float(result)
        if not math.isfinite(score):
            return {"msg": "series diagnosis produced a non-finite score", "rows": -1}
        return {"algo": algo, "score": score, "rows": 1}
    except Exception as e:
        AppLogger.error("series diagnosis failed: %s", e)
        return {"msg": str(e), "rows": -1}

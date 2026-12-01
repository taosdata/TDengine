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

"""Unsupervised dataset models: TDmodel feature layout plus IsolationForest/OneClassSVM.

One series is one sample. The estimator is fitted on the request dataset and
every series is then scored against it, so no deployed model or artifact is
required. Models trained elsewhere keep using the dynamic wrapper.
"""

import numpy as np

from lib.log import AppLogger
from lib.taosanalytics.algo.diagnosis.deviation import SeriesDeviationBase
from lib.taosanalytics.algo.diagnosis.features import MIN_SERIES_LENGTH, series_features
from lib.taosanalytics.algo.tool.param_util import to_float


class DatasetModelBase(SeriesDeviationBase):
    """Fit an unsupervised estimator on the request dataset and score it.

    The class name does not start with ``_`` on purpose: the service loader only
    registers private classes, so this base is never instantiated.
    """

    def __init__(self):
        super().__init__()
        # The feature extractors need a minimum window, and every series is a
        # sample here.
        self.min_points = MIN_SERIES_LENGTH

    def _feature_matrix(self):
        """TDmodel feature layout (22 catch22 + 22 summary), standardized.

        The scaling mirrors TDmodel's standard scaler: mean, sample standard
        deviation, and a scale of 1 where the deviation is zero or undefined.
        Constant series are zeroed in the catch22 group, as in current TDmodel.
        """
        self._validate_dataset()
        matrix = np.asarray(
            [series_features(series, zero_constant=True) for series in self.series_list],
            dtype=float,
        )
        std = matrix.std(axis=0, ddof=1)
        scale = np.where(~np.isfinite(std) | (std == 0.0), 1.0, std)
        return (matrix - matrix.mean(axis=0)) / scale

    @staticmethod
    def _int_param(raw, name):
        """Accept integers only; a float would truncate and change the meaning."""
        if isinstance(raw, bool) or not isinstance(raw, (int, str)):
            raise ValueError("parameter '%s' must be an integer" % name)
        try:
            return int(raw)
        except (TypeError, ValueError):
            raise ValueError("parameter '%s' must be an integer" % name)

    def _build_model(self, matrix):
        """Return a fitted estimator exposing ``decision_function``."""
        raise NotImplementedError

    def execute(self):
        matrix = self._feature_matrix()
        AppLogger.info(
            "score %d series with %s using %d catch22 and summary features",
            matrix.shape[0],
            self.name,
            matrix.shape[1],
        )
        model = self._build_model(matrix)

        # decision_function is positive for inliers; negate so higher means
        # more anomalous, matching the statistical diagnosers.
        with np.errstate(over="ignore", invalid="ignore"):
            raw = -np.asarray(model.decision_function(matrix), dtype=float)

        # A non-finite score must not reach the JSON response.
        raw = np.nan_to_num(raw, nan=0.0, posinf=0.0, neginf=0.0)
        scores = np.maximum(raw, 0.0)
        if self.clip > 0.0:
            scores = np.minimum(scores, self.clip)
        return [float(score) for score in scores]


class _IForestDiagnosisService(DatasetModelBase):
    """IsolationForest over the standardized catch22 and summary features of the request dataset."""

    name = "diagnosis_iforest"
    desc = (
        "per-series anomaly score from an IsolationForest fitted on the request "
        "dataset: 22 catch22 and 22 summary features per series, higher is more anomalous"
    )

    def __init__(self):
        super().__init__()
        self.n_estimators = 100
        self.contamination = "auto"
        self.random_state = 0

    def _build_model(self, matrix):
        try:
            from sklearn.ensemble import IsolationForest
        except ImportError as exc:
            raise RuntimeError(
                "scikit-learn is not available; install it to use series diagnosis"
            ) from exc

        return IsolationForest(
            n_estimators=self.n_estimators,
            contamination=self.contamination,
            random_state=self.random_state,
        ).fit(matrix)

    def set_params(self, params):
        super().set_params(params)
        if not params:
            return

        if "n_estimators" in params:
            n_estimators = self._int_param(params["n_estimators"], "n_estimators")
            if not 10 <= n_estimators <= 500:
                raise ValueError("parameter 'n_estimators' must be in [10, 500]")
            self.n_estimators = n_estimators

        if "random_state" in params:
            random_state = self._int_param(params["random_state"], "random_state")
            # sklearn only accepts seeds in this range and would otherwise fail
            # in execute() with an error that exposes its internals.
            if not 0 <= random_state <= 2**32 - 1:
                raise ValueError("parameter 'random_state' must be in [0, 4294967295]")
            self.random_state = random_state

        if "contamination" in params:
            raw = params["contamination"]
            if isinstance(raw, str) and raw.strip().lower() == "auto":
                self.contamination = "auto"
            else:
                contamination = to_float(
                    raw, "parameter 'contamination'", "'auto' or a number"
                )
                if not 0.0 < contamination <= 0.5:
                    raise ValueError(
                        "parameter 'contamination' must be in (0, 0.5]"
                    )
                self.contamination = contamination

    def get_params(self):
        params = super().get_params()
        params.update(
            {
                "n_estimators": self.n_estimators,
                "contamination": self.contamination,
                "random_state": self.random_state,
            }
        )
        return params


class _OCSVMDiagnosisService(DatasetModelBase):
    """OneClassSVM over the standardized catch22 and summary features of the request dataset."""

    name = "ocsvm"
    desc = (
        "per-series anomaly score from a OneClassSVM fitted on the request "
        "dataset: 22 catch22 and 22 summary features per series, higher is more anomalous"
    )

    def __init__(self):
        super().__init__()
        self.nu = 0.1
        self.kernel = "rbf"
        self.gamma = "scale"

    def _build_model(self, matrix):
        try:
            from sklearn.svm import OneClassSVM
        except ImportError as exc:
            raise RuntimeError(
                "scikit-learn is not available; install it to use series diagnosis"
            ) from exc

        return OneClassSVM(nu=self.nu, kernel=self.kernel, gamma=self.gamma).fit(matrix)

    def set_params(self, params):
        super().set_params(params)
        if not params:
            return

        if "nu" in params:
            nu = to_float(params["nu"], "parameter 'nu'")
            if not 0.0 < nu <= 1.0:
                raise ValueError("parameter 'nu' must be in (0, 1]")
            self.nu = nu

        if "kernel" in params:
            kernel = str(params["kernel"]).strip().lower()
            if kernel not in ("rbf", "linear", "poly", "sigmoid"):
                raise ValueError(
                    "parameter 'kernel' must be one of rbf, linear, poly, sigmoid"
                )
            self.kernel = kernel

        if "gamma" in params:
            raw = params["gamma"]
            if isinstance(raw, str) and raw.strip().lower() in ("scale", "auto"):
                self.gamma = raw.strip().lower()
            else:
                gamma = to_float(
                    raw,
                    "parameter 'gamma'",
                    "'scale', 'auto' or a positive number",
                )
                if gamma <= 0.0:
                    raise ValueError("parameter 'gamma' must be > 0")
                self.gamma = gamma

    def get_params(self):
        params = super().get_params()
        params.update({"nu": self.nu, "kernel": self.kernel, "gamma": self.gamma})
        return params

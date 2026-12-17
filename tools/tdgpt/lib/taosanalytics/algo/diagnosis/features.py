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

"""Feature extraction shared by every feature based series diagnosis model.

The layout follows TDmodel: the 22 catch22 features, optionally followed by the
22 summary features. Training and inference must use the same extractor, so the
dynamic wrapper and the built-in dataset models both call this module. catch22
and scipy are imported lazily: installations that never use them should not
fail here.
"""

import numpy as np

from lib.taosanalytics.algo.diagnosis.summary_features import (
    SUMMARY_FEATURE_NAMES,
    summary_features,
)

# catch22 cannot produce a real vector below this length; TDmodel uses the same gate.
MIN_SERIES_LENGTH = 10

# Canonical pycatch22 1.0.1 order, validated against the library output so a
# version that renames or reorders features fails loudly instead of misaligning.
CATCH22_FEATURE_NAMES = (
    "DN_HistogramMode_5",
    "DN_HistogramMode_10",
    "DN_OutlierInclude_p_001_mdrmd",
    "DN_OutlierInclude_n_001_mdrmd",
    "CO_FirstCrossing_acf_1e_pointOfCrossing",
    "CO_FirstMin_ac",
    "SP_Summaries_fft_area_5_1",
    "SP_Summaries_fft_wq_50",
    "FC_LocalSimple_mean3_stde",
    "FC_LocalSimple_mean1_taurat",
    "MD_pNN_pnn40",
    "SB_BinaryStats_mean_longstretch1",
    "SB_BinaryStats_diff_longstretch0",
    "SB_MotifThree_quantile_hh",
    "CO_HistogramAMI_even_5bin_ami2",
    "CO_trev_1_num",
    "IN_AutoMutualInfoStats_40_gaussian_fmmi",
    "SB_TransitionMatrix_quantile_3_ac_sumdiagcov",
    "PD_PeriodicityWang_th0_01",
    "CO_Embed2_Dist_tau_d_expfit_meandiff",
    "SC_FluctAnal_2_rsrangefit_50_1_logi_prop_r1",
    "SC_FluctAnal_2_dfa_50_1_2_logi_prop_r1",
)
CATCH22_DIM = len(CATCH22_FEATURE_NAMES)

# What a new TDmodel diagnosis model trains on: catch22 followed by summary.
DEFAULT_FEATURES = CATCH22_FEATURE_NAMES + SUMMARY_FEATURE_NAMES
FEATURE_COUNT = len(DEFAULT_FEATURES)

_CATCH22_SET = frozenset(CATCH22_FEATURE_NAMES)
_SUMMARY_SET = frozenset(SUMMARY_FEATURE_NAMES)


def finite_values(series):
    """Finite float values of one series; too few of them is an error.

    A short series is rejected instead of zero-filled, so a fabricated vector
    is never scored.
    """
    arr = np.asarray(series, dtype=np.float64).reshape(-1)
    arr = arr[np.isfinite(arr)]
    if arr.size < MIN_SERIES_LENGTH:
        raise ValueError(
            "series too short for feature extraction: got %d finite points, need >= %d"
            % (arr.size, MIN_SERIES_LENGTH)
        )
    return arr


def _canonical_order(names):
    """Positions of the canonical catch22 names in the library output."""
    index = {name: position for position, name in enumerate(names)}
    missing = [name for name in CATCH22_FEATURE_NAMES if name not in index]
    if len(index) != CATCH22_DIM or missing:
        raise RuntimeError(
            "pycatch22 returned %d feature(s), expected %d; missing: %s. "
            "Check pycatch22 version compatibility (expected 1.0.1)."
            % (len(index), CATCH22_DIM, missing)
        )
    return [index[name] for name in CATCH22_FEATURE_NAMES]


def catch22_features(series, zero_constant=False):
    """Return the 22 catch22 features of one series in canonical order.

    ``None``, ``NaN`` and ``±Inf`` features become ``0.0``. With
    ``zero_constant`` a constant series yields all zeros, because pycatch22's
    output for one depends on its length, not its shape; models trained under
    the legacy policy keep pycatch22's values, so the default is False. A
    missing ``pycatch22`` install raises a clear ``RuntimeError``.
    """
    arr = finite_values(series)
    if zero_constant and float(np.ptp(arr)) == 0.0:
        return [0.0] * CATCH22_DIM

    try:
        import pycatch22
    except ImportError as exc:
        raise RuntimeError(
            "pycatch22 is not available; install it to use series diagnosis"
        ) from exc

    result = pycatch22.catch22_all(arr.tolist(), catch24=False)
    raw = result["values"]
    order = _canonical_order(list(result["names"]))
    return [
        0.0 if raw[i] is None or not np.isfinite(raw[i]) else float(raw[i])
        for i in order
    ]


def series_features(series, feature_fns=None, zero_constant=True):
    """Return the requested features of one series, in ``feature_fns`` order.

    ``feature_fns`` defaults to the TDmodel layout (:data:`DEFAULT_FEATURES`,
    44 features). Names may come from either group, and a group is computed
    only when one of its names is requested.
    """
    names = tuple(feature_fns) if feature_fns else DEFAULT_FEATURES
    unknown = [name for name in names if name not in _CATCH22_SET | _SUMMARY_SET]
    if unknown:
        raise ValueError("unknown feature name(s): %s" % unknown)

    values = {}
    if any(name in _CATCH22_SET for name in names):
        values.update(
            zip(CATCH22_FEATURE_NAMES, catch22_features(series, zero_constant))
        )
    if any(name in _SUMMARY_SET for name in names):
        values.update(
            zip(SUMMARY_FEATURE_NAMES, summary_features(finite_values(series)))
        )
    return [float(values[name]) for name in names]

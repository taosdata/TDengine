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

"""Descriptive and spectral summary features of a whole series, ported from TDmodel.

The 22 names and their order are a stored contract: TDmodel persists them in
model_config, so a model is always scored with the layout it was trained on.
Keep the numerics identical to TDmodel's lib/features/summary_features.py
(population std, biased skew and kurtosis, linear percentiles).
"""

import warnings

import numpy as np

SUMMARY_FEATURE_NAMES = (
    "mean",
    "std",
    "min",
    "max",
    "ptp",
    "rms",
    "p5",
    "p25",
    "p50",
    "p75",
    "p95",
    "skew",
    "kurt",
    "zero_frac",
    "ac1",
    "ac2",
    "ac5",
    "diff_absmean",
    "spec_entropy",
    "dom_freq",
    "band_mid",
    "band_high",
)
SUMMARY_DIM = len(SUMMARY_FEATURE_NAMES)

# A spectrum split into fewer than three points cannot be banded.
_MIN_SPECTRAL_POINTS = 3


def _autocorrelation(centered, lag):
    """Normalised autocorrelation at lag of an already demeaned series."""
    if lag <= 0 or lag >= centered.size:
        return 0.0
    denominator = float(np.dot(centered, centered))
    if denominator <= 0.0:
        return 0.0
    return float(np.dot(centered[:-lag], centered[lag:]) / denominator)


def _power_spectrum(centered):
    """One-sided power spectrum of the demeaned series, DC included."""
    return np.abs(np.fft.rfft(centered)) ** 2


def _spectral_entropy(power):
    """Shannon entropy of the normalised spectrum divided by log(n_bins)."""
    total = float(power.sum())
    if power.size <= 1 or total <= 0.0:
        return 0.0
    probabilities = power / total
    positive = probabilities[probabilities > 0.0]
    entropy = float(-np.sum(positive * np.log(positive)))
    return min(1.0, max(0.0, entropy / float(np.log(power.size))))


def _dominant_frequency(power):
    """Index of the strongest spectral bin, divided by the bin count."""
    if power.size <= 1 or float(power.sum()) <= 0.0:
        return 0.0
    return float(np.argmax(power)) / float(power.size)


def _band_fractions(power):
    """Power share of the middle and upper third of the one-sided spectrum."""
    n_points = power.size
    total = float(power.sum())
    if n_points < _MIN_SPECTRAL_POINTS or total <= 0.0:
        return 0.0, 0.0
    edge = n_points // 3
    middle = float(power[edge : 2 * edge].sum()) / total
    upper = float(power[2 * edge :].sum()) / total
    return middle, upper


def summary_features(values):
    """Return the 22 summary features in SUMMARY_FEATURE_NAMES order.

    Non-finite samples are dropped first. Statistics that are undefined for a
    constant series (skew, kurtosis) are reported as 0.
    """
    from scipy import stats

    arr = np.asarray(values, dtype=np.float64).reshape(-1)
    arr = arr[np.isfinite(arr)]
    if arr.size < 2:
        return np.zeros(SUMMARY_DIM, dtype=np.float64)

    centered = arr - arr.mean()
    power = _power_spectrum(centered)
    band_mid, band_high = _band_fractions(power)

    with warnings.catch_warnings():
        warnings.simplefilter("ignore", RuntimeWarning)
        skew = float(stats.skew(arr))
        kurt = float(stats.kurtosis(arr))

    features = np.array(
        [
            float(arr.mean()),
            float(arr.std()),
            float(arr.min()),
            float(arr.max()),
            float(np.ptp(arr)),
            float(np.sqrt(np.mean(np.square(arr)))),
            float(np.percentile(arr, 5)),
            float(np.percentile(arr, 25)),
            float(np.percentile(arr, 50)),
            float(np.percentile(arr, 75)),
            float(np.percentile(arr, 95)),
            skew,
            kurt,
            float(np.mean(arr == 0.0)),
            _autocorrelation(centered, 1),
            _autocorrelation(centered, 2),
            _autocorrelation(centered, 5),
            float(np.mean(np.abs(np.diff(arr)))),
            _spectral_entropy(power),
            _dominant_frequency(power),
            band_mid,
            band_high,
        ],
        dtype=np.float64,
    )
    return np.where(np.isfinite(features), features, 0.0)

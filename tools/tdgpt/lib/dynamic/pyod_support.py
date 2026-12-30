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

"""Support code for window-scored PyOD detectors (ae1svm, alad, deep_svdd).

The deploy request carries a joblib pickle of ``{"model": <PyOD detector>,
"pipeline": <dict>}`` that references only public ``pyod.*`` and ``torch.*``
classes, plus an ``engine_versions`` object. Nothing here depends on the system
that trained the model. See ``doc/pyod-window-detectors-design.md``.

``torch`` and ``pyod`` are imported lazily so that importing this module is
cheap and works on editions that do not ship them (Lite).
"""

import functools
import importlib.util
import math
import os
import re
import threading
from collections import OrderedDict
from importlib import metadata
from typing import Callable, List, Optional, Tuple

import numpy as np

from lib.log import AppLogger

PYOD_ALGOS = ("ae1svm", "alad", "deep_svdd")

# Third-party packages whose classes a deploy pickle may reference.
_PUBLIC_ROOTS = ("pyod", "torch")

_DEFAULT_CACHE_SIZE = 8
CACHE_SIZE_ENV = "TDGPT_PYOD_MODEL_CACHE_SIZE"


class PyODModelError(ValueError):
    """The deploy request or the pickle cannot be served by this node."""


# ---------------------------------------------------------------------------
# Deploy-time checks
# ---------------------------------------------------------------------------


@functools.lru_cache(maxsize=None)
def _installed_version(package: str) -> Optional[str]:
    # An upgrade needs a restart, so one lookup per process is enough and keeps
    # the per-request version check cheap.
    try:
        return metadata.version(package)
    except metadata.PackageNotFoundError:
        return None


def _major_minor(version: str) -> Optional[Tuple[int, int]]:
    """``2.4.1+cpu`` -> ``(2, 4)``; ``None`` when no version is recognisable."""
    match = re.match(r"\s*(\d+)\.(\d+)", str(version))
    return (int(match.group(1)), int(match.group(2))) if match else None


def check_deploy_config(model_config: dict) -> Optional[str]:
    """Return the reason this node cannot serve *model_config*, or ``None``.

    Run before the pickle is loaded, so the operator sees a clear message
    instead of an ``ImportError`` from ``joblib.load``.
    """
    algo = str(model_config.get("algo", "")).lower()

    for package in _PUBLIC_ROOTS:
        if importlib.util.find_spec(package) is None:
            return f"algorithm '{algo}' is not supported in this edition: the '{package}' package is not installed"

    declared = model_config.get("engine_versions")
    if not isinstance(declared, dict):
        return "engine_versions is missing from the model config; the producer must send the pyod and torch versions it used"

    for package in _PUBLIC_ROOTS:
        wanted = declared.get(package)
        if not wanted:
            return f"engine_versions has no '{package}' entry"

    installed_pyod = _installed_version("pyod")
    if str(declared["pyod"]) != installed_pyod:
        return f"pyod version mismatch: the model was built with {declared['pyod']}, this node has {installed_pyod}"

    installed_torch = _installed_version("torch")
    if _major_minor(declared["torch"]) is None:
        return f"engine_versions has an unrecognised torch version '{declared['torch']}'"
    if _major_minor(declared["torch"]) != _major_minor(installed_torch or ""):
        return f"torch version mismatch: the model was built with {declared['torch']}, this node has {installed_torch}"

    return None


def non_public_module(error: BaseException) -> Optional[str]:
    """Name of the missing module when *error* means a non-public class path.

    ``joblib.load`` raises ``ModuleNotFoundError`` for a class path this node does
    not have. A path outside ``pyod`` and ``torch`` means the producer wrote
    its own module layout into the pickle.
    """
    if not isinstance(error, ModuleNotFoundError):
        return None
    name = error.name or ""
    return name if name.split(".")[0] not in _PUBLIC_ROOTS and name else None


NON_PUBLIC_PATH_MESSAGE = (
    "model pickle uses non-public class paths ({module}); the producer must write 'pyod.models.*' paths when it deploys"
)


# ---------------------------------------------------------------------------
# Shared validation: deploy time and request time use the same rules
# ---------------------------------------------------------------------------

_MISSING_STRATEGIES = ("error", "median", "ffill")


def window_params(config: dict) -> Tuple[int, int, List[str], float]:
    """``(window_size, stride, feature_columns, threshold)`` from a model config.

    Raises ``PyODModelError`` when a field is missing or not usable, so a bad
    config is refused at deploy time, not at the first detection request.
    """

    def _positive_int(key, default=None):
        value = config.get(key, default)
        if isinstance(value, bool) or not isinstance(value, (int, float)) or int(value) != value or value < 1:
            raise PyODModelError(f"model config needs a positive integer '{key}', got {value!r}")
        return int(value)

    window_size = _positive_int("window_size")
    stride = _positive_int("stride", 1)

    features = config.get("feature_columns")
    if (
        not isinstance(features, list)
        or not features
        or not all(isinstance(name, str) and name for name in features)
        or len(set(features)) != len(features)
    ):
        raise PyODModelError("model config needs a non-empty feature_columns list of unique column names")

    threshold = config.get("threshold")
    if isinstance(threshold, bool) or not isinstance(threshold, (int, float)) or not math.isfinite(threshold):
        raise PyODModelError("model config has no usable threshold; the model cannot be scored")
    return window_size, stride, features, float(threshold)


def check_pipeline(pipeline: dict, feature_columns: List[str]) -> None:
    """Refuse a preprocessing state that does not belong to *feature_columns*.

    ``center``, ``scale`` and ``fill_values`` are matched to columns by position
    or by name. If the state was fitted on other columns, or the same columns in a
    different order, the scores shift without any error.
    """
    fitted = pipeline.get("feature_columns")
    if fitted != list(feature_columns):
        raise PyODModelError(
            f"pipeline was fitted on columns {fitted!r} but the model config lists {list(feature_columns)!r}"
        )
    strategy = pipeline.get("missing_strategy", "median")
    if strategy not in _MISSING_STRATEGIES:
        raise PyODModelError(f"unknown missing_strategy '{strategy}'")
    if pipeline.get("scaler_type", "standard") != "none":
        center, scale = pipeline.get("center"), pipeline.get("scale")
        if center is None or scale is None:
            raise PyODModelError("pipeline has a scaler but no center/scale")
        if len(center) != len(feature_columns) or len(scale) != len(feature_columns):
            raise PyODModelError(
                f"pipeline center/scale have {len(center)}/{len(scale)} values for {len(feature_columns)} columns"
            )


def read_artifact(data) -> Tuple[object, dict]:
    """``(detector, pipeline)`` from an unpickled deploy artifact."""
    if not isinstance(data, dict) or "model" not in data:
        raise PyODModelError("model pickle must be a dict with a 'model' key")
    model = data["model"]
    if not hasattr(model, "decision_function"):
        raise PyODModelError(f"pickle holds a {type(model).__name__}, not a PyOD detector")
    return model, dict(data.get("pipeline") or {})


def validate_deploy(model_config: dict, data) -> None:
    """Everything a request would need, checked once when the model is deployed."""
    _, pipeline = read_artifact(data)
    _, _, features, _ = window_params(model_config)
    check_pipeline(pipeline, features)


# ---------------------------------------------------------------------------
# Preprocessing and windows
# ---------------------------------------------------------------------------


def preprocess(columns: List[list], pipeline: dict, feature_columns: List[str]) -> np.ndarray:
    """Apply the preprocessing state fitted at training, keyed by column name.

    Returns a float64 matrix of shape ``(n_points, n_columns)``. The steps and their
    order are part of the contract: a difference shifts scores against the
    recorded threshold without any error.
    """
    import pandas as pd

    check_pipeline(pipeline, feature_columns)
    if len(columns) != len(feature_columns):
        raise PyODModelError(f"model expects {len(feature_columns)} input columns, got {len(columns)}")

    frame = pd.DataFrame({name: pd.Series(col, dtype="float64") for name, col in zip(feature_columns, columns)})

    max_missing = float(pipeline.get("max_missing_ratio", 0.3))
    for name in feature_columns:
        ratio = float(frame[name].isnull().mean())
        if ratio > max_missing:
            raise PyODModelError(f"column '{name}' has {ratio:.1%} missing values, exceeds max_missing_ratio={max_missing}")

    strategy = pipeline.get("missing_strategy", "median")
    if strategy == "error":
        null_cols = [name for name in feature_columns if frame[name].isnull().any()]
        if null_cols:
            raise PyODModelError(f"null values found in columns: {null_cols}")
    elif strategy == "median":
        fills = pipeline.get("fill_values") or {}
        for name in feature_columns:
            frame[name] = frame[name].fillna(float(fills.get(name, 0.0)))
    elif strategy == "ffill":
        frame = frame.ffill().bfill().fillna(0.0)
    else:
        raise PyODModelError(f"unknown missing_strategy '{strategy}'")

    matrix = frame.to_numpy(dtype=np.float64)

    if pipeline.get("scaler_type", "standard") != "none":
        center, scale = pipeline["center"], pipeline["scale"]
        matrix = (matrix - np.asarray(center, dtype=np.float64)) / np.asarray(scale, dtype=np.float64)
    return matrix


def window_starts(n: int, window_size: int, stride: int) -> List[int]:
    """Window start offsets on the stride grid, plus a tail window.

    The tail window covers the last points when the grid does not end at
    ``n - window_size``.
    """
    last = n - window_size
    starts = list(range(0, last + 1, stride))
    if starts[-1] != last:
        starts.append(last)
    return starts


def build_windows(matrix: np.ndarray, starts: List[int], window_size: int) -> np.ndarray:
    """Flatten each ``(window_size, n_cols)`` slice row-major to one float32 row.

    The layout (time first, columns interleaved) is the model's input contract.
    """
    return np.stack([matrix[s : s + window_size].reshape(-1) for s in starts]).astype(np.float32)


def window_codes(starts: List[int], flags, n: int, window_size: int, valid_code: int) -> List[int]:
    """A point is ``-1`` when any window covering it is anomalous."""
    codes = [valid_code] * n
    for start, flagged in zip(starts, flags):
        if flagged:
            for j in range(start, min(start + window_size, n)):
                codes[j] = -1
    return codes


# ---------------------------------------------------------------------------
# Scoring
# ---------------------------------------------------------------------------


def set_eval_mode(model) -> None:
    """Put every ``torch.nn.Module`` held by the detector in eval mode.

    ``ALAD.decision_function`` never calls ``eval()``, so a pickle saved in train
    mode would score with dropout active and return different values per call.
    """
    from torch import nn

    for value in vars(model).values():
        if isinstance(value, nn.Module):
            value.eval()


def score(model, X: np.ndarray) -> np.ndarray:
    """Outlier score per window row; larger means more anomalous."""
    import torch

    set_eval_mode(model)
    with torch.no_grad():
        return np.asarray(model.decision_function(X))


# ---------------------------------------------------------------------------
# Model cache
# ---------------------------------------------------------------------------


def load_model(path: str) -> Tuple[object, dict]:
    """Load ``(detector, pipeline)`` from a deploy pickle."""
    import joblib

    try:
        data = joblib.load(path)
    except ModuleNotFoundError as error:
        module = non_public_module(error)
        if module:
            raise PyODModelError(NON_PUBLIC_PATH_MESSAGE.format(module=module)) from error
        raise
    model, pipeline = read_artifact(data)
    set_eval_mode(model)
    return model, pipeline


class ModelCache:
    """Bounded LRU of loaded models keyed by path, modification time and size.

    A redeploy rewrites the file, so it changes the key and misses the cache
    without any extra signalling. Scoring does not change a model, so one cached
    instance serves concurrent requests.
    """

    def __init__(self, max_size: Optional[int] = None):
        if max_size is None:
            max_size = self._configured_size()
        self._max_size = max(1, int(max_size))
        self._entries: "OrderedDict[tuple, tuple]" = OrderedDict()
        self._lock = threading.Lock()

    @staticmethod
    def _configured_size() -> int:
        raw = os.environ.get(CACHE_SIZE_ENV, "").strip()
        try:
            return int(raw) if raw else _DEFAULT_CACHE_SIZE
        except ValueError:
            AppLogger.warning("invalid %s=%r, using %d", CACHE_SIZE_ENV, raw, _DEFAULT_CACHE_SIZE)
            return _DEFAULT_CACHE_SIZE

    @staticmethod
    def _key(path: str) -> tuple:
        real = os.path.abspath(path)
        stat = os.stat(real)
        return (real, stat.st_mtime_ns, stat.st_size)

    def get(self, path: str, loader: Callable[[str], Tuple[object, dict]] = load_model) -> Tuple[object, dict]:
        key = self._key(path)
        with self._lock:
            if key in self._entries:
                self._entries.move_to_end(key)
                return self._entries[key]
        # Load outside the lock so one slow load does not block other models.
        loaded = loader(path)
        with self._lock:
            # Drop a stale entry for the same path left by an earlier deploy.
            for old in [k for k in self._entries if k[0] == key[0] and k != key]:
                del self._entries[old]
            self._entries[key] = loaded
            self._entries.move_to_end(key)
            while len(self._entries) > self._max_size:
                self._entries.popitem(last=False)
        return loaded

    def evict_under(self, directory: str) -> int:
        """Remove every entry stored under *directory*; return how many."""
        root = os.path.join(os.path.abspath(directory), "")  # trailing separator, also for "/"
        with self._lock:
            doomed = [k for k in self._entries if k[0].startswith(root)]
            for key in doomed:
                del self._entries[key]
        return len(doomed)

    def __len__(self) -> int:
        with self._lock:
            return len(self._entries)


model_cache = ModelCache()

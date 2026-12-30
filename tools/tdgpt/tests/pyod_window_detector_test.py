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

"""Window-scored PyOD detectors (ae1svm, alad, deep_svdd).

Every model here is built with upstream ``pyod`` and a fixed seed, so these
tests need no code from the system that trains models in production. See
``doc/pyod-window-detectors-design.md``.
"""

import io
import json
import threading

import joblib
import numpy as np
import pytest

pytest.importorskip("torch")
pytest.importorskip("pyod")

import torch  # noqa: E402

from lib.dynamic import pyod_support  # noqa: E402
from lib.dynamic.algo.detector import (  # noqa: E402
    AE1SVMModelDetector,
    ALADModelDetector,
    DeepSVDDModelDetector,
)
from lib.dynamic.wrapper import anomaly  # noqa: E402
from lib.service_registry import ServiceRegistry  # noqa: E402

WINDOW = 8
FEATURES = ["a", "b"]
DETECTORS = {"ae1svm": AE1SVMModelDetector, "alad": ALADModelDetector, "deep_svdd": DeepSVDDModelDetector}


class PredictOnly:
    """Has ``predict`` (the generic upload check passes it) but no ``decision_function``."""

    def predict(self, X):
        return X


def _series(n=60, spike=None, seed=0):
    rng = np.random.RandomState(seed)
    t = np.arange(n) / 5
    a = np.sin(t) + rng.normal(0, 0.02, n)
    b = np.cos(t) + rng.normal(0, 0.02, n)
    if spike is not None:
        a[spike] += 6.0
    return [a.tolist(), b.tolist()]


def _pipeline(columns):
    """Preprocessing state in the shape the deploy request carries."""
    mat = np.array(columns).T
    return {
        "feature_columns": FEATURES,
        "scaler_type": "standard",
        "missing_strategy": "median",
        "max_missing_ratio": 0.3,
        "fill_values": {"a": float(np.median(mat[:, 0])), "b": float(np.median(mat[:, 1]))},
        "center": mat.mean(axis=0).tolist(),
        "scale": mat.std(axis=0).tolist(),
    }


def _train(algo, dropout=0.0):
    """Fit one upstream detector on the sliding windows of a clean series."""
    from pyod.models.ae1svm import AE1SVM
    from pyod.models.alad import ALAD
    from pyod.models.deep_svdd import DeepSVDD

    columns = _series()
    pipeline = _pipeline(columns)
    matrix = pyod_support.preprocess(columns, pipeline, FEATURES)
    starts = pyod_support.window_starts(len(columns[0]), WINDOW, 1)
    X = pyod_support.build_windows(matrix, starts, WINDOW)

    np.random.seed(0)
    torch.manual_seed(0)
    n_features = X.shape[1]
    if algo == "ae1svm":
        model = AE1SVM(epochs=2, batch_size=16, kernel_approx_features=50)
    elif algo == "alad":
        model = ALAD(epochs=2, batch_size=16, dropout_rate=dropout, verbose=0)
    else:
        model = DeepSVDD(n_features=n_features, epochs=2, batch_size=16, hidden_neurons=[8, 8], verbose=0, random_state=0)
    model.fit(X)
    scores = np.asarray(model.decision_function(X))
    return model, pipeline, float(np.quantile(scores, 0.95))


@pytest.fixture(scope="module")
def trained():
    return {algo: _train(algo) for algo in DETECTORS}


def _deploy_files(tmp_path, stem, model, pipeline, threshold, **overrides):
    """Write a pickle and config the way the deploy handler stores them."""
    pkl = tmp_path / f"{stem}.pkl"
    joblib.dump({"model": model, "pipeline": pipeline}, pkl)
    config = {
        "algo": stem,
        "model_path": str(pkl),
        "window_size": WINDOW,
        "stride": 1,
        "feature_columns": FEATURES,
        "threshold": threshold,
        "engine_versions": {"pyod": pyod_support._installed_version("pyod"), "torch": torch.__version__},
    }
    config.update(overrides)
    path = tmp_path / f"{stem}.json"
    path.write_text(json.dumps(config), encoding="utf-8")
    return str(path)


def _detect(algo, config_path, columns, valid_code=1):
    return DETECTORS[algo](
        path=config_path,
        input_list=columns[0],
        ts_list=list(range(len(columns[0]))),
        valid_code=valid_code,
        input_data_lists=columns,
    ).detect()


@pytest.fixture(autouse=True)
def _fresh_cache():
    pyod_support.model_cache.evict_under("/")
    assert len(pyod_support.model_cache) == 0
    yield
    pyod_support.model_cache.evict_under("/")


class TestRegistration:
    def test_registry_knows_all_three_algorithms(self):
        for algo in DETECTORS:
            assert algo in ServiceRegistry._anomaly_models

    def test_wrapper_routes_each_algorithm(self):
        for algo, cls in DETECTORS.items():
            assert anomaly._DETECTOR_CLASSES[algo] is cls

    def test_every_registered_anomaly_model_is_routable(self):
        missing = [n for n in ServiceRegistry._anomaly_models if n not in anomaly._DETECTOR_CLASSES]
        assert missing == []


class TestDetection:
    @pytest.mark.parametrize("algo", sorted(DETECTORS))
    def test_flags_match_the_model_scores(self, algo, trained, tmp_path):
        model, pipeline, threshold = trained[algo]
        columns = _series(spike=slice(30, 33))
        codes = _detect(algo, _deploy_files(tmp_path, algo, model, pipeline, threshold), columns)

        # Recompute independently of the detector under test.
        matrix = pyod_support.preprocess(columns, pipeline, FEATURES)
        starts = list(range(0, len(columns[0]) - WINDOW + 1))
        X = np.stack([matrix[s : s + WINDOW].reshape(-1) for s in starts]).astype(np.float32)
        pyod_support.set_eval_mode(model)
        with torch.no_grad():
            flags = np.asarray(model.decision_function(X)) > threshold
        expected = [1] * len(columns[0])
        for s, hit in zip(starts, flags):
            if hit:
                for j in range(s, s + WINDOW):
                    expected[j] = -1
        assert codes == expected
        assert -1 in codes

    @pytest.mark.parametrize("algo", sorted(DETECTORS))
    def test_a_spike_is_flagged_and_scores_less_than_the_same_series_without_it(self, algo, trained, tmp_path):
        model, pipeline, threshold = trained[algo]
        path = _deploy_files(tmp_path, algo, model, pipeline, threshold)
        spiked = _detect(algo, path, _series(spike=slice(30, 33)))
        clean = _detect(algo, path, _series())
        assert all(c == -1 for c in spiked[30:33])
        # The spike adds flagged points. A tiny model can also flag some clean
        # windows, so the test compares the two runs and does not assert a rate.
        assert spiked.count(-1) > clean.count(-1)

    def test_custom_valid_code(self, trained, tmp_path):
        model, pipeline, _ = trained["deep_svdd"]
        path = _deploy_files(tmp_path, "deep_svdd", model, pipeline, threshold=1e12)
        assert set(_detect("deep_svdd", path, _series(), valid_code=0)) == {0}

    @pytest.mark.parametrize("algo", sorted(DETECTORS))
    def test_threshold_comparison_is_strict(self, algo, trained, tmp_path):
        model, pipeline, _ = trained[algo]
        columns = _series()
        n = len(columns[0])

        # Score exactly the batch the detector scores. float32 matrix products
        # round differently for different batch sizes (a single window differs
        # from the same window inside a batch in the last bit), so a threshold
        # taken from a one-window call would not equal the detector's score.
        matrix = pyod_support.preprocess(columns, pipeline, FEATURES)
        starts = pyod_support.window_starts(n, WINDOW, 1)
        scores = pyod_support.score(model, pyod_support.build_windows(matrix, starts, WINDOW))
        top = scores[int(np.argmax(scores))]
        below = np.nextafter(top, top.dtype.type(-np.inf))  # next smaller value of the score's own dtype

        # The highest score equals the threshold: nothing is above it.
        path = _deploy_files(tmp_path, algo, model, pipeline, threshold=float(top))
        assert _detect(algo, path, columns) == [1] * n

        # Just under it: the highest window, and so its points, are flagged.
        path = _deploy_files(tmp_path, f"{algo}_below", model, pipeline, threshold=float(below), algo=algo)
        codes = _detect(algo, path, columns)
        flagged_start = starts[int(np.argmax(scores))]
        assert all(c == -1 for c in codes[flagged_start : flagged_start + WINDOW])

    def test_input_shorter_than_a_window_is_all_valid(self, trained, tmp_path):
        model, pipeline, threshold = trained["deep_svdd"]
        path = _deploy_files(tmp_path, "deep_svdd", model, pipeline, threshold)
        columns = [col[: WINDOW - 1] for col in _series()]
        assert _detect("deep_svdd", path, columns) == [1] * (WINDOW - 1)

    def test_column_count_must_match_feature_columns(self, trained, tmp_path):
        model, pipeline, threshold = trained["deep_svdd"]
        path = _deploy_files(tmp_path, "deep_svdd", model, pipeline, threshold)
        with pytest.raises(ValueError, match="expects 2 input columns"):
            _detect("deep_svdd", path, _series()[:1])

    def test_missing_threshold_is_an_error(self, trained, tmp_path):
        model, pipeline, _ = trained["deep_svdd"]
        path = _deploy_files(tmp_path, "deep_svdd", model, pipeline, threshold=None)
        with pytest.raises(ValueError, match="no usable threshold"):
            _detect("deep_svdd", path, _series())

    def test_algo_mismatch_in_config_is_rejected(self, trained, tmp_path):
        model, pipeline, threshold = trained["deep_svdd"]
        path = _deploy_files(tmp_path, "deep_svdd", model, pipeline, threshold, algo="alad")
        with pytest.raises(RuntimeError, match="unavailable"):
            _detect("deep_svdd", path, _series())


class TestWindows:
    def test_row_layout_is_time_major(self):
        matrix = np.arange(12, dtype=float).reshape(6, 2)  # rows: (0,1) (2,3) ...
        rows = pyod_support.build_windows(matrix, [0, 2], 3)
        assert rows.dtype == np.float32
        np.testing.assert_array_equal(rows[0], [0, 1, 2, 3, 4, 5])
        np.testing.assert_array_equal(rows[1], [4, 5, 6, 7, 8, 9])

    def test_tail_window_covers_the_last_points(self):
        assert pyod_support.window_starts(10, 4, 3) == [0, 3, 6]
        assert pyod_support.window_starts(11, 4, 3) == [0, 3, 6, 7]
        assert pyod_support.window_starts(8, 8, 5) == [0]

    def test_a_point_is_flagged_when_any_covering_window_is(self):
        codes = pyod_support.window_codes([0, 3, 6, 7], [False, True, False, False], 11, 4, 1)
        assert codes == [1, 1, 1, -1, -1, -1, -1, 1, 1, 1, 1]


class TestPreprocessing:
    def _pipeline(self, **extra):
        base = {
            "feature_columns": FEATURES,
            "scaler_type": "none",
            "missing_strategy": "median",
            "max_missing_ratio": 0.5,
            "fill_values": {"a": 10.0, "b": 20.0},
        }
        base.update(extra)
        return base

    def test_median_fill_is_keyed_by_column_name(self):
        out = pyod_support.preprocess([[1.0, None, 3.0], [None, 5.0, 6.0]], self._pipeline(), FEATURES)
        np.testing.assert_array_equal(out, [[1, 20], [10, 5], [3, 6]])

    def test_ffill_fills_forward_then_backward(self):
        out = pyod_support.preprocess(
            [[None, 2.0, None], [1.0, None, 3.0]], self._pipeline(missing_strategy="ffill", max_missing_ratio=0.7), FEATURES
        )
        np.testing.assert_array_equal(out, [[2, 1], [2, 1], [2, 3]])

    def test_error_strategy_rejects_any_null(self):
        with pytest.raises(pyod_support.PyODModelError, match="null values"):
            pyod_support.preprocess([[1.0, None], [1.0, 2.0]], self._pipeline(missing_strategy="error"), FEATURES)

    def test_too_many_missing_values_are_rejected(self):
        with pytest.raises(pyod_support.PyODModelError, match="max_missing_ratio"):
            pyod_support.preprocess(
                [[None, None, 1.0], [1.0, 2.0, 3.0]], self._pipeline(max_missing_ratio=0.3), FEATURES
            )

    def test_scaling_uses_the_recorded_state_without_an_epsilon(self):
        pipeline = self._pipeline(scaler_type="standard", center=[1.0, 2.0], scale=[2.0, 4.0])
        out = pyod_support.preprocess([[3.0], [10.0]], pipeline, FEATURES)
        np.testing.assert_array_equal(out, [[1.0, 2.0]])

    def test_a_scaler_without_state_is_rejected(self):
        with pytest.raises(pyod_support.PyODModelError, match="center/scale"):
            pyod_support.preprocess([[1.0], [1.0]], self._pipeline(scaler_type="standard"), FEATURES)


class TestRequestTimeChecks:
    """Request-time rules match the deploy-time rules (one shared validator)."""

    def test_reordered_feature_columns_are_refused(self, trained, tmp_path):
        model, pipeline, threshold = trained["deep_svdd"]
        path = _deploy_files(tmp_path, "deep_svdd", model, pipeline, threshold, feature_columns=["b", "a"])
        with pytest.raises(pyod_support.PyODModelError, match="fitted on columns"):
            _detect("deep_svdd", path, _series())

    def test_renamed_feature_columns_are_refused(self, trained, tmp_path):
        model, pipeline, threshold = trained["deep_svdd"]
        path = _deploy_files(tmp_path, "deep_svdd", model, pipeline, threshold, feature_columns=["a", "c"])
        with pytest.raises(pyod_support.PyODModelError, match="fitted on columns"):
            _detect("deep_svdd", path, _series())

    def test_center_and_scale_must_match_the_column_count(self):
        pipeline = {"feature_columns": FEATURES, "scaler_type": "standard", "center": [0.0], "scale": [1.0]}
        with pytest.raises(pyod_support.PyODModelError, match="1/1 values for 2 columns"):
            pyod_support.check_pipeline(pipeline, FEATURES)

    @pytest.mark.parametrize(
        "overrides, message",
        [
            ({"window_size": None}, "positive integer 'window_size'"),
            ({"window_size": 0}, "positive integer 'window_size'"),
            ({"window_size": 2.5}, "positive integer 'window_size'"),
            ({"window_size": True}, "positive integer 'window_size'"),
            ({"stride": 0}, "positive integer 'stride'"),
            ({"feature_columns": []}, "non-empty feature_columns"),
            ({"feature_columns": ["a", "a"]}, "unique column names"),
            ({"feature_columns": "a"}, "non-empty feature_columns"),
            ({"threshold": None}, "no usable threshold"),
            ({"threshold": float("nan")}, "no usable threshold"),
            ({"threshold": float("inf")}, "no usable threshold"),
            ({"threshold": "0.5"}, "no usable threshold"),
        ],
    )
    def test_window_params_reject_unusable_values(self, overrides, message):
        config = {"window_size": 8, "stride": 1, "feature_columns": FEATURES, "threshold": 0.5}
        config.update(overrides)
        with pytest.raises(pyod_support.PyODModelError, match=message):
            pyod_support.window_params(config)

    def test_a_node_upgrade_after_deploy_is_caught_when_the_model_is_used(self, trained, tmp_path):
        model, pipeline, threshold = trained["deep_svdd"]
        path = _deploy_files(
            tmp_path, "deep_svdd", model, pipeline, threshold,
            engine_versions={"pyod": "1.0.0", "torch": torch.__version__},
        )
        with pytest.raises(pyod_support.PyODModelError, match="pyod version mismatch"):
            _detect("deep_svdd", path, _series())

    def test_installed_versions_are_looked_up_once(self):
        pyod_support._installed_version.cache_clear()
        pyod_support._installed_version("pyod")
        pyod_support._installed_version("pyod")
        assert pyod_support._installed_version.cache_info().hits >= 1


class TestDeterminism:
    def test_alad_saved_in_train_mode_scores_identically_twice(self, tmp_path):
        model, pipeline, threshold = _train("alad", dropout=0.5)
        for module in (model.enc, model.dec, model.disc_xx, model.disc_zz, model.disc_xz):
            module.train()  # as a producer that skipped eval() would have saved it
        path = _deploy_files(tmp_path, "alad", model, pipeline, threshold)
        columns = _series(spike=slice(30, 33))
        assert _detect("alad", path, columns) == _detect("alad", path, columns)


class TestVersionChecks:
    def _config(self, **overrides):
        config = {
            "algo": "alad",
            "engine_versions": {
                "pyod": pyod_support._installed_version("pyod"),
                "torch": torch.__version__,
            },
        }
        config.update(overrides)
        return config

    def test_matching_versions_are_accepted(self):
        assert pyod_support.check_deploy_config(self._config()) is None

    def test_torch_patch_and_local_suffix_are_ignored(self):
        major, minor = torch.__version__.split(".")[:2]
        config = self._config(engine_versions={"pyod": pyod_support._installed_version("pyod"), "torch": f"{major}.{minor}.99+cu121"})
        assert pyod_support.check_deploy_config(config) is None

    def test_missing_engine_versions_is_rejected(self):
        config = self._config()
        del config["engine_versions"]
        assert "engine_versions is missing" in pyod_support.check_deploy_config(config)

    def test_missing_package_entry_is_rejected(self):
        config = self._config(engine_versions={"pyod": "2.0.5"})
        assert "no 'torch' entry" in pyod_support.check_deploy_config(config)

    def test_pyod_must_match_exactly(self):
        config = self._config(engine_versions={"pyod": "1.0.0", "torch": torch.__version__})
        assert "pyod version mismatch" in pyod_support.check_deploy_config(config)

    def test_torch_minor_must_match(self):
        config = self._config(engine_versions={"pyod": pyod_support._installed_version("pyod"), "torch": "1.13.1"})
        assert "torch version mismatch" in pyod_support.check_deploy_config(config)

    def test_a_missing_package_means_unsupported_edition(self, monkeypatch):
        import importlib.util

        real = importlib.util.find_spec
        monkeypatch.setattr(importlib.util, "find_spec", lambda name, *a: None if name == "torch" else real(name, *a))
        reason = pyod_support.check_deploy_config(self._config())
        assert "not supported in this edition" in reason and "'torch'" in reason


class TestPickleValidation:
    def test_a_producer_private_class_path_gets_a_clear_message(self, tmp_path):
        import sys
        import types

        # Pickle an object whose class lives in a module only this test creates.
        module = types.ModuleType("producer_private.models")

        class Detector:
            def decision_function(self, X):
                return X

        Detector.__module__ = "producer_private.models"
        Detector.__qualname__ = "Detector"
        module.Detector = Detector
        sys.modules["producer_private.models"] = module
        sys.modules["producer_private"] = types.ModuleType("producer_private")
        try:
            path = tmp_path / "private.pkl"
            joblib.dump({"model": Detector(), "pipeline": {}}, path)
        finally:
            del sys.modules["producer_private.models"]
            del sys.modules["producer_private"]

        with pytest.raises(pyod_support.PyODModelError, match="non-public class paths .*producer_private"):
            pyod_support.load_model(str(path))

    def test_a_pickle_that_is_not_a_detector_is_rejected(self, tmp_path):
        path = tmp_path / "other.pkl"
        joblib.dump({"model": object(), "pipeline": {}}, path)
        with pytest.raises(pyod_support.PyODModelError, match="not a PyOD detector"):
            pyod_support.load_model(str(path))

    def test_a_missing_torch_module_is_not_blamed_on_the_producer(self):
        assert pyod_support.non_public_module(ModuleNotFoundError("x", name="torch.nn")) is None
        assert pyod_support.non_public_module(ModuleNotFoundError("x", name="pyod.models.nope")) is None
        assert pyod_support.non_public_module(ModuleNotFoundError("x", name="lib.trainer.foo")) == "lib.trainer.foo"


class TestModelCache:
    def test_a_second_request_does_not_reload(self, trained, tmp_path):
        model, pipeline, threshold = trained["deep_svdd"]
        path = _deploy_files(tmp_path, "deep_svdd", model, pipeline, threshold)
        calls = []

        def loader(p):
            calls.append(p)
            return pyod_support.load_model(p)

        cache = pyod_support.ModelCache(max_size=4)
        pkl = json.load(open(path))["model_path"]
        first = cache.get(pkl, loader)
        second = cache.get(pkl, loader)
        assert first is second and len(calls) == 1

    def test_a_redeploy_reloads_and_drops_the_stale_entry(self, trained, tmp_path):
        model, pipeline, _ = trained["deep_svdd"]
        pkl = tmp_path / "m.pkl"
        joblib.dump({"model": model, "pipeline": pipeline}, pkl)
        cache = pyod_support.ModelCache(max_size=4)
        first = cache.get(str(pkl))
        joblib.dump({"model": model, "pipeline": dict(pipeline, max_missing_ratio=0.1)}, pkl)
        second = cache.get(str(pkl))
        assert first is not second and len(cache) == 1

    def test_the_cache_is_bounded(self, trained, tmp_path):
        model, pipeline, _ = trained["deep_svdd"]
        cache = pyod_support.ModelCache(max_size=2)
        for i in range(4):
            pkl = tmp_path / f"m{i}.pkl"
            joblib.dump({"model": model, "pipeline": pipeline}, pkl)
            cache.get(str(pkl))
        assert len(cache) == 2

    def test_unregister_evicts_the_models_directory(self, trained, tmp_path):
        model, pipeline, _ = trained["deep_svdd"]
        sub = tmp_path / "model_a"
        sub.mkdir()
        pkl = sub / "m.pkl"
        joblib.dump({"model": model, "pipeline": pipeline}, pkl)
        cache = pyod_support.ModelCache(max_size=4)
        cache.get(str(pkl))
        assert cache.evict_under(str(sub)) == 1 and len(cache) == 0

    def test_a_sibling_directory_with_the_same_prefix_is_kept(self, trained, tmp_path):
        model, pipeline, _ = trained["deep_svdd"]
        for name in ("model_a", "model_ab"):
            (tmp_path / name).mkdir()
            joblib.dump({"model": model, "pipeline": pipeline}, tmp_path / name / "m.pkl")
        cache = pyod_support.ModelCache(max_size=4)
        cache.get(str(tmp_path / "model_a" / "m.pkl"))
        cache.get(str(tmp_path / "model_ab" / "m.pkl"))
        assert cache.evict_under(str(tmp_path / "model_a")) == 1 and len(cache) == 1

    def test_size_comes_from_the_environment(self, monkeypatch):
        monkeypatch.setenv(pyod_support.CACHE_SIZE_ENV, "3")
        assert pyod_support.ModelCache()._max_size == 3
        monkeypatch.setenv(pyod_support.CACHE_SIZE_ENV, "not a number")
        assert pyod_support.ModelCache()._max_size == 8

    @pytest.mark.parametrize("algo", ["alad", "deep_svdd"])
    def test_one_cached_model_scores_identically_from_many_threads(self, algo, trained, tmp_path):
        model, pipeline, threshold = trained[algo]
        path = _deploy_files(tmp_path, algo, model, pipeline, threshold)
        columns = _series(spike=slice(30, 33))
        expected = _detect(algo, path, columns)
        results, errors = [], []

        def work():
            try:
                results.append(_detect(algo, path, columns))
            except Exception as e:  # pragma: no cover - reported below
                errors.append(e)

        threads = [threading.Thread(target=work) for _ in range(8)]
        for t in threads:
            t.start()
        for t in threads:
            t.join()
        assert not errors
        assert all(r == expected for r in results) and len(results) == 8


class TestUploadValidation:
    """The deploy handler rejects bad pickles before they are registered."""

    def _save(self, tmp_path, config, pickled):
        from lib.taosanalytics.handlers import model_mgmt

        class _File:
            filename = "m.pkl"
            content_type = "application/octet-stream"

            def save(self, target):
                open(target, "wb").write(pickled)

        config = dict(config)
        cfg_path = tmp_path / "m.json"
        return model_mgmt._save_pkl_model("m", str(tmp_path), str(cfg_path), config, _File())

    def _pickle_raw(self, obj):
        buf = io.BytesIO()
        joblib.dump(obj, buf)
        return buf.getvalue()

    def _pickle(self, model, pipeline):
        buf = io.BytesIO()
        joblib.dump({"model": model, "pipeline": pipeline}, buf)
        return buf.getvalue()

    @staticmethod
    def _valid_config(**overrides):
        config = {
            "algo": "deep_svdd",
            "window_size": WINDOW,
            "stride": 1,
            "feature_columns": FEATURES,
            "threshold": 0.5,
            "engine_versions": {"pyod": pyod_support._installed_version("pyod"), "torch": torch.__version__},
        }
        config.update(overrides)
        return config

    def test_a_valid_deploy_is_accepted(self, trained, tmp_path):
        model, pipeline, threshold = trained["deep_svdd"]
        config = self._valid_config()
        assert self._save(tmp_path, config, self._pickle(model, pipeline)) is None

    @pytest.mark.parametrize(
        "overrides, message",
        [
            ({"window_size": None}, "positive integer 'window_size'"),
            ({"threshold": None}, "no usable threshold"),
            ({"feature_columns": ["b", "a"]}, "fitted on columns"),
        ],
    )
    def test_an_unscorable_config_is_a_400_at_deploy(self, overrides, message, trained, tmp_path):
        model, pipeline, _ = trained["deep_svdd"]
        response, status = self._save(tmp_path, self._valid_config(**overrides), self._pickle(model, pipeline))
        assert status == 400 and message in response["error"]
        assert not (tmp_path / "m.pkl").exists()

    def test_a_pickle_that_is_not_a_detector_is_a_400_at_deploy(self, tmp_path):
        response, status = self._save(tmp_path, self._valid_config(), self._pickle(PredictOnly(), {}))
        assert status == 400 and "not a PyOD detector" in response["error"]

    def test_a_pickle_without_a_model_key_is_a_400_at_deploy(self, tmp_path):
        response, status = self._save(tmp_path, self._valid_config(), self._pickle_raw({"pipeline": {}}))
        assert status == 400 and "dict with a 'model' key" in response["error"]

    def test_a_missing_engine_versions_field_is_a_400(self, trained, tmp_path):
        model, pipeline, _ = trained["deep_svdd"]
        config = self._valid_config()
        del config["engine_versions"]
        response, status = self._save(tmp_path, config, self._pickle(model, pipeline))
        assert status == 400 and "engine_versions is missing" in response["error"]
        assert not (tmp_path / "m.pkl").exists()

    def test_a_private_class_path_is_a_400_with_the_producer_hint(self, tmp_path):
        import sys
        import types

        module = types.ModuleType("producer_private")

        class Detector:
            def decision_function(self, X):
                return X

        Detector.__module__ = "producer_private"
        Detector.__qualname__ = "Detector"
        module.Detector = Detector
        sys.modules["producer_private"] = module
        try:
            pickled = self._pickle(Detector(), {})
        finally:
            del sys.modules["producer_private"]
        config = {"algo": "alad", "engine_versions": {"pyod": pyod_support._installed_version("pyod"), "torch": torch.__version__}}
        response, status = self._save(tmp_path, config, pickled)
        assert status == 400 and "non-public class paths" in response["error"]

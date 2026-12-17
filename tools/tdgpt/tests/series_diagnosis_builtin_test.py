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

"""Tests for the built-in series diagnosis algorithms and their registration."""

import importlib.util
import inspect
import json
import math
import os
import sys
import unittest
from types import SimpleNamespace
from unittest.mock import MagicMock, patch

import numpy as np

sys.path.append(os.path.dirname(os.path.abspath(__file__)) + "/..")

from lib.service_registry import ServiceRegistry, loader  # noqa: E402
from lib.taosanalytics.algo.diagnosis.dataset_model import (  # noqa: E402
    _IForestDiagnosisService,
    _OCSVMDiagnosisService,
)
from lib.taosanalytics.algo.diagnosis.deviation import (  # noqa: E402
    _MADDiagnosisService,
    _ZScoreDiagnosisService,
    deviation_score,
)
from lib.taosanalytics.algo.diagnosis.features import (  # noqa: E402
    CATCH22_DIM,
    CATCH22_FEATURE_NAMES,
    FEATURE_COUNT,
    MIN_SERIES_LENGTH,
    catch22_features,
    series_features,
)
from lib.taosanalytics.algo.diagnosis.summary_features import (  # noqa: E402
    SUMMARY_DIM,
    SUMMARY_FEATURE_NAMES,
    summary_features,
)
from lib.taosanalytics.handlers import series_diagnosis as handler  # noqa: E402


def flat_series():
    """50 points around 10.0 with one clear outlier."""
    values = [10.0 + 0.01 * (index % 3) for index in range(49)]
    return values + [40.0]


def dataset(count=5, points=60, seed=7):
    """Distinct noisy series; each series is one sample for the model algorithms."""
    rng = np.random.default_rng(seed)
    return [
        [float(value) for value in 10.0 * index + rng.normal(0.0, 1.0, points)]
        for index in range(count)
    ]


def step_series(points=60):
    """A shape no other sample shares, so a correct model ranks it first."""
    return [float(np.sign(index - points // 2) * 50.0) for index in range(points)]


def catch22_stub():
    """Stub pycatch22 with cheap, deterministic features taken from the series.

    The compiled package is not installed in every dev venv, and these tests
    only need a stable feature space where an odd series still separates from
    the rest.
    """

    def catch22_all(series, catch24=False):
        values = [float(value) for value in series]
        mean = sum(values) / len(values)
        deviation = sum(abs(value - mean) for value in values) / len(values)
        head = [mean, deviation, max(values) - min(values)]
        return {
            "names": list(CATCH22_FEATURE_NAMES),
            "values": head + [0.0] * (CATCH22_DIM - len(head)),
        }

    return patch.dict(
        sys.modules, {"pycatch22": MagicMock(catch22_all=catch22_all)}
    )


class DeviationScoreTest(unittest.TestCase):
    def test_mad_scores_outlier_higher_than_inlier(self):
        inlier = deviation_score([10.0, 10.1, 9.9, 10.05, 9.95], "mad")
        outlier = deviation_score([10.0, 10.1, 9.9, 10.05, 40.0], "mad")

        self.assertGreater(outlier, inlier)

    def test_zscore_scores_outlier_higher_than_inlier(self):
        inlier = deviation_score([10.0, 10.1, 9.9, 10.05, 9.95], "zscore")
        outlier = deviation_score([10.0, 10.1, 9.9, 10.05, 40.0], "zscore")

        self.assertGreater(outlier, inlier)

    def test_constant_series_scores_zero(self):
        self.assertEqual(deviation_score([5.0] * 12, "mad"), 0.0)
        self.assertEqual(deviation_score([5.0] * 12, "zscore"), 0.0)

    def test_mad_scores_flat_baseline_with_a_spike(self):
        """MAD is zero on a flat baseline, so the scale must fall back to std"""
        series = [5.0] * 49 + [1000.0]
        mad_score = deviation_score(series, "mad")

        self.assertGreater(mad_score, 0.0)
        # median stays 5.0, so the deviation is scaled by the series std
        self.assertAlmostEqual(mad_score, (1000.0 - 5.0) / np.std(series))

    def test_clip_caps_the_score(self):
        score = deviation_score([0.0] * 20 + [1000.0], "zscore", clip=2.0)

        self.assertEqual(score, 2.0)

    def test_overflowing_quotient_scores_zero(self):
        """a finite but tiny scale must not leak Infinity into the response"""
        series = [0.0] * 40 + [1e-300] * 41 + [2e-300] * 40 + [1e300]
        score = deviation_score(series, "mad")

        self.assertTrue(math.isfinite(score))
        self.assertEqual(score, 0.0)


class BuiltinServiceTest(unittest.TestCase):
    def service(self, cls, series_list=None):
        service = cls()
        service.set_input_data(series_list if series_list is not None else dataset())
        return service

    def test_execute_is_deterministic(self):
        first = self.service(_MADDiagnosisService).execute()
        second = self.service(_MADDiagnosisService).execute()

        self.assertEqual(first, second)

    def test_execute_returns_one_score_per_series(self):
        series_list = dataset(6)

        for cls in (_MADDiagnosisService, _ZScoreDiagnosisService):
            scores = self.service(cls, series_list).execute()

            self.assertEqual(len(scores), len(series_list))
            for score in scores:
                self.assertIsInstance(score, float)
                self.assertGreaterEqual(score, 0.0)

    def test_outlier_series_scores_higher(self):
        series_list = dataset(5)[:4] + [flat_series()]

        for cls in (_MADDiagnosisService, _ZScoreDiagnosisService):
            scores = self.service(cls, series_list).execute()

            self.assertEqual(max(scores), scores[-1])

    def test_all_algorithms_are_marked_builtin(self):
        for cls in (
            _MADDiagnosisService,
            _ZScoreDiagnosisService,
            _IForestDiagnosisService,
            _OCSVMDiagnosisService,
        ):
            service = cls()
            self.assertTrue(service.is_builtins)
            self.assertEqual(service.type, "series_diagnosis")
            self.assertIn(service.name, ("mad", "zscore", "diagnosis_iforest", "ocsvm"))
            self.assertTrue(service.dataset_input)

    def test_rejects_too_few_series(self):
        service = _MADDiagnosisService()
        service.set_input_data(dataset(4))

        with self.assertRaises(ValueError) as ctx:
            service.execute()

        self.assertIn("at least 5 series", str(ctx.exception))

    def test_rejects_short_series(self):
        service = _MADDiagnosisService()
        service.set_input_data(dataset(4) + [[1.0] * (MIN_SERIES_LENGTH - 1)])

        with self.assertRaises(ValueError) as ctx:
            service.execute()

        self.assertIn("series 5 too short", str(ctx.exception))

    def test_rejects_non_finite_values(self):
        for value in (np.nan, np.inf, -np.inf):
            service = _MADDiagnosisService()
            service.set_input_data(dataset(4) + [flat_series()[:49] + [value]])

            with self.assertRaises(ValueError) as ctx:
                service.execute()

            self.assertIn("series 5 contains NaN", str(ctx.exception))

    def test_params_are_converted_and_validated(self):
        service = _MADDiagnosisService()
        service.set_params({"min_points": "60", "clip": "3.5"})

        self.assertEqual(service.get_params(), {"min_points": 60, "clip": 3.5})

        for params in (
            {"min_points": "abc"},
            {"clip": "-1"},
            {"clip": "nan"},
            {"clip": "inf"},
        ):
            with self.assertRaises(ValueError):
                service.set_params(params)

    def test_min_points_accepts_only_integers(self):
        service = _MADDiagnosisService()

        for raw in ("50.99", "1e3", "abc"):
            with self.assertRaises(ValueError) as ctx:
                service.set_params({"min_points": raw})

            self.assertIn("must be an integer", str(ctx.exception))

        self.assertEqual(service.get_params()["min_points"], MIN_SERIES_LENGTH)

    def test_min_points_rejects_values_below_the_floor(self):
        service = _MADDiagnosisService()

        with self.assertRaises(ValueError) as ctx:
            service.set_params({"min_points": "9"})

        self.assertIn(">= 10", str(ctx.exception))


@unittest.skipUnless(
    importlib.util.find_spec("pycatch22"), "pycatch22 is not installed"
)
class RealCatch22Test(unittest.TestCase):
    """The stub used elsewhere zero-fills most catch22 slots, so pin the real contract here."""

    def test_feature_vectors_have_the_declared_sizes(self):
        series = dataset(1, points=MIN_SERIES_LENGTH + 10)[0]

        catch22 = catch22_features(series)
        combined = series_features(series)

        self.assertEqual(len(catch22), CATCH22_DIM)
        self.assertEqual(len(combined), FEATURE_COUNT)
        self.assertTrue(all(math.isfinite(value) for value in combined))


GOLDEN_SERIES = {
    "ramp": lambda: [float(i) for i in range(20)],
    "sine": lambda: [math.sin(i / 5) + 0.1 * math.cos(i * 1.7) for i in range(100)],
    "zero_heavy": lambda: [0.0] * 5 + [float((i * 7) % 11 - 5) for i in range(25)],
    "short": lambda: [float((i * i) % 7) for i in range(10)],
    "constant": lambda: [3.0] * 20,
}


class SummaryFeatureParityTest(unittest.TestCase):
    """Pin the summary features to vectors generated by TDmodel.

    The names, their order and the numerics are a stored contract shared with
    TDmodel, so a change here must be a deliberate one: regenerate
    summary_features_golden.json from TDmodel's extract_summary_features.
    """

    @classmethod
    def setUpClass(cls):
        path = os.path.join(os.path.dirname(os.path.abspath(__file__)), "summary_features_golden.json")
        with open(path, "r", encoding="utf-8") as handle:
            cls.golden = json.load(handle)

    def test_names_and_order_match_tdmodel(self):
        self.assertEqual(list(SUMMARY_FEATURE_NAMES), self.golden["names"])

    def test_every_golden_series_is_covered(self):
        self.assertEqual(set(self.golden["series"]), set(GOLDEN_SERIES))

    def test_values_match_tdmodel(self):
        for name, build in GOLDEN_SERIES.items():
            expected = np.asarray(self.golden["series"][name], dtype=float)
            actual = np.asarray(summary_features(build()), dtype=float)

            self.assertEqual(actual.shape, expected.shape, name)
            np.testing.assert_allclose(
                actual, expected, rtol=1e-9, atol=1e-12, err_msg=name
            )


class FeatureLayoutTest(unittest.TestCase):
    """The feature layout is a stored contract shared with TDmodel."""

    def setUp(self):
        self.enterContext(catch22_stub())

    def test_default_layout_is_catch22_then_summary(self):
        series = dataset(1)[0]

        features = series_features(series)

        self.assertEqual((CATCH22_DIM, SUMMARY_DIM), (22, 22))
        self.assertEqual(FEATURE_COUNT, CATCH22_DIM + SUMMARY_DIM)
        self.assertEqual(len(features), FEATURE_COUNT)
        self.assertEqual(
            features[CATCH22_DIM:], [float(v) for v in summary_features(series)]
        )

    def test_summary_features_follow_the_documented_order(self):
        values = dict(
            zip(
                SUMMARY_FEATURE_NAMES,
                summary_features([float(i) for i in range(20)]),
            )
        )

        self.assertAlmostEqual(values["mean"], 9.5)
        self.assertAlmostEqual(values["min"], 0.0)
        self.assertAlmostEqual(values["max"], 19.0)
        self.assertAlmostEqual(values["ptp"], 19.0)
        self.assertAlmostEqual(values["p50"], 9.5)
        self.assertAlmostEqual(values["zero_frac"], 0.05)
        self.assertAlmostEqual(values["diff_absmean"], 1.0)

    def test_constant_series_has_finite_zero_statistics(self):
        values = dict(zip(SUMMARY_FEATURE_NAMES, summary_features([5.0] * 20)))

        self.assertEqual(values["mean"], 5.0)
        for name in (
            "skew",
            "kurt",
            "ac1",
            "ac2",
            "ac5",
            "spec_entropy",
            "dom_freq",
            "band_mid",
            "band_high",
        ):
            self.assertEqual(values[name], 0.0)

    def test_zero_constant_policy_zeroes_the_catch22_group(self):
        self.assertEqual(
            catch22_features([5.0] * 20, zero_constant=True), [0.0] * CATCH22_DIM
        )

    def test_summary_only_layout_is_supported(self):
        series = dataset(1)[0]

        features = series_features(series, ["mean", "std"])

        self.assertEqual(len(features), 2)
        self.assertAlmostEqual(features[0], float(np.mean(series)))

    def test_short_series_is_rejected(self):
        with self.assertRaises(ValueError):
            series_features([1.0] * (MIN_SERIES_LENGTH - 1))

    def test_unknown_feature_name_is_rejected(self):
        with self.assertRaises(ValueError):
            series_features(dataset(1)[0], ["no_such_feature"])

    def test_catch22_name_mismatch_is_rejected(self):
        broken = MagicMock(
            catch22_all=MagicMock(return_value={"names": ["x"], "values": [1.0]})
        )

        with patch.dict(sys.modules, {"pycatch22": broken}):
            with self.assertRaises(RuntimeError):
                catch22_features(dataset(1)[0])


class DatasetModelTest(unittest.TestCase):
    ALGOS =(_IForestDiagnosisService, _OCSVMDiagnosisService)

    def setUp(self):
        self.enterContext(catch22_stub())

    def service(self, cls, series_list=None, params=None):
        service = cls()
        if params:
            service.set_params(params)
        service.set_input_data(series_list if series_list is not None else dataset())
        return service

    def test_returns_one_finite_score_per_series(self):
        series_list = dataset(6)

        for cls in self.ALGOS:
            scores = self.service(cls, series_list).execute()

            self.assertEqual(len(scores), len(series_list))
            for score in scores:
                self.assertIsInstance(score, float)
                self.assertGreaterEqual(score, 0.0)
                self.assertTrue(math.isfinite(score))

    def test_execute_is_deterministic(self):
        for cls in self.ALGOS:
            self.assertEqual(
                self.service(cls).execute(), self.service(cls).execute()
            )

    def test_anomalous_series_ranks_first(self):
        series_list = dataset(20) + [step_series()]

        for cls in self.ALGOS:
            # nu is a lower bound on the support-vector fraction: with 21
            # samples, nu=0.1 forces about two boundary points and the odd
            # series can land on the boundary (decision ~ 0), not beyond it.
            params = {"nu": "0.2"} if cls is _OCSVMDiagnosisService else None
            scores = self.service(cls, series_list, params).execute()

            self.assertGreater(scores[-1], 0.0)
            # nu fixes the outlier fraction, so OneClassSVM may tie at the top;
            # ranking the odd series below a normal one would be a defect.
            self.assertEqual(max(scores), scores[-1])

    def test_isolation_forest_separates_the_odd_series(self):
        series_list = dataset(20) + [step_series()]

        scores = self.service(_IForestDiagnosisService, series_list).execute()

        self.assertGreater(scores[-1], max(scores[:-1]))

    def test_clip_caps_the_scores(self):
        for cls in self.ALGOS:
            scores = self.service(cls, params={"clip": 1e-6}).execute()

            for score in scores:
                self.assertLessEqual(score, 1e-6)

    def test_feature_extraction_needs_min_points(self):
        for cls in self.ALGOS:
            service = self.service(cls, dataset(4) + [[1.0] * (MIN_SERIES_LENGTH - 1)])

            with self.assertRaises(ValueError) as ctx:
                service.execute()

            self.assertIn("series 5 too short", str(ctx.exception))

    def test_min_points_cannot_drop_below_the_feature_minimum(self):
        for cls in self.ALGOS:
            with self.assertRaises(ValueError) as ctx:
                cls().set_params({"min_points": str(MIN_SERIES_LENGTH - 1)})

            self.assertIn("min_points", str(ctx.exception))

            for raw in (str(MIN_SERIES_LENGTH), "60"):
                service = cls()
                service.set_params({"min_points": raw})
                self.assertEqual(service.get_params()["min_points"], int(raw))

    def test_iforest_random_state_must_be_a_valid_seed(self):
        for raw in ("-1", "4294967296"):
            service = _IForestDiagnosisService()

            with self.assertRaises(ValueError) as ctx:
                service.set_params({"random_state": raw})

            self.assertIn("random_state", str(ctx.exception))

        for raw, expected in (("0", 0), ("4294967295", 4294967295)):
            service = _IForestDiagnosisService()
            service.set_params({"random_state": raw})
            self.assertEqual(service.get_params()["random_state"], expected)

    def test_iforest_params_are_validated(self):
        service = _IForestDiagnosisService()
        service.set_params(
            {"n_estimators": "50", "contamination": "Auto", "random_state": "3"}
        )
        self.assertEqual(service.get_params()["n_estimators"], 50)
        self.assertEqual(service.get_params()["contamination"], "auto")
        self.assertEqual(service.get_params()["random_state"], 3)

        for params in (
            {"n_estimators": "5"},
            {"n_estimators": "1000"},
            {"n_estimators": "10.5"},
            {"contamination": "0.9"},
            {"contamination": "abc"},
            {"contamination": "nan"},
            {"random_state": "1.5"},
        ):
            with self.assertRaises(ValueError):
                service.set_params(params)

    def test_ocsvm_params_are_validated(self):
        service = _OCSVMDiagnosisService()
        service.set_params({"nu": "0.3", "kernel": "LINEAR", "gamma": "auto"})
        self.assertEqual(service.get_params()["nu"], 0.3)
        self.assertEqual(service.get_params()["kernel"], "linear")
        self.assertEqual(service.get_params()["gamma"], "auto")

        for params in (
            {"nu": "0"},
            {"nu": "1.5"},
            {"nu": "abc"},
            {"nu": "nan"},
            {"kernel": "cosine"},
            {"gamma": "-1"},
            {"gamma": "abc"},
            {"gamma": "nan"},
            {"gamma": "inf"},
        ):
            with self.assertRaises(ValueError):
                service.set_params(params)



class BuiltinRegistrationTest(unittest.TestCase):
    def test_directory_registers_all_builtins(self):
        registry = ServiceRegistry()
        lib_dir = os.path.dirname(inspect.getfile(ServiceRegistry))
        registry._register_services_in_dir(
            lib_dir,
            "lib.taosanalytics.algo.diagnosis.",
            "taosanalytics/algo/diagnosis/",
            True,
        )

        for name in (
            "mad",
            "zscore",
            "diagnosis_iforest",
            "ocsvm",
        ):
            self.assertIn(name, registry.services)

        listing = {
            item["name"]: item
            for item in registry.get_typed_services("series_diagnosis")
        }
        self.assertTrue(listing["mad"]["builtins"])
        self.assertIn("min_points", listing["mad"]["params"])
        self.assertIn("n_estimators", listing["diagnosis_iforest"]["params"])
        self.assertIn("nu", listing["ocsvm"]["params"])


class RouteTest(unittest.TestCase):
    @staticmethod
    def request(payload):
        return SimpleNamespace(is_json=True, json=payload)

    def handle(self, payload, service):
        with patch.object(handler.loader, "get_service", return_value=service):
            return handler.handle_series_diagnosis(self.request(payload))

    def test_builtin_algo_returns_one_score_per_series(self):
        payload = {
            "algo": "mad",
            "data": dataset(),
            "schema": [["ts", "TIMESTAMP", 8], ["val", "DOUBLE", 8]],
        }

        result = self.handle(payload, _MADDiagnosisService())

        self.assertEqual(result["algo"], "mad")
        self.assertEqual(result["rows"], 5)
        self.assertEqual(len(result["res"]), 5)
        self.assertNotIn("score", result)

    def test_too_few_series_is_rejected(self):
        payload = {"algo": "mad", "data": dataset(4)}

        result = self.handle(payload, _MADDiagnosisService())

        self.assertEqual(result["rows"], -1)
        self.assertIn("between 5 and 256 series, got 4", result["msg"])

    def test_too_many_series_is_rejected(self):
        payload = {"algo": "mad", "data": [[1.0] * 50] * 257}

        result = self.handle(payload, _MADDiagnosisService())

        self.assertEqual(result["rows"], -1)
        self.assertIn("between 5 and 256 series, got 257", result["msg"])

    def test_deployed_model_keeps_the_single_series_contract(self):
        class DeployedService:
            dataset_input = False

            def set_input_data(self, series):
                self.series = series

            def set_params(self, params):
                pass

            def execute(self):
                return 0.25

        payload = {"algo": "my_model", "data": [flat_series()]}
        result = self.handle(payload, DeployedService())

        self.assertEqual(result["rows"], 1)
        self.assertEqual(result["score"], 0.25)

    def test_deployed_model_rejects_a_dataset(self):
        class DeployedService:
            dataset_input = False

            def set_input_data(self, series):
                pass

            def set_params(self, params):
                pass

            def execute(self):
                return 0.25

        payload = {"algo": "my_model", "data": dataset(2)}
        result = self.handle(payload, DeployedService())

        self.assertEqual(result["rows"], -1)
        self.assertIn("exactly 1 series, got 2", result["msg"])

    def test_non_object_body_is_rejected(self):
        result = handler.handle_series_diagnosis(self.request([]))

        self.assertEqual(result["rows"], -1)
        self.assertIn("JSON object", result["msg"])

    def test_non_string_algo_is_rejected(self):
        payload = {"algo": 123, "data": dataset()}

        result = handler.handle_series_diagnosis(self.request(payload))

        self.assertEqual(result["rows"], -1)
        self.assertIn("must be a string", result["msg"])

    def test_unknown_algo_reports_an_error(self):
        payload = {"algo": "no_such_diagnosis_algo", "data": dataset()}

        result = handler.handle_series_diagnosis(self.request(payload))

        self.assertEqual(result["rows"], -1)

    def test_non_list_column_is_rejected(self):
        for column in ([], 1.0):
            payload = {"algo": "mad", "data": [dataset()[0], column]}

            result = self.handle(payload, _MADDiagnosisService())

            self.assertEqual(result["rows"], -1)
            self.assertIn(
                "series 2 must be a non-empty list of numbers", result["msg"]
            )

    def test_non_numeric_values_are_rejected(self):
        payload = {"algo": "mad", "data": [dataset()[0], ["abc"] * 50]}

        result = self.handle(payload, _MADDiagnosisService())

        self.assertEqual(result["rows"], -1)
        self.assertIn("invalid data values in series 2", result["msg"])

    def test_overlong_series_is_rejected(self):
        payload = {"algo": "mad", "data": [[1.0] * 40001]}

        result = self.handle(payload, _MADDiagnosisService())

        self.assertEqual(result["rows"], -1)
        self.assertIn("series 1 too long", result["msg"])

    def test_non_string_option_is_rejected(self):
        for option in (5, 1.5, True, {"min_points": 50}, ["clip=1"]):
            payload = {"algo": "mad", "data": dataset(), "option": option}

            result = self.handle(payload, _MADDiagnosisService())

            self.assertEqual(result["rows"], -1)
            self.assertEqual(result["msg"], "option must be a string")

    def test_dataset_total_points_are_capped(self):
        payload = {"algo": "mad", "data": [[1.0] * 40000] * 11}

        result = self.handle(payload, _MADDiagnosisService())

        self.assertEqual(result["rows"], -1)
        self.assertIn("too large", result["msg"])
        self.assertNotIn("too long", result["msg"])

    def test_dataset_at_the_total_cap_is_accepted(self):
        payload = {"algo": "mad", "data": [[1.0, 2.0] * 20000] * 10}

        result = self.handle(payload, _MADDiagnosisService())

        self.assertEqual(result["rows"], 10)

    def test_score_count_mismatch_is_rejected(self):
        class BrokenService:
            dataset_input = True

            def set_input_data(self, series_list):
                pass

            def set_params(self, params):
                pass

            def execute(self):
                return [0.0, 0.0]

        payload = {"algo": "mad", "data": dataset()}
        result = self.handle(payload, BrokenService())

        self.assertEqual(result["rows"], -1)
        self.assertIn("returned 2 scores for 5 series", result["msg"])

    def test_non_finite_score_is_rejected(self):
        class InfiniteService:
            dataset_input = True

            def set_input_data(self, series_list):
                pass

            def set_params(self, params):
                pass

            def execute(self):
                return [0.0, float("inf"), 0.0, 0.0, 0.0]

        payload = {"algo": "mad", "data": dataset()}
        result = self.handle(payload, InfiniteService())

        self.assertEqual(result["rows"], -1)
        self.assertIn("non-finite", result["msg"])


class BuiltinLoaderIsWiredTest(unittest.TestCase):
    def test_get_service_list_reports_all_builtins(self):
        """the /list payload carries every built-in, not only a source line"""
        loader.load_all_services()
        groups = [
            group
            for group in loader.get_service_list()["details"]
            if group["type"] == "series_diagnosis"
        ]
        self.assertEqual(len(groups), 1)

        entries = {item["name"]: item for item in groups[0]["algo"]}
        for name in (
            "mad",
            "zscore",
            "diagnosis_iforest",
            "ocsvm",
        ):
            self.assertIn(name, entries)
            self.assertTrue(entries[name]["builtins"])
            self.assertIn("min_points", entries[name]["params"])


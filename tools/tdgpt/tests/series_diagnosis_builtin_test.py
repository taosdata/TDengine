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

import inspect
import math
import os
import sys
import unittest
from types import SimpleNamespace
from unittest.mock import patch

import numpy as np

sys.path.append(os.path.dirname(os.path.abspath(__file__)) + "/..")

from lib.service_registry import ServiceRegistry, loader  # noqa: E402
from lib.taosanalytics.algo.diagnosis.deviation import (  # noqa: E402
    _MADDiagnosisService,
    _ZScoreDiagnosisService,
    deviation_score,
)
from lib.taosanalytics.handlers import series_diagnosis as handler  # noqa: E402


def flat_series():
    """50 points around 10.0 with one clear outlier."""
    values = [10.0 + 0.01 * (index % 3) for index in range(49)]
    return values + [40.0]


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
    def service(self, cls):
        service = cls()
        service.set_input_data(flat_series())
        return service

    def test_execute_is_deterministic(self):
        first = self.service(_MADDiagnosisService).execute()
        second = self.service(_MADDiagnosisService).execute()

        self.assertEqual(first, second)
        self.assertIsInstance(first, float)

    def test_execute_returns_the_raw_deviation(self):
        for cls in (_MADDiagnosisService, _ZScoreDiagnosisService):
            score = self.service(cls).execute()

            self.assertGreaterEqual(score, 0.0)
            self.assertIsInstance(score, float)

    def test_both_algorithms_are_marked_builtin(self):
        for cls in (_MADDiagnosisService, _ZScoreDiagnosisService):
            service = cls()
            self.assertTrue(service.is_builtins)
            self.assertEqual(service.type, "series_diagnosis")
            self.assertTrue(service.name.startswith("diagnosis_"))

    def test_rejects_short_series(self):
        service = _MADDiagnosisService()
        service.set_input_data([1.0] * 10)

        with self.assertRaises(ValueError) as ctx:
            service.execute()

        self.assertIn("too short", str(ctx.exception))

    def test_rejects_non_finite_values(self):
        for value in (np.nan, np.inf, -np.inf):
            service = _MADDiagnosisService()
            service.set_input_data(flat_series()[:49] + [value])

            with self.assertRaises(ValueError) as ctx:
                service.execute()

            self.assertIn("NaN", str(ctx.exception))

    def test_params_are_converted_and_validated(self):
        service = _MADDiagnosisService()
        service.set_params({"min_points": "60", "clip": "3.5"})

        self.assertEqual(service.get_params(), {"min_points": 60, "clip": 3.5})

        with self.assertRaises(ValueError):
            service.set_params({"min_points": "abc"})

        with self.assertRaises(ValueError):
            service.set_params({"clip": "-1"})

    def test_min_points_accepts_only_integers(self):
        service = _MADDiagnosisService()

        for raw in ("50.99", "1e3", "abc"):
            with self.assertRaises(ValueError) as ctx:
                service.set_params({"min_points": raw})

            self.assertIn("must be an integer", str(ctx.exception))

        self.assertEqual(service.get_params()["min_points"], 50)

    def test_min_points_rejects_values_below_the_floor(self):
        service = _MADDiagnosisService()

        with self.assertRaises(ValueError) as ctx:
            service.set_params({"min_points": "9"})

        self.assertIn(">= 10", str(ctx.exception))


class BuiltinRegistrationTest(unittest.TestCase):
    def test_directory_registers_both_builtins(self):
        registry = ServiceRegistry()
        lib_dir = os.path.dirname(inspect.getfile(ServiceRegistry))
        registry._register_services_in_dir(
            lib_dir,
            "lib.taosanalytics.algo.diagnosis.",
            "taosanalytics/algo/diagnosis/",
            True,
        )

        self.assertIn("diagnosis_mad", registry.services)
        self.assertIn("diagnosis_zscore", registry.services)

        listing = {
            item["name"]: item
            for item in registry.get_typed_services("series_diagnosis")
        }
        self.assertTrue(listing["diagnosis_mad"]["builtins"])
        self.assertIn("min_points", listing["diagnosis_mad"]["params"])


class RouteTest(unittest.TestCase):
    @staticmethod
    def request(payload):
        return SimpleNamespace(is_json=True, json=payload)

    def test_builtin_algo_returns_a_score(self):
        payload = {
            "algo": "diagnosis_mad",
            "data": [flat_series()],
            "schema": [["ts", "TIMESTAMP", 8], ["val", "DOUBLE", 8]],
        }

        with patch.object(
            handler.loader, "get_service", return_value=_MADDiagnosisService()
        ):
            result = handler.handle_series_diagnosis(self.request(payload))

        self.assertEqual(result["algo"], "diagnosis_mad")
        self.assertEqual(result["rows"], 1)
        self.assertGreater(result["score"], 0.0)

    def test_non_object_body_is_rejected(self):
        result = handler.handle_series_diagnosis(self.request([]))

        self.assertEqual(result["rows"], -1)
        self.assertIn("JSON object", result["msg"])

    def test_non_string_algo_is_rejected(self):
        payload = {"algo": 123, "data": [flat_series()]}

        result = handler.handle_series_diagnosis(self.request(payload))

        self.assertEqual(result["rows"], -1)
        self.assertIn("must be a string", result["msg"])

    def test_unknown_algo_reports_an_error(self):
        payload = {"algo": "no_such_diagnosis_algo", "data": [flat_series()]}

        result = handler.handle_series_diagnosis(self.request(payload))

        self.assertEqual(result["rows"], -1)

    def test_non_finite_score_is_rejected(self):
        class InfiniteService:
            def set_input_data(self, series):
                pass

            def set_params(self, params):
                pass

            def execute(self):
                return float("inf")

        payload = {"algo": "diagnosis_mad", "data": [flat_series()]}

        with patch.object(
            handler.loader, "get_service", return_value=InfiniteService()
        ):
            result = handler.handle_series_diagnosis(self.request(payload))

        self.assertEqual(result["rows"], -1)
        self.assertIn("non-finite", result["msg"])


class BuiltinLoaderIsWiredTest(unittest.TestCase):
    def test_get_service_list_reports_both_builtins(self):
        """the /list payload carries both built-ins, not only a source line"""
        loader.load_all_services()
        groups = [
            group
            for group in loader.get_service_list()["details"]
            if group["type"] == "series_diagnosis"
        ]
        self.assertEqual(len(groups), 1)

        entries = {item["name"]: item for item in groups[0]["algo"]}
        for name in ("diagnosis_mad", "diagnosis_zscore"):
            self.assertIn(name, entries)
            self.assertTrue(entries[name]["builtins"])
            self.assertIn("min_points", entries[name]["params"])

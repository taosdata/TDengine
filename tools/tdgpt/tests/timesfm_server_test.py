# Copyright (c) 2026 TAOS Data, Inc. <jhtao@taosdata.com>
# SPDX-License-Identifier: AGPL-3.0-or-later

"""TimesFM worker regressions without model weights (requires the TSFM runtime)."""

import importlib.util
import unittest
from unittest.mock import Mock, patch


@unittest.skipUnless(importlib.util.find_spec("timesfm"), "requires TSFM runtime")
class TimesFMServerTest(unittest.TestCase):
    def test_fully_masked_attention_rows_are_zero(self):
        import torch

        from lib.tsfm.service import timesfm_server as server

        # Two queries and three heads exercise the mask-to-output axis order.
        query = torch.zeros(2, 2, 3, 1)
        key = torch.zeros_like(query)
        value = torch.arange(12, dtype=torch.float32).reshape_as(query)
        mask = torch.tensor([[[[False, False], [False, True]]],
                             [[[True, False], [True, True]]]])
        result = server._masked_dot_product_attention(query, key, value, mask)

        # Each valid row must preserve its original choice of keys.
        torch.testing.assert_close(result[0, 0], torch.zeros_like(result[0, 0]))
        torch.testing.assert_close(result[0, 1], value[0, 1])
        torch.testing.assert_close(result[1, 0], value[1, 0])
        torch.testing.assert_close(result[1, 1], value[1].mean(dim=0))

    def test_rejects_non_finite_forecasts_and_intervals(self):
        import numpy as np

        from lib.tsfm.service import timesfm_server as server

        request_data = {"input": [0.0, 4.0], "next_len": 1}
        cases = (
            (float("nan"), [1.0, 2.0], "forecast values"),
            (1.0, [float("inf"), 2.0], "forecast values"),
            (1.0, [-2e38, 2e38], "forecast intervals"),
        )
        for point, quantiles, error in cases:
            with self.subTest(point=point, quantiles=quantiles):
                model = Mock()
                model.forecast.return_value = (np.array([[point]]), np.array([[quantiles]]))
                with patch.object(server, "pretrained_model", model), np.errstate(over="ignore"):
                    response = server.app.test_client().post("/ds_predict", json=request_data)
                self.assertEqual(response.status_code, 500)
                self.assertIn(error, response.get_json()["error"])
                self.assertNotIn("output", response.get_json())


if __name__ == "__main__":
    unittest.main()

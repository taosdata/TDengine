# Copyright (c) 2026 TAOS Data, Inc. <jhtao@taosdata.com>
# SPDX-License-Identifier: AGPL-3.0-or-later

"""Regression: the tdtsfm weights file is loaded as tensors, never as code."""

import importlib.util
import os
import pickle
import sys
import tempfile
import unittest
from pathlib import Path
from unittest.mock import Mock, patch

_TDGPT_ROOT = Path(__file__).resolve().parents[1]
sys.path.append(str(_TDGPT_ROOT))
# tdtsfm_server resolves its siblings (startup_args) off sys.path, the way they
# resolve when the service starts it as a script.
sys.path.append(str(_TDGPT_ROOT / "lib" / "tsfm" / "service"))


class _Payload:
    """Stands in for a weights file carrying an object instead of tensors."""

    def __init__(self, marker):
        self.marker = marker

    def __reduce__(self):
        return (os.makedirs, (self.marker,))


@unittest.skipUnless(
    importlib.util.find_spec("torch") and importlib.util.find_spec("transformers"),
    "requires TSFM runtime",
)
class TdtsfmWeightLoadTest(unittest.TestCase):
    def test_init_model_refuses_a_weights_file_that_carries_an_object(self):
        import torch

        from lib.tsfm.service import tdtsfm_server as server

        with tempfile.TemporaryDirectory() as root:
            marker = os.path.join(root, "executed")
            weights = os.path.join(root, server._WEIGHT_FILENAME)
            torch.save({"ignored": _Payload(marker)}, weights)

            with patch.object(server, "TaosForPrediction", Mock()), patch.object(server, "Taos_model", None):
                with self.assertRaises(pickle.UnpicklingError):
                    server.init_model(root)

            self.assertFalse(os.path.exists(marker))

    def test_init_model_still_loads_a_state_dict_of_tensors(self):
        import torch

        from lib.tsfm.service import tdtsfm_server as server

        state_dict = {"layer.weight": torch.zeros(2, 2)}
        with tempfile.TemporaryDirectory() as root:
            torch.save(state_dict, os.path.join(root, server._WEIGHT_FILENAME))

            model = Mock()
            built = Mock(return_value=model)
            with patch.object(server, "TaosForPrediction", built), patch.object(server, "Taos_model", None):
                server.init_model(root)

            loaded = model.load_state_dict.call_args.args[0]
            self.assertEqual(list(loaded), list(state_dict))
            torch.testing.assert_close(loaded["layer.weight"], state_dict["layer.weight"])


if __name__ == "__main__":
    unittest.main()

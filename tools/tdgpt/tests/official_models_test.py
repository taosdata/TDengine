# Copyright (c) 2026 TAOS Data, Inc. <jhtao@taosdata.com>
# SPDX-License-Identifier: AGPL-3.0-or-later

import json
import logging
import math
import os
import socket
from pathlib import Path
from types import SimpleNamespace
from urllib.request import ProxyHandler, Request, build_opener

import pytest
from resource_manager import DynamicResourceManager
from taosanode_service import DEFAULT_TIMEOUTS, Config, ModelService, ProcessManager

from .official_model_cache import MANIFEST


@pytest.fixture(scope="module")
def official_models(tmp_path_factory):
    cache = os.environ.get("TDGPT_MODEL_TEST_CACHE")
    if not cache:
        if os.environ.get("ENABLE_OFFICIAL_MODEL_TESTS") == "true":
            pytest.fail("TDGPT_MODEL_TEST_CACHE is required for official model inference")
        pytest.skip("set TDGPT_MODEL_TEST_CACHE to enable official model inference")
    cache = Path(cache)
    root = tmp_path_factory.mktemp("models")
    source = Path(__file__).resolve().parents[1]
    manifest = json.loads(MANIFEST.read_text(encoding="utf-8"))
    platform = "windows" if os.name == "nt" else "linux"
    runtime = next(item for item in manifest["runtimes"] if (item["platform"], item["arch"]) == (platform, "x64"))
    config = SimpleNamespace(
        install_dir=str(source), data_dir=str(root / "data"), log_dir=str(root / "logs"),
        logger=logging.getLogger(__name__), model_dir=str(root / "models"), tsfm_model_dir=str(root / "models"),
        model_venvs_dir=str(root / "venvs"), tsfm_venv=str(root / "venvs/tsfm"),
        resource_dir=str(root / "resources"), python_runtime_dir=str(cache / "python"),
        venv_dir=str(root / "unused"), models=Config._get_default_models(None), timeouts=DEFAULT_TIMEOUTS.copy(),
    )
    with pytest.MonkeyPatch.context() as env:
        env.setenv("HF_HOME", str(root / "hf"))
        env.setenv("HF_HUB_OFFLINE", "1")
        env.setenv("TRANSFORMERS_OFFLINE", "1")
        env.setenv("OMP_NUM_THREADS", "2")
        env.setenv("MKL_NUM_THREADS", "2")
        env.delenv("PYTHONPATH", raising=False)
        resources = DynamicResourceManager(config)
        resources.import_package(str(cache / runtime["file"]), runtime["sha256"])
        models = {item["name"]: item for item in manifest["models"]}
        yield ModelService(config, ProcessManager(config)), resources, cache, models


@pytest.mark.parametrize("name", ["tdtsfm", "chronos", "moirai", "moment", "timemoe", "timesfm"])
def test_official_model_inference(official_models, name):
    service, resources, cache, models = official_models
    model = models[name]
    resources.import_package(str(cache / model["file"]), model["sha256"], metadata=model)
    options = service.config.models[name]
    with socket.socket() as listener:
        listener.bind(("127.0.0.1", 0))
        port = listener.getsockname()[1]
    options["port"] = port
    try:
        assert service.start(name, timeout=150)
        for length in ((192, 2048) if name == "timesfm" else (192,)):
            payload = {"input": [20 + i / 20 + math.sin(i / 8) for i in range(length)], "next_len": 3}
            if name == "moment":
                payload.update(ts=[1700000000000 + i * 1000 for i in range(length)], precision="ms", freq="1S")
                del payload["ts"][50]
                del payload["input"][50]
            request = Request(f"http://127.0.0.1:{port}{options['endpoint']}",
                              json.dumps(payload).encode(), {"Content-Type": "application/json"})
            with build_opener(ProxyHandler({})).open(request, timeout=180) as response:
                result = json.load(response)
                assert response.status == 200 and result["status"] == "success", result
            if name == "moment":
                assert len(result["target"]) == length and result["mask"][50] == 1
                assert math.isfinite(result["target"][50])
            else:
                for key in (("output", "lower", "upper") if name == "timesfm" else ("output",)):
                    assert len(result[key]) == 3 and all(map(math.isfinite, result[key])), (length, key, result[key])
    except Exception:
        log = Path(service.config.log_dir) / f"model_{name}.log"
        if log.exists():
            print(log.read_text(errors="replace")[-4000:])
        raise
    finally:
        # The worker belongs to this pytest process. Reap it even if the
        # production stop command would still see an exited child as a zombie.
        pid = service.process_mgr.read_pid(f"model-{name}")
        if pid:
            service.process_mgr.kill_process(pid, force=True)
            if os.name != "nt":
                try:
                    os.waitpid(pid, 0)
                except ChildProcessError:
                    pass

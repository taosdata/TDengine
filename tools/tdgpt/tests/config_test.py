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

"""
Tests for Config class
"""
import importlib.util
import multiprocessing
import os
from unittest import mock


class TestConfig:
    """Test cases for Config class"""

    def test_config_default_values(self, mock_config):
        """Test that Config has default values"""
        assert mock_config.bind == "0.0.0.0:6035"
        assert mock_config.workers == 2
        assert mock_config.models is not None
        assert len(mock_config.models) > 0
        assert mock_config.timeouts == {
            "service_startup": 180,
            "model_startup": 300,
            "shutdown": 30,
        }

    def test_config_required_models(self, mock_config):
        """Test that required models are marked correctly"""
        assert mock_config.models["tdtsfm"]["required"] is True
        assert mock_config.models["timemoe"]["required"] is True

    def test_config_optional_models(self, mock_config):
        """Test that optional models are marked correctly"""
        assert mock_config.models["chronos"]["required"] is False
        assert mock_config.models["timesfm"]["required"] is False
        assert mock_config.models["moirai"]["required"] is False
        assert mock_config.models["moment"]["required"] is False

    def test_config_model_scripts(self, mock_config):
        """Test that model scripts are configured"""
        assert mock_config.models["tdtsfm"]["script"] == "tdtsfm_server.py"
        assert mock_config.models["timemoe"]["script"] == "timemoe_server.py"
        assert mock_config.models["chronos"]["script"] == "chronos_server.py"

    def test_config_model_ports(self, mock_config):
        """Test that model ports are configured"""
        assert mock_config.models["tdtsfm"]["port"] == 6061
        assert mock_config.models["timemoe"]["port"] == 6062

    def test_config_paths_created(self, mock_config):
        """Test that config creates necessary paths"""
        assert os.path.exists(mock_config.log_dir)
        assert os.path.exists(mock_config.data_dir)
        assert os.path.exists(mock_config.cfg_dir)
        assert os.path.exists(mock_config.model_dir)

    def test_config_with_custom_path(self, temp_dir):
        """Test Config with custom configuration file"""
        from taosanode_service import Config

        # Create a custom config file
        config_file = os.path.join(temp_dir, "custom.config.py")
        with open(config_file, 'w') as f:
            f.write("""
bind = '127.0.0.1:8080'
workers = 4
timeouts = {"model_startup": 240}
resource_dir = 'C:/TDengine/taosanode/resource'
models = {
    "tdtsfm": {"script": "tdtsfm_server.py", "port": 6061, "required": True},
    "timemoe": {"script": "timemoe_server.py", "port": 6062, "required": True},
}
""")

        config = Config(config_file)
        assert config.bind == "127.0.0.1:8080"
        assert config.workers == 4
        assert config.timeouts["model_startup"] == 240
        assert config.timeouts["service_startup"] == 180
        assert config.resource_dir == "C:/TDengine/taosanode/resource"

    def test_config_honors_log_and_data_dirs(self, temp_dir):
        """Test that runtime directories are loaded from the configuration file"""
        from taosanode_service import Config

        log_dir = os.path.join(temp_dir, "logs")
        data_dir = os.path.join(temp_dir, "data")
        config_file = os.path.join(temp_dir, "paths.config.py")
        with open(config_file, 'w') as f:
            f.write(f"log_dir = {log_dir!r}\ndata_dir = {data_dir!r}\n")

        config = Config(config_file)
        assert config.log_dir == log_dir
        assert config.data_dir == data_dir
        assert config.app_log == os.path.join(log_dir, "taosanode.app.log")

    def test_config_derives_log_dir_from_app_log(self, temp_dir):
        """Test that app_log alone isolates the service log directory"""
        from taosanode_service import Config

        app_log = os.path.join(temp_dir, "logs", "taosanode.app.log")
        config_file = os.path.join(temp_dir, "app-log.config.py")
        with open(config_file, 'w') as f:
            f.write(f"app_log = {app_log!r}\n")

        config = Config(config_file)
        assert config.log_dir == os.path.dirname(app_log)
        assert config.app_log == app_log

    def test_config_fallback_on_missing_file(self, temp_dir):
        """Test Config fallback when config file doesn't exist"""
        from taosanode_service import Config

        config = Config(os.path.join(temp_dir, "nonexistent.py"))
        # Should use defaults
        assert config.bind == "0.0.0.0:6035"
        assert config.workers == 2

    def test_config_model_default_models(self, mock_config):
        """Test that default models are loaded"""
        default_models = mock_config._get_default_models()
        assert "tdtsfm" in default_models
        assert "timemoe" in default_models
        assert "chronos" in default_models
        assert "timesfm" in default_models
        assert "moirai" in default_models
        assert "moment" in default_models

    def test_config_paths_are_strings(self, mock_config):
        """Test that all config paths are strings"""
        assert isinstance(mock_config.install_dir, str)
        assert isinstance(mock_config.log_dir, str)
        assert isinstance(mock_config.data_dir, str)
        assert isinstance(mock_config.cfg_dir, str)
        assert isinstance(mock_config.pid_file, str)
        assert isinstance(mock_config.app_log, str)
        assert isinstance(mock_config.model_dir, str)
        assert isinstance(mock_config.resource_dir, str)
        assert isinstance(mock_config.venv_dir, str)

    def test_gunicorn_threads_is_integer(self):
        """Gunicorn config must provide an integer threads value."""
        config_path = os.path.join(
            os.path.dirname(__file__),
            "..",
            "cfg",
            "taosanode.config.py",
        )
        spec = importlib.util.spec_from_file_location("taosanode_config", config_path)
        config_module = importlib.util.module_from_spec(spec)
        spec.loader.exec_module(config_module)

        assert isinstance(config_module.threads, int)
        assert config_module.threads >= 2

    def test_gunicorn_threads_cover_concurrency_cap_and_queue(self):
        """Thread pool follows the switch: cover the queue when on, revert when off."""
        config_path = os.path.join(
            os.path.dirname(__file__),
            "..",
            "cfg",
            "taosanode.config.py",
        )
        spec = importlib.util.spec_from_file_location("taosanode_config_queue", config_path)
        config_module = importlib.util.module_from_spec(spec)
        spec.loader.exec_module(config_module)

        if config_module.request_limiter_enabled:
            required_threads = (
                config_module.max_concurrent_requests
                + config_module.max_queued_requests
                + config_module.limit_reserve_threads
            )
            assert config_module.threads >= required_threads
            assert config_module.waitress_config["threads"] == config_module.threads
        else:
            # Disabled means the pre-limiter size, otherwise switching the limiter off
            # keeps paying for a thread pool it no longer has a queue to feed.
            assert config_module.threads == max(multiprocessing.cpu_count() // 8 + 1, 2)
            assert config_module.waitress_config["threads"] == config_module.threads

    def test_windows_gunicorn_config_uses_install_model_dir(self):
        """Windows config should resolve model/img paths under the install dir."""
        config_path = os.path.join(
            os.path.dirname(__file__),
            "..",
            "cfg",
            "taosanode.config.py",
        )

        with mock.patch("platform.system", return_value="Windows"):
            spec = importlib.util.spec_from_file_location("taosanode_config_windows", config_path)
            config_module = importlib.util.module_from_spec(spec)
            spec.loader.exec_module(config_module)

        normalized_model_dir = config_module.model_dir.replace("\\", "/").lower()
        normalized_img_dir = config_module.img_dir.replace("\\", "/").lower()
        normalized_resource_dir = config_module.resource_dir.replace("\\", "/").lower()

        assert normalized_model_dir.endswith("/model")
        assert "/data/model" not in normalized_model_dir
        assert normalized_img_dir.endswith("/img/")
        assert "/data/img/" not in normalized_img_dir
        assert normalized_resource_dir.endswith("/data/resource/")

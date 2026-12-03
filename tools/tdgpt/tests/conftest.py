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
Pytest configuration and shared fixtures for TDGPT tests
"""

import os
import shutil
import subprocess
import sys
import tempfile
from unittest import mock

import pytest

# Add parent directory to path for imports
sys.path.insert(0, os.path.join(os.path.dirname(__file__), "..", "script"))

from taosanode_service import Config, ModelService, ProcessManager, TaosanodeService


class _SimpleMocker:
    """Minimal pytest-mock compatible helper for this test suite."""

    Mock = mock.Mock
    MagicMock = mock.MagicMock
    call = mock.call
    ANY = mock.ANY

    class _PatchProxy:
        def __init__(self, owner):
            self._owner = owner

        def __call__(self, target, *args, **kwargs):
            return self._owner._start(mock.patch(target, *args, **kwargs))

        def object(self, target, attribute, *args, **kwargs):
            return self._owner._start(
                mock.patch.object(target, attribute, *args, **kwargs)
            )

    def __init__(self):
        self._patchers = []
        self.patch = self._PatchProxy(self)

    def _start(self, patcher):
        started = patcher.start()
        self._patchers.append(patcher)
        return started

    def stopall(self):
        while self._patchers:
            self._patchers.pop().stop()


@pytest.fixture
def mocker():
    helper = _SimpleMocker()
    try:
        yield helper
    finally:
        helper.stopall()


@pytest.fixture
def temp_dir():
    """Create a temporary directory for testing"""
    tmpdir = tempfile.mkdtemp()
    yield tmpdir
    shutil.rmtree(tmpdir, ignore_errors=True)


@pytest.fixture
def mock_config(temp_dir):
    """Create a mock Config instance with temporary directories"""
    config = Config()
    config.install_dir = temp_dir
    config.log_dir = os.path.join(temp_dir, "log")
    config.data_dir = os.path.join(temp_dir, "data")
    config.cfg_dir = os.path.join(temp_dir, "cfg")
    config.config_path = os.path.join(config.cfg_dir, "taosanode.config.py")
    config.pid_file = os.path.join(temp_dir, "taosanode.pid")
    config.app_log = os.path.join(config.log_dir, "taosanode.app.log")
    config.model_dir = os.path.join(config.data_dir, "model")
    config.tsfm_model_dir = os.path.join(config.model_dir, "tsfm")
    config.model_venvs_dir = os.path.join(config.data_dir, "model_venvs")
    config.tsfm_venv = os.path.join(config.model_venvs_dir, "tsfm")
    config.resource_dir = os.path.join(config.data_dir, "resource")
    config.venv_dir = os.path.join(temp_dir, "venvs", "venv")
    config.timesfm_venv = config.venv_dir
    config.moirai_venv = config.venv_dir
    config.chronos_venv = config.venv_dir
    config.moment_venv = config.venv_dir
    config.bind = "0.0.0.0:6035"
    config.workers = 2

    # Create necessary directories
    os.makedirs(config.log_dir, exist_ok=True)
    os.makedirs(config.data_dir, exist_ok=True)
    os.makedirs(config.cfg_dir, exist_ok=True)
    os.makedirs(config.model_dir, exist_ok=True)
    os.makedirs(os.path.dirname(config.venv_dir), exist_ok=True)

    return config


@pytest.fixture
def process_manager(mock_config):
    """Create a ProcessManager instance with mock config"""
    return ProcessManager(mock_config)


@pytest.fixture
def taosanode_service(mock_config, process_manager):
    """Create a TaosanodeService instance"""
    return TaosanodeService(mock_config, process_manager)


@pytest.fixture
def model_service(mock_config, process_manager):
    """Create a ModelService instance"""
    return ModelService(mock_config, process_manager)


def _generate_self_signed_cert(cert_path: str, key_path: str):
    """Generate a self-signed certificate and key for testing"""
    try:
        subprocess.run([
            'openssl', 'req', '-x509', '-newkey', 'rsa:2048',
            '-keyout', key_path, '-out', cert_path,
            '-days', '1', '-nodes',
            '-subj', '/CN=localhost'
        ], check=True, capture_output=True, timeout=10)
    except (subprocess.CalledProcessError, FileNotFoundError, subprocess.TimeoutExpired) as e:
        # A truncated PEM only fails later as an opaque SSLError, so skip with the real cause.
        pytest.skip(f"cannot generate a TLS test certificate with openssl: {e}")


@pytest.fixture
def tls_cert_files(temp_dir):
    """Generate TLS certificate and key files for testing"""
    certs_dir = os.path.join(temp_dir, 'certs')
    os.makedirs(certs_dir, exist_ok=True)

    cert_path = os.path.join(certs_dir, 'server.crt')
    key_path = os.path.join(certs_dir, 'server.key')

    _generate_self_signed_cert(cert_path, key_path)

    return {
        'cert_file': cert_path,
        'key_file': key_path,
        'cert_dir': certs_dir
    }

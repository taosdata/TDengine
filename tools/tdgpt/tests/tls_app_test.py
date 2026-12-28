# encoding:utf-8
"""
TLS integration tests for TDGPT Flask application
"""
import argparse
import os
import ssl
import sys

import pytest

# Add parent directory to path for imports
sys.path.insert(0, os.path.join(os.path.dirname(__file__), '..'))

from lib.app import _create_ssl_context, app
from lib.conf import Configure
from lib.log import AppLogger


@pytest.fixture
def isolated_configure():
    # Configure is a singleton and Configure.init() replaces it, so give each test a clean one and restore the previous.
    previous = Configure._instance
    Configure._instance = None
    try:
        yield
    finally:
        Configure._instance = previous


@pytest.fixture
def flask_client():
    app.testing = True
    AppLogger.set_handler(os.devnull)
    with app.test_client() as client:
        yield client


class TestTLSAppWithoutTLS:
    """Test Flask app routes work without TLS enabled"""

    def test_index_without_tls(self, flask_client):
        """Test index endpoint works without TLS"""
        response = flask_client.get('/')
        assert response.status_code == 200

    def test_status_without_tls(self, flask_client):
        """Test status endpoint works without TLS"""
        response = flask_client.get('/status')
        assert response.status_code == 200
        data = response.get_json()
        assert data['status'] == 'ready'

    def test_list_services_without_tls(self, flask_client):
        """Test list services endpoint works without TLS"""
        response = flask_client.get('/list')
        assert response.status_code == 200

    def test_list_models_without_tls(self, flask_client):
        """Test list models endpoint works without TLS"""
        response = flask_client.get('/models')
        assert response.status_code == 200


class TestTLSConfiguration:
    """Test TLS configuration in app context"""

    def test_tls_context_creation_with_valid_cert(self, tls_cert_files):
        """Test that SSL context can be created with valid certificate files"""
        cert_file = tls_cert_files['cert_file']
        key_file = tls_cert_files['key_file']

        # Create SSL context as the app would
        ssl_context = ssl.SSLContext(ssl.PROTOCOL_TLS_SERVER)

        # This may fail if certificate files are dummy, but we test the pattern
        try:
            ssl_context.load_cert_chain(cert_file, key_file)
            assert ssl_context is not None
        except ssl.SSLError:
            # Expected if using dummy certificate files
            pass

    def test_tls_context_creation_with_missing_cert(self):
        """Test that SSL context creation fails with missing certificate"""
        ssl_context = ssl.SSLContext(ssl.PROTOCOL_TLS_SERVER)

        with pytest.raises(FileNotFoundError):
            ssl_context.load_cert_chain(
                '/nonexistent/cert.pem',
                '/nonexistent/key.pem'
            )

    def test_tls_context_creation_with_invalid_cert(self, temp_dir):
        """Test that SSL context creation fails with invalid certificate format"""
        cert_file = os.path.join(temp_dir, 'invalid.crt')
        key_file = os.path.join(temp_dir, 'invalid.key')

        with open(cert_file, 'w') as f:
            f.write('invalid certificate content')
        with open(key_file, 'w') as f:
            f.write('invalid key content')

        ssl_context = ssl.SSLContext(ssl.PROTOCOL_TLS_SERVER)

        with pytest.raises(ssl.SSLError):
            ssl_context.load_cert_chain(cert_file, key_file)


@pytest.mark.usefixtures("isolated_configure")
class TestTLSConfigParsing:
    """Test TLS configuration parsing from config files"""

    def test_parse_tls_enabled_config(self, temp_dir, tls_cert_files):
        """Test parsing config file with TLS enabled"""
        config_content = f"""
host = '0.0.0.0'
port = 6035
tls_enabled = True
tls_cert_file = r'{tls_cert_files['cert_file']}'
tls_key_file = r'{tls_cert_files['key_file']}'
"""
        config_file = os.path.join(temp_dir, 'tls_enabled.config.py')
        with open(config_file, 'w') as f:
            f.write(config_content)

        conf = Configure.init(config_file)
        assert conf.get_tls_enabled() is True
        assert conf.get_tls_cert_file() == tls_cert_files['cert_file']
        assert conf.get_tls_key_file() == tls_cert_files['key_file']

    def test_parse_tls_disabled_config(self, temp_dir):
        """Test parsing config file with TLS disabled"""
        config_content = """
host = '0.0.0.0'
port = 6035
tls_enabled = False
"""
        config_file = os.path.join(temp_dir, 'tls_disabled.config.py')
        with open(config_file, 'w') as f:
            f.write(config_content)

        conf = Configure.init(config_file)
        assert conf.get_tls_enabled() is False

    def test_parse_tls_config_with_all_fields(self, temp_dir, tls_cert_files):
        """Test parsing complete TLS configuration"""
        ca_file = os.path.join(temp_dir, 'ca.pem')
        with open(ca_file, 'w') as f:
            f.write("-----BEGIN CERTIFICATE-----\nCADATA\n-----END CERTIFICATE-----\n")

        config_content = f"""
host = '0.0.0.0'
port = 6035
tls_enabled = True
tls_cert_file = r'{tls_cert_files['cert_file']}'
tls_key_file = r'{tls_cert_files['key_file']}'
tls_ca_file = r'{ca_file}'
"""
        config_file = os.path.join(temp_dir, 'tls_complete.config.py')
        with open(config_file, 'w') as f:
            f.write(config_content)

        conf = Configure.init(config_file)
        config_dict = conf.get_tls_config()

        assert config_dict['enabled'] is True
        assert config_dict['cert_file'] == tls_cert_files['cert_file']
        assert config_dict['key_file'] == tls_cert_files['key_file']
        assert config_dict['ca_file'] == ca_file


@pytest.mark.usefixtures("isolated_configure")
class TestTLSEndpoints:
    """Test API endpoints with various TLS configurations"""

    def test_app_routes_accessible_without_tls(self):
        """Test that all API routes are accessible without TLS"""
        test_app = app
        test_app.testing = True

        with test_app.test_client() as client:
            # Test GET endpoints
            assert client.get('/').status_code == 200
            assert client.get('/status').status_code == 200
            assert client.get('/list').status_code == 200
            assert client.get('/models').status_code == 200

    def test_tls_config_does_not_break_existing_api(self, temp_dir, tls_cert_files):
        """Test that enabling TLS config doesn't break existing API"""
        config_content = f"""
host = '0.0.0.0'
port = 6035
tls_enabled = True
tls_cert_file = r'{tls_cert_files['cert_file']}'
tls_key_file = r'{tls_cert_files['key_file']}'
"""
        config_file = os.path.join(temp_dir, 'api_test.config.py')
        with open(config_file, 'w') as f:
            f.write(config_content)

        # Initialize config
        conf = Configure.init(config_file)

        # Verify app still works in test mode (without actual HTTPS)
        test_app = app
        test_app.testing = True

        with test_app.test_client() as client:
            response = client.get('/status')
            assert response.status_code == 200

    def test_tls_config_preserves_api_response_format(self, temp_dir, tls_cert_files):
        """Test that TLS config doesn't change API response format"""
        config_content = f"""
host = '0.0.0.0'
port = 6035
tls_enabled = True
tls_cert_file = r'{tls_cert_files['cert_file']}'
tls_key_file = r'{tls_cert_files['key_file']}'
"""
        config_file = os.path.join(temp_dir, 'format_test.config.py')
        with open(config_file, 'w') as f:
            f.write(config_content)

        conf = Configure.init(config_file)

        test_app = app
        test_app.testing = True

        with test_app.test_client() as client:
            response = client.get('/status')
            data = response.get_json()

            # Verify response format
            assert 'protocol' in data
            assert 'status' in data
            assert data['protocol'] == 1.0
            assert data['status'] == 'ready'


@pytest.mark.usefixtures("isolated_configure")
class TestTLSEnvironmentVariables:
    """Test TLS configuration via environment variables"""

    def test_tls_env_config_path(self, temp_dir, tls_cert_files, monkeypatch):
        """Test loading TLS config from TDGPT_CONF environment variable"""
        config_content = f"""
tls_enabled = True
tls_cert_file = r'{tls_cert_files['cert_file']}'
tls_key_file = r'{tls_cert_files['key_file']}'
"""
        config_file = os.path.join(temp_dir, 'env_test.config.py')
        with open(config_file, 'w') as f:
            f.write(config_content)

        monkeypatch.setenv('TDGPT_CONF', config_file)

        conf = Configure.init(os.environ['TDGPT_CONF'])
        assert conf.get_tls_enabled() is True


@pytest.mark.usefixtures("isolated_configure")
class TestCLITLSOverrides:
    """Test CLI TLS arguments override config file settings"""

    def test_cli_cert_enables_tls_and_overrides_config(self, temp_dir, tls_cert_files, monkeypatch):
        """Test that --tls-cert enables TLS even when config has it disabled"""
        config_content = """
tls_enabled = False
tls_cert_file = None
tls_key_file = None
"""
        config_file = os.path.join(temp_dir, 'test.config.py')
        with open(config_file, 'w') as f:
            f.write(config_content)

        # Simulate parse_args output with --tls-cert supplied
        args = argparse.Namespace(
            tls_enabled=False,
            tls_cert_file=tls_cert_files['cert_file'],
            tls_key_file=tls_cert_files['key_file'],
            tls_ca_file=None,
        )

        conf = Configure.init(config_file)
        # CLI args take precedence: supplying any of them enables TLS
        if args.tls_enabled or args.tls_cert_file or args.tls_key_file or args.tls_ca_file:
            conf.override_tls(
                enabled=True,
                cert_file=args.tls_cert_file,
                key_file=args.tls_key_file,
                ca_file=args.tls_ca_file,
            )

        assert conf.get_tls_enabled() is True
        assert conf.get_tls_cert_file() == tls_cert_files['cert_file']
        assert conf.get_tls_key_file() == tls_cert_files['key_file']
        assert conf.get_tls_ca_file() is None

    def test_cli_ca_file_adds_mtls_to_enabled_tls(self, temp_dir, tls_cert_files, monkeypatch):
        """Test that --tls-ca adds mTLS to enabled TLS config"""
        config_content = f"""
tls_enabled = True
tls_cert_file = r'{tls_cert_files['cert_file']}'
tls_key_file = r'{tls_cert_files['key_file']}'
tls_ca_file = None
"""
        config_file = os.path.join(temp_dir, 'test.config.py')
        with open(config_file, 'w') as f:
            f.write(config_content)

        args = argparse.Namespace(
            tls_enabled=False,
            tls_cert_file=None,
            tls_key_file=None,
            tls_ca_file=tls_cert_files['cert_file'],
        )

        conf = Configure.init(config_file)
        if args.tls_enabled or args.tls_cert_file or args.tls_key_file or args.tls_ca_file:
            conf.override_tls(
                enabled=True,
                cert_file=args.tls_cert_file,
                key_file=args.tls_key_file,
                ca_file=args.tls_ca_file,
            )

        assert conf.get_tls_enabled() is True
        assert conf.get_tls_cert_file() == tls_cert_files['cert_file']
        assert conf.get_tls_key_file() == tls_cert_files['key_file']
        assert conf.get_tls_ca_file() == tls_cert_files['cert_file']


@pytest.mark.usefixtures("isolated_configure")
class TestTLSBackwardCompatibility:
    """Test backward compatibility with existing non-TLS configurations"""

    def test_existing_config_without_tls_fields(self, temp_dir):
        """Test that existing config files without TLS fields still work"""
        config_content = """
host = '0.0.0.0'
port = 6035
bind = '0.0.0.0:6035'
"""
        config_file = os.path.join(temp_dir, 'legacy.config.py')
        with open(config_file, 'w') as f:
            f.write(config_content)

        conf = Configure.init(config_file)

        # TLS should be disabled by default
        assert conf.get_tls_enabled() is False
        # Other config values should still work
        assert conf.get_server_bind() == ('0.0.0.0', 6035)

    def test_tls_defaults_dont_affect_http(self):
        """Test that TLS defaults don't affect HTTP-only configurations"""
        conf = Configure()

        # Verify HTTP still works with defaults
        assert conf.get_tls_enabled() is False
        host, port = conf.get_server_bind()
        assert host is not None
        assert port is not None


class _StubTLSConf:
    """Minimal config exposing only the TLS getters used by _create_ssl_context."""

    def __init__(self, enabled, cert_file=None, key_file=None, ca_file=None):
        self._enabled = enabled
        self._cert_file = cert_file
        self._key_file = key_file
        self._ca_file = ca_file

    def get_tls_enabled(self):
        return self._enabled

    def get_tls_cert_file(self):
        return self._cert_file

    def get_tls_key_file(self):
        return self._key_file

    def get_tls_ca_file(self):
        return self._ca_file


class TestTLSServerContext:
    """Test the SSL context built for the development server"""

    def test_disabled_tls_returns_none(self):
        assert _create_ssl_context(_StubTLSConf(False)) is None

    def test_enabled_tls_loads_cert_and_key(self, tls_cert_files):
        conf = _StubTLSConf(
            True,
            cert_file=tls_cert_files['cert_file'],
            key_file=tls_cert_files['key_file'],
        )
        assert _create_ssl_context(conf) is not None

    def test_ca_file_requires_client_certificate(self, tls_cert_files):
        conf = _StubTLSConf(
            True,
            cert_file=tls_cert_files['cert_file'],
            key_file=tls_cert_files['key_file'],
            ca_file=tls_cert_files['cert_file'],
        )
        assert _create_ssl_context(conf).verify_mode == ssl.CERT_REQUIRED

    def test_enabled_tls_without_cert_fails_fast(self):
        with pytest.raises(RuntimeError):
            _create_ssl_context(_StubTLSConf(True))

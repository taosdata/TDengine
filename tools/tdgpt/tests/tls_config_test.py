# encoding:utf-8
"""
TLS configuration tests for TDGPT application
"""
import os
import sys

# Add parent directory to path for imports
sys.path.insert(0, os.path.join(os.path.dirname(__file__), '..'))

from lib.conf import Configure


class TestTLSConfiguration:
    """Test TLS configuration loading and validation"""

    def test_tls_disabled_by_default(self):
        """Test that TLS is disabled by default"""
        conf = Configure()
        assert conf.get_tls_enabled() is False
        assert conf.get_tls_cert_file() is None
        assert conf.get_tls_key_file() is None
        assert conf.get_tls_ca_file() is None

    def test_get_tls_config_returns_dict(self):
        """Test that get_tls_config returns a dictionary with all TLS settings"""
        conf = Configure()
        tls_config = conf.get_tls_config()

        assert isinstance(tls_config, dict)
        assert 'enabled' in tls_config
        assert 'cert_file' in tls_config
        assert 'key_file' in tls_config
        assert 'ca_file' in tls_config
        assert tls_config['enabled'] is False

    def test_tls_config_with_cert_files(self, temp_dir, tls_cert_files):
        """Test TLS configuration with certificate files"""
        config_content = f"""
tls_enabled = True
tls_cert_file = '{tls_cert_files['cert_file']}'
tls_key_file = '{tls_cert_files['key_file']}'
tls_ca_file = None
"""
        config_file = os.path.join(temp_dir, 'test.config.py')
        with open(config_file, 'w') as f:
            f.write(config_content)

        conf = Configure.init(config_file)
        assert conf.get_tls_enabled() is True
        assert conf.get_tls_cert_file() == tls_cert_files['cert_file']
        assert conf.get_tls_key_file() == tls_cert_files['key_file']
        assert conf.get_tls_ca_file() is None

    def test_tls_cert_file_path_exists(self, tls_cert_files):
        """Test that generated certificate file exists"""
        assert os.path.exists(tls_cert_files['cert_file'])
        assert os.path.isfile(tls_cert_files['cert_file'])

    def test_tls_key_file_path_exists(self, tls_cert_files):
        """Test that generated key file exists"""
        assert os.path.exists(tls_cert_files['key_file'])
        assert os.path.isfile(tls_cert_files['key_file'])

    def test_tls_cert_file_not_empty(self, tls_cert_files):
        """Test that certificate file is not empty"""
        with open(tls_cert_files['cert_file'], 'r') as f:
            content = f.read()
        assert len(content) > 0
        assert 'BEGIN' in content

    def test_tls_key_file_not_empty(self, tls_cert_files):
        """Test that key file is not empty"""
        with open(tls_cert_files['key_file'], 'r') as f:
            content = f.read()
        assert len(content) > 0
        assert 'BEGIN' in content

    def test_tls_config_partial_settings(self, temp_dir):
        """Test that partial TLS settings are handled correctly"""
        config_content = """
tls_enabled = True
tls_cert_file = '/path/to/cert.pem'
"""
        config_file = os.path.join(temp_dir, 'partial.config.py')
        with open(config_file, 'w') as f:
            f.write(config_content)

        conf = Configure.init(config_file)
        assert conf.get_tls_enabled() is True
        assert conf.get_tls_cert_file() == '/path/to/cert.pem'
        # tls_key_file should be None since not specified
        assert conf.get_tls_key_file() is None

    def test_tls_config_from_config_file(self, temp_dir, tls_cert_files):
        """Test loading TLS configuration from file"""
        config_content = f"""
import os

tls_enabled = True
tls_cert_file = r'{tls_cert_files['cert_file']}'
tls_key_file = r'{tls_cert_files['key_file']}'
tls_ca_file = None

host = '0.0.0.0'
port = 6035
"""
        config_file = os.path.join(temp_dir, 'full.config.py')
        with open(config_file, 'w') as f:
            f.write(config_content)

        conf = Configure.init(config_file)
        tls_config = conf.get_tls_config()

        assert tls_config['enabled'] is True
        assert tls_config['cert_file'] == tls_cert_files['cert_file']
        assert tls_config['key_file'] == tls_cert_files['key_file']
        assert tls_config['ca_file'] is None

    def test_tls_disabled_in_config_file(self, temp_dir):
        """Test that TLS can be explicitly disabled in config file"""
        config_content = """
tls_enabled = False
tls_cert_file = None
tls_key_file = None
"""
        config_file = os.path.join(temp_dir, 'no_tls.config.py')
        with open(config_file, 'w') as f:
            f.write(config_content)

        conf = Configure.init(config_file)
        assert conf.get_tls_enabled() is False
        assert conf.get_tls_cert_file() is None

    def test_override_tls_takes_precedence_over_config_file(self, temp_dir, tls_cert_files):
        """Test that command line TLS options win over the config file"""
        config_file = os.path.join(temp_dir, 'cli_override.config.py')
        with open(config_file, 'w') as f:
            f.write("""
tls_enabled = False
tls_cert_file = None
tls_key_file = None
tls_ca_file = None
""")

        conf = Configure.init(config_file)
        conf.override_tls(
            enabled=True,
            cert_file=tls_cert_files['cert_file'],
            key_file=tls_cert_files['key_file'],
            ca_file=tls_cert_files['cert_file'],
        )

        assert conf.get_tls_enabled() is True
        assert conf.get_tls_cert_file() == tls_cert_files['cert_file']
        assert conf.get_tls_key_file() == tls_cert_files['key_file']
        assert conf.get_tls_ca_file() == tls_cert_files['cert_file']

    def test_override_tls_keeps_config_for_unset_options(self, temp_dir, tls_cert_files):
        """Test that options not given on the command line keep the config value"""
        config_file = os.path.join(temp_dir, 'cli_partial.config.py')
        with open(config_file, 'w') as f:
            f.write(f"""
tls_enabled = True
tls_cert_file = r'{tls_cert_files['cert_file']}'
tls_key_file = r'{tls_cert_files['key_file']}'
tls_ca_file = None
""")

        conf = Configure.init(config_file)
        # Only --tls is passed: the paths still come from the config file.
        conf.override_tls(enabled=True)

        assert conf.get_tls_enabled() is True
        assert conf.get_tls_cert_file() == tls_cert_files['cert_file']
        assert conf.get_tls_key_file() == tls_cert_files['key_file']
        assert conf.get_tls_ca_file() is None

    def test_tls_getter_methods_return_correct_types(self):
        """Test that TLS getter methods return correct types"""
        conf = Configure()

        enabled = conf.get_tls_enabled()
        assert isinstance(enabled, bool)

        cert = conf.get_tls_cert_file()
        assert cert is None or isinstance(cert, str)

        key = conf.get_tls_key_file()
        assert key is None or isinstance(key, str)

        ca = conf.get_tls_ca_file()
        assert ca is None or isinstance(ca, str)

        config_dict = conf.get_tls_config()
        assert isinstance(config_dict, dict)

    def test_multiple_tls_configs_independence(self, temp_dir, tls_cert_files):
        """Test that multiple Configure instances can have different TLS configs"""
        config1_content = f"""
tls_enabled = True
tls_cert_file = '{tls_cert_files['cert_file']}'
tls_key_file = '{tls_cert_files['key_file']}'
"""
        config_file1 = os.path.join(temp_dir, 'config1.py')
        with open(config_file1, 'w') as f:
            f.write(config1_content)

        config2_content = """
tls_enabled = False
"""
        config_file2 = os.path.join(temp_dir, 'config2.py')
        with open(config_file2, 'w') as f:
            f.write(config2_content)

        # Load first config
        conf1 = Configure.init(config_file1)
        assert conf1.get_tls_enabled() is True

        # Reinitialize with second config
        conf2 = Configure.init(config_file2)
        assert conf2.get_tls_enabled() is False

    def test_tls_config_with_ca_file(self, temp_dir, tls_cert_files):
        """Test TLS configuration with CA certificate file"""
        ca_file = os.path.join(temp_dir, 'ca.pem')
        with open(ca_file, 'w') as f:
            f.write("-----BEGIN CERTIFICATE-----\n")
            f.write("CA_CERTIFICATE_CONTENT\n")
            f.write("-----END CERTIFICATE-----\n")

        config_content = f"""
tls_enabled = True
tls_cert_file = '{tls_cert_files['cert_file']}'
tls_key_file = '{tls_cert_files['key_file']}'
tls_ca_file = '{ca_file}'
"""
        config_file = os.path.join(temp_dir, 'with_ca.config.py')
        with open(config_file, 'w') as f:
            f.write(config_content)

        conf = Configure.init(config_file)
        assert conf.get_tls_enabled() is True
        assert conf.get_tls_ca_file() == ca_file

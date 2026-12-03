# encoding:utf-8
"""
Tests that cfg/taosanode.config.py maps the tls_* keys onto the settings gunicorn reads.

gunicorn silently ignores unknown names in its -c file, so without this mapping
tls_enabled = True would leave the production service on plain HTTP.
"""
import os
import re
import runpy
import ssl

import pytest

CONFIG_PATH = os.path.join(os.path.dirname(os.path.abspath(__file__)), '..', 'cfg', 'taosanode.config.py')


def _load_config(tmp_path, **tls):
    """Run the shipped config with the given tls_* assignments substituted."""
    with open(CONFIG_PATH, encoding='utf-8') as f:
        source = f.read()

    for name, value in tls.items():
        source, count = re.subn(
            rf'^{name} = .*$', lambda _m, n=name, v=value: f'{n} = {v!r}', source, flags=re.MULTILINE
        )
        assert count == 1, f'expected exactly one "{name} = ..." assignment in the config, found {count}'

    config_file = tmp_path / 'taosanode.config.py'
    config_file.write_text(source, encoding='utf-8')
    return runpy.run_path(str(config_file))


def test_tls_disabled_sets_no_gunicorn_tls_settings(tmp_path):
    conf = _load_config(tmp_path)

    for name in ('certfile', 'keyfile', 'ca_certs', 'cert_reqs'):
        assert name not in conf


def test_cert_and_key_are_ignored_while_tls_is_disabled(tmp_path):
    conf = _load_config(tmp_path, tls_enabled=False, tls_cert_file='/c.crt', tls_key_file='/k.key')

    assert 'certfile' not in conf
    assert 'keyfile' not in conf


def test_tls_enabled_maps_cert_and_key_to_gunicorn(tmp_path):
    conf = _load_config(tmp_path, tls_enabled=True, tls_cert_file='/c.crt', tls_key_file='/k.key')

    assert conf['certfile'] == '/c.crt'
    assert conf['keyfile'] == '/k.key'
    assert 'ca_certs' not in conf
    assert 'cert_reqs' not in conf


def test_ca_file_maps_to_required_client_certificates(tmp_path):
    conf = _load_config(
        tmp_path,
        tls_enabled=True,
        tls_cert_file='/c.crt',
        tls_key_file='/k.key',
        tls_ca_file='/ca.crt',
    )

    assert conf['certfile'] == '/c.crt'
    assert conf['keyfile'] == '/k.key'
    assert conf['ca_certs'] == '/ca.crt'
    assert conf['cert_reqs'] == ssl.CERT_REQUIRED


@pytest.mark.parametrize(
    'cert_file,key_file',
    [(None, None), ('/c.crt', None), (None, '/k.key')],
)
def test_tls_enabled_without_cert_or_key_fails_at_startup(tmp_path, cert_file, key_file):
    with pytest.raises(RuntimeError, match='tls_cert_file/tls_key_file'):
        _load_config(tmp_path, tls_enabled=True, tls_cert_file=cert_file, tls_key_file=key_file)

# Copyright (c) 2019 TAOS Data, Inc. <jhtao@taosdata.com>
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

"""Tests for the request-supplied resource repository URL.

The HTTP API has no authentication, so whatever a caller puts in
``resource_base_url`` decides which host taosanodectl fetches the release index
and the resource archive from. Only the configured repository, or another
public one, may be dispatched.
"""

import subprocess
from unittest.mock import Mock, patch

import pytest

from lib.conf import Configure
from lib.tsfm.mgmt import foundation_model, foundation_util

# Targets that must never be reached through a request parameter: loopback and
# localhost, link-local (cloud instance metadata lives on 169.254.169.254),
# the private ranges, an IPv4-mapped loopback, a scheme that leaves HTTP
# behind, and userinfo that hides the host the request actually resolves to.
REFUSED_URLS = [
    "http://127.0.0.1:6041/",
    "http://localhost:6041/",
    "http://api.localhost/",
    "http://[::1]/",
    "http://[::ffff:127.0.0.1]/",
    "http://169.254.169.254/latest/meta-data/iam/security-credentials/",
    "http://10.0.0.5/tdgpt",
    "http://192.168.1.1/tdgpt",
    "http://172.16.0.1/tdgpt",
    "http://0.0.0.0/",
    "file:///etc/taos/taosanode.config.py",
    "gopher://127.0.0.1:6030/",
    "http://downloads.taosdata.com@169.254.169.254/",
    "//downloads.taosdata.com/resource",
    "not a url",
    "",
]

DISPATCHABLE_URLS = [
    "https://downloads.taosdata.com",
    "https://mirror.example.com/tdgpt",
    "http://mirror.example.com:8080/tdgpt",
    "http://mirror.local",
    "https://8.8.8.8/tdgpt",
]


def configured_url():
    return Configure.get_instance()._conf.get("resource_base_url", "https://downloads.taosdata.com")


@pytest.mark.parametrize("url", REFUSED_URLS)
def test_a_refused_override_resolves_to_the_configured_repository(url):
    assert not foundation_util.resource_url_is_dispatchable(url)
    assert foundation_util.resolve_resource_settings(payload={"resource_base_url": url})[0] == configured_url()
    request = Mock(args={"resource_base_url": url})
    assert foundation_util.resolve_resource_settings(request=request)[0] == configured_url()


@pytest.mark.parametrize("url", DISPATCHABLE_URLS)
def test_a_public_override_is_kept(url):
    assert foundation_util.resource_url_is_dispatchable(url)
    assert foundation_util.resolve_resource_settings(payload={"resource_base_url": url})[0] == url
    request = Mock(args={"resource_base_url": url})
    assert foundation_util.resolve_resource_settings(request=request)[0] == url


def test_an_internal_repository_stays_usable_when_an_operator_configures_it():
    """The configured value is the operator's own and is never second-guessed."""
    config = Configure.get_instance()
    original = config._conf.get("resource_base_url")
    config._conf["resource_base_url"] = "http://10.0.0.5/tdgpt"
    try:
        assert foundation_util.resolve_resource_settings()[0] == "http://10.0.0.5/tdgpt"
        request = Mock(args={})
        assert foundation_util.resolve_resource_settings(request=request)[0] == "http://10.0.0.5/tdgpt"
    finally:
        config._conf["resource_base_url"] = original


def test_the_catalog_lookup_does_not_dispatch_a_refused_override():
    """`GET /api/v1/foundation-models?resource_base_url=...` must not forward it."""
    request = Mock(args={"resource_base_url": "http://169.254.169.254"}, remote_addr="127.0.0.1")
    with patch.object(foundation_util, "get_taosanodectl_cmd", return_value=["taosanodectl"]), \
            patch.object(subprocess, "run", return_value=Mock(returncode=1, stderr="catalog unavailable")) as run:
        foundation_model.list_all_tsfm(request)

    cmd = run.call_args_list[0].args[0]
    assert cmd[cmd.index("--resource-base-url") + 1] == configured_url()

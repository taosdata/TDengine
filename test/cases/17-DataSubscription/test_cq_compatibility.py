# Copyright (c) 2026 TAOS Data, Inc. <jhtao@taosdata.com>
#
# SPDX-License-Identifier: AGPL-3.0-or-later

import os
import sys
import time

import pytest
import taos

sys.path.append(os.path.dirname(os.path.abspath(__file__)))

from cq_test_util import (  # noqa: E402
    BASE_MS,
    close_consumer,
    collect_results,
    create_consumer,
    create_meter_table,
    execute,
    expect_error,
    unique_name,
)


def _test_ordinary_topic_control_group_remains_unchanged():
    db_name = unique_name("cq_compat_ordinary")
    table_name = "meters"
    create_meter_table(
        db_name,
        table_name,
        [(BASE_MS, 11.0, 220, 0.31), (BASE_MS + 1_000, 12.0, 221, 0.32)],
    )
    topic = unique_name("ordinary_compat")
    execute(f"CREATE TOPIC {topic} AS SELECT ts,current FROM {db_name}.{table_name}")

    consumer = create_consumer(unique_name("ordinary_compat_group"), [topic])
    try:
        deadline = time.monotonic() + 10
        rows = []
        while time.monotonic() < deadline and len(rows) < 2:
            result = consumer.poll(1)
            if not result:
                continue
            error = result.error()
            if error is not None:
                raise error
            for block in result.value():
                rows.extend(block.fetchall())
        assert len(rows) == 2
    finally:
        close_consumer(consumer)


def _test_cq_rejects_unsupported_legacy_protocol_values():
    db_name = unique_name("cq_compat_errors")
    create_meter_table(db_name, "meters")
    topic = unique_name("cq_compat_errors_topic")
    expect_error(
        f"CREATE TOPIC {topic} OPTIONS(type('wal'),start({BASE_MS}),"
        f"interval(10s),delay(0)) AS SELECT count(*) FROM {db_name}.meters",
        ("type", "option", "cq"),
    )
    expect_error(
        f"CREATE TOPIC {unique_name('cq_unsupported_interval')} OPTIONS(type('cq'),"
        f"start({BASE_MS}),interval(0s),delay(0)) AS SELECT count(*) FROM {db_name}.meters",
        ("interval", "invalid"),
    )


def _parse_endpoint(endpoint):
    host, _, port = endpoint.rpartition(":")
    assert host and port.isdigit(), f"invalid CQ_LEGACY_MNODE_ENDPOINT: {endpoint}"
    return host, int(port)


def _test_legacy_mnode_rejection_environment():
    """Mixed-version deployment and downgrade are not supported by this release.

    An old mnode is therefore never a supported peer. Pointing this test at one only records
    that it rejects the CQ options instead of silently accepting them; a pass here is not
    evidence of compatibility.
    """
    endpoint = os.environ.get("CQ_LEGACY_MNODE_ENDPOINT")
    if not endpoint:
        pytest.skip(
            "mixed-version deployment is not supported; set CQ_LEGACY_MNODE_ENDPOINT only to "
            "record the expected rejection"
        )

    host, port = _parse_endpoint(endpoint)
    conn = taos.connect(host=host, port=port)
    try:
        db_name = unique_name("cq_legacy_compat")
        conn.execute(f"CREATE DATABASE IF NOT EXISTS {db_name} PRECISION 'ms'")
        conn.execute(f"CREATE TABLE IF NOT EXISTS {db_name}.meters(ts TIMESTAMP, current FLOAT)")
        topic = unique_name("cq_legacy_topic")
        with pytest.raises(Exception) as captured:
            conn.execute(
                f"CREATE TOPIC {topic} OPTIONS(type('cq'),start({BASE_MS}),interval(10s),delay(0)) "
                f"AS SELECT count(*) FROM {db_name}.meters"
            )
        message = str(captured.value).lower()
        assert (
            "option" in message or "invalid" in message or "syntax" in message
        ), f"unexpected legacy mnode rejection message: {captured.value}"
    finally:
        conn.close()


def _installed_connector_versions():
    versions = set()
    version = getattr(taos, "__version__", None)
    if version:
        versions.add(str(version))
    try:
        from importlib import metadata

        versions.add(metadata.version("taospy"))
    except Exception:
        pass
    return {item for item in versions if item}


def _test_connector_matrix_requires_explicit_versions():
    """Old connector binaries are out of scope for this release.

    The matrix only declares which installed taospy versions were exercised in this run; a match
    is not evidence of mixed-version support and it does not exercise the rejection path for
    unsupported connectors.
    """
    connectors = os.environ.get("CQ_CONNECTOR_MATRIX")
    if not connectors:
        pytest.skip(
            "old connector binaries are not supported; set CQ_CONNECTOR_MATRIX only to declare "
            "the versions exercised in this run"
        )

    expected = {item for item in connectors.replace(",", " ").split() if item}
    assert expected, f"empty connector version matrix: {connectors}"
    installed = _installed_connector_versions()
    assert installed, "cannot determine the connector version under test"
    assert installed & expected, (
        f"connector under test {sorted(installed)} is not covered by "
        f"CQ_CONNECTOR_MATRIX {sorted(expected)}"
    )


class TestCqCompatibility:
    def test_ordinary_topic_control_group_remains_unchanged(self):
        """Ordinary topics keep existing consumer group behavior.

        Verify CQ support does not change regular topic subscription semantics.

        Since: v3.5.0.0
        """

        _test_ordinary_topic_control_group_remains_unchanged()

    def test_cq_rejects_unsupported_legacy_protocol_values(self):
        """CQ options reject unsupported legacy protocol values.

        Verify invalid option combinations return explicit errors.

        Since: v3.5.0.0
        """

        _test_cq_rejects_unsupported_legacy_protocol_values()

    def test_legacy_mnode_rejection_environment(self):
        """Legacy mnode environment records expected CQ rejection.

        Verify mixed-version expectations only when explicitly configured.

        Since: v3.5.0.0
        """

        _test_legacy_mnode_rejection_environment()

    def test_connector_matrix_requires_explicit_versions(self):
        """Connector matrix requires explicit installed versions.

        Verify the configured connector matrix covers the installed connector.

        Since: v3.5.0.0
        """

        _test_connector_matrix_requires_explicit_versions()

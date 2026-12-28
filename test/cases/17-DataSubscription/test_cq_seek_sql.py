# Copyright (c) 2026 TAOS Data, Inc. <jhtao@taosdata.com>
#
# SPDX-License-Identifier: AGPL-3.0-or-later

import os
import sys
import time

sys.path.append(os.path.dirname(os.path.abspath(__file__)))

from cq_test_util import (  # noqa: E402
    BASE_MS,
    close_consumer,
    create_consumer,
    create_meter_table,
    execute,
    expect_error,
    unique_name,
)


def _test_seek_topic_changes_next_initialization_position():
    db_name = unique_name("cq_seek_sql")
    table_name = "meters"
    create_meter_table(db_name, table_name, [(BASE_MS, 11.0, 220, 0.31)])
    topic = unique_name("cq_seek_sql_topic")
    group_id = unique_name("cq_seek_sql_group")
    execute(
        f"CREATE TOPIC {topic} OPTIONS(type('cq'),start({BASE_MS}),"
        f"end({BASE_MS + 60_000}),interval(10s),delay(0)) AS "
        f"SELECT ts,current FROM {db_name}.{table_name} "
        "WHERE ts >= _cqstart AND ts < _cqend"
    )

    initial = create_consumer(group_id, [topic])
    try:
        assert initial.position(initial.assignment())[0].offset == BASE_MS
    finally:
        close_consumer(initial)

    target = BASE_MS + 20_000
    execute(f"SEEK TOPIC {topic} OFFSET {target}")
    restored = create_consumer(group_id, [topic])
    try:
        assignments = restored.assignment()
        assert restored.position(assignments)[0].offset == target
        assert restored.committed(assignments)[0].offset == target
    finally:
        close_consumer(restored)


def _test_seek_topic_string_time_and_invalid_inputs():
    db_name = unique_name("cq_seek_string")
    table_name = "meters"
    create_meter_table(db_name, table_name, [])
    topic = unique_name("cq_seek_string_topic")
    group_id = unique_name("cq_seek_string_group")
    execute(
        f"CREATE TOPIC {topic} OPTIONS(type('cq'),start({BASE_MS}),"
        f"end({BASE_MS + 60_000}),interval(10s),delay(0)) AS "
        f"SELECT ts,current FROM {db_name}.{table_name} "
        "WHERE ts >= _cqstart AND ts < _cqend"
    )
    consumer = create_consumer(group_id, [topic])
    close_consumer(consumer)

    execute("SET TIMEZONE 'Asia/Shanghai'")
    execute(f"SEEK TOPIC {topic} OFFSET '2022-01-01 00:00:20'")
    restored = create_consumer(group_id, [topic])
    try:
        position = restored.position(restored.assignment())[0].offset
        assert position == 1640966420000
    finally:
        close_consumer(restored)

    for statement in (
        f"SEEK TOPIC {topic} OFFSET 0",
        f"SEEK TOPIC {topic} OFFSET -1",
        f"SEEK TOPIC {topic} OFFSET 1.5",
        f"SEEK TOPIC {topic} OFFSET 'invalid-time'",
        f"SEEK TOPIC {topic} OFFSET 9223372036854775808",
    ):
        expect_error(statement, ("invalid", "overflow", "time"))


def _test_seek_topic_rejects_cq_without_group_and_ordinary_topic_with_group():
    db_name = unique_name("cq_seek_reject")
    table_name = "meters"
    create_meter_table(db_name, table_name, [(BASE_MS, 11.0, 220, 0.31)])
    no_group = unique_name("cq_no_group")
    execute(
        f"CREATE TOPIC {no_group} OPTIONS(type('cq'),start({BASE_MS}),"
        f"end({BASE_MS + 20_000}),interval(10s),delay(0)) AS "
        f"SELECT ts,current FROM {db_name}.{table_name} "
        "WHERE ts >= _cqstart AND ts < _cqend"
    )
    expect_error(f"SEEK TOPIC {no_group} OFFSET {BASE_MS + 10_000}", ("group",))

    ordinary = unique_name("ordinary")
    execute(
        f"CREATE TOPIC {ordinary} AS SELECT ts,current FROM {db_name}.{table_name}"
    )
    ordinary_consumer = create_consumer(unique_name("ordinary_group"), [ordinary])
    time.sleep(0.5)
    try:
        expect_error(
            f"SEEK TOPIC {ordinary} OFFSET {BASE_MS + 10_000}",
            ("not supported", "continuous", "cq"),
        )
    finally:
        close_consumer(ordinary_consumer)


class TestCqSeekSql:
    def test_seek_topic_changes_next_initialization_position(self):
        """Seek topic changes the next initialization position.

        Verify seeking updates the position used by a new consumer.

        Since: v3.5.0.0
        """

        _test_seek_topic_changes_next_initialization_position()

    def test_seek_topic_string_time_and_invalid_inputs(self):
        """Seek topic supports string time and rejects invalid inputs.

        Verify valid string timestamps work and invalid values fail.

        Since: v3.5.0.0
        """

        _test_seek_topic_string_time_and_invalid_inputs()

    def test_seek_topic_rejects_cq_without_group_and_ordinary_topic_with_group(self):
        """Seek topic rejects invalid CQ and ordinary topic combinations.

        Verify CQ without a group and ordinary topics with a group are rejected.

        Since: v3.5.0.0
        """

        _test_seek_topic_rejects_cq_without_group_and_ordinary_topic_with_group()

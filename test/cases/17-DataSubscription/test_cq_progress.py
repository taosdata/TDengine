# Copyright (c) 2026 TAOS Data, Inc. <jhtao@taosdata.com>
#
# SPDX-License-Identifier: AGPL-3.0-or-later

import os
import sys

sys.path.append(os.path.dirname(os.path.abspath(__file__)))

from taos.error import TmqError  # noqa: E402

from cq_test_util import (  # noqa: E402
    BASE_MS,
    close_consumer,
    collect_results,
    create_consumer,
    create_meter_table,
    execute,
    unique_name,
)


def _create_progress_topic(db_name, table_name, topic):
    execute(
        f"CREATE TOPIC {topic} OPTIONS(type('cq'),start({BASE_MS}),"
        f"end({BASE_MS + 30_000}),interval(10s),delay(0)) AS "
        f"SELECT ts,current FROM {db_name}.{table_name} "
        "WHERE ts >= _cqstart AND ts < _cqend"
    )


def _test_result_commit_recovers_same_group_position():
    db_name = unique_name("cq_progress")
    table_name = "meters"
    rows = [
        (BASE_MS, 11.0, 220, 0.31),
        (BASE_MS + 5_000, 12.0, 221, 0.32),
        (BASE_MS + 10_000, 13.0, 222, 0.33),
        (BASE_MS + 15_000, 14.0, 223, 0.34),
    ]
    create_meter_table(db_name, table_name, rows)
    topic = unique_name("cq_progress_topic")
    group_id = unique_name("cq_progress_group")
    _create_progress_topic(db_name, table_name, topic)

    consumer = create_consumer(group_id, [topic])
    try:
        first_result, first_rows = collect_results(consumer, 1)[0]
        assert len(first_rows) == 2
        consumer.commit(first_result)
    finally:
        close_consumer(consumer)

    restored = create_consumer(group_id, [topic])
    try:
        assignments = restored.assignment()
        assert assignments
        assert all(partition.partition == 0 for partition in assignments)
        positions = restored.position(assignments)
        assert any(position.offset == BASE_MS + 10_000 for position in positions)
        committed = restored.committed(assignments)
        assert any(partition.offset == BASE_MS + 10_000 for partition in committed)
    finally:
        close_consumer(restored)


def _test_numeric_seek_and_explicit_commit_are_independent():
    db_name = unique_name("cq_seek_progress")
    table_name = "meters"
    create_meter_table(db_name, table_name, [(BASE_MS, 11.0, 220, 0.31)])
    topic = unique_name("cq_seek_progress_topic")
    group_id = unique_name("cq_seek_progress_group")
    _create_progress_topic(db_name, table_name, topic)

    consumer = create_consumer(group_id, [topic])
    try:
        assignments = consumer.assignment()
        assert len(assignments) == 1
        assignments[0].offset = BASE_MS + 20_000
        consumer.seek(assignments[0])
        assert consumer.position(assignments)[0].offset == BASE_MS + 20_000
        consumer.commit(offsets=assignments)
        assert consumer.committed(assignments)[0].offset == BASE_MS + 20_000
    finally:
        close_consumer(consumer)


def _test_no_progress_commit_is_noop_before_first_window():
    db_name = unique_name("cq_no_progress")
    table_name = "meters"
    create_meter_table(db_name, table_name, [])
    topic = unique_name("cq_no_progress_topic")
    group_id = unique_name("cq_no_progress_group")
    execute(
        f"CREATE TOPIC {topic} OPTIONS(type('cq'),start({BASE_MS + 3_600_000}),"
        f"end({BASE_MS + 3_630_000}),interval(10s),delay(0)) AS "
        f"SELECT ts,current FROM {db_name}.{table_name} "
        "WHERE ts >= _cqstart AND ts < _cqend"
    )
    consumer = create_consumer(group_id, [topic])
    try:
        assignments = consumer.assignment()
        consumer.commit()
        try:
            consumer.committed(assignments)
        except TmqError as err:
            assert "No committed info" in str(err)
        else:
            raise AssertionError("commit without progress unexpectedly stored an offset")
    finally:
        close_consumer(consumer)


class TestCqProgress:
    def test_result_commit_recovers_same_group_position(self):
        """Result commit recovers the same consumer group position.

        Verify committed result positions survive consumer restart.

        Since: v3.5.0.0
        """

        _test_result_commit_recovers_same_group_position()

    def test_numeric_seek_and_explicit_commit_are_independent(self):
        """Numeric seek and explicit commit track independent positions.

        Verify seek and commit updates do not overwrite each other.

        Since: v3.5.0.0
        """

        _test_numeric_seek_and_explicit_commit_are_independent()

    def test_no_progress_commit_is_noop_before_first_window(self):
        """Committing before the first window is a no-op.

        Verify early commit does not advance CQ consumer progress.

        Since: v3.5.0.0
        """

        _test_no_progress_commit_is_noop_before_first_window()

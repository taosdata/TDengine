# Copyright (c) 2026 TAOS Data, Inc. <jhtao@taosdata.com>
#
# SPDX-License-Identifier: AGPL-3.0-or-later

import os
import sys
import time

import pytest
from taos.tmq import Consumer

sys.path.append(os.path.dirname(os.path.abspath(__file__)))

from cq_test_util import (  # noqa: E402
    BASE_MS,
    close_consumer,
    collect_results,
    consumer_config,
    create_consumer,
    create_meter_table,
    execute,
    expect_error,
    query,
    unique_name,
    wait_for_row,
)


def _create_lifecycle_topic(db_name, table_name, topic):
    execute(
        f"CREATE TOPIC {topic} OPTIONS(type('cq'),start({BASE_MS}),"
        f"end({BASE_MS + 20_000}),interval(10s),delay(0)) AS "
        f"SELECT ts,current FROM {db_name}.{table_name} "
        "WHERE ts >= _cqstart AND ts < _cqend"
    )


def _test_show_consumers_subscriptions_with_cq_topic():
    db_name = unique_name("cq_lifecycle_show")
    table_name = "meters"
    create_meter_table(
        db_name,
        table_name,
        [(BASE_MS, 11.0, 220, 0.31), (BASE_MS + 5_000, 12.0, 221, 0.32)],
    )
    cq_topic = unique_name("cq_lifecycle")
    group_id = unique_name("cq_lifecycle_group")
    _create_lifecycle_topic(db_name, table_name, cq_topic)

    consumer = create_consumer(group_id, [cq_topic], auto_commit=False)
    try:
        result, rows = collect_results(consumer, 1)[0]
        assert len(rows) == 2
        consumer.commit(result)
        time.sleep(2)

        consumer_row = wait_for_row(
            "SHOW CONSUMERS",
            lambda row: row and str(row[1]) == group_id and cq_topic in str(row[6]),
        )
        assert cq_topic in str(consumer_row[6])

        subscription_row = wait_for_row(
            "SHOW SUBSCRIPTIONS",
            lambda row: row and str(row[0]).endswith(cq_topic) and str(row[1]) == group_id,
        )
        assert int(subscription_row[2]) == 0
        assert str(subscription_row[6]).startswith("cq:")
        assert str(subscription_row[6]).endswith("(ms)")
        assert int(subscription_row[7]) == 2
    finally:
        close_consumer(consumer)


def _test_mixed_subscription_is_rejected():
    db_name = unique_name("cq_lifecycle_mixed")
    table_name = "meters"
    create_meter_table(db_name, table_name, [(BASE_MS, 11.0, 220, 0.31)])
    cq_topic = unique_name("cq_lifecycle_mixed")
    ordinary_topic = unique_name("ordinary_lifecycle_mixed")
    group_id = unique_name("cq_lifecycle_mixed_group")
    _create_lifecycle_topic(db_name, table_name, cq_topic)
    execute(f"CREATE TOPIC {ordinary_topic} AS SELECT ts,current FROM {db_name}.{table_name}")

    consumer = Consumer(consumer_config(group_id))
    try:
        with pytest.raises(Exception) as captured:
            consumer.subscribe([cq_topic, ordinary_topic])
        message = str(captured.value).lower()
        assert "mixed" in message or "ordinary" in message, (
            f"unexpected mixed subscription error: {captured.value}"
        )
    finally:
        consumer.close()


def _test_drop_topic_active_rejected_then_unsubscribe_drop_and_recreate():
    db_name = unique_name("cq_lifecycle_drop")
    table_name = "meters"
    create_meter_table(db_name, table_name, [(BASE_MS, 11.0, 220, 0.31)])
    topic = unique_name("cq_lifecycle_drop_topic")
    group_id = unique_name("cq_lifecycle_drop_group")
    _create_lifecycle_topic(db_name, table_name, topic)

    consumer = create_consumer(group_id, [topic])
    time.sleep(0.5)
    expect_error(f"DROP TOPIC {topic}", ("subscribed", "consumer", "topic"))
    close_consumer(consumer)
    execute(f"DROP TOPIC {topic}")
    _create_lifecycle_topic(db_name, table_name, topic)

    query("SHOW TOPICS")
    recreated = create_consumer(unique_name("cq_lifecycle_recreated_group"), [topic])
    try:
        assignments = recreated.assignment()
        assert assignments and all(partition.partition == 0 for partition in assignments)
    finally:
        close_consumer(recreated)


def _test_drop_consumer_group_removes_saved_progress():
    db_name = unique_name("cq_drop_group")
    table_name = "meters"
    create_meter_table(db_name, table_name, [(BASE_MS, 11.0, 220, 0.31)])
    topic = unique_name("cq_drop_group_topic")
    group_id = unique_name("cq_drop_group_id")
    _create_lifecycle_topic(db_name, table_name, topic)

    consumer = create_consumer(group_id, [topic])
    try:
        result, _ = collect_results(consumer, 1)[0]
        consumer.commit(result)
    finally:
        close_consumer(consumer)

    execute(f"DROP CONSUMER GROUP {group_id} ON {topic}")
    rebuilt = create_consumer(group_id, [topic])
    try:
        position = rebuilt.position(rebuilt.assignment())[0].offset
        assert position == BASE_MS
    finally:
        close_consumer(rebuilt)


class TestCqLifecycle:
    def test_show_consumers_subscriptions_with_cq_topic(self):
        """Show consumers and subscriptions for CQ topics.

        Verify CQ topic metadata is visible through management commands.

        Since: v3.5.0.0
        """

        _test_show_consumers_subscriptions_with_cq_topic()

    def test_mixed_subscription_is_rejected(self):
        """Mixed CQ and ordinary topic subscription is rejected.

        Verify a consumer cannot subscribe to both topic modes together.

        Since: v3.5.0.0
        """

        _test_mixed_subscription_is_rejected()

    def test_drop_topic_active_rejected_then_unsubscribe_drop_and_recreate(self):
        """Dropping an active CQ topic requires unsubscribing first.

        Verify drop rejection, unsubscribe cleanup, and topic recreation.

        Since: v3.5.0.0
        """

        _test_drop_topic_active_rejected_then_unsubscribe_drop_and_recreate()

    def test_drop_consumer_group_removes_saved_progress(self):
        """Dropping a consumer group removes saved progress.

        Verify a recreated consumer group starts from the initial position.

        Since: v3.5.0.0
        """

        _test_drop_consumer_group_removes_saved_progress()

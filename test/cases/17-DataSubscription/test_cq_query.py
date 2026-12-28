# Copyright (c) 2026 TAOS Data, Inc. <jhtao@taosdata.com>
#
# SPDX-License-Identifier: AGPL-3.0-or-later

import os
import sys

sys.path.append(os.path.dirname(os.path.abspath(__file__)))

from cq_test_util import (  # noqa: E402
    BASE_MS,
    INTERVAL_MS,
    close_consumer,
    collect_results,
    collect_rows,
    create_consumer,
    create_cq_topic,
    create_meter_table,
    execute,
    expect_error,
    timestamp_ms,
    unique_name,
)


def setup_function():
    pass


def _test_window_query_business_filter_and_outer_limit():
    db_name = unique_name("cq_query")
    table_name = "meters"
    rows = [
        (BASE_MS, 5.0, 219, 0.31),
        (BASE_MS + 1_000, 11.0, 220, 0.32),
        (BASE_MS + 5_000, 12.0, 221, 0.33),
        (BASE_MS + 10_000, 13.0, 222, 0.34),
        (BASE_MS + 15_000, 14.0, 223, 0.35),
        (BASE_MS + 20_000, 15.0, 224, 0.36),
        (BASE_MS + 25_000, 16.0, 225, 0.37),
    ]
    create_meter_table(db_name, table_name, rows)

    detail_topic = unique_name("cq_detail")
    create_cq_topic(detail_topic, db_name, table_name)
    detail_consumer = create_consumer(unique_name("cq_detail_group"), [detail_topic])
    try:
        results = collect_results(detail_consumer, 3)
        assert [len(rows) for _, rows in results] == [3, 2, 2]
        assert timestamp_ms(results[0][1][0][0]) == BASE_MS
        assert timestamp_ms(results[2][1][-1][0]) == BASE_MS + 25_000
    finally:
        close_consumer(detail_consumer)

    filtered_topic = unique_name("cq_filtered")
    execute(
        f"CREATE TOPIC {filtered_topic} OPTIONS(type('cq'),start({BASE_MS}),"
        f"end({BASE_MS + 20_000}),interval(10s),delay(0)) AS "
        f"SELECT count(*) AS cnt FROM {db_name}.{table_name} "
        "WHERE current > 10 AND ts >= _cqstart AND ts < _cqend"
    )
    filtered_consumer = create_consumer(unique_name("cq_filtered_group"), [filtered_topic])
    try:
        results = collect_results(filtered_consumer, 2)
        assert [int(result_rows[0][0]) for _, result_rows in results] == [2, 2]
    finally:
        close_consumer(filtered_consumer)

    limit_topic = unique_name("cq_limit")
    execute(
        f"CREATE TOPIC {limit_topic} OPTIONS(type('cq'),start({BASE_MS}),"
        f"end({BASE_MS + 20_000}),interval(10s),delay(0)) AS "
        f"SELECT ts,current FROM {db_name}.{table_name} "
        "WHERE ts >= _cqstart AND ts < _cqend ORDER BY ts LIMIT 1"
    )
    limit_consumer = create_consumer(unique_name("cq_limit_group"), [limit_topic])
    try:
        results = collect_results(limit_consumer, 2)
        assert [len(result_rows) for _, result_rows in results] == [1, 1]
        assert [timestamp_ms(result_rows[0][0]) for _, result_rows in results] == [
            BASE_MS,
            BASE_MS + 10_000,
        ]
    finally:
        close_consumer(limit_consumer)


def _test_count_query_is_not_rewritten_to_window_count():
    db_name = unique_name("cq_count")
    table_name = "meters"
    rows = [
        (BASE_MS + offset, float(index), 220, 0.31)
        for index, offset in enumerate((0, 1_000, 5_000, 10_000, 15_000, 20_000, 25_000))
    ]
    create_meter_table(db_name, table_name, rows)
    topic = unique_name("cq_count_topic")
    execute(
        f"CREATE TOPIC {topic} OPTIONS(type('cq'),start({BASE_MS}),"
        f"end({BASE_MS + 20_000}),interval(10s),delay(0)) AS "
        f"SELECT count(*) FROM {db_name}.{table_name}"
    )

    consumer = create_consumer(unique_name("cq_count_group"), [topic])
    try:
        results = collect_results(consumer, 2)
        assert [int(result_rows[0][0]) for _, result_rows in results] == [7, 7]
    finally:
        close_consumer(consumer)


def _test_required_delay_and_invalid_time_options():
    db_name = unique_name("cq_options")
    create_meter_table(db_name, "meters")
    expect_error(
        f"CREATE TOPIC {unique_name('cq_missing_delay')} OPTIONS(type('cq'),"
        f"start({BASE_MS}),interval(10s)) AS SELECT count(*) FROM {db_name}.meters",
        ("delay", "option"),
    )
    expect_error(
        f"CREATE TOPIC {unique_name('cq_equal_end')} OPTIONS(type('cq'),"
        f"start({BASE_MS}),end({BASE_MS}),interval(10s),delay(0)) AS "
        f"SELECT count(*) FROM {db_name}.meters",
        ("end", "start", "invalid"),
    )
    expect_error(
        f"CREATE TOPIC {unique_name('cq_negative_delay')} OPTIONS(type('cq'),"
        f"start({BASE_MS}),interval(10s),delay(-1)) AS SELECT count(*) FROM {db_name}.meters",
        ("delay", "invalid", "syntax"),
    )


def _test_multi_vgroup_query_uses_exchange():
    db_name = unique_name("cq_multi_vg")
    execute(f"CREATE DATABASE IF NOT EXISTS {db_name} PRECISION 'ms' KEEP 3650 VGROUPS 2")
    execute(
        f"CREATE STABLE IF NOT EXISTS {db_name}.meters"
        "(ts TIMESTAMP, current FLOAT) TAGS (site INT)"
    )
    for index in range(16):
        execute(
            f"CREATE TABLE IF NOT EXISTS {db_name}.m{index} "
            f"USING {db_name}.meters TAGS ({index})"
        )
        execute(
            f"INSERT INTO {db_name}.m{index} VALUES "
            f"({BASE_MS + index * 100}, {float(index)})"
        )

    topic = unique_name("cq_multi_vg_topic")
    execute(
        f"CREATE TOPIC {topic} OPTIONS(type('cq'),start({BASE_MS}),"
        f"end({BASE_MS + 10_000}),interval(10s),delay(0)) AS "
        f"SELECT ts,current FROM {db_name}.meters "
        "WHERE ts >= _cqstart AND ts < _cqend"
    )
    consumer = create_consumer(unique_name("cq_multi_vg_group"), [topic])
    try:
        rows = collect_rows(consumer, 16)
        assert {int(row[1]) for row in rows} == set(range(16))
    finally:
        close_consumer(consumer)


class TestCqQuery:
    def test_window_query_business_filter_and_outer_limit(self):
        """CQ window query preserves business filters and outer limits.

        Verify modified query behavior returns the expected rows.

        Since: v3.5.0.0
        """

        _test_window_query_business_filter_and_outer_limit()

    def test_count_query_is_not_rewritten_to_window_count(self):
        """CQ does not rewrite count queries to window count.

        Verify the generated query keeps count semantics.

        Since: v3.5.0.0
        """

        _test_count_query_is_not_rewritten_to_window_count()

    def test_required_delay_and_invalid_time_options(self):
        """CQ requires delay and validates time options.

        Verify required delay and invalid time options report errors.

        Since: v3.5.0.0
        """

        _test_required_delay_and_invalid_time_options()

    def test_multi_vgroup_query_uses_exchange(self):
        """Multi-vgroup CQ query uses exchange execution.

        Verify rows from all vgroups are returned correctly.

        Since: v3.5.0.0
        """

        _test_multi_vgroup_query_uses_exchange()

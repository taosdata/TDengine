# Copyright (c) 2026 TAOS Data, Inc. <jhtao@taosdata.com>
#
# SPDX-License-Identifier: AGPL-3.0-or-later

import time
import uuid

from taos.tmq import Consumer

from new_test_framework.utils import tdLog, tdSql


INTERVAL_MS = 10_000
BASE_MS = ((int(time.time() * 1000) // INTERVAL_MS) - 2) * INTERVAL_MS


def unique_name(prefix):
    return f"{prefix}_{uuid.uuid4().hex[:8]}"


def timestamp_ms(value):
    if hasattr(value, "timestamp"):
        return int(value.timestamp() * 1000)
    return int(value)


def execute(statement):
    tdLog.info("CQ SQL: %s", statement)
    tdSql.execute(statement)


def query(statement):
    tdLog.info("CQ SQL: %s", statement)
    tdSql.query(statement)
    return tdSql.queryResult


def expect_error(statement, fragments=None):
    try:
        tdSql.execute(statement)
    except Exception as err:
        message = str(err).lower()
        if fragments:
            assert any(fragment.lower() in message for fragment in fragments), message
        return str(err)
    raise AssertionError(f"statement unexpectedly succeeded: {statement}")


def create_meter_table(db_name, table_name, rows=None):
    execute(f"CREATE DATABASE IF NOT EXISTS {db_name} PRECISION 'ms' KEEP 3650")
    execute(f"CREATE TABLE IF NOT EXISTS {db_name}.{table_name}(ts TIMESTAMP, current FLOAT, voltage INT, phase FLOAT)")
    rows = rows or []
    if rows:
        values = ",".join(
            f"({timestamp},{current},{voltage},{phase})"
            for timestamp, current, voltage, phase in rows
        )
        execute(f"INSERT INTO {db_name}.{table_name} VALUES {values}")


def create_cq_topic(topic, db_name, table_name, select_list="ts,current,voltage,phase", where_sql=None,
                    base_ms=None, end_ms=None, interval="10s", delay=0):
    base_ms = BASE_MS if base_ms is None else base_ms
    where_sql = where_sql or "ts >= _cqstart AND ts < _cqend"
    options = f"type('cq'),start({base_ms}),interval({interval}),delay({delay})"
    actual_end = base_ms + 30_000 if end_ms is None else end_ms
    options += f",end({actual_end})"
    execute(
        f"CREATE TOPIC {topic} OPTIONS({options}) AS "
        f"SELECT {select_list} FROM {db_name}.{table_name} WHERE {where_sql}"
    )
    return base_ms, actual_end


def consumer_config(group_id, auto_commit=False):
    return {
        "group.id": group_id,
        "client.id": f"client_{group_id}",
        "td.connect.ip": "localhost",
        "td.connect.port": "6030",
        "td.connect.user": "root",
        "td.connect.pass": "taosdata",
        "enable.auto.commit": "true" if auto_commit else "false",
        "auto.offset.reset": "earliest",
        "session.timeout.ms": "6000",
        "max.poll.interval.ms": "60000",
        "heartbeat.interval.ms": "1000",
    }


def create_consumer(group_id, topics, auto_commit=False):
    consumer = Consumer(consumer_config(group_id, auto_commit))
    consumer.subscribe(topics)
    return consumer


def close_consumer(consumer):
    try:
        consumer.unsubscribe()
    finally:
        consumer.close()


def collect_results(consumer, expected, timeout_s=20):
    results = []
    deadline = time.monotonic() + timeout_s
    while time.monotonic() < deadline and len(results) < expected:
        result = consumer.poll(1)
        if not result:
            continue
        error = result.error()
        if error is not None:
            raise error
        rows = []
        for block in result.value():
            rows.extend(block.fetchall())
        tdLog.info("CQ result rows: %s", rows)
        results.append((result, rows))
    assert len(results) == expected, f"expected {expected} results, got {len(results)}"
    return results


def collect_rows(consumer, expected, timeout_s=20):
    rows = []
    deadline = time.monotonic() + timeout_s
    while time.monotonic() < deadline and len(rows) < expected:
        result = consumer.poll(1)
        if not result:
            continue
        error = result.error()
        if error is not None:
            raise error
        for block in result.value():
            rows.extend(block.fetchall())
        tdLog.info("CQ result rows: %s", rows)
    assert len(rows) == expected, f"expected {expected} rows, got {len(rows)}"
    return rows


def current_position(consumer):
    assignments = consumer.assignment()
    positions = consumer.position(assignments)
    return assignments, positions


def wait_for_row(statement, predicate, timeout_s=10):
    deadline = time.monotonic() + timeout_s
    while time.monotonic() < deadline:
        rows = query(statement)
        for row in rows or []:
            if predicate(row):
                return row
        time.sleep(0.2)
    raise AssertionError(f"expected SHOW row not found: {statement}")


def drop_topic(topic, force=True):
    suffix = " FORCE" if force else ""
    execute(f"DROP TOPIC IF EXISTS {topic}{suffix}")

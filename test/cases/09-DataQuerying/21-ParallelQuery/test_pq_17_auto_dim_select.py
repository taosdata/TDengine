# Copyright (c) 2019 TAOS Data, Inc. <jhtao@taosdata.com>
#
# SPDX-License-Identifier: AGPL-3.0-or-later
#
# This program is free software: you can redistribute it and/or modify
# it under the terms of the GNU Affero General Public License, version 3
# or later ("AGPL-3.0-or-later").
#
# You should have received a copy of the GNU Affero General Public License
# along with this program.  If not, see <https://www.gnu.org/licenses/>.

"""Automatic parallel-dimension selection and the explicit physical FILE_SET hint.

Auto no longer fills the shard count up to maxExecutors.  Inside the query
range preprocess decides, and for a single ordinary table DURATION is sized by
that table's blocks:

    each duration with >= 100 blocks            one shard
    shorter durations                           merged in time order until >= 100
    more shards than the requested maximum      merged evenly by block count
    fewer than 100 blocks in the whole range    try BLOCK
    a single resulting shard                    serial

When the duration block rule has too little work (or the range holds only one
duration window), a table with more than 16 blocks falls back to BLOCK: one
shard per 16 blocks (floor, capped by the requested maximum), and at most 16
blocks stays serial.

A supertable prefers TABLE.  When DURATION is considered for a supertable it
does not read block counts: the duration windows are split evenly, at least one
duration per shard, and a single duration stays serial.

TIME remains the fallback for intervals when DURATION is unusable (no
window-aligned duration split or too little work).  FILE_SET is an explicit
hint only: its shards are the physical file ranges (data + STT) of the scanned
table, which the user guarantees do not overlap.

Every scenario owns its database (one vnode) and uses MAXROWS 200, so a window
with N rows holds N/200 blocks:

    DURATION-BLOCKS   20 one-hour windows x 2000 rows = 200 blocks -> 2 shards
    DURATION-CAP      40 windows x 2000 rows = 400 blocks -> 4 groups, capped
    DURATION-SMALL     8 windows x 2000 rows =  80 blocks -> BLOCK 5 shards
    DURATION-ONE      one window x 30000 rows = 150 blocks -> BLOCK 8 shards
    DURATION-SER      one window, 50 rows -> serial
    INTERVAL          eight 200-row windows; DURATION has too few blocks, TIME
                      carries the interval (>= 500 complete windows per shard)
    TIMELINE          MAVG interval; neither the scan nor the window can split
    SERIAL-FILES      one window with several physical files; FILE_SET is not auto
    SUPER             8 children in one vnode, data in d0 only: the tag filter
                      leaves one runtime input, so the server replaces the
                      TABLE candidate with an even duration split
    SUPER-ONE         one duration -> serial even with many requested shards
    FILE_SET-HINT     eight ordered one-hour windows, one flush each; the hint
                      receives one time range per physical file (data/STT)

This file's data sets are always written in timestamp order: the expected
shard counts are a function of the physical block layout (MAXROWS 200), so an
out-of-order write could change the block count through STT files and make the
assertions depend on the write mode.  The shared data-set files
(test_pq_01/02/03/05/06/11) run in both modes and check query results; this
file owns the deterministic block-rule scenarios.  The FILE_SET database also
stays ordered because its hint relies on the user's file non-overlap guarantee.
"""

import time

import parallel_query_common as pq
from new_test_framework.utils import tdLog, tdSql

BASE = pq.BASE_TS
HOUR = 3600 * 1000
MAX_PARA = 8
DB_OPTS = "PRECISION 'ms' VGROUPS 1 DURATION 1h MINROWS 10 MAXROWS 200"

GROUP_DB = "pq_ad_group"
CAP_DB = "pq_ad_cap"
SMALL_DB = "pq_ad_small"
ONE_DB = "pq_ad_one"
SER_DB = "pq_ad_ser"
TIME_DB = "pq_ad_time"
FILE_DB = "pq_ad_file"
FILE_AUTO_DB = "pq_ad_file_auto"
SUPER_DB = "pq_ad_super"
SUPER_ONE_DB = "pq_ad_super_one"


def _range(db, hours=1):
    return BASE, BASE + hours * HOUR


def _count_sql(db, hours=1, extra=""):
    begin, end = _range(db, hours)
    where = f"ts >= {begin} AND ts < {end}"
    if extra:
        where = f"{extra} AND {where}"
    return f"SELECT COUNT(*), SUM(v) FROM {db}.t WHERE {where}"


GROUP_SQL = _count_sql(GROUP_DB, 20)
CAP_SQL = _count_sql(CAP_DB, 40)
SMALL_SQL = _count_sql(SMALL_DB, 8)
ONE_SQL = _count_sql(ONE_DB)
SER_SQL = _count_sql(SER_DB)
TIME_BEGIN, TIME_END = BASE, BASE + 240 * HOUR
INTERVAL_SQL = (f"SELECT _wstart, COUNT(*) FROM {TIME_DB}.t "
                f"WHERE ts >= {TIME_BEGIN} AND ts < {TIME_END} "
                "INTERVAL(7m) SLIDING(7m)")
TIMELINE_SQL = (f"SELECT _wstart, MAVG(v, 3) FROM {TIME_DB}.t "
                f"WHERE ts >= {TIME_BEGIN} AND ts < {TIME_END} "
                "INTERVAL(7m) SLIDING(7m)")
FILE_BEGIN, FILE_END = BASE, BASE + 8 * HOUR
FILE_SQL = f"SELECT COUNT(*), SUM(v) FROM {FILE_DB}.t WHERE ts >= {FILE_BEGIN} AND ts < {FILE_END}"
FILE_AUTO_BEGIN, FILE_AUTO_END = BASE, BASE + HOUR
FILE_AUTO_SQL = (f"SELECT COUNT(*), SUM(v) FROM {FILE_AUTO_DB}.t "
                 f"WHERE ts >= {FILE_AUTO_BEGIN} AND ts < {FILE_AUTO_END}")
# The FILE_SET hint splits at physical file starts; the user guarantees the file
# key ranges do not overlap (the FILE_SET database is written in timestamp order).
FILE_HINT_SQL = pq.make_hint(FILE_SQL, "scan(all, 4, file_set, range)", dim="file_set", method="range", n=4)
SUPER_BEGIN, SUPER_END = BASE, BASE + 8 * HOUR
SUPER_SQL = (f"SELECT COUNT(*), SUM(v) FROM {SUPER_DB}.st "
             f"WHERE ts >= {SUPER_BEGIN} AND ts < {SUPER_END}")
SUPER_TAG_SQL = (f"SELECT COUNT(*), SUM(v) FROM {SUPER_DB}.st "
                 f"WHERE g = 0 AND ts >= {SUPER_BEGIN} AND ts < {SUPER_END}")
SUPER_HINT_8 = pq.make_hint(SUPER_SQL, "aggregate(all, 8, duration, range)", dim="duration", n=8)
SUPER_HINT_16 = pq.make_hint(SUPER_SQL, "aggregate(all, 16, duration, range)", dim="duration", n=16)
SUPER_ONE_SQL = (f"SELECT COUNT(*), SUM(v) FROM {SUPER_ONE_DB}.st "
                 f"WHERE ts >= {BASE} AND ts < {BASE + HOUR}")
# No time predicate: the file-set extent is only the approximate range for the
# capacity decision; the first/last shards must still cover the whole scan axis
# (INT64_MIN..INT64_MAX), so rows outside every file stay in their shard.
GROUP_UNBOUNDED_SQL = f"SELECT COUNT(*), SUM(v) FROM {GROUP_DB}.t"
SUPER_TAG_UNBOUNDED_SQL = f"SELECT COUNT(*), SUM(v) FROM {SUPER_DB}.st WHERE g = 0"
SUPER_ONE_HINT = pq.make_hint(SUPER_ONE_SQL, "aggregate(all, 8, duration, range)", dim="duration", n=8)
GROUP_HINT = pq.make_hint(GROUP_SQL, "aggregate(all, 8, duration, range)", dim="duration", n=8)
CAP_HINT_2 = pq.make_hint(CAP_SQL, "aggregate(all, 2, duration, range)", dim="duration", n=2)


def _create(db, stable=False):
    tdSql.execute(f"DROP DATABASE IF EXISTS {db}")
    tdSql.execute(f"CREATE DATABASE {db} {DB_OPTS}")
    if stable:
        tdSql.execute(f"CREATE STABLE {db}.st (ts TIMESTAMP, v INT) TAGS (g INT)")
    else:
        tdSql.execute(f"CREATE TABLE {db}.t (ts TIMESTAMP, v INT)")


def _insert(db, table, rows, batch=1000, ordered=False):
    rows = list(rows)
    if not ordered:
        rows = pq.maybe_shuffle(rows)
    for start in range(0, len(rows), batch):
        values = ",".join(f"({ts},{v})" for ts, v in rows[start:start + batch])
        tdSql.execute(f"INSERT INTO {db}.{table} VALUES {values}")


def _hour_rows(hours, rows_per_hour):
    return [(BASE + h * HOUR + i * 10, i)
            for h in range(hours) for i in range(rows_per_hour)]


def _flush(db):
    tdSql.execute(f"FLUSH DATABASE {db}")


def _flush_and_wait(db, sql, label):
    _flush(db)
    pq.wait_files_visible(sql, label)


def _flush_single_file(db):
    # One duration window means one physical file: the FILE_SET visibility probe
    # needs two file units and can never turn positive.  Give the asynchronous
    # flush time to commit instead.
    _flush(db)
    time.sleep(2)


def _prepare():
    _create(GROUP_DB)
    _insert(GROUP_DB, "t", _hour_rows(20, 2000), ordered=True)
    _flush_and_wait(GROUP_DB, GROUP_SQL, GROUP_DB)

    _create(CAP_DB)
    _insert(CAP_DB, "t", _hour_rows(40, 2000), ordered=True)
    _flush_and_wait(CAP_DB, CAP_SQL, CAP_DB)

    _create(SMALL_DB)
    _insert(SMALL_DB, "t", _hour_rows(8, 2000), ordered=True)
    _flush_and_wait(SMALL_DB, SMALL_SQL, SMALL_DB)

    _create(ONE_DB)
    _insert(ONE_DB, "t", [(BASE + i * 10, i) for i in range(30000)], ordered=True)
    _flush_single_file(ONE_DB)

    _create(SER_DB)
    _insert(SER_DB, "t", [(BASE + i * 10, i) for i in range(50)], ordered=True)
    _flush_single_file(SER_DB)

    _create(TIME_DB)
    _insert(TIME_DB, "t", _hour_rows(8, 200), ordered=True)
    _flush_and_wait(TIME_DB, _count_sql(TIME_DB, 8), TIME_DB)

    _create(FILE_DB)
    # Eight hourly windows, one flush each: every file set owns at least one
    # physical file, so the explicit FILE_SET hint has real file units.  This data
    # set stays timestamp-ordered in every write mode.
    for hour in range(8):
        _insert(FILE_DB, "t", [(BASE + hour * HOUR + i * 10, i) for i in range(200)], ordered=True)
        _flush(FILE_DB)
    pq.wait_files_visible(FILE_SQL, FILE_DB)

    _create(FILE_AUTO_DB)
    # Several flushes into one duration window: several physical files but a
    # single duration window, so auto has no block-sized duration split and
    # stays serial.
    for batch in range(3):
        _insert(FILE_AUTO_DB, "t", [(BASE + batch * 200 * 10 + i * 10, i) for i in range(200)], ordered=True)
        _flush(FILE_AUTO_DB)
    time.sleep(2)

    # A supertable with 8 children in one vnode.  Only d0 holds data: the tag
    # filter reduces the runtime table list to one input, so the server turns
    # the TABLE candidate into an even duration split over d0's 8 windows.
    _create(SUPER_DB, stable=True)
    for child in range(8):
        tdSql.execute(f"CREATE TABLE {SUPER_DB}.d{child} USING {SUPER_DB}.st TAGS ({child})")
    _insert(SUPER_DB, "d0", _hour_rows(8, 2000), ordered=True)
    _flush(SUPER_DB)
    pq.wait_files_visible(
        f"SELECT COUNT(*), SUM(v) FROM {SUPER_DB}.st WHERE tbname = 'd0' "
        f"AND ts >= {SUPER_BEGIN} AND ts < {SUPER_END}", SUPER_DB)

    _create(SUPER_ONE_DB, stable=True)
    tdSql.execute(f"CREATE TABLE {SUPER_ONE_DB}.d0 USING {SUPER_ONE_DB}.st TAGS (0)")
    tdSql.execute(f"INSERT INTO {SUPER_ONE_DB}.d0 VALUES ({BASE},1),({BASE + 10},2)")
    _flush_single_file(SUPER_ONE_DB)


def _set_max_para(value):
    pq.alter_local("queryParaMaxTaskCount", str(value))


def _auto_plan(sql):
    pq.alter_local("queryParaAutoEnable", "1")
    try:
        return pq.explain_verbose(sql)
    finally:
        pq.alter_local("queryParaAutoEnable", "0")


def _auto_rows(sql):
    pq.alter_local("queryParaAutoEnable", "1")
    try:
        return pq.fetch(sql)
    finally:
        pq.alter_local("queryParaAutoEnable", "0")


def _max_executors(plan):
    values = [int(v) for v in pq._PARALLEL_EXEC_RE.findall(plan)]
    return max(values) if values else 0


class TestPq17AutoDimSelect:
    @classmethod
    def setup_class(cls):
        pq.ensure_tmp()
        cls.saved_auto = pq.first_variable_value("queryParaAutoEnable")
        cls.saved_max = pq.first_variable_value("queryParaMaxTaskCount")
        pq.alter_local("queryParaAutoEnable", "0")
        _set_max_para(MAX_PARA)
        _prepare()

    @classmethod
    def teardown_class(cls):
        pq.alter_local("queryParaAutoEnable", cls.saved_auto)
        pq.alter_local("queryParaMaxTaskCount", cls.saved_max)

    def _check_auto(self, label, sql, expected_dim, expect_parallel, expect_executors=None):
        serial = pq.fetch(sql)
        auto = _auto_rows(sql)
        pq.assert_results_equal(label, serial, auto, False, sql=sql)

        plan = _auto_plan(sql)
        real = pq.executor_inputs(plan)
        parallel, reason = pq.parallel_evidence(plan)
        actual_executors = _max_executors(plan)
        if expect_parallel:
            assert parallel, f"{label}: no runtime parallel evidence ({reason})"
            assert expected_dim in real, (
                f"{label}: expected {expected_dim} shards, inputs={real}; parallel evidence: {reason}")
            if expect_executors is not None:
                assert actual_executors == expect_executors, (
                    f"{label}: expected {expect_executors} executors, got {actual_executors} ({reason})")
        else:
            assert not parallel, f"{label}: unexpectedly parallel ({reason})"
            assert not real, f"{label}: unexpected real shards {real}"
        tdLog.info("AUTO-DIM %s inputs=%s executors=%d parallel=%s (%s)",
                   label, real, actual_executors, parallel, reason)
        pq.assert_plan_golden(label, plan, sql=sql)

    def _check_hint(self, label, sql, hint_sql, expected_dim, expect_executors):
        serial = pq.fetch(sql)
        hinted = pq.fetch(hint_sql)
        pq.assert_results_equal(label, serial, hinted, False, sql=hint_sql)

        plan = pq.explain_verbose(hint_sql)
        real = pq.executor_inputs(plan)
        parallel, reason = pq.parallel_evidence(plan)
        if expect_executors > 1:
            assert parallel, f"{label}: no runtime parallel evidence ({reason})"
            assert expected_dim in real, f"{label}: expected {expected_dim} shards, inputs={real}"
            actual = _max_executors(plan)
            assert actual == expect_executors, (
                f"{label}: expected {expect_executors} executors, got {actual} ({reason})")
        else:
            assert not parallel, f"{label}: unexpectedly parallel ({reason})"
            assert not real, f"{label}: unexpected real shards {real}"
        tdLog.info("AUTO-DIM hint %s inputs=%s parallel=%s (%s)", label, real, parallel, reason)
        pq.assert_plan_golden(label, plan, sql=hint_sql)

    def test_duration_blocks(self):
        """Verify DURATION selection is sized by the block count.

        Check that a single ordinary table selects DURATION from its own block
        count rather than from maxExecutors.

        Since: v3.5.0.0
        """
        failures = []
        cases = [
            # (label, sql, input dimension, parallel, executors)
            ("AUTO-DIM-DURATION-BLOCKS", GROUP_SQL, "duration", True, 2),
            ("AUTO-DIM-DURATION-CAP-8", CAP_SQL, "duration", True, 4),
            ("AUTO-DIM-DURATION-SMALL", SMALL_SQL, "block_range", True, 5),
            ("AUTO-DIM-DURATION-ONE", ONE_SQL, "block_range", True, 8),
            ("AUTO-DIM-DURATION-SER", SER_SQL, "", False, 0),
            ("AUTO-DIM-INTERVAL-TIME", INTERVAL_SQL, "time", True, 8),
            ("AUTO-DIM-TIMELINE-SERIAL", TIMELINE_SQL, "", False, 0),
            ("AUTO-DIM-SERIAL-FILES", FILE_AUTO_SQL, "", False, 0),
            ("AUTO-DIM-DURATION-UNBOUNDED", GROUP_UNBOUNDED_SQL, "duration", True, 2),
            ("AUTO-DIM-SUPER-UNBOUNDED", SUPER_TAG_UNBOUNDED_SQL, "duration", True, 8),
            ("AUTO-DIM-SUPER-SINGLE-INPUT", SUPER_TAG_SQL, "duration", True, 8),
            ("AUTO-DIM-SUPER-TABLE", SUPER_SQL, "table", True, 8),
            ("AUTO-DIM-SUPER-ONE", SUPER_ONE_SQL, "", False, 0),
        ]
        for label, sql, expected_dim, expect_parallel, expect_executors in cases:
            try:
                self._check_auto(label, sql, expected_dim, expect_parallel, expect_executors)
            except Exception as exc:
                failures.append(f"{label}: {exc}")

        # The cap merge: 4 block groups, requested maximum 2 -> two shards with
        # balanced block sums.
        try:
            _set_max_para(2)
            self._check_auto("AUTO-DIM-DURATION-CAP-2", CAP_SQL, "duration", True, 2)
        except Exception as exc:
            failures.append(f"AUTO-DIM-DURATION-CAP-2: {exc}")
        finally:
            _set_max_para(MAX_PARA)

        if failures:
            raise AssertionError(
                f"auto block dimension matrix: {len(failures)}/{len(cases) + 1} "
                f"statements failed:\n" + "\n".join(failures))

    def test_duration_hint(self):
        """Verify an explicit DURATION hint.

        Check that the hinted duration splits the scan into the requested time
        windows.

        Since: v3.5.0.0
        """
        failures = []
        cases = [
            # Hinted DURATION obeys the same block rule; supertables split evenly.
            ("AUTO-DIM-HINT-GROUP", GROUP_SQL, GROUP_HINT, "duration", 2),
            ("AUTO-DIM-HINT-CAP-MERGE", CAP_SQL, CAP_HINT_2, "duration", 2),
            ("AUTO-DIM-HINT-SUPER-8", SUPER_SQL, SUPER_HINT_8, "duration", 8),
            ("AUTO-DIM-HINT-SUPER-16", SUPER_SQL, SUPER_HINT_16, "duration", 8),
            ("AUTO-DIM-HINT-SUPER-ONE", SUPER_ONE_SQL, SUPER_ONE_HINT, "", 0),
        ]
        for label, sql, hint_sql, expected_dim, expect_executors in cases:
            try:
                self._check_hint(label, sql, hint_sql, expected_dim, expect_executors)
            except Exception as exc:
                failures.append(f"{label}: {exc}")
        if failures:
            raise AssertionError(
                f"DURATION hint matrix: {len(failures)}/{len(cases)} statements "
                f"failed:\n" + "\n".join(failures))

    def test_file_hint_physical_ranges(self):
        """Verify the physical FILE_SET hint.

        Check that FILE_SET shards map onto physical file-id ranges.

        Since: v3.5.0.0
        """
        serial = pq.fetch(FILE_SQL)
        hinted = pq.fetch(FILE_HINT_SQL)
        pq.assert_results_equal("AUTO-DIM-FILE-HINT", serial, hinted, False, sql=FILE_HINT_SQL)

        plan = pq.explain_verbose(FILE_HINT_SQL)
        real = pq.executor_inputs(plan)
        parallel, reason = pq.parallel_evidence(plan)
        assert parallel, f"AUTO-DIM-FILE-HINT: no runtime parallel evidence ({reason})"
        assert "file_set" in real, f"AUTO-DIM-FILE-HINT: expected physical file_set shards, inputs={real}"
        pq.assert_plan_golden("AUTO-DIM-FILE-HINT", plan, sql=FILE_HINT_SQL)

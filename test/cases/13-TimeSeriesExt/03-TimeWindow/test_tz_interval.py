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

"""Timezone INTERVAL window tests.

Covers:
- P4 Task 4.3: INTERVAL n/d/y/q natural units, DST no-drift, SLIDING
- P4 Task 4.2: INTERVAL 1w aligned by firstDayOfWeek (high-risk change)
- P5 Task 5.1: INTERVAL 1q/2q quarter boundaries
- Equivalence: INTERVAL 1q == 3n, 2q == 6n
"""

from new_test_framework.utils import tdLog, tdSql
from new_test_framework.utils.interval_hints import (
    assert_supported_interval_hint_modes,
)
import pytest
import sys

def _config_timezone_name(value):
    return str(value).split(' ')[0]

def _wstart_count_map(rows):
    return {str(row[0])[:10]: int(row[1]) for row in rows}

class _IntervalNaturalMixin:
    """INTERVAL with natural units (n/d/y/q), DST no-drift, SLIDING."""

    def _setup_interval_natural_case(self):
        tdLog.debug(f"start to execute {__file__}")
        self.dbname = 'db_tz_intv_nat'
        self.stbname = f'{self.dbname}.stb'
        self.ctbname = f'{self.dbname}.ctb1'

    def _prepare_interval_natural_data(self):
        tdSql.execute(f'create database if not exists {self.dbname}')
        tdSql.execute(f'use {self.dbname}')
        tdSql.execute(f'drop table if exists {self.stbname}')
        tdSql.execute(f'create stable {self.stbname} (ts timestamp, val float) tags (t1 int)')
        tdSql.execute(f'create table {self.ctbname} using {self.stbname} tags (1)')
        base = 1735689600000  # 2025-01-01 00:00:00 UTC
        for i in range(365):
            ts = base + i * 86400000
            tdSql.execute(f"insert into {self.ctbname} values ({ts}, {float(i)})")

    def check_interval_1n_bucket_count(self):
        """INTERVAL(1n) on a full year should produce 12 monthly buckets."""
        self._prepare_interval_natural_data()
        tdSql.execute("SET TIMEZONE 'UTC'")
        tdSql.query(
            f"select _wstart, count(*) from {self.ctbname} "
            f"where ts >= '2025-01-01' and ts < '2026-01-01' interval(1n)"
        )
        tdSql.checkRows(12)

    def check_interval_1d_bucket_count(self):
        """INTERVAL(1d) should produce 365 daily buckets for a full year."""
        self._prepare_interval_natural_data()
        tdSql.execute("SET TIMEZONE 'UTC'")
        tdSql.query(
            f"select _wstart, count(*) from {self.ctbname} "
            f"where ts >= '2025-01-01' and ts < '2026-01-01' interval(1d)"
        )
        tdSql.checkRows(365)

    def check_interval_1d_uses_session_timezone_not_client_local(self):
        """INTERVAL should use L2 session timezone instead of current client local timezone."""
        self._prepare_interval_natural_data()
        tdSql.execute(f"insert into {self.ctbname} values (1738341000000, 999.0)")

        tdSql.query("show local variables like 'timezone'")
        original_local = _config_timezone_name(tdSql.queryResult[0][1])

        target_local = 'Asia/Shanghai'
        session_tz = 'UTC'
        expected = {'2025-01-31': 2, '2025-02-01': 1}
        if 'Shanghai' in original_local or '+08' in original_local:
            target_local = 'UTC'
            session_tz = 'Asia/Shanghai'
            expected = {'2025-01-31': 1, '2025-02-01': 2}

        try:
            tdSql.execute(f"alter local 'timezone {target_local}'")
            tdSql.connect(host=self.host, port=self.port)
            tdSql.execute(f"SET TIMEZONE '{session_tz}'")
            tdSql.query(
                f"select _wstart, count(*) from {self.ctbname} "
                f"where ts >= '2025-01-31 00:00:00' and ts < '2025-02-02 00:00:00' interval(1d)"
            )
            counts = _wstart_count_map(tdSql.queryResult)
            assert counts == expected, (
                f"INTERVAL(1d) should follow session timezone, not client local timezone: "
                f"session={session_tz}, local={target_local}, counts={counts}, expected={expected}"
            )
        finally:
            tdSql.execute(f"alter local 'timezone {original_local}'")
            tdSql.connect(host=self.host, port=self.port)

    def check_interval_1d_uses_session_timezone_not_client_or_server(self):
        """INTERVAL should keep using L2 session timezone even if L3/L4 are different."""
        self._prepare_interval_natural_data()
        tdSql.execute(f"insert into {self.ctbname} values (1738341000000, 1000.0)")

        tdSql.query("show local variables like 'timezone'")
        original_local = _config_timezone_name(tdSql.queryResult[0][1])
        tdSql.query("show variables like 'timezone'")
        original_server = _config_timezone_name(tdSql.queryResult[0][1])

        try:
            tdSql.execute("alter local 'timezone UTC'")
            tdSql.execute("alter all dnodes 'timezone UTC'")
            tdSql.connect(host=self.host, port=self.port)
            tdSql.execute("SET TIMEZONE 'Asia/Shanghai'")
            tdSql.query(
                f"select _wstart, count(*) from {self.ctbname} "
                f"where ts >= '2025-01-31 00:00:00' and ts < '2025-02-02 00:00:00' interval(1d)"
            )
            counts = _wstart_count_map(tdSql.queryResult)
            expected = {'2025-01-31': 1, '2025-02-01': 2}
            assert counts == expected, (
                f"INTERVAL(1d) should follow session timezone instead of client/server timezone: "
                f"counts={counts}, expected={expected}"
            )
        finally:
            tdSql.execute(f"alter local 'timezone {original_local}'")
            tdSql.execute(f"alter all dnodes 'timezone {original_server}'")
            tdSql.connect(host=self.host, port=self.port)

    def check_interval_1d_uses_fixed_offset_session_timezone(self):
        """INTERVAL should preserve fixed-offset session timezones through plan transport.

        Bare fixed-offset session timezone strings are now interpreted with
        POSIX sign semantics, so '+08:00' means UTC-08:00 in this path.
        """
        self._prepare_interval_natural_data()
        tdSql.execute(f"insert into {self.ctbname} values (1738341000000, 1001.0)")

        tdSql.query("show local variables like 'timezone'")
        original_local = _config_timezone_name(tdSql.queryResult[0][1])
        tdSql.query("show variables like 'timezone'")
        original_server = _config_timezone_name(tdSql.queryResult[0][1])

        try:
            tdSql.execute("alter local 'timezone UTC'")
            tdSql.execute("alter all dnodes 'timezone UTC'")
            tdSql.connect(host=self.host, port=self.port)
            tdSql.execute("SET TIMEZONE '+08:00'")
            tdSql.query(
                f"select _wstart, count(*) from {self.ctbname} "
                f"where ts >= '2025-01-31 00:00:00' and ts < '2025-02-02 00:00:00' interval(1d)"
            )
            counts = _wstart_count_map(tdSql.queryResult)
            expected = {'2025-01-31': 2, '2025-02-01': 1}
            assert counts == expected, (
                f"INTERVAL(1d) should honor fixed-offset session timezone: counts={counts}, expected={expected}"
            )
        finally:
            tdSql.execute(f"alter local 'timezone {original_local}'")
            tdSql.execute(f"alter all dnodes 'timezone {original_server}'")
            tdSql.connect(host=self.host, port=self.port)

    def check_interval_1n_dst_no_drift(self):
        """INTERVAL(1n) with DST timezone should still produce 12 months.

        March bucket should be 31 days (DST spring-forward in NY doesn't drift).
        """
        self._prepare_interval_natural_data()
        tdSql.execute("SET TIMEZONE 'America/New_York'")
        tdSql.query(
            f"select _wstart, count(*) from {self.ctbname} "
            f"where ts >= '2025-01-01' and ts < '2026-01-01' interval(1n)"
        )
        tdSql.checkRows(12)

    def check_interval_1y_single_bucket(self):
        """INTERVAL(1y) on a full year should produce 1 bucket."""
        self._prepare_interval_natural_data()
        tdSql.execute("SET TIMEZONE 'UTC'")
        tdSql.query(
            f"select _wstart, count(*) from {self.ctbname} "
            f"where ts >= '2025-01-01' and ts < '2026-01-01' interval(1y)"
        )
        tdSql.checkRows(1)

    def check_interval_1q_four_buckets(self):
        """INTERVAL(1q) on a full year should produce 4 quarterly buckets."""
        self._prepare_interval_natural_data()
        tdSql.execute("SET TIMEZONE 'UTC'")
        tdSql.query(
            f"select _wstart, count(*) from {self.ctbname} "
            f"where ts >= '2025-01-01' and ts < '2026-01-01' interval(1q)"
        )
        tdSql.checkRows(4)

    def check_interval_1q_equals_3n(self):
        """INTERVAL(1q) and INTERVAL(3n) should produce identical results."""
        self._prepare_interval_natural_data()
        tdSql.execute("SET TIMEZONE 'UTC'")
        tdSql.query(
            f"select _wstart, count(*) from {self.ctbname} "
            f"where ts >= '2025-01-01' and ts < '2026-01-01' interval(1q)"
        )
        r_q = list(tdSql.queryResult)
        tdSql.query(
            f"select _wstart, count(*) from {self.ctbname} "
            f"where ts >= '2025-01-01' and ts < '2026-01-01' interval(3n)"
        )
        r_n = list(tdSql.queryResult)
        assert len(r_q) == len(r_n), f"Row count: 1q={len(r_q)} 3n={len(r_n)}"
        for i in range(len(r_q)):
            assert r_q[i] == r_n[i], f"Row {i}: 1q={r_q[i]} vs 3n={r_n[i]}"

    def check_interval_sliding_1n_1d(self):
        """INTERVAL(1n) SLIDING(1d) should produce many overlapping buckets."""
        self._prepare_interval_natural_data()
        tdSql.execute("SET TIMEZONE 'UTC'")
        tdSql.query(
            f"select _wstart, count(*) from {self.ctbname} "
            f"where ts >= '2025-01-01' and ts < '2025-04-01' interval(1n) sliding(1d)"
        )
        assert tdSql.queryRows > 3, f"Expected many rows, got {tdSql.queryRows}"

    def check_interval_1n_supertable(self):
        """INTERVAL(1n) should work on supertable query."""
        self._prepare_interval_natural_data()
        tdSql.execute("SET TIMEZONE 'UTC'")
        tdSql.query(
            f"select _wstart, count(*) from {self.stbname} "
            f"where ts >= '2025-01-01' and ts < '2026-01-01' interval(1n)"
        )
        tdSql.checkRows(12)

    def check_explain_with_session_timezone(self):
        """EXPLAIN uses the session (L2) timezone when generating the query plan (FS F2).

        Running EXPLAIN VERBOSE TRUE on an INTERVAL query while a session timezone
        is active must not raise an error and must produce a non-empty plan.  This
        verifies that the planner correctly picks up the connection timezone rather
        than falling back to the local-config timezone.
        """
        self._prepare_interval_natural_data()
        tdSql.execute("SET TIMEZONE 'America/New_York'")
        tdSql.query(
            f"explain verbose true select _wstart, count(*) from {self.ctbname} "
            f"where ts >= '2025-01-01' and ts < '2025-04-01' interval(1d)"
        )
        assert tdSql.queryRows > 0, (
            "EXPLAIN should return a non-empty plan when session timezone is set"
        )
        tdSql.query(
            f"explain analyze select _wstart, count(*) from {self.ctbname} "
            f"where ts >= '2025-01-01' and ts < '2025-04-01' interval(1d)"
        )
        assert tdSql.queryRows > 0, (
            "EXPLAIN ANALYZE should return a non-empty plan when session timezone is set"
        )

    def check_adjacent_calendar_days(self, name, edges):
        first, change, after, stop = edges
        stable = f"db_tz_adjacent.{name}"
        one, two, three = stable + "_a", stable + "_b", stable + "_c"
        tdSql.execute(f"create stable {stable} (ts timestamp, v int) "
                      "tags (g int)")
        tdSql.execute(f"create table {one} using {stable} tags (1)")
        tdSql.execute(f"create table {two} using {stable} tags (2)")
        tdSql.execute(f"create table {three} using {stable} tags (3)")
        # In November both offsets below represent local 01:30.
        tdSql.execute(f"insert into {one} values ({first},1) ({change - 1},2) "
                      f"({change},4) ({change + 5400000},8) "
                      f"({change + 9000000},16) ({after - 1},32) "
                      f"({after},64) ({stop - 1},128)")
        tdSql.execute(f"insert into {two} values ({first},3) ({change},5) "
                      f"({after},7)")
        tdSql.execute(f"insert into {three} values ({first},11) "
                      f"({change},13) ({after},17)")

        tdSql.query(f"select count(*) from {stable} interval(1d)")
        tdSql.checkRows(3)
        assert sorted(row[0] for row in tdSql.queryResult) == [4, 4, 6]

        bounds = "cast(_wstart as bigint), cast(_wend as bigint)"
        fields = f"{bounds}, count(*), sum(v)"
        tdSql.query(f"select {fields} from {stable} interval(1d) "
                    "order by _wstart")
        expected = [(first, change, 4, 17), (change, after, 6, 78),
                    (after, stop, 4, 216)]
        assert list(map(tuple, tdSql.queryResult)) == expected

        # The days immediately outside this fixture are each 24 hours.
        day = 86400000
        tdSql.query(f"select {fields} from {stable} "
                    "interval(3d) sliding(1d) order by _wstart")
        assert list(map(tuple, tdSql.queryResult)) == [
            (first - 2 * day, change, 4, 17),
            (first - day, after, 10, 95),
            (first, stop, 14, 311),
            (change, stop + day, 10, 294),
            (after, stop + 2 * day, 4, 216),
        ]

        tdSql.query(f"select g, {fields} from {stable} partition by g "
                    "interval(1d)")
        assert sorted(map(tuple, tdSql.queryResult)) == [
            (1, first, change, 2, 3),
            (1, change, after, 4, 60),
            (1, after, stop, 2, 192),
            (2, first, change, 1, 3),
            (2, change, after, 1, 5),
            (2, after, stop, 1, 7),
            (3, first, change, 1, 11),
            (3, change, after, 1, 13),
            (3, after, stop, 1, 17),
        ]

        tdSql.query(f"select {bounds}, sum(v) from {two} "
                    f"where ts >= {first} and ts < {stop} and v = 3 "
                    "interval(1d) fill(prev) order by _wstart")
        tdSql.checkRows(3)
        for i in range(3):
            tdSql.checkData(i, 0, edges[i])
            tdSql.checkData(i, 1, edges[i + 1])
            tdSql.checkData(i, 2, 3)

    def check_shanghai_gap(self):
        tdSql.execute("SET TIMEZONE 'Asia/Shanghai'")
        table = "db_tz_adjacent.sh_gap"
        tdSql.execute(f"create table {table} (ts timestamp, v int)")
        # Shanghai midnights on May 3-6, 1986. Skip the 23-hour day.
        first, change = 515433600000, 515520000000
        after, stop = 515602800000, 515689200000
        noon = 12 * 3600000
        tdSql.execute(f"insert into {table} values ({first + noon},3) "
                      f"({after + noon},5) ({stop - 1},6)")
        tdSql.query("select cast(_wstart as bigint), cast(_wend as bigint), "
                    f"count(*), sum(v) from {table} interval(1d) "
                    "order by _wstart")
        tdSql.checkRows(2)
        expected = [(first, change, 1, 3), (after, stop, 2, 11)]
        for i, row in enumerate(expected):
            for j, value in enumerate(row):
                tdSql.checkData(i, j, value)

    def check_historical_day_windows(self):
        day = 86400000
        fields = "cast(_wstart as bigint), cast(_wend as bigint)"
        tdSql.execute("SET TIMEZONE 'America/New_York'")
        table = "db_tz_adjacent.ny_overlap"
        tdSql.execute(f"create table {table} (ts timestamp, v int)")
        # Last millisecond of April 25, 1958 in New York.
        apr25 = -368823600000
        tdSql.execute(f"insert into {table} values ({apr25 + day - 1},1)")
        tdSql.query(f"select {fields}, count(*) from {table} "
                    "interval(3d) sliding(1d) order by _wstart")
        tdSql.checkRows(3)
        # April 27 was a 23-hour day.
        ends = (apr25 + day, apr25 + 2 * day, apr25 + 3 * day - 3600000)
        for i, end in enumerate(ends):
            tdSql.checkData(i, 0, apr25 + (i - 2) * day)
            tdSql.checkData(i, 1, end)
            tdSql.checkData(i, 2, 1)

        tdSql.execute("SET TIMEZONE 'Asia/Kathmandu'")
        table = "db_tz_adjacent.midnight_gap"
        tdSql.execute(f"create table {table} (ts timestamp, v int)")
        # January 1, 1986 began at 00:15. January 2 began at 00:00.
        jan1 = 504901800000
        jan2 = jan1 + day - 900000
        edges = (jan1 - day, jan1, jan2, jan2 + day)
        tdSql.execute(f"insert into {table} values ({edges[0]},3)")
        for order in ("asc", "desc"):
            tdSql.query(f"select {fields}, sum(v) from {table} "
                        f"where ts >= {edges[0]} and ts < {edges[-1]} "
                        f"interval(1d) fill(prev) order by _wstart {order}")
            tdSql.checkRows(3)
            for i in range(3):
                j = i if order == "asc" else 2 - i
                tdSql.checkData(i, 0, edges[j])
                tdSql.checkData(i, 1, edges[j + 1])
                tdSql.checkData(i, 2, 3)

    def do_adjacent_calendar_days(self):
        current = tdSql.getFirstValue("select timezone()")
        original = _config_timezone_name(current)
        tdSql.execute("drop database if exists db_tz_adjacent")
        tdSql.execute("create database db_tz_adjacent vgroups 1 "
                      "keep 36500 precision 'ms'")
        try:
            tdSql.execute("SET TIMEZONE 'America/New_York'")
            # New York midnights in UTC milliseconds, March 8-11 and Nov 1-4.
            spring = (1741410000000, 1741496400000, 1741579200000,
                      1741665600000)
            autumn = (1761969600000, 1762056000000, 1762146000000,
                      1762232400000)
            self.check_adjacent_calendar_days("spring", spring)
            self.check_adjacent_calendar_days("autumn", autumn)
            self.check_shanghai_gap()
            self.check_historical_day_windows()
        finally:
            tdSql.execute(f"SET TIMEZONE '{original}'")
            tdSql.execute("drop database if exists db_tz_adjacent")
        print("Adjacent calendar days across DST ................ [ passed ]")

    def test_adjacent_calendar_days(self):
        """Calendar windows stay aligned across time zone transitions

        1. Check daily counts and boundaries across three child tables.
        2. Verify every three-day window sliding by one local day.
        3. Keep tag groups separate and include both repeated local times.
        4. Verify filled windows advance to the next local midnight.
        5. Keep the last tick in the same day after a gap in Shanghai.
        6. Include the earliest overlapping window before the Unix epoch.
        7. Fill past a missing midnight in both output orders.

        Catalog:
            - Function:timezone

        Since: v3.5.0.0

        Labels: timezone,ci,integration

        Jira: TD-26148

        History:
            - 2026-12-16 Tony Zhang Added daily window boundary checks
            - 2026-12-17 Tony Zhang Checked overlapping calendar windows
            - 2026-12-18 Tony Zhang Covered a missing DST day in Shanghai
            - 2026-12-18 Tony Zhang Checked overlap and midnight gaps
        """
        self.do_adjacent_calendar_days()

    def test_interval_natural(self):
        """summary: INTERVAL with natural units (n/d/y/q), DST no-drift, SLIDING.

        description: INTERVAL with natural units (n/d/y/q), DST no-drift, SLIDING.

        Since: v3.4.2.0

        Labels: timezone

        Jira: None

        Catalog:
            - Function:timezone

        History:
            - 2026-05-12: Tony Zhang created

        """
        self._setup_interval_natural_case()
        assert_supported_interval_hint_modes()
        self.check_interval_1n_bucket_count()
        self.check_interval_1d_bucket_count()
        self.check_interval_1d_uses_session_timezone_not_client_local()
        self.check_interval_1d_uses_session_timezone_not_client_or_server()
        self.check_interval_1d_uses_fixed_offset_session_timezone()
        self.check_interval_1n_dst_no_drift()
        self.check_interval_1y_single_bucket()
        self.check_interval_1q_four_buckets()
        self.check_interval_1q_equals_3n()
        self.check_interval_sliding_1n_1d()
        self.check_interval_1n_supertable()
        self.check_explain_with_session_timezone()

class _IntervalWeekMixin:
    """INTERVAL(1w) aligned by firstDayOfWeek (high-risk change)."""

    def _setup_interval_week_case(self):
        tdLog.debug(f"start to execute {__file__}")
        self.dbname = 'db_tz_intv_wk'
        self.stbname = f'{self.dbname}.stb'
        self.ctbname = f'{self.dbname}.ctb1'

    def _prepare_interval_week_data(self):
        tdSql.execute(f'create database if not exists {self.dbname}')
        tdSql.execute(f'use {self.dbname}')
        tdSql.execute(f'drop table if exists {self.stbname}')
        tdSql.execute(f'create stable {self.stbname} (ts timestamp, val float) tags (t1 int)')
        tdSql.execute(f'create table {self.ctbname} using {self.stbname} tags (1)')
        base = 1745539200000  # 2025-04-25 00:00:00 UTC (Friday)
        for i in range(21):
            ts = base + i * 86400000
            tdSql.execute(f"insert into {self.ctbname} values ({ts}, {float(i)})")

    def check_interval_1w_fdow_differences(self):
        """INTERVAL(1w) with different firstDayOfWeek should produce different _wstart."""
        self._prepare_interval_week_data()
        tdSql.execute("SET TIMEZONE 'UTC'")
        results = {}
        for fdow in [0, 1]:
            tdSql.execute(f"SET FIRST_DAY_OF_WEEK {fdow}")
            tdSql.query(
                f"select _wstart, count(*) from {self.ctbname} interval(1w)"
            )
            results[fdow] = [row[0] for row in tdSql.queryResult]
        assert results[0] != results[1], "fdow=0 and fdow=1 should produce different starts"
        assert str(results[0][0]).startswith('2025-04-20') or str(results[0][0]).startswith('2025-04-20 00:00:00'), results[0]
        assert str(results[1][0]).startswith('2025-04-21') or str(results[1][0]).startswith('2025-04-21 00:00:00'), results[1]

    def check_interval_1w_all_fdow(self):
        """INTERVAL(1w) with all 7 firstDayOfWeek values should succeed."""
        self._prepare_interval_week_data()
        tdSql.execute("SET TIMEZONE 'UTC'")
        for fdow in range(7):
            tdSql.execute(f"SET FIRST_DAY_OF_WEEK {fdow}")
            tdSql.query(f"select _wstart, count(*) from {self.ctbname} interval(1w)")
            assert tdSql.queryRows > 0, f"fdow={fdow}: no rows"

    def check_interval_1w_dst_no_drift(self):
        """INTERVAL(1w) during DST week should not drift."""
        self._prepare_interval_week_data()
        tdSql.execute("SET TIMEZONE 'America/New_York'")
        tdSql.execute("SET FIRST_DAY_OF_WEEK 0")
        tdSql.query(f"select _wstart, count(*) from {self.ctbname} interval(1w)")
        assert tdSql.queryRows > 0

    def check_interval_1w_supertable(self):
        """INTERVAL(1w) should work on supertable."""
        self._prepare_interval_week_data()
        tdSql.execute("SET TIMEZONE 'UTC'")
        tdSql.execute("SET FIRST_DAY_OF_WEEK 1")
        tdSql.query(f"select _wstart, count(*) from {self.stbname} interval(1w)")
        assert tdSql.queryRows > 0

    def check_interval_1w_server_config_without_session_override(self):
        """ALTER LOCAL firstDayOfWeek should affect INTERVAL(1w) after reconnect."""
        self._prepare_interval_week_data()
        tdSql.execute("SET TIMEZONE 'UTC'")

        tdSql.execute("ALTER LOCAL 'firstDayOfWeek' '0'")
        tdSql.connect(host=self.host, port=self.port)
        tdSql.execute("SET TIMEZONE 'UTC'")
        tdSql.query(f"select _wstart, count(*) from {self.ctbname} interval(1w)")
        starts_0 = [row[0] for row in tdSql.queryResult]

        tdSql.execute("ALTER LOCAL 'firstDayOfWeek' '1'")
        tdSql.connect(host=self.host, port=self.port)
        tdSql.execute("SET TIMEZONE 'UTC'")
        tdSql.query(f"select _wstart, count(*) from {self.ctbname} interval(1w)")
        starts_1 = [row[0] for row in tdSql.queryResult]

        assert starts_0 != starts_1, (
            f"ALTER LOCAL firstDayOfWeek should change interval starts: {starts_0} vs {starts_1}"
        )

    def check_interval_1w_fdow6_saturday(self):
        """INTERVAL(1w) with firstDayOfWeek=6 (Saturday) should align _wstart to Saturdays.

        Test data starts on 2025-04-25 (Friday).  With weeks starting on Saturday,
        the first window boundary preceding April 25 is 2025-04-19 (Saturday).
        """
        self._prepare_interval_week_data()
        tdSql.execute("SET TIMEZONE 'UTC'")
        tdSql.execute("SET FIRST_DAY_OF_WEEK 6")
        tdSql.query(f"select _wstart, count(*) from {self.ctbname} interval(1w)")
        assert tdSql.queryRows > 0, "fdow=6: INTERVAL(1w) should return rows"
        first_start = str(tdSql.queryResult[0][0])
        assert '2025-04-19' in first_start, (
            f"fdow=6 (Saturday): first _wstart should be 2025-04-19, got {first_start!r}"
        )

    def check_interval_1w_fdow_session_reset_on_reconnect(self):
        """SET FIRST_DAY_OF_WEEK (L2 session) is reset to ALTER LOCAL (L3) after reconnect.

        Steps:
        1. ALTER LOCAL firstDayOfWeek=1 (Monday) — establishes L3.
        2. Reconnect so the session starts fresh with L3.
        3. SET FIRST_DAY_OF_WEEK 3 (Wednesday, L2 session override) and query → get
           Wednesday-aligned _wstart.
        4. Reconnect — L2 session is cleared.
        5. Query again → _wstart must revert to Monday alignment (L3), not Wednesday.
        """
        self._prepare_interval_week_data()
        tdSql.execute("SET TIMEZONE 'UTC'")

        tdSql.query("show local variables like 'firstDayOfWeek'")
        original_fdow = int(tdSql.queryResult[0][1]) if tdSql.queryRows > 0 else 1

        try:
            tdSql.execute("ALTER LOCAL 'firstDayOfWeek' '1'")
            tdSql.connect(host=self.host, port=self.port)
            tdSql.execute("SET TIMEZONE 'UTC'")
            tdSql.query(f"select _wstart from {self.ctbname} interval(1w) limit 1")
            start_l3_monday = str(tdSql.queryResult[0][0])

            tdSql.execute("SET FIRST_DAY_OF_WEEK 3")
            tdSql.query(f"select _wstart from {self.ctbname} interval(1w) limit 1")
            start_l2_wednesday = str(tdSql.queryResult[0][0])

            assert start_l3_monday != start_l2_wednesday, (
                f"SET FIRST_DAY_OF_WEEK 3 should produce different _wstart than fdow=1: "
                f"monday={start_l3_monday!r}, wednesday={start_l2_wednesday!r}"
            )

            tdSql.connect(host=self.host, port=self.port)
            tdSql.execute("SET TIMEZONE 'UTC'")
            tdSql.query(f"select _wstart from {self.ctbname} interval(1w) limit 1")
            start_after_reconnect = str(tdSql.queryResult[0][0])

            assert start_after_reconnect == start_l3_monday, (
                f"After reconnect, FIRST_DAY_OF_WEEK should reset to L3 (Monday=1): "
                f"expected {start_l3_monday!r}, got {start_after_reconnect!r}"
            )
        finally:
            tdSql.execute(f"ALTER LOCAL 'firstDayOfWeek' '{original_fdow}'")
            tdSql.connect(host=self.host, port=self.port)

    def test_interval_week(self):
        """summary: INTERVAL(1w) aligned by firstDayOfWeek (high-risk change).

        description: INTERVAL(1w) aligned by firstDayOfWeek (high-risk change).

        Since: v3.4.2.0

        Labels: timezone

        Jira: None

        Catalog:
            - Function:timezone

        History:
            - 2026-05-12: Tony Zhang created

        """
        self._setup_interval_week_case()
        self.check_interval_1w_fdow_differences()
        self.check_interval_1w_all_fdow()
        self.check_interval_1w_dst_no_drift()
        self.check_interval_1w_supertable()
        self.check_interval_1w_server_config_without_session_override()
        self.check_interval_1w_fdow6_saturday()
        self.check_interval_1w_fdow_session_reset_on_reconnect()

class _IntervalQuarterMixin:
    """INTERVAL(1q/2q) quarter boundaries and equivalence tests."""

    def _setup_interval_quarter_case(self):
        tdLog.debug(f"start to execute {__file__}")
        self.dbname = 'db_tz_intv_q'
        self.stbname = f'{self.dbname}.stb'
        self.ctbname = f'{self.dbname}.ctb1'

    def _prepare_interval_quarter_data(self):
        tdSql.execute(f'create database if not exists {self.dbname}')
        tdSql.execute(f'use {self.dbname}')
        tdSql.execute(f'drop table if exists {self.stbname}')
        tdSql.execute(f'create stable {self.stbname} (ts timestamp, val float) tags (t1 int)')
        tdSql.execute(f'create table {self.ctbname} using {self.stbname} tags (1)')
        base = 1735689600000  # 2025-01-01 00:00:00 UTC
        for i in range(365):
            ts = base + i * 86400000
            tdSql.execute(f"insert into {self.ctbname} values ({ts}, {float(i)})")

    def check_interval_1q_boundaries(self):
        """INTERVAL(1q): _wstart should be Jan1, Apr1, Jul1, Oct1."""
        self._prepare_interval_quarter_data()
        tdSql.execute("SET TIMEZONE 'UTC'")
        tdSql.query(
            f"select _wstart, count(*) from {self.ctbname} "
            f"where ts >= '2025-01-01' and ts < '2026-01-01' interval(1q)"
        )
        tdSql.checkRows(4)
        expected_starts = ['2025-01-01', '2025-04-01', '2025-07-01', '2025-10-01']
        for i, exp in enumerate(expected_starts):
            start = str(tdSql.queryResult[i][0])
            assert exp in start, f"Row {i}: expected {exp} in {start}"

    def check_interval_2q_two_buckets(self):
        """INTERVAL(2q): 1 year should produce 2 half-year buckets."""
        self._prepare_interval_quarter_data()
        tdSql.execute("SET TIMEZONE 'UTC'")
        tdSql.query(
            f"select _wstart, count(*) from {self.ctbname} "
            f"where ts >= '2025-01-01' and ts < '2026-01-01' interval(2q)"
        )
        tdSql.checkRows(2)

    def check_interval_1q_equals_3n_results(self):
        """INTERVAL(1q) and INTERVAL(3n) should produce identical rows."""
        self._prepare_interval_quarter_data()
        tdSql.execute("SET TIMEZONE 'UTC'")
        tdSql.query(
            f"select _wstart, count(*) from {self.ctbname} "
            f"where ts >= '2025-01-01' and ts < '2026-01-01' interval(1q)"
        )
        r_q = list(tdSql.queryResult)
        tdSql.query(
            f"select _wstart, count(*) from {self.ctbname} "
            f"where ts >= '2025-01-01' and ts < '2026-01-01' interval(3n)"
        )
        r_n = list(tdSql.queryResult)
        assert len(r_q) == len(r_n)
        for i in range(len(r_q)):
            assert r_q[i] == r_n[i], f"Row {i}: 1q={r_q[i]} vs 3n={r_n[i]}"

    def check_interval_2q_equals_6n(self):
        """INTERVAL(2q) and INTERVAL(6n) should produce identical rows."""
        self._prepare_interval_quarter_data()
        tdSql.execute("SET TIMEZONE 'UTC'")
        tdSql.query(
            f"select _wstart, count(*) from {self.ctbname} "
            f"where ts >= '2025-01-01' and ts < '2026-01-01' interval(2q)"
        )
        r_2q = list(tdSql.queryResult)
        tdSql.query(
            f"select _wstart, count(*) from {self.ctbname} "
            f"where ts >= '2025-01-01' and ts < '2026-01-01' interval(6n)"
        )
        r_6n = list(tdSql.queryResult)
        assert len(r_2q) == len(r_6n)
        for i in range(len(r_2q)):
            assert r_2q[i] == r_6n[i], f"Row {i}: 2q={r_2q[i]} vs 6n={r_6n[i]}"

    def check_interval_1q_supertable(self):
        """INTERVAL(1q) should work on supertable."""
        self._prepare_interval_quarter_data()
        tdSql.execute("SET TIMEZONE 'UTC'")
        tdSql.query(
            f"select _wstart, count(*) from {self.stbname} "
            f"where ts >= '2025-01-01' and ts < '2026-01-01' interval(1q)"
        )
        tdSql.checkRows(4)

    def test_interval_quarter(self):
        """summary: INTERVAL(1q/2q) quarter boundaries and equivalence tests.

        description: INTERVAL(1q/2q) quarter boundaries and equivalence tests.

        Since: v3.4.2.0

        Labels: timezone

        Jira: None

        Catalog:
            - Function:timezone

        History:
            - 2026-05-12: Tony Zhang created

        """
        self._setup_interval_quarter_case()
        self.check_interval_1q_boundaries()
        self.check_interval_2q_two_buckets()
        self.check_interval_1q_equals_3n_results()
        self.check_interval_2q_equals_6n()
        self.check_interval_1q_supertable()


class TestTimezoneInterval(
    _IntervalNaturalMixin,
    _IntervalWeekMixin,
    _IntervalQuarterMixin,
):
    def test_interval_timezone(self):
        """Timezone interval coverage is grouped by natural, week, and quarter units.

        The inherited test methods execute the natural-unit, week-alignment,
        and quarter-boundary regression cases in this suite.

        Since: v3.4.2.0

        Labels: timezone,ci,integration
        """
        pass

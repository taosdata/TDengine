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
# See the GNU Affero General Public License for more details.
#
# You should have received a copy of the GNU Affero General Public License
# along with this program. If not, see <http://www.gnu.org/licenses/>.

import time

from new_test_framework.utils import tdLog, tdSql, tdStream
from taos import new_bind_params


class TestMysqlCurrentTimeFunctions:
    def setup_class(cls):
        tdLog.debug(f"start to execute {__file__}")

    def prepare(self):
        tdSql.execute("drop database if exists mysql_current_time")
        tdSql.execute("create database mysql_current_time precision 'us'")
        tdSql.execute("use mysql_current_time")
        tdSql.execute("SET TIMEZONE 'UTC'")
        tdSql.execute("create table t (ts timestamp, v int)")
        tdSql.execute(
            "insert into t values "
            "('2024-02-28 23:59:59.123456', 1) "
            "('2024-02-29 00:00:00.123456', 2) "
            "('2024-03-01 01:02:03.654321', 3)"
        )
        print("mysql current time setup .............. [ passed ]")

    def do_syntax_and_types(self):
        tdSql.query(
            "select now(), localtimestamp(), localtime(), sysdate() from t limit 1"
        )
        tdSql.checkRows(1)
        for col in range(4):
            assert tdSql.checkDataType(0, col, "TIMESTAMP")
        print("syntax and types ...................... [ passed ]")

    def do_bare_calls(self):
        tdSql.query(
            "select now, localtimestamp, localtime from t limit 1"
        )
        tdSql.checkRows(1)
        for col in range(3):
            assert tdSql.getData(0, col) is not None

        tdSql.query("select localtimestamp, localtime from t limit 1")
        assert tdSql.getData(0, 0) == tdSql.getData(0, 1)

        # SYSDATE is not a keyword: a bare name is resolved as a column reference.
        tdSql.error("select sysdate from t limit 1", expectedErrno=0x80002602)
        tdSql.query("select sysdate() from t limit 1")
        tdSql.checkRows(1)
        print("bare calls and sysdate identifier ..... [ passed ]")

    def do_timezone(self):
        # The statement clock is an absolute instant: its value does not move when the
        # session timezone changes, only its textual rendering does.
        values = set()
        for zone in ("UTC", "Asia/Shanghai", "America/New_York"):
            tdSql.execute(f"SET TIMEZONE '{zone}'")
            tdSql.query(
                "select cast(now(6) as bigint), cast(localtime(6) as bigint) "
                "from t limit 1"
            )
            assert tdSql.getData(0, 0) == tdSql.getData(0, 1)
            values.add(tdSql.getData(0, 0))
        # Allow the clock to move between statements, but not by a timezone offset.
        low, high = min(values), max(values)
        assert high - low < 60_000_000
        tdSql.execute("SET TIMEZONE 'UTC'")
        print("statement clock ignores session timezone [ passed ]")

    def do_now_fsp(self):
        tdSql.query(
            "select cast(now() as bigint), cast(now(0) as bigint), "
            "cast(now(1) as bigint), cast(now(2) as bigint), "
            "cast(now(3) as bigint), cast(now(4) as bigint), "
            "cast(now(5) as bigint), cast(now(6) as bigint) from t limit 1"
        )
        now_ticks = tdSql.getData(0, 0)
        for fsp in range(7):
            quantum = 10 ** (6 - fsp)
            assert tdSql.getData(0, 1 + fsp) == now_ticks - now_ticks % quantum
        assert now_ticks - tdSql.getData(0, 1) == now_ticks % 1_000_000

        # NOW/LOCALTIME/LOCALTIMESTAMP are synonyms and share one statement clock.
        tdSql.query(
            "select cast(now(3) as bigint), cast(localtime(3) as bigint), "
            "cast(localtimestamp(3) as bigint), cast(now as bigint), "
            "cast(now() as bigint) from t limit 1"
        )
        value = tdSql.getData(0, 0)
        for col in (1, 2):
            assert tdSql.getData(0, col) == value
        # The no-argument forms keep every statement-precision digit.
        assert tdSql.getData(0, 3) == tdSql.getData(0, 4)
        assert tdSql.getData(0, 3) >= value

        # Without FROM the statement precision is the default millisecond one.
        tdSql.query(
            "select cast(now() as bigint), cast(now(0) as bigint), "
            "cast(now(3) as bigint), cast(now(6) as bigint)"
        )
        default_ticks = tdSql.getData(0, 0)
        assert tdSql.getData(0, 1) == default_ticks - default_ticks % 1000
        assert tdSql.getData(0, 2) == default_ticks
        assert tdSql.getData(0, 3) == default_ticks
        print("NOW fsp truncation .................... [ passed ]")

    def do_precision(self):
        for precision in ("ms", "ns"):
            database = f"mysql_current_time_{precision}"
            tdSql.execute(f"drop database if exists {database}")
            tdSql.execute(f"create database {database} precision '{precision}'")
            tdSql.execute(f"use {database}")
            try:
                tdSql.execute("create table t (ts timestamp, v int)")
                tdSql.execute("insert into t values ('2024-02-28 23:59:59.123456789', 1)")
                tdSql.query(
                    "select cast(now(0) as bigint), cast(now(3) as bigint), "
                    "cast(now(6) as bigint), cast(sysdate(0) as bigint), "
                    "cast(sysdate(3) as bigint), cast(sysdate(6) as bigint) from t limit 1"
                )
                now0 = tdSql.getData(0, 0)
                now3 = tdSql.getData(0, 1)
                now6 = tdSql.getData(0, 2)
                sysdate0 = tdSql.getData(0, 3)
                sysdate3 = tdSql.getData(0, 4)
                sysdate6 = tdSql.getData(0, 5)
                if precision == "ms":
                    assert now0 % 1000 == 0
                    assert now6 == now3
                    assert sysdate0 % 1000 == 0
                    # fsp 3 and 6 exceed the millisecond statement precision, so no
                    # further truncation happens; both stay close to the statement clock.
                    assert abs(sysdate3 - now6) <= 5_000
                    assert abs(sysdate6 - now6) <= 5_000
                else:
                    assert now0 % 1_000_000_000 == 0
                    assert now6 % 1000 == 0
                    assert sysdate0 % 1_000_000_000 == 0
                    assert sysdate3 % 1_000_000 == 0
                    assert sysdate6 % 1000 == 0
            finally:
                tdSql.execute("use mysql_current_time")
                tdSql.execute(f"drop database if exists {database}")
        print("NOW/SYSDATE across database precisions . [ passed ]")

    def do_now_preserves_fraction(self):
        # Sample several statements so a fraction-less clock is effectively impossible.
        fractions = set()
        for _ in range(3):
            tdSql.query("select cast(now(6) as bigint) from t limit 1")
            fractions.add(tdSql.getData(0, 0) % 1_000_000)
            time.sleep(0.05)
        assert any(value != 0 for value in fractions)

        # NOW() must keep the full statement precision, so it equals NOW(6) and differs
        # from NOW(0) in a microsecond database.
        tdSql.query(
            "select cast(now() as bigint), cast(now(6) as bigint), "
            "cast(now(0) as bigint) from t limit 1"
        )
        now_value = tdSql.getData(0, 0)
        now6 = tdSql.getData(0, 1)
        now0 = tdSql.getData(0, 2)
        assert now_value == now6
        assert now0 == now_value - now_value % 1_000_000
        print("NOW() keeps fractional seconds ...... [ passed ]")

    def do_sysdate(self):
        tdSql.query("select cast(now(6) as bigint) from t limit 1")
        before = tdSql.getData(0, 0)
        tdSql.query(
            "select cast(now(6) as bigint), cast(sysdate(6) as bigint) from t limit 1"
        )
        statement_now = tdSql.getData(0, 0)
        sysdate = tdSql.getData(0, 1)
        # SYSDATE reads the clock while executing, so it is never earlier than NOW.
        assert sysdate >= statement_now
        assert sysdate - statement_now <= 5_000_000

        tdSql.query("select ts, cast(sysdate(6) as bigint) from t")
        tdSql.checkRows(3)
        # Cache the per-row values: the next query overwrites the result set.
        sysdate_values = [tdSql.getData(row, 1) for row in range(3)]
        for value in sysdate_values:
            assert before - 5_000_000 <= value <= before + 5_000_000
        tdSql.query("select cast(now(6) as bigint) from t limit 1")
        after = tdSql.getData(0, 0)
        for value in sysdate_values:
            assert before - 5_000_000 <= value <= after + 5_000_000

        tdSql.query("select cast(sysdate() as bigint) from t limit 1")
        assert tdSql.getData(0, 0) % 1_000_000 == 0
        tdSql.query("select cast(sysdate(3) as bigint) from t limit 1")
        assert tdSql.getData(0, 0) % 1000 == 0
        print("SYSDATE evaluation time ............... [ passed ]")

    def do_invalid_fsp(self):
        functions = (
            "sysdate",
            "now",
            "localtimestamp",
            "localtime",
        )
        for func in functions:
            for arg in ("7", "-1", "2147483648", "1.5", "'3'", "NULL", "1+2"):
                tdSql.error(f"select {func}({arg}) from t limit 1", expectedErrno=0x80002802)
            tdSql.error(f"select {func}(0, 1) from t limit 1", expectedErrno=0x80002801)
        print("invalid fsp and arity ................. [ passed ]")

    def do_placeholder_fsp(self):
        # Released functions (curtime/current_time/current_timestamp) keep accepting a
        # bound placeholder as fsp; NOW(fsp) requires a literal.
        for sql in (
            "select curtime(?) from t limit 1",
            "select current_time(?) from t limit 1",
            "select current_timestamp(?) from t limit 1",
        ):
            statement = self.conn.statement(sql)
            try:
                params = new_bind_params(1)
                params[0].int(3)
                statement.bind_param(params)
                statement.execute()
            finally:
                statement.close()

        statement = self.conn.statement("select now(?) from t limit 1")
        try:
            try:
                params = new_bind_params(1)
                params[0].int(3)
                statement.bind_param(params)
                statement.execute()
            except Exception as err:
                errno = getattr(err, "errno", None)
                assert errno is not None and errno + (1 << 32) == 0x80002802, err
            else:
                assert False, "now(?) must reject a bound fsp"
        finally:
            statement.close()
        print("bound fsp compatibility .............. [ passed ]")

    def do_insert_values(self):
        tdSql.execute("create table ins (ts timestamp, v int)")
        tdSql.error("insert into ins values (now(9), 1)", expectedErrno=0x80002802)
        tdSql.error("insert into ins values (now('3'), 1)", expectedErrno=0x80002802)
        tdSql.query("select count(*) from ins")
        tdSql.checkData(0, 0, 0)
        tdSql.execute("insert into ins values (now(3), 1)")
        tdSql.query("select microsecond(ts) from ins where v = 1")
        assert tdSql.getData(0, 0) % 1000 == 0
        tdSql.execute("insert into ins values (now(0), 2)")
        tdSql.query("select microsecond(ts) from ins where v = 2")
        assert tdSql.getData(0, 0) == 0
        tdSql.execute("insert into ins values (now(), 3)")
        tdSql.query("select count(*) from ins")
        tdSql.checkData(0, 0, 3)
        print("NOW(fsp) in INSERT VALUES ............. [ passed ]")

    def do_tags(self):
        tdSql.execute("create table tag_src (ts timestamp, v int) tags (birth timestamp, gid int)")
        tdSql.execute("create table tag_c1 using tag_src tags (now(), 1)")
        tdSql.execute("create table tag_c2 using tag_src tags (now(3), 2)")
        tdSql.execute("create table tag_c3 using tag_src tags (now(6), 3)")
        # A child table only returns rows (and therefore its tags) once it has data.
        tdSql.execute("insert into tag_c1 values (now, 0)")
        tdSql.execute("insert into tag_c2 values (now, 0)")
        tdSql.execute("insert into tag_c3 values (now, 0)")

        tdSql.query("select microsecond(birth) from tag_c2")
        assert tdSql.getData(0, 0) % 1000 == 0
        tdSql.query("select birth from tag_c3")
        assert tdSql.getData(0, 0) is not None

        tdSql.execute("alter table tag_c2 set tag birth = now(4)")
        tdSql.query("select microsecond(birth) from tag_c2")
        assert tdSql.getData(0, 0) % 100 == 0
        # The pre-existing arithmetic form still works.
        tdSql.execute("alter table tag_c2 set tag birth = now() + 1d")

        for sql in (
            "create table tag_bad1 using tag_src tags (now(7), 4)",
            "create table tag_bad2 using tag_src tags (now('3'), 5)",
            "create table tag_bad3 using tag_src tags (now(1+2), 6)",
            "create table tag_bad4 using tag_src tags (now(0, 1), 7)",
        ):
            tdSql.error(sql, expectedErrno=0x80002802)

        # Only NOW has a tag literal production; the other functions must be rejected.
        for sql in (
            "create table tag_bad5 using tag_src tags (sysdate(), 8)",
            "alter table tag_c1 set tag birth = localtime",
        ):
            tdSql.error(sql, expectedErrno=0x80002600)

        # A timestamp value cannot be written into an INT tag.
        tdSql.execute("create table tag_int_src (ts timestamp, v int) tags (n int)")
        tdSql.error(
            "create table tag_bad9 using tag_int_src tags (now())",
            expectedErrno=0x80000216,
        )
        tdSql.query(
            "select count(*) from information_schema.ins_tables "
            "where db_name = 'mysql_current_time' and table_name like 'tag_bad%'"
        )
        tdSql.checkData(0, 0, 0)
        print("NOW(fsp) in TAGS and SET TAG ......... [ passed ]")

    def do_stmt2_field_inference(self):
        # A table-name placeholder makes STMT2 infer the columns through the pure
        # parser fallback, which must apply the same fsp 0..6 rule as the full parser.
        tdSql.execute("create table inf_st (ts timestamp, v int) tags (g int)")
        statement = self.conn.statement2("insert into ? using inf_st tags (?) values (now(3), ?)")
        statement.close()
        for arg in ("7", "9", "10"):
            try:
                self.conn.statement2(f"insert into ? using inf_st tags (?) values (now({arg}), ?)")
            except Exception as err:
                errno = getattr(err, "errno", None)
                assert errno is not None and errno + (1 << 32) == 0x80002802, (arg, err)
            else:
                assert False, f"now({arg}) must be rejected by the pure parser fallback"
        print("STMT2 field inference fsp range ..... [ passed ]")

    def do_prepared_insert(self):
        # STMT2 re-executes a prepared INSERT whose VALUES list contains a literal
        # now(fsp): the timestamp is fixed at prepare time, so both executions write
        # the same row and the second one overwrites the first. (The legacy STMT API
        # cannot mix a literal with a partial bind, so it cannot cover this path.)
        tdSql.execute("create table ins_prep2 (ts timestamp, v int)")
        statement = self.conn.statement2("insert into ins_prep2 values (now(3), ?)")
        try:
            for value in (1, 2):
                # STMT2 binds per column: one table, one bound column, one value.
                statement.bind_param(None, None, [[[value]]])
                statement.execute()
                if value == 1:
                    time.sleep(1.2)
        finally:
            statement.close()

        tdSql.query("select cast(ts as bigint), v from ins_prep2")
        tdSql.checkRows(1)
        tdSql.checkData(0, 1, 2)
        frozen = tdSql.getData(0, 0)
        assert frozen % 1000 == 0
        # The second execution happened more than a second later; had it used its own
        # clock the difference below would be far smaller.
        tdSql.query("select cast(now(3) as bigint) from t limit 1")
        fresh = tdSql.getData(0, 0)
        assert fresh - frozen >= 1_000_000
        print("prepared INSERT keeps prepare clock . [ passed ]")

    def do_stream_rejection(self):
        tdSql.query("show snodes")
        created_snode = tdSql.queryRows == 0
        if created_snode:
            tdStream.createSnode()
        try:
            tdSql.execute("create table stream_clock (ts timestamp, v int)")
            for expression in ("sysdate()", "sysdate(3)"):
                tdSql.error(
                    "create stream mysql_current_time_rejected count_window(1) "
                    "from stream_clock into mysql_current_time_rejected_out as "
                    f"select ts, {expression} as clock_value from %%trows",
                    expectedErrno=0x8000265A,
                )
            # NOW(fsp), LOCALTIME and LOCALTIMESTAMP follow the existing NOW path.
            tdSql.execute(
                "create stream mysql_current_time_ok count_window(1) "
                "from stream_clock into mysql_current_time_ok_out as "
                "select ts, now(3) as n, localtime(3) as lt, "
                "localtimestamp(3) as lts from %%trows"
            )
            tdStream.checkStreamStatus("mysql_current_time_ok")
        finally:
            tdSql.execute("drop stream if exists mysql_current_time_ok")
            tdSql.execute("drop stream if exists mysql_current_time_rejected")
            if created_snode:
                tdSql.execute("drop snode on dnode 1")
        print("stream calc function whitelist ...... [ passed ]")

    def do_prepared_refresh(self):
        # A prepared statement without placeholders is a "literal sql" statement in
        # STMT2 and can only be executed once, so the queries below bind a placeholder.
        statement = self.conn.statement(
            "select cast(now(6) as bigint), cast(localtime(6) as bigint), "
            "cast(localtimestamp(6) as bigint) from t where v > ? limit 1"
        )
        try:
            first = None
            for attempt in range(2):
                params = new_bind_params(1)
                params[0].int(0)
                statement.bind_param(params)
                statement.execute()
                values = statement.use_result().fetch_all()
                assert len(values) == 1
                assert values[0][0] == values[0][1] == values[0][2]
                if attempt == 0:
                    first = values[0][0]
                    time.sleep(1.2)
                else:
                    assert values[0][0] > first
        finally:
            statement.close()

        # Control case for the documented behavior change: a prepared SELECT of the
        # legacy NOW()/NOW also takes a fresh statement clock on every execution.
        statement = self.conn.statement(
            "select cast(now() as bigint), cast(now as bigint) from t where v > ? limit 1"
        )
        try:
            first = None
            for attempt in range(2):
                params = new_bind_params(1)
                params[0].int(0)
                statement.bind_param(params)
                statement.execute()
                values = statement.use_result().fetch_all()
                assert len(values) == 1
                assert values[0][0] == values[0][1]
                if attempt == 0:
                    first = values[0][0]
                    time.sleep(1.2)
                else:
                    assert values[0][0] > first
        finally:
            statement.close()
        print("prepared query refresh ................ [ passed ]")

    def cleanup(self):
        tdSql.execute("SET TIMEZONE 'UTC'")
        tdSql.execute("drop database if exists mysql_current_time")
        print("mysql current time cleanup ............ [ passed ]")

    def test_mysql_current_time_functions(self):
        """MySQL-compatible local current-time functions

        1. Cover NOW(fsp), LOCALTIME and LOCALTIMESTAMP truncation against the statement precision.
        2. Cover bare (parenthesis-free) calls and the SYSDATE identifier case.
        3. Cover SYSDATE evaluation-time semantics against NOW and all database precisions.
        4. Cover session-timezone independence of the statement clock.
        5. Reject invalid fsp values and argument counts in translation.
        6. Cover NOW(fsp) in INSERT VALUES, TAGS/SET TAG and stream-calc rejection paths.
        7. Cover prepared-query statement clock refresh, prepared INSERT fixation and
           the STMT2 field-inference (pure parser) fsp range check.

        Catalog:
            - Function:Scalar

        Since: v3.5.0.0

        Labels: common,ci,integration,functional

        Jira: None

        History:
            - 2026-11-27 Copilot Add MySQL local current-time function coverage.

        """
        self.prepare()
        try:
            self.do_syntax_and_types()
            self.do_bare_calls()
            self.do_timezone()
            self.do_now_fsp()
            self.do_precision()
            self.do_now_preserves_fraction()
            self.do_sysdate()
            self.do_invalid_fsp()
            self.do_placeholder_fsp()
            self.do_insert_values()
            self.do_tags()
            self.do_prepared_insert()
            self.do_stmt2_field_inference()
            self.do_prepared_refresh()
            self.do_stream_rejection()
        finally:
            self.cleanup()
